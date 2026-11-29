package durable.spike.adk

import com.google.adk.events.Event
import com.google.adk.events.EventActions
import com.google.adk.sessions.Session
import com.google.adk.sessions.State
import com.google.genai.types.FunctionCall
import com.google.genai.types.FunctionResponse
import com.google.genai.types.Part
import durable.InMemoryHistoryStore
import durable.Kind
import durable.NewEvent
import java.util.Optional
import java.util.concurrent.ConcurrentHashMap
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class LogSessionServiceTest {
    private val store = InMemoryHistoryStore()
    private val service = LogSessionService(store)
    private val summarizer = RecordingSummarizer()
    private val logId = service.logId(APP, USER, "s")

    @Suppress("DEPRECATION")
    private fun create(state: Map<String, Any> = emptyMap()): Session =
        service.createSession(APP, USER, ConcurrentHashMap(state), "s").blockingGet()

    /** A session as another process would see it: rebuilt from the log. */
    private fun reload(): Session =
        LogSessionService(store).getSession(APP, USER, "s", Optional.empty()).blockingGet()!!

    private fun kinds() = store.read(logId).map { it.kind }

    private fun event(text: String, at: Long, invocation: String = text): Event =
        Event.builder().id(text).invocationId(invocation).author("user").content(content("user", text))
            .timestamp(at).build()

    private fun stateOnly(id: String, delta: Map<String, Any>): Event =
        Event.builder().id(id).invocationId(id).author("user")
            .actions(EventActions.builder().stateDelta(ConcurrentHashMap(delta)).build())
            .timestamp(System.currentTimeMillis()).build()

    private fun append(vararg events: Event) {
        val session = reload()
        events.forEach { service.appendEvent(session, it).blockingGet() }
    }

    @Test
    fun `tool calls, state changes and summaries survive a round trip`() {
        create()
        val call = Part.builder()
            .functionCall(FunctionCall.builder().id("c1").name("find").args(mapOf("q" to "x", "n" to 2)).build())
            .thoughtSignature(byteArrayOf(1, 2, 3))
            .build()
        val response = Part.builder()
            .functionResponse(FunctionResponse.builder().id("c1").name("find").response(mapOf("hits" to listOf("a"))).build())
            .build()
        val written = listOf(
            event("ask", 1),
            event("call", 2).toBuilder()
                .content(com.google.genai.types.Content.builder().role("model").parts(listOf(call)).build()).build(),
            event("result", 3).toBuilder()
                .content(com.google.genai.types.Content.builder().role("user").parts(listOf(response)).build()).build(),
            stateOnly("set", mapOf("keep" to "v", "drop" to "w")),
        )
        append(*written.toTypedArray())

        val read = reload().events()
        // Compared as JSON: Part.equals compares byte arrays such as thought signatures by identity.
        assertEquals(written.map { it.toJson() }, read.map { it.toJson() })
        val signature = read[1].content().get().parts().get().single().thoughtSignature().get()
        assertContentEquals(byteArrayOf(1, 2, 3), signature)
        assertEquals(mapOf<String, Any>("keep" to "v", "drop" to "w"), HashMap(reload().state()))

        append(stateOnly("remove", mapOf("drop" to State.REMOVED)))
        assertEquals(mapOf<String, Any>("keep" to "v"), HashMap(reload().state()))
    }

    @Test
    fun `ADK's own JSON round trip does not restore a removed state value`() {
        val event = stateOnly("remove", mapOf("drop" to State.REMOVED))

        assertEquals("__ADK_SENTINEL_REMOVED__", Event.fromJson(event.toJson()).actions().stateDelta()["drop"])
    }

    @Test
    fun `sliding window summaries are stored and reused without summarising again`() {
        create()
        val model = ScriptedLlm()
        val first = runner(service, model, slidingWindow(summarizer))
        first.say("s", "one")
        first.say("s", "two")

        assertEquals(1, kinds().count { it == Kind.CONTEXT_COMPACTED })
        val written = store.read(logId).drop(1).map { Event.fromJson(it.payload) }
        assertEquals(written.map { it.toJson() }, reload().events().map { it.toJson() })
        assertEquals(written.last().actions().compaction(), reload().events().last().actions().compaction())

        // A new process: nothing but the log.
        val later = ScriptedLlm()
        runner(LogSessionService(store), later, slidingWindow(summarizer, interval = 100)).say("s", "three")

        assertEquals(listOf("SUMMARY-1", "three"), later.requests.single())
        assertEquals(1, summarizer.inputs.size)
    }

    @Test
    fun `token threshold compaction exists in Java and runs before the request`() {
        create()
        val model = ScriptedLlm(promptTokens = 1_000)
        val runner = runner(service, model, tailRetention(summarizer, threshold = 100, retain = 1))
        runner.say("s", "one")
        runner.say("s", "two")

        assertEquals(1, kinds().count { it == Kind.CONTEXT_COMPACTED })
        // "two" is retained; everything before it is replaced by the summary.
        assertEquals(listOf("SUMMARY-1", "two"), model.requests.last())
        assertContains(summarizer.prompts().single(), "user: one")
        assertContains(summarizer.prompts().single(), "reply-1")
    }

    @Test
    fun `non-conversational events never reach the model or the summariser`() {
        create()
        fun hidden(kind: Kind) = store.append(
            logId, store.nextSeq(logId),
            listOf(NewEvent(kind, node = "n", payload = "HIDDEN", conversational = false)),
        )
        val model = ScriptedLlm()
        val runner = runner(service, model, slidingWindow(summarizer))
        runner.say("s", "one")
        hidden(Kind.NODE_SCHEDULED)
        hidden(Kind.CHECKPOINT_SAVED)
        hidden(Kind.SESSION_EVENT)
        runner.say("s", "two")
        runner.say("s", "three")

        assertTrue(summarizer.prompts().isNotEmpty())
        assertFalse((summarizer.prompts() + model.requests.flatten()).any { "HIDDEN" in it })
        // Three turns of two events each; the three hidden entries add none.
        assertEquals(6, reload().events().count { !it.actions().compaction().isPresent })
    }

    @Test
    fun `events without content stay out of the prompt but count towards the window`() {
        create()
        append(event("hello", 1), stateOnly("flag", mapOf("secret" to "STATE-VALUE")))
        runner(service, ScriptedLlm(), slidingWindow(summarizer, interval = 3)).say("s", "one")

        // Three invocations: two real ones and the state change.
        assertEquals(1, summarizer.inputs.size)
        assertTrue(summarizer.inputs.single().any { !it.content().isPresent })
        assertFalse("STATE-VALUE" in summarizer.prompts().single())
    }

    @Test
    fun `an event sharing a millisecond with the end of a summary is lost from context`() {
        create()
        append(event("old", 1_000), event("last-summarised", 2_000), event("same-ms", 2_000))
        val model = ScriptedLlm(promptTokens = null)
        // Retain two events, "same-ms" and the new message: the summary ends at 2000.
        runner(service, model, tailRetention(summarizer, threshold = 0, retain = 2)).say("s", "new")

        assertFalse("same-ms" in summarizer.prompts().first())
        assertEquals(listOf("SUMMARY-1", "new"), model.requests.single())
    }

    @Test
    fun `listing and deleting sessions are not supported by the log`() {
        create()
        assertFailsWith<UnsupportedOperationException> { service.listSessions(APP, USER).blockingGet() }
        assertFailsWith<UnsupportedOperationException> { service.deleteSession(APP, USER, "s").blockingAwait() }
    }

    @Test
    fun `user state is not shared between sessions`() {
        create()
        append(stateOnly("pref", mapOf("user:language" to "en")))
        @Suppress("DEPRECATION")
        val other = service.createSession(APP, USER, ConcurrentHashMap(), "other").blockingGet()

        // ADK's in-memory service would show it here.
        assertEquals(null, other.state()["user:language"])
    }
}
