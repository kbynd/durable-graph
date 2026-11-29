package durable.adk

import com.google.adk.events.Event
import com.google.adk.events.EventActions
import com.google.adk.sessions.BaseSessionService
import com.google.adk.sessions.GetSessionConfig
import com.google.adk.sessions.InMemorySessionService
import com.google.adk.sessions.Session
import com.google.adk.sessions.SessionException
import com.google.adk.sessions.State
import com.google.genai.types.Content
import com.google.genai.types.FunctionCall
import com.google.genai.types.FunctionResponse
import com.google.genai.types.Part
import durable.Cleanup
import durable.ConcurrencyException
import durable.ErasableStore
import durable.InMemoryConversationRegistry
import durable.HistoryStore
import durable.Kind
import durable.NewEvent
import durable.Subject
import java.util.Optional
import java.util.concurrent.ConcurrentHashMap
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

@Suppress("DEPRECATION") // ADK deprecated the live event list and the map overload it still requires.
abstract class LogSessionServiceContract {
    protected abstract fun newStore(): HistoryStore

    private val store by lazy { newStore() }
    private val service by lazy { LogSessionService(store) }
    private val summarizer = RecordingSummarizer()
    private val log = "adk/session/$APP/$USER/s"

    private fun create(
        id: String = "s",
        state: Map<String, Any> = emptyMap(),
        on: BaseSessionService = service,
    ): Session = on.createSession(APP, USER, ConcurrentHashMap(state), id).blockingGet()

    /** A session as another process would see it: rebuilt from the log. */
    private fun reload(id: String = "s"): Session =
        LogSessionService(store).getSession(APP, USER, id, Optional.empty()).blockingGet()!!

    private fun state(id: String = "s") = HashMap(reload(id).state())

    private fun kinds() = store.read(log).map { it.kind }

    private fun event(text: String, at: Long = System.currentTimeMillis()): Event =
        Event.builder().id(text).invocationId(text).author("user").content(content("user", text)).timestamp(at).build()

    private fun stateChange(id: String, delta: Map<String, Any>): Event =
        Event.builder().id(id).invocationId(id).author("user")
            .actions(EventActions.builder().stateDelta(ConcurrentHashMap(delta)).build())
            .timestamp(System.currentTimeMillis()).build()

    private fun append(vararg events: Event, id: String = "s") {
        val session = reload(id)
        events.forEach { service.appendEvent(session, it).blockingGet() }
    }

    private fun texts(session: Session) = session.events().mapNotNull { it.content().orElse(null)?.text() }

    private val registry = InMemoryConversationRegistry()

    private fun owned(subjectOf: (String, String) -> Subject = { _, user -> Subject.known(user) }) =
        LogSessionService(store, registry, subjectOf = subjectOf)

    private fun cleanup() = Cleanup(store as ErasableStore, registry)

    @Test
    fun `sessions and user state are recorded as the user's, app state as nobody's`() {
        val sessions = owned()
        create(state = mapOf("user:name" to "Ann", "app:motd" to "hi"), on = sessions)
        create("t", on = sessions)
        val recorded = registry.of(Subject.known(USER))
        assertEquals(
            listOf("adk/user/$APP/$USER" to true, log to false, "adk/session/$APP/$USER/t" to false).toSet(),
            recorded.map { it.logId to it.shared }.toSet(),
        )
        assertNull(registry.get("adk/app/$APP"))
    }

    @Test
    fun `the application says who a user is`() {
        create(on = owned { app, user -> Subject.anonymous("$app:$user") })
        assertEquals(listOf(log), registry.of(Subject.anonymous("$APP:$USER")).map { it.logId })
        assertFailsWith<SessionException> { create(on = owned()) }
    }

    @Test
    fun `erasing a user takes their sessions and state, and they can start afresh`() {
        val sessions = owned()
        val old = create(state = mapOf("user:name" to "Ann", "app:motd" to "hi", "own" to 1), on = sessions)
        sessions.appendEvent(old, event("secret")).blockingGet()

        assertEquals(2, cleanup().erase(Subject.known(USER)))

        assertEquals(emptyList(), store.read(log))
        assertEquals(emptyList(), store.read("adk/user/$APP/$USER"))
        assertNull(sessions.getSession(APP, USER, "s", Optional.empty()).blockingGet())
        // A writer holding the old session cannot bring it back.
        assertFailsWith<SessionException> { sessions.appendEvent(old, event("late")).blockingGet() }
        assertContains(assertFailsWith<SessionException> { create(on = sessions) }.message!!, "was erased")
        assertEquals(emptyList(), registry.of(Subject.known(USER)))

        val fresh = create("new", state = mapOf("user:lang" to "en"), on = sessions)
        assertEquals(mapOf<String, Any>("user:lang" to "en", "app:motd" to "hi"), HashMap(fresh.state()))
    }

    @Test
    fun `tool calls and state changes survive a round trip`() {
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
            event("call", 2).toBuilder().content(Content.builder().role("model").parts(listOf(call)).build()).build(),
            event("result", 3).toBuilder().content(Content.builder().role("user").parts(listOf(response)).build()).build(),
            stateChange("set", mapOf("keep" to "v", "drop" to "w", "list" to listOf(1, 2))),
        )
        append(*written.toTypedArray())

        // Compared as JSON: Part.equals compares byte arrays such as thought signatures by identity.
        assertEquals(written.map { it.toJson() }, reload().events().map { it.toJson() })
        assertContentEquals(byteArrayOf(1, 2, 3), reload().events()[1].content().get().parts().get().single().thoughtSignature().get())
        append(stateChange("remove", mapOf("drop" to State.REMOVED)))
        assertEquals(mapOf<String, Any>("keep" to "v", "list" to listOf(1, 2)), state())
    }

    @Test
    fun `temporary state is used by the caller and never stored`() {
        create(state = mapOf("temp:initial" to "x"))
        val session = reload()
        service.appendEvent(session, stateChange("e", mapOf("temp:scratch" to "secret", "kept" to 1))).blockingGet()

        assertEquals(mapOf<String, Any>("kept" to 1), state())
        assertFalse(store.read(log).any { "secret" in it.payload.orEmpty() || "temp:" in it.payload.orEmpty() })
    }

    @Test
    fun `sliding window summaries are stored, reused, and delete nothing`() {
        create()
        val model = ScriptedLlm()
        val first = runner(service, model, slidingWindow(summarizer))
        first.say("s", "one")
        first.say("s", "two")

        assertEquals(1, kinds().count { it == Kind.CONTEXT_COMPACTED })
        assertEquals(listOf("one", "reply-1", "two", "reply-2"), texts(reload()))

        val later = ScriptedLlm()
        runner(LogSessionService(store), later, slidingWindow(summarizer, interval = 100)).say("s", "three")

        assertEquals(listOf("SUMMARY-1", "three"), later.requests.single())
        assertEquals(1, summarizer.inputs.size)
    }

    @Test
    fun `token threshold compaction runs before the request`() {
        create()
        val model = ScriptedLlm(promptTokens = 1_000)
        val runner = runner(service, model, tailRetention(summarizer, threshold = 100, retain = 1))
        runner.say("s", "one")
        runner.say("s", "two")
        runner.say("s", "three")

        assertEquals(2, kinds().count { it == Kind.CONTEXT_COMPACTED })
        assertEquals(listOf("SUMMARY-2", "three"), model.requests.last())
        assertContains(summarizer.prompts().first(), "user: one")
    }

    @Test
    fun `events sharing a millisecond are kept in context`() {
        create()
        append(event("old", 1_000), event("last-summarised", 2_000), event("same-ms", 2_000))
        val model = ScriptedLlm()

        runner(service, model, tailRetention(summarizer, threshold = 0, retain = 2)).say("s", "new")

        assertEquals(listOf("SUMMARY-1", "same-ms", "new"), model.requests.single())
        val times = reload().events().filter { !it.actions().compaction().isPresent }.map { it.timestamp() }
        assertEquals(times.sorted().distinct(), times)
        assertEquals(listOf(1_000L, 2_000L, 2_001L), times.take(3))
    }

    @Test
    fun `non-conversational events never reach the model or the summariser`() {
        create()
        fun hidden(kind: Kind) = store.append(log, store.nextSeq(log), listOf(NewEvent(kind, payload = "HIDDEN")))
        val model = ScriptedLlm()
        val runner = runner(service, model, slidingWindow(summarizer))
        runner.say("s", "one")
        hidden(Kind.NODE_SCHEDULED)
        hidden(Kind.SESSION_EVENT)
        runner.say("s", "two")
        runner.say("s", "three")

        assertTrue(summarizer.prompts().isNotEmpty())
        assertFalse((summarizer.prompts() + model.requests.flatten()).any { "HIDDEN" in it })
    }

    @Test
    fun `a caller holding an old session cannot append`() {
        create()
        val first = reload()
        val second = reload()
        service.appendEvent(first, event("from first")).blockingGet()

        assertFailsWith<ConcurrencyException> { service.appendEvent(second, event("from second")).blockingGet() }
        service.appendEvent(first, event("again")).blockingGet()
        service.appendEvent(reload(), event("after reload")).blockingGet()

        assertEquals(listOf("from first", "again", "after reload"), texts(reload()))
    }

    @Test
    fun `of callers appending at once, exactly one wins`() {
        create()
        val sessions = (1..20).map { reload() }
        val outcomes = sessions.mapIndexed { i, session -> i to session }.parallelStream()
            .map { (i, session) -> runCatching { service.appendEvent(session, event("writer-$i")).blockingGet() } }
            .toList()

        assertEquals(1, outcomes.count { it.isSuccess })
        outcomes.mapNotNull { it.exceptionOrNull() }.forEach { assertEquals(ConcurrencyException::class, it::class) }
        assertEquals(1, reload().events().size)
    }

    @Test
    fun `app and user state are shared the way ADK shares them`() {
        create("one", mapOf("app:region" to "eu", "own" to 1))
        create("two")
        append(stateChange("e", mapOf("user:language" to "en", "private" to true)), id = "one")

        assertEquals(mapOf<String, Any>("app:region" to "eu", "user:language" to "en"), state("two"))
        append(stateChange("f", mapOf("user:language" to State.REMOVED, "app:region" to "us")), id = "two")
        assertEquals(mapOf<String, Any>("app:region" to "us", "own" to 1, "private" to true), state("one"))
        assertNull(
            service.createSession(APP, "someone else", ConcurrentHashMap(), "x").blockingGet().state()["user:language"],
        )
    }

    @Test
    fun `behaves like the in-memory service when no events share a millisecond`() {
        fun transcript(service: BaseSessionService): List<Any> {
            val summarizer = RecordingSummarizer()
            // Events sharing a millisecond make the in-memory service drop some from
            // context (see the next tests), so every event here gets its own.
            val model = ScriptedLlm { tick(); "reply-$it" }
            create("parity", mapOf("app:a" to 1, "user:u" to 2, "plain" to 3), service)
            val runner = runner(service, model, slidingWindow(summarizer, interval = 2, overlap = 1))
            (1..5).forEach {
                tick()
                runner.say("parity", "turn $it", mapOf("count" to it))
            }
            val session = service.getSession(APP, USER, "parity", Optional.empty()).blockingGet()!!
            val times = session.events().filter { !it.actions().compaction().isPresent }.map { it.timestamp() }
            assertEquals(times.distinct(), times, "the comparison needs distinct timestamps")
            return listOf(
                model.requests,
                summarizer.prompts(),
                session.events().map {
                    listOf(it.author(), it.content().orElse(null)?.text(), it.actions().compaction().isPresent)
                },
                HashMap(session.state()),
            )
        }

        assertEquals(transcript(InMemorySessionService()), transcript(service))
    }

    @Test
    fun `the in-memory service drops an event sharing a millisecond with a summary's end`() {
        // ADK 1.15.0. If this starts failing, the timestamp adjustment may no longer be needed.
        val memory = InMemorySessionService()
        val session = create(on = memory)
        listOf(event("old", 1_000), event("last-summarised", 2_000), event("same-ms", 2_000))
            .forEach { memory.appendEvent(session, it).blockingGet() }
        val model = ScriptedLlm()

        runner(memory, model, tailRetention(summarizer, threshold = 0, retain = 2)).say("s", "new")

        assertEquals(listOf("SUMMARY-1", "new"), model.requests.single())
    }

    /** Lets the millisecond clock move on. */
    private fun tick() = Thread.sleep(3)

    @Test
    fun `sessions are listed for their user only, whatever their ids`() {
        for (id in listOf("a", "b/c", "d%2F")) create(id, mapOf("name" to id))
        service.createSession(APP, "$USER/b", ConcurrentHashMap(), "other").blockingGet()

        val listed = service.listSessions(APP, USER).blockingGet().sessions()

        assertEquals(listOf("a", "b/c", "d%2F"), listed.map { it.id() }.sorted())
        assertTrue(listed.all { it.events().isEmpty() && it.state()["name"] == it.id() })
        assertEquals("b/c", reload("b/c").state()["name"])
    }

    @Test
    fun `recent events and time filters apply`() {
        create()
        append(event("a", 1_000), event("b", 2_000), event("c", 3_000))
        fun get(config: GetSessionConfig) = texts(service.getSession(APP, USER, "s", Optional.of(config)).blockingGet()!!)

        assertEquals(listOf("b", "c"), get(GetSessionConfig.builder().numRecentEvents(2).build()))
        assertEquals(listOf("c"), get(GetSessionConfig.builder().afterTimestamp(java.time.Instant.ofEpochMilli(2_500)).build()))
        assertEquals(3, service.listEvents(APP, USER, "s").blockingGet().events().size)
    }

    @Test
    fun `missing, duplicate and deleted sessions`() {
        assertNull(service.getSession(APP, USER, "none", Optional.empty()).blockingGet())
        val ghost = Session.builder("none").appName(APP).userId(USER).build()
        assertFailsWith<SessionException> { service.appendEvent(ghost, event("x")).blockingGet() }
        create()
        assertFailsWith<SessionException> { create() }
        assertFailsWith<UnsupportedOperationException> { service.deleteSession(APP, USER, "s").blockingAwait() }
    }
}
