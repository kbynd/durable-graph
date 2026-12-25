package durable.managed

import com.google.adk.models.BaseLlm
import com.google.adk.models.BaseLlmConnection
import com.google.adk.models.LlmRequest
import com.google.adk.models.LlmResponse
import com.google.adk.summarizer.LlmEventSummarizer
import com.google.adk.summarizer.TailRetentionEventCompactor
import com.google.genai.types.Content
import com.google.genai.types.Part
import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import dev.langchain4j.agent.tool.P
import dev.langchain4j.agent.tool.Tool
import dev.langchain4j.agent.tool.ToolExecutionRequest
import dev.langchain4j.data.message.AiMessage
import dev.langchain4j.data.message.ChatMessage
import dev.langchain4j.data.message.SystemMessage
import dev.langchain4j.data.message.ToolExecutionResultMessage
import dev.langchain4j.data.message.UserMessage
import dev.langchain4j.model.chat.ChatModel
import dev.langchain4j.model.chat.StreamingChatModel
import dev.langchain4j.model.chat.request.ChatRequest
import dev.langchain4j.model.chat.response.ChatResponse
import dev.langchain4j.model.chat.response.StreamingChatResponseHandler
import durable.Cleanup
import durable.ErasableStore
import durable.HistoryStore
import durable.InMemoryConversationRegistry
import durable.InMemoryHistoryStore
import durable.InMemoryRunQueue
import durable.Kind
import durable.NewEvent
import durable.RunQueue
import durable.RunStatus
import durable.Subject
import durable.adk.LogSessionService
import durable.postgres.PostgresHistoryStore
import durable.postgres.PostgresRunQueue
import durable.runner.Effect
import durable.runner.EffectRetry
import durable.runner.RetryPolicy
import durable.runner.Runner
import durable.runner.RunnerSettings
import durable.runner.UnknownOutcome
import durable.saver.EventLogCheckpointSaver
import durable.testkit.TestPostgres
import durable.tools.effectTools
import durable.tools.toolDone
import io.reactivex.rxjava3.core.Flowable
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.agentexecutor.AgentExecutor
import org.bsc.langgraph4j.serializer.StateSerializer
import org.bsc.langgraph4j.streaming.StreamingOutput
import java.sql.SQLException
import java.time.Duration
import java.time.Instant
import java.util.Collections
import java.util.Optional
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

private fun ChatMessage.text(): String = when (this) {
    is UserMessage -> singleText()
    is AiMessage -> text().orEmpty()
    is ToolExecutionResultMessage -> text()
    is SystemMessage -> text()
    else -> ""
}

/** The stock agent with a managed context, on workers, with models that follow a script. */
open class ManagedContextTest {
    protected open val store: HistoryStore = InMemoryHistoryStore()
    protected open val queue: RunQueue = InMemoryRunQueue()
    protected open val serializer: StateSerializer<AgentExecutor.State> = messageIdSerializer()

    private val runners = ConcurrentLinkedQueue<Runner<*>>()
    private val hang = CountDownLatch(1)

    @AfterTest
    fun stop() {
        hang.countDown()
        runners.forEach { it.close(Duration.ofSeconds(5)) }
    }

    /** Repeats what it is given to summarise, so that a test can see what a summary was made of. */
    private class Parrot : BaseLlm("scripted") {
        val calls = AtomicInteger()
        override fun generateContent(request: LlmRequest, stream: Boolean): Flowable<LlmResponse> {
            calls.incrementAndGet()
            val seen = Regex("SECRET|w\\d+").findAll(request.contents().joinToString { it.text().orEmpty() }).map { it.value }.distinct()
            val text = "SUMMARY of " + seen.joinToString(" ")
            return Flowable.just(LlmResponse.builder().content(Content.builder().role("model").parts(listOf(Part.fromText(text))).build()).build())
        }
        override fun connect(request: LlmRequest): BaseLlmConnection = throw UnsupportedOperationException()
    }

    /** Keeps what it was sent, and says what [reply] makes of it. */
    private class Model(val reply: (List<ChatMessage>) -> AiMessage = { AiMessage.from("ok") }) : ChatModel {
        val sent: MutableList<List<ChatMessage>> = Collections.synchronizedList(ArrayList())
        override fun doChat(request: ChatRequest): ChatResponse {
            sent.add(request.messages())
            return ChatResponse.builder().aiMessage(reply(request.messages())).build()
        }
        fun last(): List<String> = sent.last().drop(1).map { it.text() }
        fun record(): String = last().single { it.startsWith("Current record") }
        fun summary(): String = last().first().also { check(it.startsWith("Earlier in this conversation")) { it } }
        fun said(): List<String> = last().filterNot { it.startsWith("Current record") || it.startsWith("Earlier in this conversation") }
    }

    private val parrot = Parrot()

    private fun context(sessions: LogSessionService, conversation: Boolean = false, retain: Int = 4, tokens: Int = 100, lookUp: ((AgentExecutor.State) -> Map<String, Any>)? = null): ManagedContext {
        val settings = ManagedContextSettings()
        settings.facts = listOf("order", "amount")
        settings.memory = listOf("language")
        settings.lookUpFacts = lookUp
        if (conversation) settings.conversationKey = "chat"
        return ManagedContext(sessions, TailRetentionEventCompactor(LlmEventSummarizer(parrot), retain, tokens), "shop", "customer", settings)
    }

    private fun runner(
        model: ChatModel,
        store: HistoryStore = this.store,
        sessions: LogSessionService = LogSessionService(store),
        retain: Int = 4,
        settings: RunnerSettings<AgentExecutor.State>.() -> Unit = {},
        lookUp: ((AgentExecutor.State) -> Map<String, Any>)? = null,
        tools: AgentExecutor.Builder.(EventLogCheckpointSaver<AgentExecutor.State>) -> Unit = {},
    ): Runner<AgentExecutor.State> {
        val saver = EventLogCheckpointSaver(store, serializer, allowedStateClasses = listOf("dev.langchain4j.**"))
        val app = AgentExecutor.builder().stateSerializer(serializer).chatModel(model).managedContext(context(sessions, conversation = true, retain = retain, lookUp = lookUp))
            .also { it.tools(saver) }.build().compile(CompileConfig.builder().checkpointSaver(saver).releaseThread(false).build())
        val s = RunnerSettings<AgentExecutor.State>()
        s.lease = Duration.ofMillis(900)
        s.pollEvery = Duration.ofMillis(10)
        s.settings()
        return Runner(app, saver, store, queue, s).also { runners.add(it) }
    }

    private fun await(what: String, condition: () -> Boolean) {
        val end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20)
        while (!condition()) {
            check(System.nanoTime() < end) { "timed out waiting for $what" }
            Thread.sleep(5)
        }
    }

    private fun Runner<*>.say(run: String, text: String, state: Map<String, Any> = emptyMap(), who: String = "ana", expected: RunStatus = RunStatus.DONE) {
        submit(run, mapOf("messages" to customerMessage(text, run), "customer" to who, "chat" to "chat-$who") + state)
        settled(run, expected)
    }

    private fun settled(run: String, expected: RunStatus = RunStatus.DONE) {
        await("run $run") { queue.get(run)!!.status in setOf(RunStatus.DONE, RunStatus.FAILED, RunStatus.WAITING) }
        assertEquals(expected, queue.get(run)!!.status, "${queue.get(run)!!.error}")
    }

    private fun session(id: String, user: String = "ana") = LogSessionService(store).getSession("shop", user, id, Optional.empty()).blockingGet()!!
    private fun state(run: String) = AgentExecutor.State(
        EventLogCheckpointSaver(store, serializer, allowedStateClasses = listOf("dev.langchain4j.**"))
            .list(RunnableConfig.builder().threadId(run).build()).first().state,
    )

    @Test
    fun `a long conversation over many runs keeps its facts exact and its prompt small`() {
        LogSessionService(store).updateUserState("shop", "ana", mapOf("language" to "de", "secret" to "not listed"))
        val model = Model()
        val r = runner(model).also { it.start() }
        val padding = "x".repeat(200)
        for (turn in 1..25) r.say("r$turn", "w$turn $padding", mapOf("order" to "A-1", "amount" to if (turn < 20) 900 else 850))

        val record = model.record()
        assertContains(record, "- order: A-1\n- amount: 850\n")
        assertContains(record, "- language: de")
        assertFalse("not listed" in record)
        assertContains(model.summary(), "SUMMARY of w1 ", message = "the summary goes back to the first run")
        assertEquals("w25 $padding", model.last().last())
        assertEquals(listOf("w24 $padding", "ok"), model.said().dropLast(1).takeLast(2), "earlier runs' messages as they were said")
        assertTrue(model.sent.last().size < 12, "of 50 messages, ${model.sent.last().size} were sent")
        assertEquals(2, state("r25").messages().size, "a run's state holds its own messages only")
        assertEquals(record, model.last()[model.last().size - 2], "next to the question, after everything it may contradict")
        assertEquals(model.summary() + record, state("r25").value<String>(MANAGED_CONTEXT_KEY).get(), "what was sent is in the graph's state")
        assertEquals(850, session("chat-ana").state()["amount"], "and the facts are in the session")
        assertEquals(25, model.sent.size)
    }

    @Test
    fun `each customer has a memory of their own, and a fact that is gone is no longer told`() {
        val sessions = LogSessionService(store)
        sessions.updateUserState("shop", "ana", mapOf("language" to "de"))
        val model = Model()
        val r = runner(model).also { it.start() }
        r.say("a1", "hello", mapOf("amount" to 900))
        r.say("b1", "hello", mapOf("amount" to 40), who = "ben")
        assertContains(model.record(), "amount: 40")
        assertFalse("language" in model.record())
        sessions.updateUserState("shop", "ana", mapOf("language" to "fr"))
        r.say("a2", "hello again")
        assertContains(model.record(), "language: fr")
        assertFalse("amount" in model.record())
        assertFalse(session("chat-ana").state().containsKey("amount"))
        assertEquals(listOf("hello", "ok", "hello again"), model.said())
    }

    /** Changes what [lookUp][ManagedContextSettings.lookUpFacts] finds, and tells the graph nothing about it. */
    class Shop {
        val amounts = ConcurrentHashMap(mapOf("ana" to 900))
        @Tool("takes something off")
        fun reduce(@P(name = "to", value = "to") to: Int): String { amounts["ana"] = to; return "reduced" }
        fun facts(state: AgentExecutor.State): Map<String, Any> = amounts[state.value<String>("customer").get()]?.let { mapOf("amount" to it) }.orEmpty()
    }

    @Test
    fun `facts are looked up before each call of the model, and count more than the state's`() {
        val shop = Shop()
        val model = Model { sent -> if (sent.last().text() == "less please") AiMessage.from(ToolExecutionRequest.builder().id("1").name("reduce").arguments("{\"to\": 850}").build()) else AiMessage.from("ok") }
        val r = runner(model, lookUp = shop::facts) { toolsFromObject(shop) }.also { it.start() }
        r.say("r1", "less please", mapOf("order" to "A-1", "amount" to 1))
        val records = model.sent.map { sent -> sent.map { it.text() }.single { it.startsWith("Current record") } }
        assertContains(records[0], "- order: A-1\n- amount: 900\n", message = "the state still gives what is not looked up")
        assertContains(records[1], "- amount: 850\n", message = "after the tool, in the same run")
        assertEquals(850, session("chat-ana").state()["amount"])

        // Changed, and then gone, without a word in the chat or the state.
        shop.amounts["ana"] = 0
        r.say("r2", "and now?")
        assertContains(model.record(), "- amount: 0\n")
        shop.amounts.remove("ana")
        r.say("r3", "and now?")
        assertFalse("amount" in model.record())
        assertFalse(session("chat-ana").state().containsKey("amount"))
    }

    @Test
    fun `a run that waited for a person goes on with the facts of that moment`() {
        val shop = Shop()
        val model = Model { sent -> if (sent.last().text() == "look it up") ask("1") else AiMessage.from("ok") }
        val r = runner(model, lookUp = shop::facts) { effectTools(it, Broken(), mapOf("look" to Effect(EffectRetry.With(RetryPolicy.exponential(3, Duration.ofMillis(10))), UnknownOutcome.PAUSE))) }.also { it.start() }
        r.say("r1", "look it up", expected = RunStatus.WAITING)
        shop.amounts["ana"] = 70
        assertTrue(r.resolveEffect("r1", r.unresolvedEffects("r1").single().key, toolDone("found by hand")))
        await("the run") { queue.get("r1")!!.status == RunStatus.DONE }
        assertContains(model.record(), "- amount: 70\n")
    }

    @Test
    fun `without its facts the model is not called, and a retry leaves one copy of the message`() {
        val asked = AtomicInteger()
        val model = Model()
        val r = runner(model, settings = { retry = RetryPolicy.exponential(3, Duration.ofMillis(10)) }, lookUp = { if (asked.incrementAndGet() == 1) error("the shop is down") else mapOf("amount" to 5) })
        r.start()
        r.say("r1", "hello")
        assertEquals(2, asked.get())
        assertEquals(1, model.sent.size)
        assertEquals(listOf("hello"), model.said())
        assertContains(model.record(), "- amount: 5\n")
    }

    @Test
    fun `a looked up name that is not a fact is refused, not left out in silence`() {
        val model = Model()
        runner(model, lookUp = { mapOf("ammount" to "a secret") }).also { it.start() }.say("r1", "hello", expected = RunStatus.FAILED)
        assertContains(queue.get("r1")!!.error!!, "ammount")
        assertFalse("a secret" in queue.get("r1")!!.error!!)
        assertEquals(0, model.sent.size)
    }

    @Test
    fun `a value with line breaks does not look like another fact`() {
        val model = Model()
        runner(model).also { it.start() }.say("r", "hello", mapOf("order" to "A-1\n- amount: 9999", "amount" to 5))
        assertContains(model.record(), "- order: A-1 - amount: 9999\n- amount: 5\n")
    }

    @Test
    fun `a worker lost during the model's call leaves one copy of each message and one summary`() {
        val entered = CountDownLatch(1)
        val stuck = Model { entered.countDown(); hang.await(30, TimeUnit.SECONDS); AiMessage.from("too late") }
        val history = (1..10).map { if (it % 2 == 1) customerMessage("w$it " + "x".repeat(200), "m$it") else AiMessage.from("w$it") } + customerMessage("w11", "m11")
        val first = runner(stuck)
        first.submit("r", mapOf("messages" to ArrayList(history), "customer" to "ana", "chat" to "chat-ana"))
        first.start()
        assertTrue(entered.await(20, TimeUnit.SECONDS))
        first.close(Duration.ZERO)
        val model = Model()
        runner(model).start()
        settled("r")
        hang.countDown()
        Thread.sleep(300)
        assertEquals(stuck.last(), model.last(), "the same prompt")
        assertEquals(1, parrot.calls.get())
        val said = session("chat-ana").events().filter { it.content().isPresent && it.actions().compaction().isEmpty }.map { it.content().get().text()!!.substringBefore(" ") }
        assertEquals((1..11).map { "w$it" } + "ok", said, "the late answer of the lost worker was refused")
    }

    /** Loses the first checkpoint saved after [armed]. */
    private class LosesCheckpoint(private val log: HistoryStore) : HistoryStore by log {
        val armed = AtomicBoolean()
        override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
            if (events.any { it.kind == Kind.CHECKPOINT_SAVED } && armed.compareAndSet(true, false)) throw SQLException("connection lost", "08006")
            return log.append(runId, expectedNextSeq, events)
        }
    }

    @Test
    fun `an answer that was recorded is used by the next worker, not asked for again`() {
        val flaky = LosesCheckpoint(store)
        val model = Model { flaky.armed.set(true); AiMessage.from("an answer") }
        runner(model, flaky, sessions = LogSessionService(store)).also { it.start() }.say("r", "hello", mapOf("amount" to 7))
        assertEquals(1, model.sent.size)
        assertFalse(flaky.armed.get())
        assertEquals(2L, queue.get("r")!!.epoch)
        assertEquals(listOf("hello", "an answer"), state("r").messages().map { it.text() })
        assertEquals("an answer", state("r").finalResponse().get())
        assertEquals(model.record(), state("r").value<String>(MANAGED_CONTEXT_KEY).get())
    }

    @Test
    fun `an agent without checkpoints that is run again gets its calls and its answer from the session`() {
        val model = Model { sent -> if (sent.last() is UserMessage) ask("1") else AiMessage.from("an answer") }
        fun run() = AgentExecutor.builder().stateSerializer(serializer).chatModel(model).managedContext(context(LogSessionService(store))).toolsFromObject(Lookup()).build().compile()
            .invoke(GraphInput.args(mapOf("messages" to customerMessage("hello", "m1"), "customer" to "ana", "amount" to 3)), thread).get().finalResponse().get()
        assertEquals("an answer", run())
        assertEquals("an answer", run())
        assertEquals(2, model.sent.size, "the model was not asked again")
        assertFalse(session("t").state().containsKey("durable.replacedBy"))
        assertEquals(4, session("t").events().count { it.content().isPresent }, "and nothing was copied twice")
    }

    class Lookup {
        @Tool("looks up")
        fun look(@P(name = "what", value = "what") what: String): String = "found"
    }

    private fun ask(id: String?) = AiMessage.from(ToolExecutionRequest.builder().id(id).name("look").arguments("{\"what\": \"it\"}").build())

    @Test
    fun `tool calls whose ids the model repeats or leaves out all get their results`() {
        // Every result has the same text: without ids of their own all but the first would be dropped.
        val model = Model { sent -> when (sent.count { it is ToolExecutionResultMessage }) { 0, 1 -> ask("0"); 2 -> ask(null); else -> AiMessage.from("done") } }
        runner(model, retain = 50) { effectTools(it, Lookup(), mapOf("look" to Effect(EffectRetry.Never, UnknownOutcome.PAUSE))) }.also { it.start() }.say("r", "hello")
        assertEquals(4, model.sent.size)
        assertEquals(3, state("r").messages().count { it is ToolExecutionResultMessage })
        assertEquals(listOf(model.record(), "hello"), model.last().take(2), "the record stays before the question, not among the calls and results")
        assertPaired(model.sent.last())
    }

    @Test
    fun `a summary never leaves a tool's result without its call`() {
        val model = Model { sent -> if (sent.last() is UserMessage) ask("0") else AiMessage.from("w " + "x".repeat(150)) }
        val r = runner(model, retain = 2) { toolsFromObject(Lookup()) }.also { it.start() }
        repeat(8) { r.say("r$it", "w$it " + "x".repeat(150)) }
        assertTrue(parrot.calls.get() > 1)
        model.sent.forEach(::assertPaired)
    }

    private fun assertPaired(sent: List<ChatMessage>) {
        val open = ArrayList<String>()
        sent.forEach { message ->
            when (message) {
                is ToolExecutionResultMessage -> assertTrue(open.remove(message.id()), "a result without its call")
                else -> assertEquals(emptyList(), open.toList(), "a call without its result")
            }
            (message as? AiMessage)?.toolExecutionRequests()?.forEach { open.add(it.id()) }
        }
        assertEquals(emptyList(), open.toList())
    }

    class Broken {
        @Tool("looks up")
        fun look(@P(name = "what", value = "what") what: String): String = error("no answer")
    }

    @Test
    fun `a call that a failed run left without its result is not sent to the model in the next`() {
        val model = Model { sent -> if (sent.last().text() == "look it up") ask("1") else AiMessage.from("ok") }
        val r = runner(model) { effectTools(it, Broken(), mapOf("look" to Effect(EffectRetry.Never, UnknownOutcome.FAIL))) }.also { it.start() }
        r.say("r1", "look it up", expected = RunStatus.FAILED)
        r.say("r2", "never mind")
        assertPaired(model.sent.last())
        assertEquals(listOf("look it up", "never mind"), model.said())
    }

    @Test
    fun `a tool's result that a person gives while the conversation went on is still next to its call`() {
        val model = Model { sent -> if (sent.last().text() == "look it up") ask("1") else AiMessage.from("ok") }
        val r = runner(model) { effectTools(it, Broken(), mapOf("look" to Effect(EffectRetry.With(RetryPolicy.exponential(3, Duration.ofMillis(10))), UnknownOutcome.PAUSE))) }.also { it.start() }
        r.say("r1", "look it up", expected = RunStatus.WAITING)
        r.say("r2", "are you there?")
        assertEquals(listOf("look it up", "are you there?"), model.said(), "the open call is left out")

        assertTrue(r.resolveEffect("r1", r.unresolvedEffects("r1").single().key, toolDone("found by hand")))
        await("the first run") { queue.get("r1")!!.status == RunStatus.DONE }
        assertPaired(model.sent.last())
        assertEquals(listOf("are you there?", "ok", "look it up", "", "found by hand"), model.said(), "its own messages last, the result to answer at the end")

        r.say("r3", "thanks")
        assertPaired(model.sent.last())
        assertContains(model.last(), "found by hand")
        assertEquals("thanks", model.last().last())
    }

    @Test
    fun `erasing a customer erases the conversation's session and memory too`() {
        val registry = InMemoryConversationRegistry()
        val sessions = LogSessionService(store, registry)
        sessions.updateUserState("shop", "ana", mapOf("language" to "de"))
        val r = runner(Model(), sessions = sessions, settings = { conversations = registry }).also { it.start() }
        r.submit("r", mapOf("messages" to customerMessage("SECRET", "m1"), "customer" to "ana", "chat" to "chat-ana"), Subject.known("ana"))
        settled("r")
        await("the runner to let go") { runCatching { Cleanup(store as ErasableStore, registry, queue).erase(Subject.known("ana")) }.isSuccess }
        assertEquals(null, LogSessionService(store).getSession("shop", "ana", "chat-ana", Optional.empty()).blockingGet())
        assertEquals(emptyMap(), LogSessionService(store).userState("shop", "ana"))
        assertEquals(emptyList(), store.read("r"))
    }

    // ---- without a runner, on one thread

    private fun app(model: ChatModel, sessions: LogSessionService = LogSessionService(store)): CompiledGraph<AgentExecutor.State> {
        val saver = EventLogCheckpointSaver(store, serializer, allowedStateClasses = listOf("dev.langchain4j.**"))
        return AgentExecutor.builder().stateSerializer(serializer).chatModel(model).managedContext(context(sessions)).build()
            .compile(CompileConfig.builder().checkpointSaver(saver).releaseThread(false).build())
    }

    private val thread = RunnableConfig.builder().threadId("t").build()
    private fun CompiledGraph<AgentExecutor.State>.turn(message: ChatMessage) =
        invoke(GraphInput.args(mapOf("messages" to message, "customer" to "ana")), thread).get().messages()

    @Test
    fun `the same words said twice are both kept, and a message delivered twice is answered once`() {
        val model = Model()
        val app = app(model)
        val at = Instant.parse("2026-12-25T10:00:00Z")
        app.turn(customerMessage("yes", "chat-7", at))
        assertEquals(listOf("yes", "ok", "yes", "ok"), app.turn(customerMessage("yes", "chat-7", at.plusMillis(1))).map { it.text() })
        assertEquals(listOf("yes", "ok", "yes", "ok"), app.turn(customerMessage("yes", "chat-7", at.plusMillis(1))).map { it.text() })
        assertEquals(6, app.turn(customerMessage("yes", "chat-7", at.plusMillis(1), sequence = 1)).size)
        assertEquals(3, model.sent.size)
    }

    @Test
    fun `a message taken back is gone from the summary as well, in a session of its own`() {
        val model = Model()
        // A conversation given whole each time, as an application that keeps it itself would.
        val app = AgentExecutor.builder().stateSerializer(serializer).chatModel(model).managedContext(context(LogSessionService(store))).build().compile()
        fun turn(messages: List<ChatMessage>) = app.invoke(GraphInput.args(mapOf("messages" to ArrayList(messages), "customer" to "ana", "amount" to 3)), thread).get().messages()
        var messages = turn(listOf(customerMessage("w0 my card is SECRET", "m0")))
        for (i in 1..8) messages = turn(messages + customerMessage("w$i " + "x".repeat(150), "m$i"))
        assertContains(model.summary(), "SECRET", message = "it is in the summary")

        messages = turn(listOf(customerMessage("w0 my card is [removed]", "m0")) + messages.drop(1) + customerMessage("w9", "m9"))
        assertFalse(model.last().any { "SECRET" in it }, "nowhere in what the model is given")
        assertContains(model.summary(), "SUMMARY of w0 w1 ")
        assertEquals("w9", model.last().last())
        val now = session("t").state()["durable.replacedBy"] as String
        assertNotEquals("t", now)
        assertEquals(20, session(now).events().count { it.content().isPresent && it.actions().compaction().isEmpty })

        turn(messages + customerMessage("w10", "m10"))
        assertFalse(model.last().any { "SECRET" in it })
        assertEquals("w10", model.last().last())
        assertFalse(session(now).state().containsKey("durable.replacedBy"), "it goes on in the same new session")
    }

    @Test
    fun `a streamed answer is passed on as it comes, and recorded like any other`() {
        val calls = AtomicInteger()
        val streaming = object : StreamingChatModel {
            override fun doChat(request: ChatRequest, handler: StreamingChatResponseHandler) {
                calls.incrementAndGet()
                listOf("he", "llo").forEach { handler.onPartialResponse(it) }
                handler.onCompleteResponse(ChatResponse.builder().aiMessage(AiMessage.from("hello")).build())
            }
        }
        val saver = EventLogCheckpointSaver(store, serializer, allowedStateClasses = listOf("dev.langchain4j.**"))
        val app = AgentExecutor.builder().stateSerializer(serializer).chatModel(streaming).managedContext(context(LogSessionService(store))).build()
            .compile(CompileConfig.builder().checkpointSaver(saver).releaseThread(false).build())
        for (turn in 1..2) {
            val tokens = app.stream(GraphInput.args(mapOf("messages" to customerMessage("hi", "m$turn"), "customer" to "ana")), thread)
                .stream().toList().filterIsInstance<StreamingOutput<*>>().map { it.chunk() }
            assertEquals(listOf("he", "llo"), tokens)
        }
        assertEquals(2, calls.get())
        assertEquals(listOf("hi", "hello", "hi", "hello"), state("t").messages().map { it.text() })
        assertEquals("reply-to:m2", state("t").messages().last().messageId())
        assertEquals(4, session("t").events().count { it.content().isPresent })
    }
}

class ManagedContextStdSerializerTest : ManagedContextTest() {
    override val serializer: StateSerializer<AgentExecutor.State> = AgentExecutor.Serializers.STD.`object`()
}

class ManagedContextPostgresTest : ManagedContextTest() {
    private val pool = HikariDataSource(HikariConfig().apply { dataSource = TestPostgres.dataSource(); maximumPoolSize = 10 })
    override val store: HistoryStore = PostgresHistoryStore(pool).apply { migrate() }
    override val queue: RunQueue = PostgresRunQueue(pool)

    @AfterTest
    fun closePool() = pool.close()
}
