package durable.modeltests

import com.google.adk.agents.LlmAgent
import com.google.adk.agents.RunConfig
import com.google.adk.apps.App
import com.google.adk.events.Event
import com.google.adk.runner.Runner
import com.google.adk.summarizer.EventsCompactionConfig
import com.google.adk.summarizer.LlmEventSummarizer
import com.google.adk.tools.Annotations.Schema
import com.google.adk.tools.FunctionTool
import com.google.genai.types.Content
import com.google.genai.types.Part
import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.Kind
import durable.adk.LogSessionService
import durable.adk.runOnce
import durable.postgres.PostgresHistoryStore
import durable.saver.EventLogCheckpointSaver
import durable.testkit.TestPostgres
import durable.trace.langgraph4j.TRACE_KEY
import durable.trace.langgraph4j.addTracing
import durable.trace.langgraph4j.idempotencyKey
import durable.trace.langgraph4j.traceChannel
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.serializer.std.ObjectStreamStateSerializer
import org.bsc.langgraph4j.state.AgentState
import org.bsc.langgraph4j.state.Channel
import org.bsc.langgraph4j.state.Channels
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable
import java.util.Optional
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

private const val APP = "shop"
private const val USER = "tester"

/** A tool with a result the model cannot guess. */
object Orders {
    val asked = mutableListOf<String>()

    @JvmStatic
    @Schema(name = "order_status", description = "Looks up the delivery status of an order.")
    fun orderStatus(@Schema(name = "order_id", description = "The order id, for example A42") orderId: String): Map<String, String> {
        asked += orderId
        return mapOf("order_id" to orderId, "status" to "held at depot", "reference" to "ZX9137")
    }
}

/**
 * Assertions are about what is stored and passed on, not about wording, which
 * varies between models and runs.
 */
@EnabledIfEnvironmentVariable(named = "DURABLE_MODEL", matches = "openai|ollama")
@Suppress("DEPRECATION")
class RealModelTest {
    private val pool = HikariDataSource(
        HikariConfig().apply {
            dataSource = TestPostgres.dataSource()
            maximumPoolSize = 5
        },
    )
    private val store = PostgresHistoryStore(pool).apply { migrate() }
    private val sessions = LogSessionService(store)
    private val model = Models.create()

    private fun runner(compaction: EventsCompactionConfig? = null, tools: Boolean = true): Runner {
        val builder = LlmAgent.builder().name("assistant").model(model).instruction("Answer in one short sentence.")
        if (tools) builder.tools(FunctionTool.create(Orders::class.java, "orderStatus"))
        val agent = builder.build()
        val app = App.builder().name(APP).rootAgent(agent).eventsCompactionConfig(compaction).build()
        return Runner.builder().app(app).sessionService(sessions).build()
    }

    private fun create(id: String) = sessions.createSession(APP, USER, ConcurrentHashMap<String, Any>(), id).blockingGet()

    private fun events(id: String): List<Event> =
        LogSessionService(store).getSession(APP, USER, id, Optional.empty()).blockingGet()!!.events().toList()

    private fun user(text: String): Content = Content.builder().role("user").parts(listOf(Part.fromText(text))).build()

    private fun Runner.say(id: String, text: String, config: RunConfig = RunConfig.builder().build()): List<Event> =
        runAsync(USER, id, user(text), config).toList().blockingGet()

    private fun Event.text(): String = content().flatMap { it.parts() }.orElse(emptyList())
        .joinToString("") { it.text().orElse("") }

    private fun report(what: String, events: List<Event>) {
        val plain = events.filter { !it.actions().compaction().isPresent }
        val gaps = plain.zipWithNext().map { (a, b) -> b.timestamp() - a.timestamp() }
        // A gap of 1 ms is what LogSessionService makes of events that would have shared one.
        println("[${Models.name}] $what: ${events.size} events, smallest gap ${gaps.minOrNull()} ms, gaps of 1 ms: ${gaps.count { it <= 1 }}")
    }

    @Test
    fun `a tool call is stored, reloaded and accepted by the model in the next turn`() {
        create("tools")
        val runner = runner()

        val first = runner.say("tools", "What is the status of order A42? Include the reference.")

        val call = assertNotNull(first.flatMap { it.functionCalls() }.firstOrNull(), "the model called no tool")
        assertEquals("order_status", call.name().get())
        val stored = events("tools")
        assertTrue(stored.any { it.functionCalls().isNotEmpty() } && stored.any { it.functionResponses().isNotEmpty() })
        assertContains(first.last().text(), "ZX9137")

        // The next turn sends the reloaded call and result back to the model.
        val second = runner.say("tools", "Repeat the reference you just gave me.")
        assertContains(second.last().text(), "ZX9137")
        report("tool turns", events("tools"))
    }

    @Test
    fun `a streamed reply stores only the complete event`() {
        create("stream")
        val streaming = RunConfig.builder().streamingMode(RunConfig.StreamingMode.SSE).build()

        // No tools: with tools offered, qwen2.5:3b on Ollama 0.40.17 returns empty text for some prompts.
        val seen = runner(tools = false).say("stream", "List the days of the week, separated by commas.", streaming)

        val partials = seen.filter { it.partial().orElse(false) }
        val complete = seen.single { !it.partial().orElse(false) }
        assertTrue(partials.size > 1, "expected several partial events, got ${partials.size}")
        assertEquals(complete.text(), partials.joinToString("") { it.text() })
        assertEquals(listOf(complete.text()), events("stream").filter { it.author() == "assistant" }.map { it.text() })
    }

    @Test
    fun `a summary written by the model replaces older events and keeps their facts`() {
        create("compact")
        val summarizer = LlmEventSummarizer(model)
        // No tools: this is about what a summary keeps, and a tool invites a small model to misuse the code.
        val runner = runner(
            EventsCompactionConfig.builder().compactionInterval(2).overlapSize(0).summarizer(summarizer).build(),
            tools = false,
        )
        runner.say("compact", "Remember this: my parcel code is KIWI-5521.")
        runner.say("compact", "Thanks. Please confirm you noted it.")

        assertEquals(1, store.read("adk/session/$APP/$USER/compact").count { it.kind == Kind.CONTEXT_COMPACTED })
        val summary = events("compact").single { it.actions().compaction().isPresent }
            .actions().compaction().get().compactedContent()
        println("[${Models.name}] summary: ${summary.parts().get().first().text().orElse("")}")

        val answer = runner.say("compact", "What is my parcel code?").last().text()
        println("[${Models.name}] answer after compaction: $answer")
        assertContains(summary.parts().get().first().text().get(), "KIWI-5521", message = "the summary lost the code")
        // What this library is responsible for: the summary, not the original events, reaches the model.
        assertContains(model.lastRequestText, "KIWI-5521", message = "the code did not reach the model")
        assertFalse("Remember this" in model.lastRequestText, "the summarised message was sent again")
        // What the model does with it.
        if (Models.judgeAnswers) {
            assertContains(answer, "KIWI-5521", message = "the model did not use the code in the summary")
        }
        report("compaction", events("compact"))
    }

    @Test
    fun `token counts reach ADK and trigger compaction`() {
        create("tokens")
        val runner = runner(
            EventsCompactionConfig.builder().tokenThreshold(20).eventRetentionSize(1)
                .summarizer(LlmEventSummarizer(model)).build(),
        )

        val first = runner.say("tokens", "Say hello.")
        runner.say("tokens", "Say goodbye.")

        val prompt = first.last().usageMetadata().flatMap { it.promptTokenCount() }.orElse(0)
        assertTrue(prompt > 20, "prompt tokens reported: $prompt")
        assertTrue(events("tokens").any { it.actions().compaction().isPresent })
    }

    @Test
    fun `a graph node that reruns does not ask the model again`() {
        create("graph")
        var fail = true
        fun app(): CompiledGraph<AgentState> {
            val serializer = ObjectStreamStateSerializer { data -> AgentState(data) }
            val schema: Map<String, Channel<*>> =
                mapOf("replies" to Channels.appender<String> { ArrayList() }, TRACE_KEY to traceChannel())
            val g = StateGraph<AgentState>(schema, serializer)
            g.addNode(
                "chat",
                AsyncNodeActionWithConfig<AgentState> { _, config ->
                    val answer = runner().runOnce(
                        sessions, USER, "graph", config.idempotencyKey().get(), user("What is two plus two?"),
                    ).blockingGet().last().text()
                    check(!fail) { "stopped after the answer, before the checkpoint" }
                    CompletableFuture.completedFuture(mapOf<String, Any>("replies" to listOf(answer)))
                },
            )
            g.addEdge(START, "chat").addEdge("chat", END)
            g.addTracing()
            return g.compile(CompileConfig.builder().checkpointSaver(EventLogCheckpointSaver(store, serializer)).build())
        }
        val config = RunnableConfig.builder().threadId("graph-run").build()
        assertFailsWith<Exception> { app().invoke(GraphInput.args(emptyMap()), config) }
        val callsBefore = model.calls
        fail = false

        val result = app().invoke(GraphInput.resume(), config).get()

        assertEquals(callsBefore, model.calls)
        assertEquals(listOf(events("graph").last().text()), result.value<List<String>>("replies").get())
        assertEquals(1, events("graph").count { it.author() == "user" })
    }
}
