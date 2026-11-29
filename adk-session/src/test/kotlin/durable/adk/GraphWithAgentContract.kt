package durable.adk

import durable.HistoryStore
import durable.saver.EventLogCheckpointSaver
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
import java.util.Optional
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/** LangGraph4j holds the run's state; an ADK agent inside a node holds the conversation. One store. */
@Suppress("DEPRECATION")
abstract class GraphWithAgentContract {
    protected abstract fun newStore(): HistoryStore

    private val store by lazy { newStore() }
    private val summarizer = RecordingSummarizer()
    private val model = ScriptedLlm()

    private fun session() = LogSessionService(store).getSession(APP, USER, "r", Optional.empty()).blockingGet()!!

    private fun said(author: String) =
        session().events().filter { it.author() == author && !it.actions().compaction().isPresent }
            .mapNotNull { it.content().orElse(null)?.text() }

    /** START -> one -> two -> END, each node a turn with the agent, started as after a restart. */
    private fun app(failAfterTurn: Boolean = false): CompiledGraph<AgentState> {
        val sessions = LogSessionService(store)
        val serializer = ObjectStreamStateSerializer { data -> AgentState(data) }
        val schema: Map<String, Channel<*>> =
            mapOf("replies" to Channels.appender<String> { ArrayList() }, TRACE_KEY to traceChannel())
        fun chat(name: String) = AsyncNodeActionWithConfig<AgentState> { _, config ->
            val runner = runner(sessions, model, slidingWindow(summarizer))
            val answer = runner.runOnce(
                sessions, USER, config.threadId().get(), config.idempotencyKey().get(), content("user", name),
            ).blockingGet()
            check(!(failAfterTurn && name == "two")) { "stopped after the answer, before the checkpoint" }
            CompletableFuture.completedFuture(mapOf<String, Any>("replies" to listOf(answer.last().content().get().text()!!)))
        }
        val g = StateGraph<AgentState>(schema, serializer)
        g.addNode("one", chat("one")).addNode("two", chat("two"))
        g.addEdge(START, "one").addEdge("one", "two").addEdge("two", END)
        g.addTracing()
        return g.compile(
            CompileConfig.builder().checkpointSaver(EventLogCheckpointSaver(store, serializer)).build(),
        )
    }

    private val config = RunnableConfig.builder().threadId("r").build()

    @Test
    fun `a node that reruns neither calls the model nor repeats its turn`() {
        LogSessionService(store).createSession(APP, USER, ConcurrentHashMap(), "r").blockingGet()
        assertFailsWith<Exception> { app(failAfterTurn = true).invoke(GraphInput.args(emptyMap()), config) }
        val summarised = summarizer.inputs.size

        val result = app().invoke(GraphInput.resume(), config).get()

        assertEquals(listOf("reply-1", "reply-2"), result.value<List<String>>("replies").get())
        assertEquals(listOf("one", "two"), said("user"))
        assertEquals(2, model.requests.size)
        // The recorded summary is reused: resuming summarises nothing again.
        assertEquals(1 to 1, summarised to summarizer.inputs.size)
    }

    @Test
    fun `an empty reply does not count as an answer`() {
        val sessions = LogSessionService(store)
        sessions.createSession(APP, USER, ConcurrentHashMap<String, Any>(), "r").blockingGet()
        // A model can return nothing at all, for example Ollama on its first request with tools.
        val model = ScriptedLlm { if (it == 1) "" else "answer" }
        val runner = runner(sessions, model, null)
        fun ask() = runner.runOnce(sessions, USER, "r", "turn-1", content("user", "question")).blockingGet()

        assertEquals("", ask().last().content().get().text().orEmpty())
        assertEquals("answer", ask().last().content().get().text())
        assertEquals("answer", ask().last().content().get().text())

        assertEquals(2, model.requests.size)
    }

    @Test
    fun `a turn without an answer is run again`() {
        val sessions = LogSessionService(store)
        sessions.createSession(APP, USER, ConcurrentHashMap(), "r").blockingGet()
        var fail = true
        val flaky = ScriptedLlm { if (fail) { fail = false; error("model unavailable") } else "answer" }
        val runner = runner(sessions, flaky, null)
        fun ask() = runner.runOnce(sessions, USER, "r", "turn-1", content("user", "question")).blockingGet()

        assertFailsWith<Exception> { ask() }
        assertEquals("answer", ask().last().content().get().text())
        assertEquals("answer", ask().last().content().get().text())

        assertEquals(2, flaky.requests.size)
        // The unanswered message stays: the log only grows.
        assertEquals(listOf("question", "question"), said("user"))
    }
}
