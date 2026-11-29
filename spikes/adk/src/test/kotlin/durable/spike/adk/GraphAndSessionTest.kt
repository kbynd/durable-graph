package durable.spike.adk

import durable.InMemoryHistoryStore
import durable.Kind
import durable.spike.EventLogSaver
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeAction
import org.bsc.langgraph4j.action.NodeAction
import org.bsc.langgraph4j.serializer.std.ObjectStreamStateSerializer
import org.bsc.langgraph4j.state.AgentState
import org.bsc.langgraph4j.state.Channel
import org.bsc.langgraph4j.state.Channels
import java.util.Optional
import java.util.concurrent.ConcurrentHashMap
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

private const val VISITS = "visits"
private val channels: Map<String, Channel<*>> = mapOf(VISITS to Channels.appender<String> { ArrayList() })
private fun serializer() = ObjectStreamStateSerializer { data -> AgentState(data) }
private fun AgentState.visits(): List<String> = value<List<String>>(VISITS).orElse(emptyList())
private fun config(runId: String) = RunnableConfig.builder().threadId(runId).build()

/** LangGraph4j holds the run's state; an ADK agent inside a node holds the conversation. */
class GraphAndSessionTest {
    private val store = InMemoryHistoryStore()
    private val summarizer = RecordingSummarizer()
    private val model = ScriptedLlm()

    init {
        @Suppress("DEPRECATION")
        LogSessionService(store).createSession(APP, USER, ConcurrentHashMap(), "r").blockingGet()
    }

    private fun session() = LogSessionService(store).getSession(APP, USER, "r", Optional.empty()).blockingGet()!!

    private fun userMessages() =
        session().events().filter { it.author() == "user" && it.content().isPresent }.map { it.content().get().text() }

    /** START -> one -> two -> END, each node a turn with the agent. */
    private fun app(
        interrupt: Boolean = false,
        failAfterTurn: Boolean = false,
        skipDoneTurns: Boolean = false,
    ): CompiledGraph<AgentState> {
        fun chat(name: String) = AsyncNodeAction.node_async(
            NodeAction<AgentState> {
                val service = LogSessionService(store)
                val runner = runner(service, model, slidingWindow(summarizer))
                val turn = "turn:$name"
                val done = skipDoneTurns && session().state()["done:$turn"] != null
                if (!done) {
                    runner.say("r", name)
                    // Marked after the whole turn, in its own event.
                    val mark = com.google.adk.events.Event.builder().id(turn).invocationId(turn).author("user")
                        .actions(
                            com.google.adk.events.EventActions.builder()
                                .stateDelta(ConcurrentHashMap<String, Any>(mapOf("done:$turn" to true))).build(),
                        )
                        .timestamp(System.currentTimeMillis()).build()
                    if (skipDoneTurns) service.appendEvent(session(), mark).blockingGet()
                }
                check(!(failAfterTurn && name == "two")) { "stopped after the turn, before the checkpoint" }
                mapOf(VISITS to listOf(name))
            },
        )
        val g = StateGraph<AgentState>(channels, serializer())
        g.addNode("one", chat("one")).addNode("two", chat("two"))
        g.addEdge(START, "one").addEdge("one", "two").addEdge("two", END)
        val compile = CompileConfig.builder().checkpointSaver(EventLogSaver(store, serializer())).releaseThread(false)
        if (interrupt) compile.interruptBefore("two")
        return g.compile(compile.build())
    }

    @Test
    fun `graph checkpoints and the conversation resume from one store`() {
        app(interrupt = true).invoke(GraphInput.args(emptyMap()), config("r"))
        val result = app().invoke(GraphInput.resume(), config("r")).get()

        assertEquals(listOf("one", "two"), result.visits())
        assertEquals(listOf("one", "two"), userMessages())
        assertEquals(1, summarizer.inputs.size)
        // Separate logs, so neither writer disturbs the other's position.
        assertEquals(0, store.read("r").count { it.kind == Kind.SESSION_EVENT })
    }

    @Test
    fun `a node that reruns adds its turn to the conversation again`() {
        assertFailsWith<Exception> { app(failAfterTurn = true).invoke(GraphInput.args(emptyMap()), config("r")) }
        app().invoke(GraphInput.resume(), config("r"))

        assertEquals(listOf("one", "two", "two"), userMessages())
    }

    @Test
    fun `marking a finished turn stops the rerun from repeating it`() {
        assertFailsWith<Exception> {
            app(failAfterTurn = true, skipDoneTurns = true).invoke(GraphInput.args(emptyMap()), config("r"))
        }
        app(skipDoneTurns = true).invoke(GraphInput.resume(), config("r"))

        assertEquals(listOf("one", "two"), userMessages())
        assertEquals(2, model.requests.size)
    }
}
