package durable.trace.langgraph4j

import durable.GraphDef
import durable.START
import durable.trace.TraceStep
import durable.trace.TraceSteps
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncEdgeAction
import org.bsc.langgraph4j.action.EdgeAction
import org.bsc.langgraph4j.checkpoint.MemorySaver
import org.bsc.langgraph4j.state.AgentState
import org.bsc.langgraph4j.state.Channel
import org.bsc.langgraph4j.state.Channels
import java.util.concurrent.Executors
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull

class TracedNodesTest {
    private val diamond = GraphDef(
        mapOf(START to listOf("A"), "A" to listOf("B", "C"), "B" to listOf("D"), "C" to listOf("D")),
    )

    private fun diamondGraph(failIn: String? = null): StateGraph<TracedState> {
        val g = StateGraph(TracedState.SCHEMA) { TracedState(it) }
        diamond.nodes.forEach { name ->
            g.addNode(name, traced<TracedState>(name, diamond) { check(name != failIn) { "boom in $name" }; emptyMap() })
        }
        g.addEdge(StateGraph.START, "A").addEdge("A", "B").addEdge("A", "C")
        g.addEdge("B", "D").addEdge("C", "D").addEdge("D", END)
        return g
    }

    /** A -> A until it has run [times] times. */
    private fun loopGraph(times: Int, max: Int): StateGraph<AgentState> {
        val def = GraphDef(mapOf(START to listOf("A"), "A" to listOf("A")))
        val schema: Map<String, Channel<*>> = mapOf(TRACE_KEY to traceChannel(max))
        val g = StateGraph<AgentState>(schema) { AgentState(it) }
        g.addNode("A", traced<AgentState>("A", def) { emptyMap() })
        val route = EdgeAction<AgentState> { s ->
            if (s.trace().last().id.substringAfter('#').toInt() + 1 < times) "again" else "done"
        }
        g.addEdge(StateGraph.START, "A")
        g.addConditionalEdges("A", AsyncEdgeAction.edge_async(route), mapOf("again" to "A", "done" to END))
        return g
    }

    private fun <S : AgentState> CompiledGraph<S>.run(config: RunnableConfig = RunnableConfig.builder().build()): List<TraceStep> =
        invoke(GraphInput.args(emptyMap()), config).get().trace()

    private fun assertDiamond(trace: List<TraceStep>) {
        assertEquals(listOf("A#0", "B#0", "C#0", "D#0"), trace.map { it.id })
        assertEquals(listOf(emptyList(), listOf("A#0"), listOf("A#0"), listOf("B#0", "C#0")), trace.map { it.parents })
    }

    @Test
    fun `fan-out and fan-in record one step per node`() {
        assertDiamond(diamondGraph().compile().run())
    }

    @Test
    fun `branches on separate threads merge without loss or duplication`() {
        val executor = Executors.newFixedThreadPool(2)
        try {
            val config = RunnableConfig.builder().addParallelNodeExecutor("A", executor).build()
            repeat(20) { assertDiamond(diamondGraph().compile().run(config)) }
        } finally {
            executor.shutdown()
        }
    }

    @Test
    fun `trace channel joins an existing state schema`() {
        val def = GraphDef(mapOf(START to listOf("A"), "A" to listOf("B")))
        val schema: Map<String, Channel<*>> =
            mapOf("words" to Channels.appender<String> { ArrayList() }, TRACE_KEY to traceChannel())
        val g = StateGraph<AgentState>(schema) { AgentState(it) }
        g.addNode("A", traced<AgentState>("A", def) { mapOf("words" to listOf("one")) })
        g.addNode("B", traced<AgentState>("B", def) { mapOf("words" to listOf("two")) })
        g.addEdge(StateGraph.START, "A").addEdge("A", "B").addEdge("B", END)

        val state = g.compile().invoke(GraphInput.args(emptyMap()), RunnableConfig.builder().build()).get()

        assertEquals(listOf("one", "two"), state.value<List<String>>("words").get())
        assertEquals(listOf("A#0", "B#0"), state.trace().map { it.id })
    }

    @Test
    fun `steps are not repeated when a compiled subgraph returns its state`() {
        val def = GraphDef(mapOf(START to listOf("A"), "A" to listOf("inner"), "inner" to listOf("B")))
        val child = StateGraph(TracedState.SCHEMA) { TracedState(it) }
        child.addNode("inner", traced<TracedState>("inner", def) { emptyMap() })
        child.addEdge(StateGraph.START, "inner").addEdge("inner", END)
        val g = StateGraph(TracedState.SCHEMA) { TracedState(it) }
        g.addNode("A", traced<TracedState>("A", def) { emptyMap() })
        g.addNode("sub", child.compile())
        g.addNode("B", traced<TracedState>("B", def) { emptyMap() })
        g.addEdge(StateGraph.START, "A").addEdge("A", "sub").addEdge("sub", "B").addEdge("B", END)

        val trace = g.compile().run()

        assertEquals(listOf("A#0", "inner#0", "B#0"), trace.map { it.id })
        assertEquals(listOf(emptyList(), listOf("A#0"), listOf("inner#0")), trace.map { it.parents })
    }

    @Test
    fun `a loop gets a new step id each time`() {
        val trace = loopGraph(times = 3, max = 10).compile().run()
        assertEquals(listOf("A#0", "A#1", "A#2"), trace.map { it.id })
        assertEquals(listOf(emptyList(), listOf("A#0"), listOf("A#1")), trace.map { it.parents })
    }

    @Test
    fun `the channel caps the trace and never reuses an id`() {
        val trace = loopGraph(times = 20, max = 3).compile().run()
        assertEquals(listOf("A#17", "A#18", "A#19"), trace.map { it.id })
    }

    @Test
    fun `a cap smaller than the graph keeps the latest step of each stage`() {
        val g = StateGraph<AgentState>(mapOf(TRACE_KEY to traceChannel(max = 1))) { AgentState(it) }
        diamond.nodes.forEach { g.addNode(it, traced<AgentState>(it, diamond) { emptyMap() }) }
        g.addEdge(StateGraph.START, "A").addEdge("A", "B").addEdge("A", "C")
        g.addEdge("B", "D").addEdge("C", "D").addEdge("D", END)
        assertDiamond(g.compile().run())
    }

    @Test
    fun `a failed node renders its path from the checkpointed trace`() {
        for (failIn in listOf("D", "C")) {
            val graph = diamondGraph(failIn).compile(CompileConfig.builder().checkpointSaver(MemorySaver()).build())
            val config = RunnableConfig.builder().threadId(failIn).build()

            val thrown = assertFailsWith<Exception> { graph.invoke(GraphInput.args(emptyMap()), config).get() }
            val failure = assertNotNull(thrown.tracedFailure())
            val steps = graph.getState(config).state().trace() + failure.step
            val path = TraceSteps.render(steps, failure.step.id).lines()

            assertEquals("$failIn#0", failure.step.id)
            // A failed branch loses its siblings' steps: the parallel node is one checkpoint.
            val expected = if (failIn == "D") {
                listOf("A#0", "B#0  <- A#0", "C#0  <- A#0", "D#0  <- B#0, C#0  FAILED: boom in D")
            } else {
                listOf("A#0", "C#0  <- A#0  FAILED: boom in C")
            }
            assertEquals(expected, path)
        }
    }

    @Test
    fun `an interrupted run keeps its trace across resume`() {
        val config = RunnableConfig.builder().threadId("resume").build()
        val graph = diamondGraph().compile(
            CompileConfig.builder().checkpointSaver(MemorySaver()).interruptBefore("D").releaseThread(false).build(),
        )
        graph.invoke(GraphInput.args(emptyMap()), config) // stops before D, so there is no final state
        assertEquals(listOf("A#0", "B#0", "C#0"), graph.getState(config).state().trace().map { it.id })

        assertDiamond(graph.invoke(GraphInput.resume(), config).get().trace())
    }

    @Test
    fun `an unrelated exception has no traced failure`() {
        assertNull(IllegalStateException("x").tracedFailure())
    }
}
