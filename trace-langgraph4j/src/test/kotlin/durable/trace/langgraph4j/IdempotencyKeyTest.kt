package durable.trace.langgraph4j

import durable.GraphDef
import durable.START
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
import java.util.concurrent.Executors
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull

class IdempotencyKeyTest {
    /** Keys seen by node bodies, in the order they ran. */
    private val seen = mutableListOf<Pair<String, String>>()
    private val saver = MemorySaver()

    /** Nodes that throw the next time they run. */
    private val failOnce = mutableSetOf<String>()

    private fun node(name: String, def: GraphDef) = tracedWithKey<AgentState>(name, def) { _, key ->
        synchronized(seen) { seen += name to key }
        check(!failOnce.remove(name)) { "boom" }
        emptyMap()
    }

    private fun graph(max: Int = TRACE_CAP): StateGraph<AgentState> {
        val schema: Map<String, Channel<*>> = mapOf(TRACE_KEY to traceChannel(max))
        return StateGraph(schema) { AgentState(it) }
    }

    private fun diamond(): StateGraph<AgentState> {
        val def = GraphDef(
            mapOf(START to listOf("A"), "A" to listOf("B", "C"), "B" to listOf("D"), "C" to listOf("D")),
        )
        val g = graph()
        def.nodes.forEach { g.addNode(it, node(it, def)) }
        g.addEdge(StateGraph.START, "A").addEdge("A", "B").addEdge("A", "C")
        g.addEdge("B", "D").addEdge("C", "D").addEdge("D", END)
        return g
    }

    /** A -> A until it has run [times] times. */
    private fun loop(times: Int, max: Int = TRACE_CAP): StateGraph<AgentState> {
        val def = GraphDef(mapOf(START to listOf("A"), "A" to listOf("A")))
        val g = graph(max)
        g.addNode("A", node("A", def))
        g.addEdge(StateGraph.START, "A")
        g.addConditionalEdges(
            "A",
            AsyncEdgeAction.edge_async(EdgeAction<AgentState> { if (seen.size < times) "again" else "done" }),
            mapOf("again" to "A", "done" to END),
        )
        return g
    }

    private fun StateGraph<AgentState>.saved(): CompiledGraph<AgentState> =
        compile(CompileConfig.builder().checkpointSaver(saver).build())

    private fun config(runId: String) = RunnableConfig.builder().threadId(runId).build()

    private fun keys(node: String) = seen.filter { it.first == node }.map { it.second }

    private fun failThenResume(graph: () -> StateGraph<AgentState>, failIn: String, config: RunnableConfig) {
        failOnce += failIn
        assertFailsWith<Exception> { graph().saved().invoke(GraphInput.args(emptyMap()), config) }
        graph().saved().invoke(GraphInput.resume(), config)
    }

    @Test
    fun `a node rerun from the same checkpoint gets the same key`() {
        failThenResume(::diamond, failIn = "D", config("run-1"))

        assertEquals(listOf("run-1/D#0", "run-1/D#0"), keys("D"))
        assertEquals(listOf("run-1/A#0"), keys("A"))
    }

    @Test
    fun `every parallel branch that reruns gets its earlier key`() {
        val executor = Executors.newFixedThreadPool(2)
        try {
            val config = RunnableConfig.builder().threadId("run-1").addParallelNodeExecutor("A", executor).build()
            failThenResume(::diamond, failIn = "B", config)
        } finally {
            executor.shutdown()
        }

        assertEquals(listOf("run-1/B#0", "run-1/B#0"), keys("B"))
        assertEquals(listOf("run-1/C#0", "run-1/C#0"), keys("C"))
    }

    @Test
    fun `each loop iteration gets a new key, also when the trace is capped`() {
        loop(times = 4, max = 1).saved().invoke(GraphInput.args(emptyMap()), config("run-1"))

        assertEquals(listOf("run-1/A#0", "run-1/A#1", "run-1/A#2", "run-1/A#3"), keys("A"))
    }

    @Test
    fun `different runs get different keys`() {
        listOf("run-1", "run-2").forEach { diamond().saved().invoke(GraphInput.args(emptyMap()), config(it)) }

        assertEquals(listOf("run-1/D#0", "run-2/D#0"), keys("D"))
    }

    @Test
    fun `a run id reused after release repeats keys`() {
        // LangGraph4j releases a finished thread's checkpoints by default, so state starts empty again.
        repeat(2) { diamond().saved().invoke(GraphInput.args(emptyMap()), config("run-1")) }

        assertEquals(listOf("run-1/A#0", "run-1/A#0"), keys("A"))
    }

    @Test
    fun `a run without a thread id fails before the node body runs`() {
        val thrown = assertFailsWith<Exception> { diamond().compile().invoke(GraphInput.args(emptyMap()), RunnableConfig.builder().build()) }

        val failure = assertNotNull(thrown.tracedFailure())
        assertContains(assertNotNull(failure.cause?.message), "thread id")
        assertEquals(emptyList(), seen)
    }

    @Test
    fun `a compiled subgraph in a loop gets new keys and repeats them on rerun`() {
        // A subgraph needs a saver to be resumable; it may be the parent's or its own.
        for ((runId, childSaver) in listOf("shared" to saver, "own" to MemorySaver())) {
            seen.clear()
            val def = GraphDef(mapOf(START to listOf("inner"), "inner" to listOf("after"), "after" to listOf("inner")))
            val child = graph()
            child.addNode("inner", node("inner", def))
            child.addEdge(StateGraph.START, "inner").addEdge("inner", END)
            fun parent(): StateGraph<AgentState> {
                val g = graph()
                val sub = child.compile(CompileConfig.builder().checkpointSaver(childSaver).build())
                g.addNode("sub", sub)
                g.addNode("after", node("after", def))
                g.addEdge(StateGraph.START, "sub").addEdge("sub", "after")
                g.addConditionalEdges(
                    "after",
                    AsyncEdgeAction.edge_async(EdgeAction<AgentState> { s -> if (s.trace().count { it.stage == "after" } < 2) "again" else "done" }),
                    mapOf("again" to "sub", "done" to END),
                )
                return g
            }

            failThenResume(::parent, failIn = "inner", config(runId))

            val inner = keys("inner")
            assertEquals(3, inner.size, "$inner")
            assertEquals(inner[0], inner[1], "rerun")
            assertEquals(2, inner.distinct().size, "$inner")
            assertEquals(listOf("$runId/after#0", "$runId/after#1"), keys("after"))
        }
    }
}
