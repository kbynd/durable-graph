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

    /**
     * A -> B -> D, A -> C -> D or A -> D, chosen by [routes] for each visit to A.
     * D goes back to A until the routes run out. The node named [failAt] (a step id) throws.
     */
    private fun routedGraph(routes: List<String>, failAt: String? = null, max: Int = TRACE_CAP): StateGraph<AgentState> {
        val def = GraphDef(
            mapOf(
                START to listOf("A"),
                "A" to listOf("B", "C", "D"),
                "B" to listOf("D"),
                "C" to listOf("D"),
                "D" to listOf("A"),
            ),
        )
        fun AgentState.visits(stage: String) = trace().filter { it.stage == stage }
            .maxOfOrNull { it.id.substringAfter('#').toInt() + 1 } ?: 0

        val g = StateGraph<AgentState>(mapOf(TRACE_KEY to traceChannel(max))) { AgentState(it) }
        def.nodes.forEach { name ->
            g.addNode(name, traced<AgentState>(name, def) { s -> check("$name#${s.visits(name)}" != failAt) { "boom" }; emptyMap() })
        }
        g.addEdge(StateGraph.START, "A").addEdge("B", "D").addEdge("C", "D")
        g.addConditionalEdges(
            "A",
            AsyncEdgeAction.edge_async(EdgeAction<AgentState> { routes[it.visits("A") - 1] }),
            mapOf("B" to "B", "C" to "C", "D" to "D"),
        )
        g.addConditionalEdges(
            "D",
            AsyncEdgeAction.edge_async(EdgeAction<AgentState> { if (it.visits("A") < routes.size) "A" else "end" }),
            mapOf("A" to "A", "end" to END),
        )
        return g
    }

    private fun List<TraceStep>.edges() = map { "${it.id} <- ${it.parents.joinToString(",")}" }

    @Test
    fun `a conditional route lists only the branch that ran`() {
        for (route in listOf("B", "C")) {
            assertEquals(
                listOf("A#0 <- ", "$route#0 <- A#0", "D#0 <- $route#0"),
                routedGraph(listOf(route)).compile().run().edges(),
            )
        }
    }

    @Test
    fun `a loop through different routes never picks up an earlier pass`() {
        assertEquals(
            listOf(
                "A#0 <- ", "B#0 <- A#0", "D#0 <- B#0",
                "A#1 <- D#0", "C#0 <- A#1", "D#1 <- C#0",
                "A#2 <- D#1", "D#2 <- A#2",
                "A#3 <- D#2", "B#1 <- A#3", "D#3 <- B#1",
            ),
            routedGraph(listOf("B", "C", "D", "B")).compile().run().edges(),
        )
    }

    @Test
    fun `parents stay correct while the trace is being capped`() {
        val routes = listOf("B", "C", "C", "D", "C", "B", "D")
        val full = routedGraph(routes).compile().run().associate { it.id to it.parents }
        for (max in 1..8) {
            val capped = routedGraph(routes, max = max).compile().run()
            assertEquals(capped.associate { it.id to full.getValue(it.id) }, capped.associate { it.id to it.parents }, "max $max")
        }
    }

    @Test
    fun `a failure after a loop renders only the path that led to it`() {
        val graph = routedGraph(listOf("B", "C"), failAt = "D#1")
            .compile(CompileConfig.builder().checkpointSaver(MemorySaver()).build())
        val config = RunnableConfig.builder().threadId("loop-failure").build()

        val thrown = assertFailsWith<Exception> { graph.invoke(GraphInput.args(emptyMap()), config) }
        val failure = assertNotNull(thrown.tracedFailure())
        val path = TraceSteps.render(graph.getState(config).state().trace() + failure.step, failure.step.id)

        assertEquals(
            listOf(
                "A#0", "B#0  <- A#0", "D#0  <- B#0", "A#1  <- D#0", "C#0  <- A#1",
                "D#1  <- C#0  FAILED: boom",
            ),
            path.lines(),
        )
    }

    @Test
    fun `the channel keeps a followed mark made by a subgraph's cap`() {
        val held = TraceStep("P#0", "P", emptyList())
        val merged = traceChannel().reducer.get().apply(listOf(held), listOf(held.copy(followed = true)))
        assertEquals(listOf(held.copy(followed = true)), merged)
    }

    @Test
    fun `parallel compiled subgraphs keep both branches only if they do not cap`() {
        val def = GraphDef(
            mapOf(START to listOf("A"), "A" to listOf("b", "c"), "b" to listOf("D"), "c" to listOf("D")),
        )
        val schema: Map<String, Channel<*>> = mapOf(TRACE_KEY to traceChannel(max = 1))
        fun parentsOfJoin(childChannel: Channel<List<TraceStep>>): List<String> {
            fun graph() = StateGraph<AgentState>(schema) { AgentState(it) }
            fun child(stage: String) = StateGraph<AgentState>(mapOf(TRACE_KEY to childChannel)) { AgentState(it) }.apply {
                addNode(stage, traced<AgentState>(stage, def) { emptyMap() })
                addEdge(StateGraph.START, stage).addEdge(stage, END)
            }.compile()
            val g = graph()
            g.addNode("A", traced<AgentState>("A", def) { emptyMap() })
            g.addNode("left", child("b")).addNode("right", child("c"))
            g.addNode("D", traced<AgentState>("D", def) { emptyMap() })
            // A runs twice first, so the cap has something to drop inside each branch.
            g.addNode("again", traced<AgentState>("A", def) { emptyMap() })
            g.addEdge(StateGraph.START, "again").addEdge("again", "A")
            g.addEdge("A", "left").addEdge("A", "right").addEdge("left", "D").addEdge("right", "D").addEdge("D", END)

            return g.compile().run().single { it.stage == "D" }.parents
        }

        assertEquals(listOf("b#0", "c#0"), parentsOfJoin(uncappedTraceChannel()))
        // LangGraph4j limitation: if this starts passing both, the advice on traceChannel can go.
        assertEquals(listOf("c#0"), parentsOfJoin(traceChannel(max = 1)))
    }

    @Test
    fun `an unrelated exception has no traced failure`() {
        assertNull(IllegalStateException("x").tracedFailure())
    }
}
