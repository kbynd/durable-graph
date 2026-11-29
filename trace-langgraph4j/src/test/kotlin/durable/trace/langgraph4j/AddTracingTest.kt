package durable.trace.langgraph4j

import durable.START
import durable.trace.TraceStep
import durable.trace.TraceSteps
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.GraphInterruptException
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncCommandAction
import org.bsc.langgraph4j.action.AsyncEdgeAction
import org.bsc.langgraph4j.action.AsyncNodeAction
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.action.Command
import org.bsc.langgraph4j.action.EdgeAction
import org.bsc.langgraph4j.action.InterruptibleAction
import org.bsc.langgraph4j.action.InterruptionMetadata
import org.bsc.langgraph4j.action.NodeAction
import org.bsc.langgraph4j.checkpoint.MemorySaver
import org.bsc.langgraph4j.state.AgentState
import org.bsc.langgraph4j.state.Channel
import org.bsc.langgraph4j.state.Channels
import java.util.Optional
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.Executors
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class AddTracingTest {
    private val ran = mutableListOf<String>()

    // The sample graph's nodes know nothing about tracing.
    private fun node(name: String, fail: Boolean = false) = AsyncNodeAction.node_async(
        NodeAction<AgentState> {
            synchronized(ran) { ran += name }
            check(!fail) { "boom in $name" }
            mapOf("words" to listOf(name))
        },
    )

    private fun graph(): StateGraph<AgentState> {
        val schema: Map<String, Channel<*>> =
            mapOf("words" to Channels.appender<String> { ArrayList() }, TRACE_KEY to traceChannel())
        return StateGraph(schema) { AgentState(it) }
    }

    private fun route(choose: (AgentState) -> String) = AsyncEdgeAction.edge_async(EdgeAction<AgentState> { choose(it) })

    private fun AgentState.visits(stage: String) = trace().count { it.stage == stage }

    /** plan -> (search, lookup) -> merge -> check, which loops back to plan once, then answer. */
    private fun sample(failIn: String? = null): StateGraph<AgentState> {
        val g = graph()
        listOf("plan", "search", "lookup", "merge", "check", "answer").forEach { g.addNode(it, node(it, it == failIn)) }
        g.addEdge(StateGraph.START, "plan")
        g.addEdge("plan", "search").addEdge("plan", "lookup")
        g.addEdge("search", "merge").addEdge("lookup", "merge").addEdge("merge", "check")
        g.addConditionalEdges(
            "check",
            route { if (it.visits("check") < 2) "again" else "done" },
            mapOf("again" to "plan", "done" to "answer"),
        )
        g.addEdge("answer", END)
        return g
    }

    private fun StateGraph<AgentState>.run(config: RunnableConfig = RunnableConfig.builder().build()) =
        compile().invoke(GraphInput.args(emptyMap()), config).get().trace()

    private fun List<TraceStep>.edges() = map { "${it.id} <- ${it.parents.joinToString(",")}" }

    private val sampleTrace = listOf(
        "plan#0 <- ", "search#0 <- plan#0", "lookup#0 <- plan#0", "merge#0 <- search#0,lookup#0",
        "check#0 <- merge#0",
        "plan#1 <- check#0", "search#1 <- plan#1", "lookup#1 <- plan#1", "merge#1 <- search#1,lookup#1",
        "check#1 <- merge#1", "answer#0 <- check#1",
    )

    @Test
    fun `an existing graph gains a trace without changing its nodes`() {
        val g = sample()
        g.addTracing()

        assertEquals(sampleTrace, g.run().edges())
    }

    @Test
    fun `predecessors come from the graph's own edges`() {
        val g = sample()
        val def = g.addTracing()

        assertEquals(
            mapOf(
                "plan" to setOf(START, "check"),
                "search" to setOf("plan"),
                "lookup" to setOf("plan"),
                "merge" to setOf("search", "lookup"),
                "check" to setOf("merge"),
                "answer" to setOf("check"),
            ),
            def.preds.mapValues { it.value.toSet() },
        )
    }

    @Test
    fun `an edge added later is picked up by calling it again, without double steps`() {
        val g = graph()
        g.addNode("A", node("A")).addNode("B", node("B"))
        g.addEdge(StateGraph.START, "A").addEdge("B", END)
        g.addTracing()
        g.addEdge("A", "B")

        val def = g.addTracing()

        assertEquals(listOf("A"), def.preds["B"])
        assertEquals(listOf("A#0 <- ", "B#0 <- A#0"), g.run().edges())
    }

    @Test
    fun `branches on separate threads are traced`() {
        val executor = Executors.newFixedThreadPool(2)
        try {
            val g = sample()
            g.addTracing()
            val config = RunnableConfig.builder().addParallelNodeExecutor("plan", executor).build()

            repeat(10) { assertEquals(sampleTrace, g.run(config).edges()) }
        } finally {
            executor.shutdown()
        }
    }

    @Test
    fun `a command node is traced and so are its routes`() {
        val g = graph()
        val command = AsyncCommandAction<AgentState> { _, _ -> CompletableFuture.completedFuture(Command("go")) }
        g.addNode("A", node("A")).addNode("pick", command, mapOf("go" to "B")).addNode("B", node("B"))
        g.addEdge(StateGraph.START, "A").addEdge("A", "pick").addEdge("B", END)
        g.addTracing()

        assertEquals(listOf("A#0 <- ", "pick#0 <- A#0", "B#0 <- pick#0"), g.run().edges())
    }

    @Test
    fun `a flattened subgraph is traced through its boundary`() {
        for (conditionalStart in listOf(false, true)) {
            val child = graph()
            child.addNode("first", node("first")).addNode("second", node("second"))
            if (conditionalStart) {
                child.addConditionalEdges(StateGraph.START, route { "go" }, mapOf("go" to "first"))
            } else {
                child.addEdge(StateGraph.START, "first")
            }
            child.addEdge("first", "second").addEdge("second", END)
            val g = graph()
            g.addNode("A", node("A")).addNode("sub", child).addNode("B", node("B"))
            g.addEdge(StateGraph.START, "A").addEdge("A", "sub").addEdge("sub", "B").addEdge("B", END)
            g.addTracing()

            assertEquals(
                listOf("A#0 <- ", "sub-first#0 <- A#0", "sub-second#0 <- sub-first#0", "B#0 <- sub-second#0"),
                g.run().edges(),
                "conditional start: $conditionalStart",
            )
            // The subgraph object is untouched and still usable on its own.
            assertEquals(emptyList(), child.run())
        }
    }

    @Test
    fun `the same subgraph used twice gets separate stage names`() {
        val child = graph()
        child.addNode("step", node("step")).addEdge(StateGraph.START, "step").addEdge("step", END)
        val g = graph()
        g.addNode("one", child).addNode("two", child)
        g.addEdge(StateGraph.START, "one").addEdge("one", "two").addEdge("two", END)
        g.addTracing()

        assertEquals(listOf("one-step#0 <- ", "two-step#0 <- one-step#0"), g.run().edges())
    }

    @Test
    fun `a failure renders its path`() {
        val g = sample(failIn = "merge")
        g.addTracing()
        val graph = g.compile(CompileConfig.builder().checkpointSaver(MemorySaver()).build())
        val config = RunnableConfig.builder().threadId("failure").build()

        val thrown = assertFailsWith<Exception> { graph.invoke(GraphInput.args(emptyMap()), config) }
        val failure = assertNotNull(thrown.tracedFailure())

        assertEquals("boom in merge", failure.cause?.message)
        assertContains(
            TraceSteps.render(graph.getState(config).state().trace() + failure.step, failure.step.id),
            "merge#0  <- search#0, lookup#0  FAILED: boom in merge",
        )
    }

    @Test
    fun `an exception thrown without a future is traced too`() {
        val g = graph()
        g.addNode("A", AsyncNodeAction<AgentState> { error("direct") })
        g.addEdge(StateGraph.START, "A").addEdge("A", END)
        g.addTracing()

        val thrown = assertFailsWith<Exception> { g.run() }

        assertEquals("A#0", assertNotNull(thrown.tracedFailure()).step.id)
    }

    @Test
    fun `interrupts and JVM errors are not recorded as failed steps`() {
        val config = RunnableConfig.builder().threadId("t").build()
        for (thrown in listOf(GraphInterruptException(config, "wait"), AssertionError("jvm"))) {
            val reached = mutableListOf<Throwable>()
            val g = graph()
            g.addNode("A", AsyncNodeAction<AgentState> { CompletableFuture.failedFuture(thrown) })
            g.addEdge(StateGraph.START, "A").addEdge("A", END)
            // A hook sees exactly what the traced action fails with.
            g.addWrapCallNodeHook { _, state, cfg, action ->
                action.apply(state, cfg).whenComplete { _, error -> if (error != null) reached += error }
            }
            g.addTracing()

            runCatching { g.compile().invoke(GraphInput.args(emptyMap()), config) }

            assertEquals(listOf<Throwable>(thrown), reached.map { if (it is CompletionException) it.cause!! else it })
        }
    }

    @Test
    fun `an interruptible node still interrupts`() {
        class Approval : AsyncNodeActionWithConfig<AgentState>, InterruptibleAction<AgentState> {
            override fun apply(state: AgentState, config: RunnableConfig) =
                CompletableFuture.completedFuture(mapOf<String, Any>("words" to listOf("approved")))

            override fun interrupt(nodeId: String, state: AgentState, config: RunnableConfig) =
                if (config.metadata("approved").isPresent) {
                    Optional.empty()
                } else {
                    Optional.of(InterruptionMetadata.builder<AgentState>(nodeId, state).build())
                }
        }
        val g = graph()
        g.addNode("A", node("A")).addNode("approve", Approval())
        g.addEdge(StateGraph.START, "A").addEdge("A", "approve").addEdge("approve", END)
        g.addTracing()
        val graph = g.compile(CompileConfig.builder().checkpointSaver(MemorySaver()).releaseThread(false).build())
        val config = RunnableConfig.builder().threadId("approval").build()

        graph.invoke(GraphInput.args(emptyMap()), config)
        assertEquals(listOf("A#0"), graph.getState(config).state().trace().map { it.id })

        val approved = RunnableConfig.builder().threadId("approval").addMetadata("approved", true).build()
        val trace = graph.invoke(GraphInput.resume(), approved).get().trace()
        assertEquals(listOf("A#0 <- ", "approve#0 <- A#0"), trace.edges())
    }

    @Test
    fun `node hooks still run`() {
        val hooked = mutableListOf<String>()
        val g = graph()
        g.addNode("A", node("A")).addEdge(StateGraph.START, "A").addEdge("A", END)
        g.addBeforeCallNodeHook { id, _, _ -> hooked += id; CompletableFuture.completedFuture(emptyMap()) }
        g.addTracing()

        assertEquals(listOf("A#0"), g.run().map { it.id })
        assertEquals(listOf("A"), hooked)
    }

    @Test
    fun `a node that takes the config can read the idempotency key`() {
        val keys = mutableListOf<String?>()
        val g = graph()
        g.addNode(
            "A",
            AsyncNodeActionWithConfig<AgentState> { _, config ->
                keys += config.idempotencyKey().orElse(null)
                CompletableFuture.completedFuture(emptyMap())
            },
        )
        g.addEdge(StateGraph.START, "A").addEdge("A", END)
        g.addTracing()

        g.run(RunnableConfig.builder().threadId("run-1").build())
        g.run()

        assertEquals(listOf("run-1/A#0", null), keys)
    }

    @Test
    fun `a schema without the trace channel is rejected`() {
        val g = StateGraph<AgentState> { AgentState(it) }
        g.addNode("A", node("A")).addEdge(StateGraph.START, "A").addEdge("A", END)

        assertContains(assertFailsWith<IllegalArgumentException> { g.addTracing() }.message!!, "traceChannel")
    }

    @Test
    fun `a compiled subgraph is rejected and the graph left as it was`() {
        val child = graph()
        child.addNode("step", node("step")).addEdge(StateGraph.START, "step").addEdge("step", END)
        val g = graph()
        g.addNode("A", node("A")).addNode("sub", child.compile())
        g.addEdge(StateGraph.START, "A").addEdge("A", "sub").addEdge("sub", END)

        val message = assertFailsWith<IllegalArgumentException> { g.addTracing() }.message!!

        assertContains(message, "'sub'")
        assertTrue(g.run().isEmpty())
    }

    @Test
    fun `a nested subgraph is rejected`() {
        val inner = graph()
        inner.addNode("step", node("step")).addEdge(StateGraph.START, "step").addEdge("step", END)
        val middle = graph()
        middle.addNode("inner", inner).addEdge(StateGraph.START, "inner").addEdge("inner", END)
        val g = graph()
        g.addNode("middle", middle).addEdge(StateGraph.START, "middle").addEdge("middle", END)

        assertContains(assertFailsWith<IllegalArgumentException> { g.addTracing() }.message!!, "Nested")
    }
}
