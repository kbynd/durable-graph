package durable.saver

import durable.HistoryStore
import durable.Kind
import durable.trace.langgraph4j.addTracing
import durable.trace.langgraph4j.trace
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.action.AsyncEdgeAction
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.action.EdgeAction
import org.bsc.langgraph4j.action.InterruptibleAction
import org.bsc.langgraph4j.action.InterruptionMetadata
import org.bsc.langgraph4j.state.AgentState
import java.util.Collections
import java.util.Optional
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

abstract class ResultReuseContract {
    protected abstract fun newStore(): HistoryStore

    protected val store by lazy { newStore() }
    private val ran: MutableList<String> = Collections.synchronizedList(mutableListOf<String>())
    private val failOnce: MutableSet<String> = Collections.synchronizedSet(mutableSetOf<String>())

    /** A costly node: it counts its calls and answers differently every time. */
    private fun costly(name: String) = AsyncNodeActionWithConfig<AgentState> { _, _ ->
        ran += name
        if (failOnce.remove(name)) {
            CompletableFuture.failedFuture(IllegalStateException("boom"))
        } else {
            CompletableFuture.completedFuture(mapOf<String, Any>(VISITS to listOf("$name call ${ran.count { it == name }}")))
        }
    }

    private fun app(
        interrupt: String? = null,
        release: Boolean = false,
        saver: EventLogCheckpointSaver<AgentState> = saver(store),
    ): CompiledGraph<AgentState> {
        val g = graph()
        listOf("A", "B", "C", "D").forEach { g.addNode(it, saver.reusing(costly(it))) }
        g.addEdge(START, "A").addEdge("A", "B").addEdge("A", "C")
        g.addEdge("B", "D").addEdge("C", "D").addEdge("D", END)
        g.addTracing()
        return g.compile(compileConfig(saver, interruptBefore = interrupt, releaseThread = release))
    }

    private fun calls(name: String) = ran.count { it == name }

    private fun failThenResume(config: RunnableConfig = config("r")): AgentState {
        assertFailsWith<Exception> { app().invoke(GraphInput.args(emptyMap()), config) }
        return app().invoke(GraphInput.resume(), config).get()
    }

    @Test
    fun `a finished branch is not called again when its sibling fails`() {
        failOnce += "C"

        val result = failThenResume()

        assertEquals(1, calls("B"))
        assertEquals(2, calls("C"))
        // The recorded answer is used, and the trace is complete.
        assertEquals(listOf("A call 1", "B call 1", "C call 2", "D call 1"), result.visits())
        assertEquals(listOf("A#0", "B#0", "C#0", "D#0"), result.trace().map { it.id })
    }

    @Test
    fun `the same holds for branches on separate threads`() {
        val executor = Executors.newFixedThreadPool(2)
        try {
            val config = RunnableConfig.builder().threadId("r").addParallelNodeExecutor("A", executor).build()
            // B fails; wait for C's result to be recorded before resuming.
            failOnce += "B"
            assertFailsWith<Exception> { app().invoke(GraphInput.args(emptyMap()), config) }
            executor.submit {}.get()
            while (store.read("r").count { it.kind == Kind.NODE_RESULT } < 2) Thread.onSpinWait()
            app().invoke(GraphInput.resume(), config)
        } finally {
            executor.shutdown()
        }

        assertEquals(1, calls("C"))
        assertEquals(2, calls("B"))
    }

    @Test
    fun `a state change makes the node run again`() {
        for (sameInstance in listOf(false, true)) {
            ran.clear()
            val shared = saver(store)
            fun graph() = if (sameInstance) app(saver = shared) else app()
            val config = config("r-$sameInstance")
            failOnce += "C"
            assertFailsWith<Exception> { graph().invoke(GraphInput.args(emptyMap()), config) }
            graph().updateState(config, mapOf(VISITS to listOf("human")))

            graph().invoke(GraphInput.resume(), config)

            assertEquals(2, calls("B"), "same instance: $sameInstance")
        }
    }

    @Test
    fun `a new run under a released run id does not see old results`() {
        repeat(2) { app(release = true).invoke(GraphInput.args(emptyMap()), config("r")) }

        assertEquals(listOf(2, 2, 2, 2), listOf("A", "B", "C", "D").map(::calls))
    }

    @Test
    fun `each loop pass calls the node again`() {
        val saver = saver(store)
        val g = graph()
        g.addNode("A", saver.reusing(costly("A")))
        g.addEdge(START, "A")
        g.addConditionalEdges(
            "A",
            AsyncEdgeAction.edge_async(EdgeAction<AgentState> { if (calls("A") < 3) "again" else "done" }),
            mapOf("again" to "A", "done" to END),
        )
        g.addTracing()

        g.compile(compileConfig(saver)).invoke(GraphInput.args(emptyMap()), config("r"))

        assertEquals(3, calls("A"))
    }

    @Test
    fun `an update that removes state is not recorded`() {
        val saver = saver(store)
        val g = graph()
        g.addNode(
            "A",
            saver.reusing { _, _ -> CompletableFuture.completedFuture(mapOf<String, Any>("x" to AgentState.MARK_FOR_REMOVAL)) },
        )
        g.addEdge(START, "A").addEdge("A", END)
        g.addTracing()

        g.compile(compileConfig(saver)).invoke(GraphInput.args(emptyMap()), config("r"))

        assertEquals(0, store.read("r").count { it.kind == Kind.NODE_RESULT })
    }

    @Test
    fun `without tracing the node fails and says why`() {
        val saver = saver(store)
        val g = graph()
        g.addNode("A", saver.reusing(costly("A"))).addEdge(START, "A").addEdge("A", END)

        val thrown = assertFailsWith<Exception> {
            g.compile(compileConfig(saver)).invoke(GraphInput.args(emptyMap()), config("r"))
        }

        assertContains(rootMessage(thrown)!!, "addTracing")
        assertTrue(ran.isEmpty())
    }

    @Test
    fun `an interruptible node still interrupts`() {
        val saver = saver(store)
        class Approval : AsyncNodeActionWithConfig<AgentState>, InterruptibleAction<AgentState> {
            override fun apply(state: AgentState, config: RunnableConfig) = costly("A").apply(state, config)

            override fun interrupt(nodeId: String, state: AgentState, config: RunnableConfig) =
                Optional.of(InterruptionMetadata.builder<AgentState>(nodeId, state).build())
        }
        val g = graph()
        g.addNode("A", saver.reusing(Approval())).addEdge(START, "A").addEdge("A", END)
        g.addTracing()

        g.compile(compileConfig(saver)).invoke(GraphInput.args(emptyMap()), config("r"))

        assertTrue(ran.isEmpty())
    }

    /** Plan step 2.2: many branches record results in one run at once. */
    @Test
    fun `fifty branches finishing together record one result each`() {
        val saver = saver(store)
        val g = graph()
        val branches = (1..50).map { "b$it" }
        g.addNode("start", node("start"))
        g.addNode("join", node("join"))
        val together = java.util.concurrent.CyclicBarrier(branches.size)
        branches.forEach { name ->
            g.addNode(
                name,
                saver.reusing { _, _ ->
                    together.await()
                    CompletableFuture.completedFuture(mapOf<String, Any>(VISITS to listOf(name)))
                },
            )
            g.addEdge("start", name).addEdge(name, "join")
        }
        g.addEdge(START, "start").addEdge("join", END)
        g.addTracing()
        val executor = Executors.newFixedThreadPool(branches.size)
        try {
            val config = RunnableConfig.builder().threadId("r").addParallelNodeExecutor("start", executor).build()

            val result = g.compile(compileConfig(saver)).invoke(GraphInput.args(emptyMap()), config).get()

            assertEquals(52, result.visits().size)
        } finally {
            executor.shutdown()
        }
        assertEquals(50, store.read("r").count { it.kind == Kind.NODE_RESULT })
    }
}
