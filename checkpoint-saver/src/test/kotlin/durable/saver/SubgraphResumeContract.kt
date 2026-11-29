package durable.saver

import durable.HistoryStore
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncEdgeAction
import org.bsc.langgraph4j.action.AsyncNodeAction
import org.bsc.langgraph4j.action.EdgeAction
import org.bsc.langgraph4j.action.NodeAction
import org.bsc.langgraph4j.state.AgentState
import org.bsc.langgraph4j.state.Channels
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue

abstract class SubgraphResumeContract {
    protected abstract fun newStore(): HistoryStore

    private enum class Sub { NO_SAVER, RELEASES, KEEPS }

    private val ran = mutableListOf<String>()
    private val starts = mapOf("sub" to SubgraphStart("first"))
    private val onePass = listOf("A", "first", "second", "B")
    private val everyNode = onePass + onePass

    private fun record(name: String) {
        ran += name
    }

    /** A -> sub(first -> second) -> B, and from B back to A once. One saver throughout. */
    private fun app(
        store: HistoryStore,
        sub: Sub,
        subgraphs: Map<String, SubgraphStart> = starts,
        interruptBeforeSub: Boolean = false,
        interruptInSubAfter: String? = null,
    ): CompiledGraph<AgentState> {
        val saver = saver(store, subgraphs)
        val child = graph()
        child.addNode("first", node("first", ::record)).addNode("second", node("second", ::record))
        child.addEdge(START, "first").addEdge("first", "second").addEdge("second", END)

        val parent = StateGraph<AgentState>(channels + (PASSES to Channels.base<Int> { 0 }), serializer())
        parent.addNode("A", node("A", ::record))
        // The loop counts passes in state: a node that reruns after a crash must not count twice.
        parent.addNode(
            "B",
            AsyncNodeAction.node_async(NodeAction<AgentState> { record("B"); mapOf(PASSES to it.passes() + 1) }),
        )
        val compiled = when (sub) {
            Sub.NO_SAVER -> child.compile()
            else -> child.compile(
                compileConfig(saver, interruptAfter = interruptInSubAfter, releaseThread = sub == Sub.RELEASES),
            )
        }
        parent.addNode("sub", compiled)
        parent.addEdge(START, "A").addEdge("A", "sub").addEdge("sub", "B")
        parent.addConditionalEdges(
            "B",
            AsyncEdgeAction.edge_async(EdgeAction<AgentState> { if (it.passes() < 2) "again" else "done" }),
            mapOf("again" to "A", "done" to END),
        )
        return parent.compile(compileConfig(saver, interruptBefore = if (interruptBeforeSub) "sub" else null))
    }

    private fun nothingSkipped(): Boolean {
        // A straight to B means the subgraph was skipped, even if a later pass ran it.
        if (ran.zipWithNext().any { it == "A" to "B" }) return false
        var next = 0
        ran.forEach { if (next < everyNode.size && it == everyNode[next]) next++ }
        return next == everyNode.size
    }

    private class Outcome(val lostWrite: String, val error: String?, val skipped: Boolean, val passes: Int?)

    /** For each write the run makes: lose it, resume in a new graph, and report what happened. */
    private fun loseEachWrite(sub: Sub, subgraphs: Map<String, SubgraphStart> = starts): List<Outcome> {
        val outcomes = mutableListOf<Outcome>()
        for (runId in listOf("r", "r_subgraph_sub")) {
            var nth = 1
            while (true) {
                ran.clear()
                val log = newStore()
                val store = CrashingStore(log, runId, nth)
                runCatching { app(store, sub, subgraphs).invoke(GraphInput.args(emptyMap()), config("r")) }
                if (!store.crashed) break
                // Before the parent's first write there is nothing to resume: such a run starts again.
                if (log.read("r").isNotEmpty()) {
                    val resumed = runCatching { app(log, sub, subgraphs).invoke(GraphInput.resume(), config("r")) }
                    val error = rootMessage(resumed.exceptionOrNull())
                    outcomes += Outcome(
                        "$runId#$nth",
                        error,
                        skipped = error == null && !nothingSkipped(),
                        passes = resumed.getOrNull()?.map { it.passes() }?.orElse(null),
                    )
                }
                nth++
            }
        }
        return outcomes
    }

    private fun assertAllResume(outcomes: List<Outcome>) {
        // Both logs were reached, on both passes.
        assertTrue(outcomes.size >= 12, "${outcomes.map { it.lostWrite }}")
        assertEquals(emptyList(), outcomes.filter { it.error != null }.map { "${it.lostWrite}: ${it.error}" })
        assertEquals(emptyList(), outcomes.filter { it.skipped || it.passes != 2 }.map { it.lostWrite })
    }

    @Test
    fun `a releasing subgraph resumes wherever the run stops`() = assertAllResume(loseEachWrite(Sub.RELEASES))

    @Test
    fun `a subgraph that keeps its checkpoints resumes wherever the run stops`() =
        assertAllResume(loseEachWrite(Sub.KEEPS))

    @Test
    fun `an unlisted subgraph still blocks resume`() {
        val outcomes = loseEachWrite(Sub.RELEASES, subgraphs = emptyMap())

        assertTrue(outcomes.any { it.error?.contains("valid checkpoint") == true })
    }

    @Test
    fun `a subgraph without a saver cannot resume`() {
        val store = newStore()
        app(store, Sub.NO_SAVER, interruptBeforeSub = true).invoke(GraphInput.args(emptyMap()), config("r"))

        val resumed = runCatching { app(store, Sub.NO_SAVER).invoke(GraphInput.resume(), config("r")) }

        assertContains(rootMessage(resumed.exceptionOrNull())!!, "without a configured checkpoint saver")
    }

    @Test
    fun `an interrupt before a subgraph resumes, including a state update`() {
        val store = newStore()
        val interrupted = app(store, Sub.RELEASES, interruptBeforeSub = true)
        interrupted.invoke(GraphInput.args(emptyMap()), config("r"))
        interrupted.updateState(config("r"), mapOf(VISITS to listOf("human")))

        // The second pass interrupts again; one resume per interrupt.
        app(store, Sub.RELEASES, interruptBeforeSub = true).invoke(GraphInput.resume(), config("r"))
        val result = app(store, Sub.RELEASES, interruptBeforeSub = true).invoke(GraphInput.resume(), config("r")).get()

        assertEquals(everyNode, ran)
        assertContains(result.visits(), "human")
    }

    @Test
    fun `an interrupt inside a subgraph resumes without rerunning its nodes`() {
        // LangGraph4j does not pause after a subgraph's last node, so only "first" interrupts.
        for (sub in listOf(Sub.RELEASES, Sub.KEEPS)) {
            ran.clear()
            val store = newStore()
            fun app() = app(store, sub, interruptInSubAfter = "first")

            var result = app().invoke(GraphInput.args(emptyMap()), config("r"))
            var resumes = 0
            while (!result.isPresent && resumes < 5) {
                resumes++
                result = app().invoke(GraphInput.resume(), config("r"))
            }

            assertEquals(everyNode, ran, "$sub")
            assertEquals(2, resumes, "$sub")
        }
    }

    @Test
    fun `a start supplies defaults for state only the subgraph declares`() {
        val store = newStore()
        val seen = mutableListOf<Int?>()
        val subgraphs = mapOf("sub" to SubgraphStart("first", mapOf("limit" to 7)))
        fun app(interrupt: Boolean): CompiledGraph<AgentState> {
            val saver = saver(store, subgraphs)
            val child = StateGraph<AgentState>(channels + ("limit" to Channels.base<Int> { 7 }), serializer())
            child.addNode(
                "first",
                AsyncNodeAction.node_async(NodeAction<AgentState> { seen += it.value<Int>("limit").orElse(null); emptyMap() }),
            )
            child.addEdge(START, "first").addEdge("first", END)
            val parent = graph()
            parent.addNode("A", node("A")).addNode("sub", child.compile(compileConfig(saver, releaseThread = true)))
            parent.addEdge(START, "A").addEdge("A", "sub").addEdge("sub", END)
            return parent.compile(compileConfig(saver, interruptBefore = if (interrupt) "sub" else null))
        }

        app(interrupt = true).invoke(GraphInput.args(emptyMap()), config("r"))
        app(interrupt = false).invoke(GraphInput.resume(), config("r"))

        assertEquals(listOf<Int?>(7), seen)
    }
}
