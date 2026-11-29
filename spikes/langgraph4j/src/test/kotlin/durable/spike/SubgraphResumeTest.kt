package durable.spike

import durable.HistoryStore
import durable.InMemoryHistoryStore
import durable.NewEvent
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
import org.bsc.langgraph4j.state.Channel
import org.bsc.langgraph4j.state.Channels
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

private const val PASSES = "passes"

/**
 * When a parent resumes at a compiled subgraph, LangGraph4j 1.9.10 resumes the
 * subgraph too, which needs a saver and a checkpoint of its own. The tests
 * without [SubgraphStart] pin that: if one starts failing, the limitation may be
 * gone.
 *
 * A process dying is simulated by failing one append: the log is then what a
 * killed process would have left.
 */
class SubgraphResumeTest {
    private enum class Sub { NO_SAVER, RELEASES, KEEPS, FLAT }

    /** Fails the [nth] append to [runId], once. */
    private class CrashingStore(
        private val runId: String,
        private val nth: Int,
        val log: InMemoryHistoryStore = InMemoryHistoryStore(),
    ) : HistoryStore by log {
        private var count = 0
        var crashed = false
            private set

        override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
            if (!crashed && runId == this.runId && ++count == nth) {
                crashed = true
                error("crash")
            }
            return log.append(runId, expectedNextSeq, events)
        }
    }

    private val ran = mutableListOf<String>()
    private val starts = mapOf("sub" to SubgraphStart("first"))

    private fun AgentState.passes(): Int = value<Int>(PASSES).orElse(0)

    private fun record(name: String) {
        ran += name
    }

    /** A -> sub(first -> second) -> B, and from B back to A once. */
    private fun app(
        store: HistoryStore,
        sub: Sub,
        subgraphs: Map<String, SubgraphStart> = emptyMap(),
        interruptBeforeSub: Boolean = false,
    ): CompiledGraph<AgentState> {
        fun saver() = EventLogSaver(store, serializer(), subgraphs)
        val child = StateGraph<AgentState>(channels, serializer())
        child.addNode("first", node("first", ::record)).addNode("second", node("second", ::record))
        child.addEdge(START, "first").addEdge("first", "second").addEdge("second", END)

        val parent = StateGraph<AgentState>(channels + (PASSES to Channels.base<Int> { 0 }), serializer())
        parent.addNode("A", node("A", ::record))
        // The loop counts passes in state: a node that reruns after a crash must not count twice.
        parent.addNode(
            "B",
            AsyncNodeAction.node_async(NodeAction<AgentState> { record("B"); mapOf(PASSES to it.passes() + 1) }),
        )
        when (sub) {
            Sub.FLAT -> parent.addNode("sub", child)
            Sub.NO_SAVER -> parent.addNode("sub", child.compile())
            else -> parent.addNode("sub", child.compile(compileConfig(saver(), releaseThread = sub == Sub.RELEASES)))
        }
        parent.addEdge(START, "A").addEdge("A", "sub").addEdge("sub", "B")
        parent.addConditionalEdges(
            "B",
            AsyncEdgeAction.edge_async(EdgeAction<AgentState> { if (it.passes() < 2) "again" else "done" }),
            mapOf("again" to "A", "done" to END),
        )
        return parent.compile(compileConfig(saver(), interruptBefore = if (interruptBeforeSub) "sub" else null))
    }

    private val onePass = listOf("A", "first", "second", "B")
    private val everyNode = onePass + onePass

    /** True when no node in [everyNode] was skipped; reruns are allowed. */
    private fun nothingSkipped(): Boolean {
        var next = 0
        ran.forEach { if (next < everyNode.size && it == everyNode[next]) next++ }
        return next == everyNode.size
    }

    private class Outcome(val lostWrite: String, val error: String?, val ran: List<String>, val skipped: Boolean)

    /** For each write the run makes: lose it, resume in a new graph, and report what happened. */
    private fun loseEachWrite(sub: Sub, subgraphs: Map<String, SubgraphStart> = emptyMap()): List<Outcome> {
        val outcomes = mutableListOf<Outcome>()
        for (runId in listOf("r", "r_subgraph_sub")) {
            var nth = 1
            while (true) {
                ran.clear()
                val store = CrashingStore(runId, nth)
                runCatching { app(store, sub, subgraphs).invoke(GraphInput.args(emptyMap()), config("r")) }
                if (!store.crashed) break
                // Before the parent's first write there is nothing to resume: such a run starts again.
                if (store.log.read("r").isNotEmpty()) {
                    val resumed = runCatching { app(store, sub, subgraphs).invoke(GraphInput.resume(), config("r")) }
                    val error = generateSequence(resumed.exceptionOrNull()) { it.cause }.lastOrNull()?.message
                    outcomes += Outcome("$runId#$nth", error, ran.toList(), skipped = error == null && !nothingSkipped())
                }
                nth++
            }
        }
        return outcomes
    }

    private fun List<Outcome>.failed() = filter { it.error != null }.map { it.lostWrite }

    private fun resumeError(app: CompiledGraph<AgentState>): String {
        val thrown = assertFailsWith<Exception> { app.invoke(GraphInput.resume(), config("r")) }
        return generateSequence<Throwable>(thrown) { it.cause }.last().message.orEmpty()
    }

    @Test
    fun `a flattened subgraph resumes wherever the run stops`() {
        val outcomes = loseEachWrite(Sub.FLAT)

        assertEquals(8, outcomes.size)
        assertEquals(emptyList(), outcomes.failed())
        assertTrue(outcomes.none { it.skipped })
    }

    @Test
    fun `a subgraph without a saver cannot resume`() {
        val store = InMemoryHistoryStore()
        app(store, Sub.NO_SAVER, interruptBeforeSub = true).invoke(GraphInput.args(emptyMap()), config("r"))

        assertContains(resumeError(app(store, Sub.NO_SAVER, starts)), "without a configured checkpoint saver")
    }

    @Test
    fun `a run stopped just before a subgraph cannot resume without a start`() {
        val store = InMemoryHistoryStore()
        app(store, Sub.RELEASES, interruptBeforeSub = true).invoke(GraphInput.args(emptyMap()), config("r"))

        assertContains(resumeError(app(store, Sub.RELEASES)), "without a valid checkpoint")
    }

    @Test
    fun `with a start, an interrupt before a subgraph resumes, including a state update`() {
        val store = InMemoryHistoryStore()
        val interrupted = app(store, Sub.RELEASES, starts, interruptBeforeSub = true)
        interrupted.invoke(GraphInput.args(emptyMap()), config("r"))
        interrupted.updateState(config("r"), mapOf(VISITS to listOf("human")))

        // The second pass interrupts again; one resume per interrupt.
        app(store, Sub.RELEASES, starts, interruptBeforeSub = true).invoke(GraphInput.resume(), config("r"))
        val result = app(store, Sub.RELEASES, starts, interruptBeforeSub = true)
            .invoke(GraphInput.resume(), config("r")).get()

        assertEquals(everyNode, ran)
        assertContains(result.visits(), "human")
    }

    @Test
    fun `a releasing subgraph blocks resume before it starts and after it finishes`() {
        val outcomes = loseEachWrite(Sub.RELEASES)

        // Per pass: the subgraph's first write, and the parent's write after the subgraph.
        assertEquals(listOf("r#3", "r#6", "r_subgraph_sub#1", "r_subgraph_sub#5"), outcomes.failed())
        assertTrue(outcomes.none { it.skipped })
    }

    @Test
    fun `with a start, a releasing subgraph resumes wherever the run stops`() {
        val outcomes = loseEachWrite(Sub.RELEASES, starts)

        assertEquals(14, outcomes.size)
        assertEquals(emptyList(), outcomes.failed())
        assertTrue(outcomes.none { it.skipped })
    }

    @Test
    fun `a subgraph that keeps its checkpoints resumes from an earlier pass, even with a start`() {
        for (subgraphs in listOf(emptyMap(), starts)) {
            // The subgraph's first write on the second pass is lost.
            val outcome = loseEachWrite(Sub.KEEPS, subgraphs).single { it.lostWrite == "r_subgraph_sub#4" }

            // No error: the first pass's finished checkpoint is returned, so the subgraph is
            // skipped (A then B) and that pass's state overwrites the parent's, which rolls
            // back the pass counter and causes an extra pass.
            assertEquals(null, outcome.error)
            assertEquals(onePass + listOf("A", "B") + onePass, outcome.ran)
        }
    }

    @Test
    fun `an uninterrupted run writes the same log with or without a start`() {
        fun kinds(subgraphs: Map<String, SubgraphStart>): List<String> {
            ran.clear()
            val store = InMemoryHistoryStore()
            app(store, Sub.RELEASES, subgraphs).invoke(GraphInput.args(emptyMap()), config("r"))
            return listOf("r", "r_subgraph_sub").flatMap { id -> store.read(id).map { "$id ${it.kind} ${it.node}" } }
        }

        assertEquals(kinds(emptyMap()), kinds(starts))
    }

    @Test
    fun `a start supplies defaults for state only the subgraph declares`() {
        val childOnly: Map<String, Channel<*>> = channels + ("limit" to Channels.base<Int> { 7 })
        for (defaults in listOf(emptyMap<String, Any>(), mapOf("limit" to 7))) {
            val store = InMemoryHistoryStore()
            val seen = mutableListOf<Int?>()
            val starts = mapOf("sub" to SubgraphStart("first", defaults))
            fun app(interrupt: Boolean): CompiledGraph<AgentState> {
                val child = StateGraph<AgentState>(childOnly, serializer())
                child.addNode(
                    "first",
                    AsyncNodeAction.node_async(NodeAction<AgentState> { seen += it.value<Int>("limit").orElse(null); emptyMap() }),
                )
                child.addEdge(START, "first").addEdge("first", END)
                val parent = StateGraph<AgentState>(channels, serializer())
                parent.addNode("A", node("A"))
                parent.addNode("sub", child.compile(compileConfig(EventLogSaver(store, serializer(), starts))))
                parent.addEdge(START, "A").addEdge("A", "sub").addEdge("sub", END)
                return parent.compile(
                    compileConfig(EventLogSaver(store, serializer()), interruptBefore = if (interrupt) "sub" else null),
                )
            }
            app(interrupt = true).invoke(GraphInput.args(emptyMap()), config("r-$defaults"))
            app(interrupt = false).invoke(GraphInput.resume(), config("r-$defaults"))

            // Without defaults the node sees nothing, where an uninterrupted run would give it 7.
            assertEquals(listOf(defaults["limit"] as Int?), seen)
        }
    }
}
