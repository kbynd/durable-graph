package durable.spike

import durable.ConcurrencyException
import durable.InMemoryHistoryStore
import durable.Kind
import durable.trace.TraceSteps
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.checkpoint.Checkpoint
import org.bsc.langgraph4j.state.AgentState
import java.io.Serializable
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFails
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

data class Hit(val title: String, val score: Double) : Serializable

/** Plan step 1.2: the checkpoint saver over the event log. */
class EventLogSaverTest {
    private val store = InMemoryHistoryStore()

    /** A new instance shares nothing with earlier ones except the log. */
    private fun saver() = EventLogSaver(store, serializer())

    private fun checkpoint(next: String, state: Map<String, Any> = emptyMap()) =
        Checkpoint.builder().nodeId("n").nextNodeId(next).state(state).build()

    private fun fields(c: Checkpoint) = listOf(c.id(), c.state(), c.nodeId(), c.nextNodeId(), c.savedAt())

    @Test
    fun `a new saver instance resumes an interrupted graph from the log alone`() {
        val executed = mutableListOf<String>()
        fun app() = diamond { executed += it }.compile(compileConfig(saver(), interruptBefore = "D"))

        app().invoke(GraphInput.args(emptyMap()), config("r"))
        assertEquals(listOf("A", "B", "C"), executed)

        val result = app().invoke(GraphInput.resume(), config("r")).get()
        assertEquals(listOf("A", "B", "C", "D"), executed)
        assertEquals(listOf("A", "B", "C", "D"), result.visits())
    }

    @Test
    fun `hydrated checkpoints equal what was saved`() {
        val writer = saver()
        val state = mapOf<String, Any>(
            "text" to "line one\nline two\ttabbed",
            "count" to 3,
            "tags" to listOf("a", "b"),
            "nested" to mapOf("k" to listOf(1, 2)),
            "hit" to Hit("t", 0.5),
        )
        val first = checkpoint("a")
        val second = checkpoint("b", state)
        writer.put(config("r"), first)
        writer.put(config("r"), second)

        val hydrated = saver().list(config("r")).toList()
        assertEquals(writer.list(config("r")).map(::fields), hydrated.map(::fields))
        assertEquals(listOf(second.id(), first.id()), hydrated.map { it.id() })
        assertEquals(state, hydrated.first().state())
    }

    @Test
    fun `replacing a checkpoint appends an event and keeps the old one in the log`() {
        val writer = saver()
        val old = checkpoint("a")
        val other = checkpoint("b")
        val withOld = writer.put(config("r"), old) // returned config names the checkpoint
        writer.put(config("r"), other)
        val replacement = checkpoint("c") // a different id, as CompiledGraph.updateState produces
        writer.put(withOld, replacement)

        assertEquals(listOf(other.id(), replacement.id()), saver().list(config("r")).map { it.id() })
        assertEquals(3, store.read("r").count { it.kind == Kind.CHECKPOINT_SAVED })
    }

    @Test
    fun `updateState on an interrupted graph survives a new instance`() {
        val interrupted = diamond().compile(compileConfig(saver(), interruptBefore = "D"))
        interrupted.invoke(GraphInput.args(emptyMap()), config("r"))
        interrupted.updateState(config("r"), mapOf(VISITS to listOf("human")))

        val resumed = diamond().compile(compileConfig(saver(), interruptBefore = "D"))
            .invoke(GraphInput.resume(), config("r")).get()
        assertEquals(listOf("A", "B", "C", "human", "D"), resumed.visits())
    }

    @Test
    fun `release stops resumption but deletes nothing`() {
        diamond().compile(compileConfig(saver(), releaseThread = true))
            .invoke(GraphInput.args(emptyMap()), config("r"))

        val fresh = saver()
        assertFalse(fresh.get(config("r")).isPresent)
        val tag = fresh.lastTag(config("r")).get()
        assertEquals(1, tag.version().get())
        assertEquals("__end__", tag.lastCheckpoint().get().nextNodeId().lowercase())
        assertEquals(tag.checkpoints().size, store.read("r").count { it.kind == Kind.CHECKPOINT_SAVED })
        assertEquals(1, store.read("r").count { it.kind == Kind.CHECKPOINTS_RELEASED })
    }

    @Test
    fun `a stale instance is rejected and stays rejected`() {
        val old = saver()
        old.put(config("r"), checkpoint("a"))
        val newOwner = saver()
        newOwner.put(config("r"), checkpoint("b"))

        assertFailsWith<ConcurrencyException> { old.put(config("r"), checkpoint("c")) }
        assertFailsWith<ConcurrencyException> { old.put(config("r"), checkpoint("c")) }
        assertEquals(listOf("b", "a"), saver().list(config("r")).map { it.nextNodeId() })
    }

    @Test
    fun `before the new owner writes, an old instance can still append`() {
        val old = saver()
        old.put(config("r"), checkpoint("a"))
        saver().get(config("r")) // new owner has only read: this is why step 3.3 adds a claim event
        old.put(config("r"), checkpoint("late"))
        assertEquals("late", saver().get(config("r")).get().nextNodeId())
    }

    private fun parent(sub: (StateGraph<AgentState>, StateGraph<AgentState>) -> Unit): StateGraph<AgentState> {
        val inner = StateGraph<AgentState>(channels, serializer())
        inner.addNode("x", node("x")).addNode("y", node("y"))
        inner.addEdge(START, "x").addEdge("x", "y").addEdge("y", END)
        val outer = StateGraph<AgentState>(channels, serializer())
        outer.addNode("before", node("before")).addNode("after", node("after"))
        sub(outer, inner)
        outer.addEdge(START, "before").addEdge("before", "sub").addEdge("sub", "after").addEdge("after", END)
        return outer
    }

    @Test
    fun `a flattened subgraph resumes inside the subgraph`() {
        fun app() = parent { outer, inner -> outer.addNode("sub", inner) }
            .compile(compileConfig(saver(), interruptBefore = "sub-y"))
        app().invoke(GraphInput.args(emptyMap()), config("r"))
        assertEquals("sub-y", saver().get(config("r")).get().nextNodeId())

        val result = app().invoke(GraphInput.resume(), config("r")).get()
        assertEquals(listOf("before", "x", "y", "after"), result.visits())
    }

    @Test
    fun `a compiled subgraph with its own saver resumes from the same log`() {
        val executed = mutableListOf<String>()
        fun app() = parent { outer, _ ->
            val inner = StateGraph<AgentState>(channels, serializer())
            inner.addNode("x", node("x") { executed += it }).addNode("y", node("y") { executed += it })
            inner.addEdge(START, "x").addEdge("x", "y").addEdge("y", END)
            outer.addNode("sub", inner.compile(compileConfig(saver(), interruptBefore = "y")))
        }.compile(CompileConfig.builder().checkpointSaver(saver()).build())

        app().invoke(GraphInput.args(emptyMap()), config("r"))
        assertEquals(listOf("x"), executed)

        val result = app().invoke(GraphInput.resume(), config("r")).get()
        assertEquals(listOf("x", "y"), executed)
        assertEquals(listOf("before", "x", "y", "after"), result.visits())
    }

    @Test
    fun `state holding a TraceStep survives a checkpoint`() {
        val step = TraceSteps.next("A", emptyList(), emptyList())
        saver().put(config("r"), checkpoint("a", mapOf("trace" to listOf(step))))
        assertEquals(listOf(step), saver().get(config("r")).get().state()["trace"])
    }
}
