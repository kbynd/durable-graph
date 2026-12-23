package durable.saver

import durable.ConcurrencyException
import durable.HistoryStore
import durable.Kind
import durable.NewEvent
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.checkpoint.Checkpoint
import java.io.Serializable
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

data class Hit(val title: String, val score: Double) : Serializable

abstract class CheckpointSaverContract {
    protected abstract fun newStore(): HistoryStore

    private val store by lazy { newStore() }

    private fun saver() = saver(store)

    private fun checkpoint(node: String, state: Map<String, Any> = emptyMap()) =
        Checkpoint.builder().state(state).nodeId(node).nextNodeId("next-$node").build()

    @Test
    fun `a new instance resumes an interrupted graph from the log alone`() {
        val ran = mutableListOf<String>()
        fun app() = diamond { ran += it }.compile(compileConfig(saver(), interruptBefore = "D"))

        app().invoke(GraphInput.args(emptyMap()), config("r"))
        val result = app().invoke(GraphInput.resume(), config("r")).get()

        assertEquals(listOf("A", "B", "C", "D"), ran)
        assertEquals(listOf("A", "B", "C", "D"), result.visits())
    }

    @Test
    fun `hydrated checkpoints equal what was saved`() {
        val writer = saver()
        val state = mapOf<String, Any>(
            "text" to "line one\nline two\ttabbed, nul \u0000, rocket 🚀",
            "count" to 3,
            "nested" to mapOf("k" to listOf(1, 2)),
            "hit" to Hit("t", 0.5),
            "large" to "x".repeat(1_000_000),
        )
        val first = checkpoint("a")
        val second = checkpoint("b", state)
        writer.put(config("r"), first)
        writer.put(config("r"), second)

        val read = saver().list(config("r")).toList()

        assertEquals(listOf(second.id(), first.id()), read.map { it.id() })
        assertEquals(state, read[0].state())
        assertEquals("b" to "next-b", read[0].nodeId() to read[0].nextNodeId())
        assertEquals(writer.get(config("r")).get().savedAt(), read[0].savedAt())
    }

    @Test
    fun `saving only ever appends`() {
        diamond().compile(compileConfig(saver(), interruptBefore = "D")).invoke(GraphInput.args(emptyMap()), config("r"))
        val before = store.read("r")

        val app = diamond().compile(compileConfig(saver(), interruptBefore = "D", releaseThread = true))
        app.updateState(config("r"), mapOf(VISITS to listOf("human")))
        app.invoke(GraphInput.resume(), config("r"))

        assertEquals(before, store.read("r").take(before.size))
    }

    @Test
    fun `a state update survives a new instance`() {
        val app = diamond().compile(compileConfig(saver(), interruptBefore = "D"))
        app.invoke(GraphInput.args(emptyMap()), config("r"))
        app.updateState(config("r"), mapOf(VISITS to listOf("human")))

        val resumed = diamond().compile(compileConfig(saver(), interruptBefore = "D"))
            .invoke(GraphInput.resume(), config("r")).get()

        assertEquals(listOf("A", "B", "C", "human", "D"), resumed.visits())
    }

    @Test
    fun `release stops resumption, deletes nothing and frees the run`() {
        val saver = saver()
        diamond().compile(compileConfig(saver, releaseThread = true)).invoke(GraphInput.args(emptyMap()), config("r"))

        assertFalse(saver.get(config("r")).isPresent)
        val tag = saver().lastTag(config("r")).get()
        assertEquals(1, tag.version().get())
        assertEquals(tag.checkpoints().size, store.read("r").count { it.kind == Kind.CHECKPOINT_SAVED })
        // The finished run was dropped from memory, so another writer does not make this instance stale.
        saver().put(config("r"), checkpoint("again"))
        saver.forget("r")
        assertEquals("again", saver.get(config("r")).get().nodeId())
    }

    @Test
    fun `a stale instance is rejected until it explicitly takes the run again`() {
        val old = saver()
        old.put(config("r"), checkpoint("a"))
        val new = saver()
        new.put(config("r"), checkpoint("b"))

        repeat(2) { assertFailsWith<ConcurrencyException> { old.put(config("r"), checkpoint("c")) } }
        assertEquals("b", saver().get(config("r")).get().nodeId())

        old.forget("r")
        old.put(config("r"), checkpoint("c"))
        assertFailsWith<ConcurrencyException> { new.put(config("r"), checkpoint("d")) }
    }

    @Test
    fun `until the new owner writes, an old one still can`() {
        // The gap a claim event closes (plan step 3.3).
        val old = saver()
        old.put(config("r"), checkpoint("a"))
        saver().get(config("r"))

        old.put(config("r"), checkpoint("b"))
    }

    @Test
    fun `waking a run does not let a replaced owner write again`() {
        val old = saver()
        old.put(config("r"), checkpoint("a"))
        saver().put(config("r"), checkpoint("b"))

        old.recordWake("r", store.nextSeq("r"), emptyMap())
        val log = store.read("r")

        assertFailsWith<ConcurrencyException> { old.put(config("r"), checkpoint("c")) }
        assertEquals(log, store.read("r"))
    }

    @Test
    fun `a cancelled run is told so on the next claim, and a writer that held it is rejected`() {
        val holder = saver()
        holder.submit("r", emptyMap())
        holder.claim("r", 1, "w")
        holder.put(config("r"), checkpoint("a"))

        assertEquals(CancelRecord.RECORDED, saver().recordCancel("r", "withdrawn"))
        assertEquals(CancelRecord.ALREADY, saver().recordCancel("r", null))
        val log = store.read("r")

        assertFailsWith<ConcurrencyException> { holder.put(config("r"), checkpoint("b")) }
        assertEquals(log, store.read("r"), "the old holder wrote nothing")
        assertTrue(saver().claim("r", 2, "x").cancelled)
    }

    @Test
    fun `a run that was never submitted, or has finished, has nothing to cancel`() {
        val s = saver()
        assertEquals(CancelRecord.ENDED, s.recordCancel("nobody", null))
        assertEquals(0, store.nextSeq("nobody"), "and nothing was written")

        s.submit("r", emptyMap())
        s.claim("r", 1, "w")
        s.put(config("r"), checkpoint("a"))
        s.release(config("r"))
        assertEquals(CancelRecord.ENDED, saver().recordCancel("r", null))
        assertFalse(saver().claim("r", 2, "x").cancelled)
    }

    @Test
    fun `a replaced owner does not release a subgraph the new owner is running`() {
        val subgraphs = mapOf("sub" to SubgraphStart("first"))
        val child = "r_subgraph_sub"
        val old = saver(store, subgraphs)
        old.put(config("r"), checkpoint("a"))
        old.claim("r", 1, "old")
        // The old owner's subgraph finishes, and then it stalls.
        old.put(config(child), checkpoint("first"))
        old.release(config(child))
        val new = saver(store, subgraphs)
        new.claim("r", 2, "new")
        new.put(config(child), checkpoint("first"))
        val log = store.read(child)

        assertFailsWith<ConcurrencyException> { old.put(config("r"), checkpoint("sub")) }
        assertEquals(log, store.read(child), "the old owner wrote nothing")
    }

    @Test
    fun `runs do not affect each other`() {
        val saver = saver()
        saver.put(config("one"), checkpoint("a"))
        saver.put(config("two"), checkpoint("b"))
        assertEquals("a", saver.get(config("one")).get().nodeId())
    }

    @Test
    fun `unknown formats are refused with the run and position`() {
        store.append("r", 0, listOf(NewEvent(Kind.CHECKPOINT_SAVED, payload = "cp9\nfrom the future")))

        // LangGraph4j wraps what a saver throws.
        val message = rootMessage(assertFailsWith<RuntimeException> { saver().get(config("r")) })!!

        assertContains(message, "run r #0")
    }

    @Test
    fun `a flattened subgraph resumes from inside`() {
        val ran = mutableListOf<String>()
        fun app(): org.bsc.langgraph4j.CompiledGraph<org.bsc.langgraph4j.state.AgentState> {
            val child = graph()
            child.addNode("x", node("x") { ran += it }).addNode("y", node("y") { ran += it })
            child.addEdge(START, "x").addEdge("x", "y").addEdge("y", END)
            val parent = graph()
            parent.addNode("A", node("A") { ran += it }).addNode("sub", child)
            parent.addEdge(START, "A").addEdge("A", "sub").addEdge("sub", END)
            return parent.compile(compileConfig(saver(), interruptBefore = "sub-y"))
        }

        app().invoke(GraphInput.args(emptyMap()), config("r"))
        app().invoke(GraphInput.resume(), config("r"))

        assertEquals(listOf("A", "x", "y"), ran)
    }
}
