package durable.saver

import durable.HeadReading
import durable.HistoryStore
import durable.Kind
import durable.RunCatalog
import durable.WorkflowEvent
import durable.trace.langgraph4j.addTracing
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.checkpoint.Checkpoint
import java.io.Serializable
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** Counts how many times a stored copy of it is turned back into an object. */
class Counted(val label: String) : Serializable {
    private fun readObject(stream: java.io.ObjectInputStream) {
        stream.defaultReadObject()
        decoded.incrementAndGet()
    }

    override fun equals(other: Any?) = other is Counted && other.label == label

    override fun hashCode() = label.hashCode()

    companion object {
        val decoded = AtomicInteger()
    }
}

/** Resuming must not pay for history it does not use. */
abstract class LazyHydrationContract {
    protected abstract fun newStore(): HistoryStore

    private val log by lazy { newStore() }

    /** Records the whole events read, as opposed to their heads. */
    private class Watching(val log: HistoryStore) :
        HistoryStore by log, HeadReading by (log as HeadReading), RunCatalog by (log as RunCatalog) {
        val wholeReads = mutableListOf<WorkflowEvent>()

        override fun read(runId: String, fromSeq: Long, limit: Int): List<WorkflowEvent> =
            log.read(runId, fromSeq, limit).also { wholeReads += it }
    }

    private val store by lazy { Watching(log) }

    private fun checkpoint(n: Int, node: String = "n$n") = Checkpoint.builder()
        .nodeId(node).nextNodeId("next-$n")
        .state(mapOf<String, Any>("value" to Counted("$n"), "padding" to "x".repeat(10_000)))
        .build()

    private fun write(count: Int, node: (Int) -> String = { "n$it" }): List<Checkpoint> {
        val writer = saver(log)
        return (1..count).map { checkpoint(it, node(it)) }.onEach { writer.put(config("r"), it) }
    }

    private fun value(c: Checkpoint) = (c.state()["value"] as Counted).label

    @Test
    fun `resuming decodes and reads only the newest checkpoint`() {
        write(20)
        Counted.decoded.set(0)

        val latest = saver(store).get(config("r")).get()

        assertEquals(0, Counted.decoded.get(), "nothing is decoded until the state is used")
        assertEquals("20", value(latest))
        assertEquals("20", value(latest))
        if (snapshotEvery == 0) {
            assertEquals(1, Counted.decoded.get())
            assertEquals(listOf(19L), store.wholeReads.map { it.seq })
        } else {
            // Back to the last whole state, and no further, however long the run.
            assertTrue(Counted.decoded.get() in 1..snapshotEvery, "decoded ${Counted.decoded.get()}")
            assertTrue(store.wholeReads.size in 1..snapshotEvery, "read ${store.wholeReads.map { it.seq }}")
            assertEquals(19L, store.wholeReads.maxOf { it.seq })
        }
    }

    @Test
    fun `history still holds every state`() {
        val written = write(5)
        val resumed = saver(store)

        val read = resumed.list(config("r")).toList()

        assertEquals(written.reversed().map { it.state() }, read.map { it.state() })
        assertTrue(written.reversed().zip(read).all { (a, b) -> b.equalsIgnoreSavedAt(a) })
    }

    @Test
    fun `an older checkpoint can be fetched and replaced without reading the others`() {
        val written = write(5)
        val resumed = saver(store)
        Counted.decoded.set(0)
        val older = config("r").let { org.bsc.langgraph4j.RunnableConfig.builder(it).checkPointId(written[1].id()).build() }

        assertEquals("2", value(resumed.get(older).get()))
        resumed.put(older, checkpoint(99))

        if (snapshotEvery == 0) {
            assertEquals(1, Counted.decoded.get())
            assertEquals(listOf(1L), store.wholeReads.map { it.seq })
        } else {
            // The older state's chain, and the newest one's, which the replacement is stored against.
            assertTrue(Counted.decoded.get() in 1..2 * snapshotEvery, "decoded ${Counted.decoded.get()}")
        }
        assertEquals(listOf("5", "4", "3", "99", "1"), saver(log).list(config("r")).map(::value))
    }

    @Test
    fun `node names longer than an event head are read correctly`() {
        val long = "node-" + "é🚀".repeat(400)
        write(3) { "$long-$it" }

        val read = saver(store).list(config("r")).toList()

        assertEquals(listOf("$long-3", "$long-2", "$long-1"), read.map { it.nodeId() })
        assertEquals(listOf("3", "2", "1"), read.map(::value))
    }

    @Test
    fun `releasing a run does not decode its history`() {
        write(5)
        Counted.decoded.set(0)

        val tag = saver(store).release(config("r"))

        assertEquals(0, Counted.decoded.get())
        assertEquals(0, store.wholeReads.size)
        assertEquals(5, tag.checkpoints().size)
        assertEquals("5", value(tag.checkpoints().first()))
    }

    @Test
    fun `a recorded node result is read only when it is reused`() {
        val saver = saver(log)
        var calls = 0
        fun app(fail: Boolean): org.bsc.langgraph4j.CompiledGraph<org.bsc.langgraph4j.state.AgentState> {
            val g = graph()
            listOf("A", "B").forEach { name ->
                g.addNode(
                    name,
                    saver.reusing { _, _ ->
                        calls++
                        check(!(fail && name == "B")) { "boom" }
                        java.util.concurrent.CompletableFuture.completedFuture(
                            mapOf<String, Any>(VISITS to listOf("$name " + "y".repeat(5_000))),
                        )
                    },
                )
            }
            g.addEdge(START, "A").addEdge("A", "B").addEdge("B", END)
            g.addTracing()
            return g.compile(compileConfig(saver))
        }
        assertFailsWith<Exception> { app(fail = true).invoke(GraphInput.args(emptyMap()), config("r")) }
        saver.forget("r")

        app(fail = false).invoke(GraphInput.resume(), config("r"))

        assertEquals(3, calls)
        // A ran once and its result was reused; B ran twice.
        assertEquals(1, log.read("r").count { it.kind == Kind.NODE_RESULT && "\nr/A#0\n" in it.payload!! })
    }

    @Test
    fun `a state that cannot be read says which run and event`() {
        log.append(
            "r", 0,
            listOf(durable.NewEvent(Kind.CHECKPOINT_SAVED, payload = "cp1\nid\n\na\nb\n2026-01-01T00:00:00Z\nnot a state")),
        )
        val checkpoint = saver(log).get(config("r")).get()

        val thrown = assertFailsWith<IllegalStateException> { checkpoint.state()["x"] }

        assertContains(thrown.message!!, "run r #0")
    }
}
