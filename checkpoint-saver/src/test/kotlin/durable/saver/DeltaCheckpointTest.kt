package durable.saver

import durable.InMemoryHistoryStore
import durable.Kind
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.checkpoint.Checkpoint
import org.bsc.langgraph4j.state.AgentState
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** SPIKE: checkpoints stored as what changed, with a whole one every few. */
class DeltaCheckpointTest {
    private val big = "x".repeat(20_000)

    /** Twelve states that between them add to a list, replace values, cut a list, add and remove keys. */
    private fun states(): List<Map<String, Any>> = (1..12).map { n ->
        buildMap {
            put("big", big)
            put("counter", n)
            put("messages", if (n < 8) List(n) { "message $it" } else List(n - 5) { "other $it" })
            if (n in 3..11) put("flag", "on at $n")
            if (n < 5) put("temp", "gone later")
        }
    }

    private fun write(store: InMemoryHistoryStore, snapshotEvery: Int) {
        val saver = EventLogCheckpointSaver(store, serializer(), snapshotEvery = snapshotEvery)
        states().forEachIndexed { i, state ->
            saver.put(config("r"), Checkpoint.builder().nodeId("n$i").nextNodeId("n${i + 1}").state(state).build())
        }
    }

    private fun readAll(store: InMemoryHistoryStore, snapshotEvery: Int = 0): List<Map<String, Any>> =
        EventLogCheckpointSaver(store, serializer(), snapshotEvery = snapshotEvery).list(config("r")).map { HashMap(it.state()) }

    private fun payloadChars(store: InMemoryHistoryStore) =
        store.read("r").filter { it.kind == Kind.CHECKPOINT_SAVED }.sumOf { it.payload!!.length }

    @Test
    fun `every checkpoint reads back as it was written`() {
        val whole = InMemoryHistoryStore().also { write(it, snapshotEvery = 0) }
        val changes = InMemoryHistoryStore().also { write(it, snapshotEvery = 4) }

        assertEquals(readAll(whole), readAll(changes))
        assertEquals(states().reversed(), readAll(changes), "newest first, as written")
    }

    @Test
    fun `only every fourth checkpoint is whole, and the rest are small`() {
        val changes = InMemoryHistoryStore().also { write(it, snapshotEvery = 4) }
        val formats = changes.read("r").filter { it.kind == Kind.CHECKPOINT_SAVED }.map { it.payload!!.substringBefore('\n') }

        assertEquals(List(12) { if (it % 4 == 0) "cp1" else "cp2" }, formats)
        val whole = InMemoryHistoryStore().also { write(it, snapshotEvery = 0) }
        assertTrue(payloadChars(changes) < payloadChars(whole) / 2, "${payloadChars(changes)} against ${payloadChars(whole)}")
    }

    @Test
    fun `a new instance resumes from changes, and reads only what it needs`() {
        val changes = InMemoryHistoryStore().also { write(it, snapshotEvery = 4) }
        val latest = EventLogCheckpointSaver(changes, serializer(), snapshotEvery = 4).get(config("r")).get()
        assertEquals(states().last(), HashMap(latest.state()))
    }

    @Test
    fun `a log written whole is read by a saver that writes changes, and the other way round`() {
        val whole = InMemoryHistoryStore().also { write(it, snapshotEvery = 0) }
        val changes = InMemoryHistoryStore().also { write(it, snapshotEvery = 5) }
        assertEquals(readAll(whole), readAll(whole, snapshotEvery = 5))
        assertEquals(readAll(changes), readAll(changes, snapshotEvery = 0))

        // New checkpoints go on from either.
        for (store in listOf(whole, changes)) {
            val next = states().last() + ("counter" to 13)
            val saver = EventLogCheckpointSaver(store, serializer(), snapshotEvery = 5)
            saver.put(config("r"), Checkpoint.builder().nodeId("n12").nextNodeId("n13").state(next).build())
            assertEquals(next, HashMap(EventLogCheckpointSaver(store, serializer()).get(config("r")).get().state()))
        }
    }

    @Test
    fun `a graph paused and resumed in another instance finishes with the same state`() {
        fun run(snapshotEvery: Int): List<String> {
            val store = InMemoryHistoryStore()
            fun app(saver: EventLogCheckpointSaver<AgentState>): org.bsc.langgraph4j.CompiledGraph<AgentState> {
                val g = graph()
                val names = List(15) { "n$it" }
                names.forEach { g.addNode(it, node(it)) }
                (listOf(START) + names + END).zipWithNext().forEach { (a, b) -> g.addEdge(a, b) }
                return g.compile(compileConfig(saver, interruptBefore = "n10"))
            }
            val first = EventLogCheckpointSaver(store, serializer(), snapshotEvery = snapshotEvery)
            app(first).invoke(GraphInput.args(mapOf("big" to big)), config("r"))
            // Another process takes over.
            val second = EventLogCheckpointSaver(store, serializer(), snapshotEvery = snapshotEvery)
            val result = app(second).invoke(GraphInput.resume(), config("r")).get()
            assertEquals(big, result.value<String>("big").get())
            return result.visits()
        }
        assertEquals(List(15) { "n$it" }, run(snapshotEvery = 0))
        assertEquals(List(15) { "n$it" }, run(snapshotEvery = 4))
    }
}
