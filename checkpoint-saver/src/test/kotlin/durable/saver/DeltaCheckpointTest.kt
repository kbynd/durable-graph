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

/** A value whose equals says nothing: it must never be taken to be unchanged. */
class Sloppy(val text: String) : java.io.Serializable {
    override fun equals(other: Any?) = other is Sloppy
    override fun hashCode() = 1
}

/** Checkpoints stored as what changed, with a whole one every few. */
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
        EventLogCheckpointSaver(store, serializer(), snapshotEvery = snapshotEvery, allowedStateClasses = testStateClasses).list(config("r")).map { HashMap(it.state()) }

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
    fun `a whole checkpoint comes every few, and the rest are small`() {
        val changes = InMemoryHistoryStore().also { write(it, snapshotEvery = 4) }
        val formats = changes.read("r").filter { it.kind == Kind.CHECKPOINT_SAVED }.map { it.payload!!.substringBefore('\n') }

        // Whole at the start and after three changes. The eighth replaces most of its state, so it is
        // whole too, and the count starts again from it.
        val whole = setOf(0, 4, 7, 11)
        assertEquals(List(12) { if (it in whole) "cp1" else "cp2" }, formats)
        val everyWhole = InMemoryHistoryStore().also { write(it, snapshotEvery = 0) }
        assertTrue(payloadChars(changes) < payloadChars(everyWhole) / 2, "${payloadChars(changes)} against ${payloadChars(everyWhole)}")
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

    private fun formats(store: InMemoryHistoryStore) =
        store.read("r").filter { it.kind == Kind.CHECKPOINT_SAVED }.map { it.payload!!.substringBefore('\n') }

    private fun put(saver: EventLogCheckpointSaver<AgentState>, states: List<Map<String, Any>>) = states.forEachIndexed { i, state ->
        saver.put(config("r"), Checkpoint.builder().nodeId("n$i").nextNodeId("n${i + 1}").state(state).build())
    }

    @Test
    fun `a value whose equals cannot be trusted is stored every time it appears`() {
        val calm = mapOf<String, Any>("a" to "1", "b" to "2", "c" to "3", "d" to "4", "e" to "5", "f" to "6")
        val states = (1..6).map { calm + ("sloppy" to Sloppy("text $it")) }
        val store = InMemoryHistoryStore()
        put(EventLogCheckpointSaver(store, serializer(), snapshotEvery = 10), states)

        assertEquals(List(6) { "text ${6 - it}" }, readAll(store).map { (it["sloppy"] as Sloppy).text })
        assertEquals("cp1", formats(store).first())
        assertTrue(formats(store).drop(1).all { it == "cp2" }, "the calm values were not stored again: ${formats(store)}")
    }

    @Test
    fun `a state that is mostly replaced is stored whole`() {
        val states = (1..6).map { mapOf<String, Any>("a" to it, "b" to "b$it", "c" to "constant") }
        val store = InMemoryHistoryStore()
        put(EventLogCheckpointSaver(store, serializer(), snapshotEvery = 10), states)

        assertEquals(List(6) { "cp1" }, formats(store))
        assertEquals(states.reversed(), readAll(store))
    }

    @Test
    fun `values of other kinds are read back as written`() {
        val states = (1..8).map { n ->
            mapOf<String, Any>(
                "const1" to "c", "const2" to 2L, "const3" to true, "const4" to listOf(1, 2, 3), "const5" to mapOf("k" to listOf("v")),
                "list" to List(n) { mapOf("n" to it) },
                "set" to setOf(n),
                "bytes" to ByteArray(n) { it.toByte() }.toList(),
                "enum" to if (n % 2 == 0) Thread.State.NEW else Thread.State.RUNNABLE,
            )
        }
        val store = InMemoryHistoryStore()
        put(EventLogCheckpointSaver(store, serializer(), snapshotEvery = 4), states)
        assertEquals(states.reversed(), readAll(store))
    }

    @Test
    fun `a limit of one or nothing means whole states, and a negative one is refused`() {
        for (every in listOf(0, 1)) {
            val store = InMemoryHistoryStore()
            write(store, every)
            assertEquals(List(12) { "cp1" }, formats(store))
        }
        kotlin.test.assertFailsWith<IllegalArgumentException> { EventLogCheckpointSaver(InMemoryHistoryStore(), serializer(), snapshotEvery = -1) }
    }

    @Test
    fun `the count of changes goes on in another instance, so a chain never grows past the limit`() {
        val states = (1..12).map { n ->
            mapOf<String, Any>("a" to "1", "b" to "2", "c" to "3", "d" to "4", "counter" to n, "messages" to List(n) { "m$it" })
        }
        val store = InMemoryHistoryStore()
        put(EventLogCheckpointSaver(store, serializer(), snapshotEvery = 4), states.take(6))
        // Another process takes the run over, and goes on from what it reads.
        put(EventLogCheckpointSaver(store, serializer(), snapshotEvery = 4), states.drop(6))

        assertEquals(List(12) { if (it % 4 == 0) "cp1" else "cp2" }, formats(store))
        assertEquals(states.reversed(), readAll(store))
    }

    private val calm = mapOf<String, Any>("a" to "1", "b" to "2", "c" to "3", "d" to "4", "e" to "5")

    private fun roundTrip(vararg changing: Map<String, Any>) {
        val states = changing.map { calm + it }
        val store = InMemoryHistoryStore()
        put(EventLogCheckpointSaver(store, serializer(), snapshotEvery = 10), states)
        assertEquals(List(states.size - 1) { "cp2" }, formats(store).drop(1), "the others are stored as changes")
        assertEquals(states.reversed(), readAll(store))
    }

    @Test
    fun `a longer list that does not begin with the old one is read back whole`() =
        roundTrip(mapOf("list" to listOf("a", "b")), mapOf("list" to listOf("x", "y", "z")), mapOf("list" to listOf("x", "y", "z", "w")))

    @Test
    fun `a key that goes away stays gone, and one that comes back is there`() =
        roundTrip(
            mapOf("temp" to "here", "n" to 1), mapOf("temp" to "here", "n" to 2), mapOf("n" to 3), mapOf("n" to 4),
            mapOf("temp" to "again", "n" to 5),
        )

    @Test
    fun `a number that changes kind is not taken to be unchanged`() {
        val store = InMemoryHistoryStore()
        val states = listOf(mapOf<String, Any>("v" to 1), mapOf("v" to 1L), mapOf("v" to 1.0), mapOf("v" to 1)).map { calm + it }
        put(EventLogCheckpointSaver(store, serializer(), snapshotEvery = 10), states)
        assertEquals(states.reversed().map { it["v"]!!::class }, readAll(store).map { it["v"]!!::class })
    }
}
