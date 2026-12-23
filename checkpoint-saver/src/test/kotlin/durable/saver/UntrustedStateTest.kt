package durable.saver

import durable.InMemoryHistoryStore
import org.bsc.langgraph4j.checkpoint.Checkpoint
import java.io.Serializable
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * Stands for any class on the classpath whose deserialization does something. A real attack
 * uses a gadget from a library; this one only sets a flag when it is read back.
 */
class Tripwire : Serializable {
    private fun readObject(stream: java.io.ObjectInputStream) {
        stream.defaultReadObject()
        tripped.set(true)
    }

    companion object {
        val tripped = AtomicBoolean()
    }
}

/**
 * The log is trusted input: whoever can append to it chooses what is deserialized when a run
 * resumes. This writes a state holding a class that the graph never uses, as someone with
 * write access to the table could, and reads it back as a worker would.
 */
class UntrustedStateTest {
    @Test
    fun `a stored state naming a class the graph never uses is not instantiated`() {
        val log = InMemoryHistoryStore()
        saver(log).put(
            config("r"),
            Checkpoint.builder().nodeId("n").nextNodeId("next").state(mapOf<String, Any>("x" to Tripwire())).build(),
        )
        Tripwire.tripped.set(false)

        val loaded = runCatching { saver(log).get(config("r")).get().state()["x"] }

        assertFalse(Tripwire.tripped.get(), "reading the state ran the class's readObject (loaded: $loaded)")
    }

    private fun write(log: InMemoryHistoryStore, state: Map<String, Any>) {
        saver(log).put(config("r"), Checkpoint.builder().nodeId("n").nextNodeId("next").state(state).build())
    }

    @Test
    fun `the refusal names the class and says what to do`() {
        val log = InMemoryHistoryStore()
        write(log, mapOf("x" to Tripwire()))

        val e = assertFailsWith<Exception> { saver(log).get(config("r")).get().state()["x"] }

        val message = generateSequence<Throwable>(e) { it.cause }.joinToString(" / ") { it.message.orEmpty() }
        assertContains(message, "durable.saver.Tripwire is not an allowed state class")
        assertContains(message, "allowedStateClasses")
    }

    @Test
    fun `a class listed in allowedStateClasses is read`() {
        val log = InMemoryHistoryStore()
        write(log, mapOf("x" to Tripwire()))
        Tripwire.tripped.set(false)

        for (pattern in listOf("durable.saver.Tripwire", "durable.saver.*", "durable.**")) {
            Tripwire.tripped.set(false)
            val reader = EventLogCheckpointSaver(log, serializer(), snapshotEvery = snapshotEvery, allowedStateClasses = listOf(pattern))
            assertTrue(reader.get(config("r")).get().state()["x"] is Tripwire, pattern)
            assertTrue(Tripwire.tripped.get(), "$pattern: the listed class is created")
        }
    }

    @Test
    fun `ordinary state values need no listing`() {
        val log = InMemoryHistoryStore()
        val state = mapOf<String, Any>(
            "text" to "a", "number" to 1, "long" to 2L, "double" to 1.5, "flag" to true, "list" to listOf("a", 1),
            "map" to mapOf("k" to listOf(1, 2)), "set" to setOf("a"), "when" to java.time.Instant.parse("2026-01-01T00:00:00Z"),
            "id" to java.util.UUID.fromString("00000000-0000-0000-0000-000000000001"), "big" to java.math.BigDecimal("1.50"),
            "bytes" to byteArrayOf(1, 2), "empty" to emptyList<String>(), "one" to listOf("x"),
        )
        EventLogCheckpointSaver(log, serializer(), snapshotEvery = snapshotEvery).put(
            config("r"), Checkpoint.builder().nodeId("n").nextNodeId("next").state(state).build(),
        )

        val read = EventLogCheckpointSaver(log, serializer(), snapshotEvery = snapshotEvery).get(config("r")).get().state()

        assertEquals(state.keys, read.keys)
        assertEquals(1, read["number"])
        assertEquals(java.time.Instant.parse("2026-01-01T00:00:00Z"), read["when"])
        assertEquals(listOf(1, 2), (read["map"] as Map<*, *>)["k"])
        assertEquals(listOf<Byte>(1, 2), (read["bytes"] as ByteArray).toList())
    }

    @Test
    fun `a pattern that is not a class name or package is refused when the saver is made`() {
        for (bad in listOf("", " ", "a;b", "!com.acme.*", "maxdepth=1", "com acme")) {
            assertFailsWith<IllegalArgumentException>(bad) {
                EventLogCheckpointSaver(InMemoryHistoryStore(), serializer(), allowedStateClasses = listOf(bad))
            }
        }
    }
}
