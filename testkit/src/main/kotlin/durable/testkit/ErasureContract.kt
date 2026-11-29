package durable.testkit

import durable.ConcurrencyException
import durable.ErasableStore
import durable.Kind
import durable.LogErasedException
import durable.NewEvent
import durable.RunCatalog
import durable.appendRetrying
import java.util.concurrent.Callable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** What every [ErasableStore] must also do. */
abstract class ErasureContract {
    /** A store with no events in it, which is also a [RunCatalog]. */
    protected abstract fun newStore(): ErasableStore

    private val store by lazy { newStore() }

    private val event = listOf(NewEvent(Kind.SIGNAL, payload = "x"))

    private fun write(vararg ids: String) = ids.forEach { store.append(it, store.nextSeq(it), event) }

    private fun ids() = (store as RunCatalog).runIds("").toSet()

    @Test
    fun `an erased log is gone, and cannot be written again`() {
        write("r", "r", "other")
        assertTrue(store.erase("r"))

        assertEquals(emptyList(), store.read("r"))
        assertEquals(0L, store.nextSeq("r"))
        assertEquals(setOf("other"), ids())
        for (position in listOf(0L, 2L)) {
            assertFailsWith<LogErasedException> { store.append("r", position, event) }
        }
        assertFailsWith<LogErasedException> { store.appendRetrying("r", event) }
        assertTrue(store.erase("r"), "erasing again is harmless")
        write("other")
    }

    @Test
    fun `an unknown log can be erased, which keeps it from being written`() {
        assertTrue(store.erase("later"))
        assertFailsWith<LogErasedException> { store.append("later", 0, event) }
    }

    @Test
    fun `a log erased but not for ever can be used again`() {
        write("shared", "shared")
        assertTrue(store.erase("shared", forever = false))
        assertEquals(emptyList(), store.read("shared"))
        assertEquals(1L, store.append("shared", 0, event))
    }

    @Test
    fun `a conditional erasure refuses a log that has moved on`() {
        write("r", "r")
        assertFalse(store.erase("r", ifNextSeq = 1))
        assertEquals(2, store.read("r").size)
        write("r")
        assertFalse(store.erase("never", ifNextSeq = 1))
        write("never")
        assertTrue(store.erase("r", ifNextSeq = 3))
        assertEquals(emptyList(), store.read("r"))
    }

    @Test
    fun `a run takes its subgraph logs with it, and nothing else`() {
        val family = listOf("a_b%", "a_b%_subgraph_x", "a_b%_subgraph_x_subgraph_y")
        // Ids that a careless prefix or pattern would catch.
        val others = listOf("a_b%2", "a_b%_other", "axb%_subgraph_x", "a_b%Xsubgraph_x", "a_b%0_subgraph_x")
        write(*(family + others).toTypedArray())

        assertTrue(store.erase("a_b%"))

        assertEquals(others.toSet(), ids())
        for (id in family + "a_b%_subgraph_new") assertFailsWith<LogErasedException>(id) { store.append(id, 0, event) }
        others.forEach { write(it) }
    }

    @Test
    fun `session logs are not taken for subgraphs`() {
        write("adk/session/a/u/s", "adk/session/a/u/s_subgraph_x")
        store.erase("adk/session/a/u/s")
        assertEquals(setOf("adk/session/a/u/s_subgraph_x"), ids())
        write("adk/session/a/u/s_subgraph_x")
    }

    @Test
    fun `no writer gets an event past an erasure`() {
        val pool = Executors.newFixedThreadPool(8)
        try {
            repeat(30) { round ->
                val run = "race-$round"
                write(run)
                val started = CountDownLatch(4)
                val writers = (0 until 6).map { writer ->
                    pool.submit(
                        Callable {
                            val id = if (writer % 2 == 0) run else "${run}_subgraph_$writer"
                            started.countDown()
                            repeat(200) {
                                try {
                                    store.append(id, store.nextSeq(id), event)
                                } catch (e: LogErasedException) {
                                    return@Callable
                                } catch (e: ConcurrencyException) {
                                    // Another writer was first.
                                }
                            }
                        },
                    )
                }
                started.await()
                Thread.sleep(round % 5L)
                store.erase(run)
                writers.forEach { it.get() }
                assertEquals(emptyList(), ids().filter { it == run || it.startsWith("${run}_") }, run)
            }
        } finally {
            pool.shutdownNow()
        }
    }
}
