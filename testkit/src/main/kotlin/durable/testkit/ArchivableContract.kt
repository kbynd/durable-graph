package durable.testkit

import durable.ArchivableStore
import durable.Kind
import durable.LogErasedException
import durable.NewEvent
import durable.RunCatalog
import java.util.concurrent.Callable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** What every [ArchivableStore] must also do: swap a whole log for one marker. */
abstract class ArchivableContract {
    /** A store with no events in it. */
    protected abstract fun newStore(): ArchivableStore

    private val store by lazy { newStore() }

    private fun event(payload: String) = NewEvent(Kind.SIGNAL, payload = payload)
    private val marker = NewEvent(Kind.ARCHIVED, payload = "a marker")

    @Test
    fun `a log becomes its marker, alone, at seq 0`() {
        store.append("r", 0, listOf(event("a"), event("b"), event("c")))
        store.append("other", 0, listOf(event("x")))

        assertTrue(store.collapse("r", 3, marker))

        val read = store.read("r")
        assertEquals(listOf(Kind.ARCHIVED), read.map { it.kind })
        assertEquals(listOf(0L), read.map { it.seq })
        assertEquals("a marker", read.single().payload)
        assertEquals(1L, store.nextSeq("r"))
        assertEquals(listOf("x"), store.read("other").map { it.payload })
    }

    @Test
    fun `a log that moved on, an empty one and a wrong position are left as they are`() {
        store.append("r", 0, listOf(event("a"), event("b")))
        assertFalse(store.collapse("r", 1, marker))
        assertFalse(store.collapse("r", 3, marker))
        assertFalse(store.collapse("r", 0, marker))
        assertFalse(store.collapse("none", 0, marker))
        assertFalse(store.collapse("none", 2, marker))
        assertEquals(listOf("a", "b"), store.read("r").map { it.payload })
        assertEquals(0L, store.nextSeq("none"))
    }

    @Test
    fun `subgraph logs are not touched`() {
        store.append("r", 0, listOf(event("a")))
        store.append("r_subgraph_s", 0, listOf(event("sub")))
        assertTrue(store.collapse("r", 1, marker))
        assertEquals(listOf("sub"), store.read("r_subgraph_s").map { it.payload })
    }

    @Test
    fun `an erased log cannot be collapsed`() {
        store.erase("r")
        assertFailsWith<LogErasedException> { store.collapse("r", 1, marker) }
    }

    @Test
    fun `unstorable text in the marker is refused`() {
        store.append("r", 0, listOf(event("a")))
        assertFailsWith<IllegalArgumentException> { store.collapse("r", 1, NewEvent(Kind.ARCHIVED, payload = "bad\u0000")) }
        assertEquals(listOf("a"), store.read("r").map { it.payload })
    }

    @Test
    fun `a collapse and an append at the same time leave a whole log either way`() {
        val pool = Executors.newFixedThreadPool(2)
        try {
            repeat(40) { round ->
                val id = "race$round"
                store.append(id, 0, listOf(event("a"), event("b")))
                val start = CountDownLatch(1)
                val collapsed = pool.submit(Callable { start.await(); store.collapse(id, 2, marker) })
                val appended = pool.submit(Callable {
                    start.await()
                    runCatching { store.append(id, 2, listOf(event("c"))) }.isSuccess
                })
                start.countDown()
                val c = collapsed.get()
                val a = appended.get()
                val kinds = store.read(id).map { it.kind }
                assertTrue(c != a, "exactly one of them wins, round $round: collapse $c, append $a")
                assertEquals(if (c) listOf(Kind.ARCHIVED) else listOf(Kind.SIGNAL, Kind.SIGNAL, Kind.SIGNAL), kinds)
            }
        } finally {
            pool.shutdownNow()
        }
    }

    @Test
    fun `runs are still listed`() {
        store.append("r", 0, listOf(event("a")))
        store.collapse("r", 1, marker)
        assertEquals(setOf("r"), (store as RunCatalog).runIds("").toSet())
    }
}
