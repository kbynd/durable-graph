package durable.testkit

import durable.ConcurrencyException
import durable.HeadReading
import durable.HistoryStore
import durable.Kind
import durable.NewEvent
import durable.RunCatalog
import durable.SCHEMA_VERSION
import durable.appendRetrying
import java.util.concurrent.Callable
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

/** What every [HistoryStore] must do. Extend it once per store. */
abstract class HistoryStoreContract {
    /** A store with no events in it. */
    protected abstract fun newStore(): HistoryStore

    private val store by lazy { newStore() }

    private fun signal(payload: String? = null) = NewEvent(Kind.SIGNAL, payload = payload)

    private fun payloads(runId: String) = store.read(runId).map { it.payload }

    @Test
    fun `an unknown run is empty`() {
        assertEquals(0L, store.nextSeq("none"))
        assertEquals(emptyList(), store.read("none"))
        assertNull(store.latest("none", Kind.SIGNAL))
    }

    @Test
    fun `every field is stored`() {
        val written = listOf(
            NewEvent(Kind.RUN_STARTED),
            NewEvent(Kind.NODE_COMPLETED, node = "a node", parents = listOf(0), payload = "", conversational = true),
            NewEvent(Kind.NODE_FAILED, node = "b", parents = listOf(0, 1), payload = "line\nline\ttab 'quote' \\ é 漢 🚀"),
            NewEvent(Kind.SIGNAL, payload = "x".repeat(2_000_000)),
        )
        assertEquals(4L, store.append("r", 0, written))

        val read = store.read("r")
        assertEquals(written, read.map { NewEvent(it.kind, it.node, it.parents, it.payload, it.conversational) })
        assertEquals(listOf(0L, 1L, 2L, 3L), read.map { it.seq })
        assertEquals(setOf("r"), read.map { it.runId }.toSet())
        assertEquals(setOf(SCHEMA_VERSION), read.map { it.schemaVersion }.toSet())
    }

    @Test
    fun `text a database cannot hold is refused by every store`() {
        for (bad in listOf("nul \u0000", "half a pair \uD800", "\uDC00")) {
            assertFailsWith<IllegalArgumentException> { store.append("r", 0, listOf(signal(bad))) }
            assertFailsWith<IllegalArgumentException> { store.append("r", 0, listOf(NewEvent(Kind.SIGNAL, node = bad))) }
        }
        assertFailsWith<IllegalArgumentException> { store.append("bad\u0000run", 0, listOf(signal())) }
        assertEquals(0L, store.nextSeq("r"))
    }

    @Test
    fun `a stale or premature append is rejected and writes nothing`() {
        store.append("r", 0, listOf(signal("a"), signal("b")))
        for (expected in listOf(0L, 1L, 3L)) {
            assertFailsWith<ConcurrencyException> { store.append("r", expected, listOf(signal("x"), signal("y"))) }
        }
        assertEquals(listOf<String?>("a", "b"), payloads("r"))
        assertEquals(3L, store.append("r", 2, listOf(signal("c"))))
    }

    @Test
    fun `a batch with one bad event writes none of it`() {
        assertFailsWith<IllegalArgumentException> { store.append("r", 0, listOf(signal("ok"), signal("\u0000"))) }
        assertEquals(emptyList(), payloads("r"))
    }

    @Test
    fun `an empty batch only checks the position`() {
        assertEquals(0L, store.append("r", 0, emptyList()))
        assertFailsWith<ConcurrencyException> { store.append("r", 1, emptyList()) }
    }

    @Test
    fun `reads are ordered and honour from and limit`() {
        store.append("r", 0, (0..9).map { signal("$it") })
        assertEquals(listOf<String?>("7", "8", "9"), store.read("r", fromSeq = 7).map { it.payload })
        assertEquals(listOf<String?>("2", "3"), store.read("r", fromSeq = 2, limit = 2).map { it.payload })
        assertEquals(emptyList(), store.read("r", fromSeq = 10))
    }

    @Test
    fun `latest finds the newest event of a kind`() {
        store.append("r", 0, listOf(NewEvent(Kind.SNAPSHOT, payload = "1"), signal(), NewEvent(Kind.SNAPSHOT, payload = "2")))
        store.append("r", 3, listOf(signal()))
        assertEquals("2", store.latest("r", Kind.SNAPSHOT)?.payload)
        assertNull(store.latest("r", Kind.TIMER_FIRED))
    }

    @Test
    fun `runs are independent`() {
        store.append("a", 0, listOf(signal("a")))
        store.append("b", 0, listOf(signal("b")))
        assertEquals(listOf<String?>("a"), payloads("a"))
        assertEquals(1L, store.nextSeq("b"))
    }

    @Test
    fun `of writers racing for one position, exactly one wins`() {
        val outcomes = race(20) { writer ->
            runCatching { store.append("r", 0, listOf(signal("$writer-1"), signal("$writer-2"))) }
        }
        assertEquals(1, outcomes.count { it.isSuccess })
        outcomes.mapNotNull { it.exceptionOrNull() }.forEach { assertEquals(ConcurrencyException::class, it::class) }
        val winner = payloads("r").first()!!.substringBefore('-')
        assertEquals(listOf<String?>("$winner-1", "$winner-2"), payloads("r"))
    }

    @Test
    fun `a hundred concurrent writers leave contiguous seqs and whole batches`() {
        race(100) { writer ->
            store.appendRetrying("r", listOf(signal("$writer"), signal("$writer")), attempts = 1_000)
        }
        val events = store.read("r")
        assertEquals((0L until 200L).toList(), events.map { it.seq })
        val batches = events.map { it.payload!! }.chunked(2)
        assertEquals(true, batches.all { it[0] == it[1] })
        assertEquals(100, batches.map { it[0] }.toSet().size)
    }

    @Test
    fun `run ids are listed by prefix, taken literally`() {
        val catalog = store as? RunCatalog ?: return
        for (id in listOf("a/1", "a/2", "a_3", "a%4", "b/1")) store.append(id, 0, listOf(signal()))
        store.read("a/never-written")

        assertEquals(listOf("a/1", "a/2"), catalog.runIds("a/"))
        assertEquals(listOf("a_3"), catalog.runIds("a_"))
        assertEquals(listOf("a%4"), catalog.runIds("a%"))
        assertEquals(5, catalog.runIds("").size)
    }

    @Test
    fun `heads are the same events with their payloads cut short`() {
        val heads = store as? HeadReading ?: return
        val long = "é🚀x".repeat(500)
        store.append(
            "r", 0,
            listOf(
                NewEvent(Kind.NODE_COMPLETED, node = "n", parents = listOf(0), payload = long, conversational = true),
                NewEvent(Kind.SIGNAL),
                NewEvent(Kind.SIGNAL, payload = "short"),
            ),
        )

        val read = heads.readHeads("r", 7)

        val whole = store.read("r")
        // Length counts code points, so an emoji is never cut in half.
        assertEquals(whole.map { it.copy(payload = it.payload?.let { p -> p.substring(0, p.offsetByCodePoints(0, minOf(7, p.codePointCount(0, p.length)))) }) }, read)
        assertEquals(emptyList(), heads.readHeads("none", 7))
    }

    private fun <T> race(writers: Int, work: (Int) -> T): List<T> {
        val executor = Executors.newFixedThreadPool(writers)
        val start = CyclicBarrier(writers)
        try {
            return executor.invokeAll((0 until writers).map { n -> Callable { start.await(); work(n) } }).map { it.get() }
        } finally {
            executor.shutdown()
        }
    }
}
