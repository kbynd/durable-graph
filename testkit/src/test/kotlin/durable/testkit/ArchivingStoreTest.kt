package durable.testkit

import durable.ArchiveCorruptException
import durable.ArchiveMissingException
import durable.ArchiveOutcome
import durable.ArchivableStore
import durable.ArchivingStore
import durable.BlobOffloadingStore
import durable.ConcurrencyException
import durable.InMemoryHistoryStore
import durable.Kind
import durable.LogArchivedException
import durable.Metric
import durable.NewEvent
import durable.appendRetrying
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** A log whose swap can be made to fail, as it does when the process dies after the upload. */
class CollapseFlaky(val inner: InMemoryHistoryStore = InMemoryHistoryStore()) :
    ArchivableStore by inner, durable.RunCatalog by inner, durable.HeadReading by inner {
    @Volatile var failCollapse = false
    val collapses = AtomicInteger()
    override fun collapse(logId: String, ifNextSeq: Long, marker: NewEvent): Boolean {
        check(!failCollapse) { "the process died before the swap" }
        collapses.incrementAndGet()
        return inner.collapse(logId, ifNextSeq, marker)
    }
}

class ArchivingStoreTest {
    private val blobs = WatchedBlobs()
    private val log = CollapseFlaky()
    private val telemetry = RecordingTelemetry()
    private val store = ArchivingStore(log, blobs, telemetry = telemetry)

    private val events = listOf(
        NewEvent(Kind.RUN_STARTED),
        NewEvent(Kind.NODE_COMPLETED, node = "a node", parents = listOf(0), payload = "line\nline\ttab é 漢 🚀", conversational = true),
        NewEvent(Kind.CHECKPOINT_SAVED, node = "b", parents = listOf(0, 1), payload = "x".repeat(300_000)),
        NewEvent(Kind.SIGNAL, payload = ""),
        NewEvent(Kind.SIGNAL, payload = null),
        NewEvent(Kind.CHECKPOINT_SAVED, payload = "last é".repeat(100)),
    )

    private fun fill(run: String = "r") = store.append(run, 0, events)

    private fun everything(run: String = "r") = store.read(run)

    @Test
    fun `an archived log reads as it did`() {
        fill()
        val before = everything()
        val headsBefore = store.readHeads("r", 7)
        val latestBefore = store.latest("r", Kind.CHECKPOINT_SAVED)

        assertEquals(ArchiveOutcome.ARCHIVED, store.archive("r"))

        assertEquals(1, log.inner.read("r").size, "the database holds only the marker")
        assertEquals(before, everything())
        assertEquals(6L, store.nextSeq("r"))
        assertEquals(headsBefore, store.readHeads("r", 7))
        assertEquals(latestBefore, store.latest("r", Kind.CHECKPOINT_SAVED))
        assertEquals(before.drop(2), store.read("r", 2))
        assertEquals(before.drop(2).take(2), store.read("r", 2, 2))
        assertEquals(before.take(1), store.read("r", 0, 1))
        assertEquals(emptyList(), store.read("r", 6))
        assertEquals(emptyList(), store.read("r", 50))
        assertNull(store.latest("r", Kind.EFFECT))
        assertEquals(listOf(5L), listOf(store.latest("r", Kind.CHECKPOINT_SAVED)!!.seq))
        assertEquals(1L, telemetry.total(Metric.LOGS_ARCHIVED))
    }

    @Test
    fun `a log of one event is archived and read too`() {
        store.append("one", 0, listOf(NewEvent(Kind.RUN_STARTED, payload = "only")))
        assertEquals(ArchiveOutcome.ARCHIVED, store.archive("one"))
        assertEquals(1L, store.nextSeq("one"))
        assertEquals(listOf(Kind.RUN_STARTED), store.read("one").map { it.kind })
        assertEquals("only", store.read("one").single().payload)
        assertFailsWith<LogArchivedException> { store.append("one", 1, listOf(NewEvent(Kind.SIGNAL))) }
    }

    @Test
    fun `nothing can be appended to an archived log, whatever the writer saw`() {
        fill()
        store.archive("r")
        for (seq in listOf(0L, 1L, 6L, 7L)) {
            assertFailsWith<ConcurrencyException>("at $seq") { store.append("r", seq, listOf(NewEvent(Kind.SIGNAL))) }
        }
        assertFailsWith<LogArchivedException> { store.append("r", 6, listOf(NewEvent(Kind.SIGNAL))) }
        assertFailsWith<LogArchivedException> { store.append("r", 1, listOf(NewEvent(Kind.SIGNAL))) }
        assertFailsWith<LogArchivedException> { store.appendRetrying("r", listOf(NewEvent(Kind.SIGNAL))) }
        assertEquals(6, everything().size)
    }

    @Test
    fun `an empty log, an archived one and one that moved are told apart`() {
        assertEquals(ArchiveOutcome.EMPTY, store.archive("none"))
        fill()
        assertEquals(ArchiveOutcome.CHANGED, store.archive("r", ifNextSeq = 5))
        assertEquals(6L, log.inner.nextSeq("r"), "left alone")
        assertEquals(ArchiveOutcome.ARCHIVED, store.archive("r", ifNextSeq = 6))
        assertEquals(ArchiveOutcome.ALREADY, store.archive("r"))
        assertEquals(ArchiveOutcome.ALREADY, store.archive("r", ifNextSeq = 6))
        assertEquals(1, log.collapses.get())
        assertEquals(1, blobs.keys().size)
    }

    @Test
    fun `a crash between the upload and the swap loses nothing, and the repeat replaces the upload`() {
        fill()
        log.failCollapse = true
        assertFailsWith<IllegalStateException> { store.archive("r") }
        assertEquals(6, log.inner.read("r").size, "the log is as it was")
        assertEquals(1, blobs.keys().size, "an archive nothing refers to")

        log.failCollapse = false
        assertEquals(ArchiveOutcome.ARCHIVED, store.archive("r"))
        assertEquals(1, blobs.keys().size, "the same key: no second copy")
        assertEquals(6, everything().size)
    }

    @Test
    fun `a log written to after it was read for archiving is not archived`() {
        fill()
        // Written between the read and the swap: the swap refuses.
        val racing = object : ArchivableStore by log, durable.RunCatalog by log, durable.HeadReading by log {
            override fun collapse(logId: String, ifNextSeq: Long, marker: NewEvent): Boolean {
                log.inner.append(logId, ifNextSeq, listOf(NewEvent(Kind.SIGNAL)))
                return log.collapse(logId, ifNextSeq, marker)
            }
        }
        assertEquals(ArchiveOutcome.CHANGED, ArchivingStore(racing, blobs).archive("r"))
        assertEquals(7L, log.inner.nextSeq("r"))
        assertEquals(7, store.read("r").size)
    }

    @Test
    fun `a run is archived with its subgraphs, and other runs are not`() {
        fill("r")
        fill("r_subgraph_s")
        fill("r2")
        assertEquals(ArchiveOutcome.ARCHIVED, store.archiveRun("r"))
        assertEquals(1, log.inner.read("r").size)
        assertEquals(1, log.inner.read("r_subgraph_s").size)
        assertEquals(6, log.inner.read("r2").size)
        assertEquals(6, store.read("r_subgraph_s").size)
        assertEquals(2, blobs.keys().size)
    }

    @Test
    fun `erasing a run erases its archives, those of its subgraphs, and no others`() {
        fill("r"); fill("r_subgraph_s"); fill("r2"); fill("other")
        listOf("r", "r2", "other").forEach { store.archiveRun(it) }
        assertEquals(4, blobs.keys().size)

        assertTrue(store.erase("r"))

        assertEquals(2, blobs.keys().size)
        assertEquals(emptyList(), store.read("r"))
        assertEquals(emptyList(), store.read("r_subgraph_s"))
        assertEquals(6, store.read("r2").size)
        assertEquals(6, store.read("other").size)
    }

    @Test
    fun `erasing at the position the log reads at works for an archived log, and a wrong one is refused`() {
        fill()
        store.archive("r")
        assertFalse(store.erase("r", ifNextSeq = 1), "the log reads as 6 long, not as its marker")
        assertEquals(1, blobs.keys().size)
        assertTrue(store.erase("r", ifNextSeq = 6))
        assertEquals(emptySet(), blobs.keys())
        assertEquals(0L, store.nextSeq("r"))
    }

    @Test
    fun `an erasure that could not delete the archive finishes when repeated`() {
        fill()
        store.archive("r")
        blobs.failDeletes = true
        assertFailsWith<IllegalStateException> { store.erase("r") }
        assertEquals(1, blobs.keys().size)
        blobs.failDeletes = false
        assertTrue(store.erase("r", ifNextSeq = 0))
        assertEquals(emptySet(), blobs.keys())
    }

    @Test
    fun `an archive that is gone or changed is not read as the log`() {
        fill()
        store.archive("r")
        val key = blobs.keys().single()
        val good = blobs.inner.get(key)!!
        val fresh = ArchivingStore(log, blobs)

        blobs.inner.put(key, good.copyOf().also { it[it.size - 3] = (it[it.size - 3] + 1).toByte() })
        assertFailsWith<ArchiveCorruptException> { fresh.read("r") }
        blobs.inner.delete(key)
        assertFailsWith<ArchiveMissingException> { fresh.read("r") }
        blobs.inner.put(key, good)
        assertEquals(6, fresh.read("r").size)
    }

    @Test
    fun `an archived log is loaded once, then read from memory, and the cache is bounded`() {
        fill("a"); fill("b"); fill("c")
        listOf("a", "b", "c").forEach { store.archive(it) }
        val small = ArchivingStore(log, blobs, cacheSize = 2, telemetry = telemetry)
        blobs.gets.clear()
        repeat(3) { small.read("a"); small.latest("a", Kind.SIGNAL); small.readHeads("a", 5) }
        assertEquals(1, blobs.gets.size)
        small.read("b"); small.read("c")
        blobs.gets.clear()
        small.read("a")
        assertEquals(1, blobs.gets.size, "a was pushed out")
        assertTrue(telemetry.total(Metric.ARCHIVE_LOADS) >= 4)
    }

    @Test
    fun `under a blob offloading store the archive holds references, and both are erased together`() {
        val payloads = InMemoryHistoryStore()
        val offloadBlobs = WatchedBlobs()
        val stack = BlobOffloadingStore(ArchivingStore(payloads, blobs), offloadBlobs, threshold = 1_000)
        val big = "é漢".repeat(2_000)
        stack.append("r", 0, listOf(NewEvent(Kind.SIGNAL, payload = big), NewEvent(Kind.SIGNAL, payload = "small")))
        ArchivingStore(payloads, blobs).archive("r")

        assertEquals(listOf(big, "small"), stack.read("r").map { it.payload })
        assertTrue(blobs.inner.get(blobs.keys().single())!!.size < 2_000, "the archive holds a reference, not the payload")
        assertEquals(1, offloadBlobs.keys().size)

        assertTrue(stack.erase("r"))
        assertEquals(emptySet(), blobs.keys())
        assertEquals(emptySet(), offloadBlobs.keys())
    }

    @Test
    fun `a log erased not for ever, such as a shared one, can start again`() {
        fill()
        store.archive("r")
        assertTrue(store.erase("r", forever = false))
        assertEquals(1L, store.append("r", 0, listOf(NewEvent(Kind.SIGNAL))))
        assertEquals(1, everything().size)
    }
}
