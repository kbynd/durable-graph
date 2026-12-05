package durable.testkit

import durable.BlobCorruptException
import durable.BlobInfo
import durable.BlobMissingException
import durable.BlobOffloadingStore
import durable.BlobStore
import durable.ConcurrencyException
import durable.ErasableStore
import durable.HeadReading
import durable.HistoryStore
import durable.InMemoryBlobStore
import durable.InMemoryHistoryStore
import durable.Kind
import durable.LogErasedException
import durable.Metric
import durable.NewEvent
import durable.RunCatalog
import durable.Telemetry
import durable.WorkflowEvent
import java.time.Duration
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicLong
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** A blob store that remembers what was asked of it, and can be told to fail. */
class WatchedBlobs : BlobStore {
    val clock = AtomicLong(1_000_000)
    val inner: BlobStore = InMemoryBlobStore { clock.get() }
    val gets = ConcurrentLinkedQueue<String>()
    @Volatile var failPuts = false
    @Volatile var failDeletes = false

    override fun put(key: String, bytes: ByteArray) {
        check(!failPuts) { "the blob store is down" }
        inner.put(key, bytes)
    }
    override fun get(key: String): ByteArray? = inner.get(key).also { gets += key }
    override fun delete(key: String) {
        check(!failDeletes) { "the blob store is down" }
        inner.delete(key)
    }
    override fun list(prefix: String): List<BlobInfo> = inner.list(prefix)
    fun keys() = inner.list("").map { it.key }.toSet()
}

/** A log that can lose the answer to an append that was written, or fail one that was not. */
class FlakyLog(val inner: InMemoryHistoryStore = InMemoryHistoryStore()) : ErasableStore by inner, RunCatalog by inner, HeadReading by inner {
    @Volatile var failAfterWriting: RuntimeException? = null
    @Volatile var failBeforeWriting: RuntimeException? = null
    @Volatile var afterErase: (() -> Unit)? = null
    override fun erase(logId: String, forever: Boolean, ifNextSeq: Long?): Boolean =
        inner.erase(logId, forever, ifNextSeq).also { if (it) afterErase?.invoke() }
    override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
        failBeforeWriting?.let { throw it }
        val next = inner.append(runId, expectedNextSeq, events)
        failAfterWriting?.let { throw it }
        return next
    }
}

class BlobOffloadingStoreTest {
    private val blobs = WatchedBlobs()
    private val log = FlakyLog()
    private val telemetry = RecordingTelemetry()
    private val store = BlobOffloadingStore(log, blobs, threshold = 1_000, clock = { blobs.clock.get() }, telemetry = telemetry)

    private val big = "é漢🚀".repeat(500)
    private fun signal(payload: String?) = NewEvent(Kind.SIGNAL, payload = payload)
    private fun stored(run: String) = log.inner.read(run).map { it.payload }
    private fun payloads(run: String) = store.read(run).map { it.payload }

    @Test
    fun `a large payload is kept in the blob store and comes back whole`() {
        store.append("r", 0, listOf(signal(big), signal("small"), signal(null), signal("")))

        assertEquals(listOf(big, "small", null, ""), payloads("r"))
        val inLog = stored("r")
        assertTrue(inLog[0]!!.length < 1_000, "the log holds a reference, not the payload")
        assertEquals(listOf("small", null, ""), inLog.drop(1))
        assertEquals(1, blobs.keys().size)
    }

    @Test
    fun `latest, and reading from a place, give whole payloads`() {
        store.append("r", 0, listOf(NewEvent(Kind.SNAPSHOT, payload = big), signal(big + "2")))
        assertEquals(big, store.latest("r", Kind.SNAPSHOT)?.payload)
        assertEquals(listOf(big + "2"), store.read("r", 1).map { it.payload })
        assertEquals(listOf(big), store.read("r", 0, 1).map { it.payload })
    }

    @Test
    fun `the blob keys do not say whose they are`() {
        store.append("user-4711-conversation", 0, listOf(signal(big)))
        assertTrue(blobs.keys().none { "4711" in it || "user" in it })
    }

    @Test
    fun `a payload just under the threshold stays in the log`() {
        store.append("r", 0, listOf(signal("x".repeat(999)), signal("x".repeat(1_000))))
        assertEquals(setOf("x".repeat(999)), setOf(stored("r")[0]))
        assertEquals(1, blobs.keys().size)
    }

    @Test
    fun `a payload that looks like a reference is not taken for one`() {
        val lookalike = "blob1\nab/cd\n5\n00\nhello"
        store.append("r", 0, listOf(signal(lookalike), signal("blob1\n")))
        assertEquals(listOf(lookalike, "blob1\n"), payloads("r"))
        assertEquals(2, blobs.keys().size)
    }

    @Test
    fun `reading heads fetches no blob, and gives what the log's own store would`() {
        val plain = InMemoryHistoryStore()
        val events = listOf(signal(big), signal("short"), signal("é".repeat(400)), signal(null))
        store.append("r", 0, events)
        plain.append("r", 0, events)
        blobs.gets.clear()

        assertEquals(plain.readHeads("r", 300).map { it.payload }, store.readHeads("r", 300).map { it.payload })
        assertEquals(plain.readHeads("r", 7).map { it.payload }, store.readHeads("r", 7).map { it.payload })
        assertEquals(emptyList(), blobs.gets.toList(), "no blob was needed for a head of 300 or fewer")

        assertEquals(plain.readHeads("r", 800).map { it.payload }, store.readHeads("r", 800).map { it.payload })
        assertEquals(1, blobs.gets.size, "a longer head needs the blob")
    }

    @Test
    fun `a crash between the upload and the append leaves no reference to nothing`() {
        // The answer is lost, but the append had been written: the reference must still work.
        log.failAfterWriting = RuntimeException("connection lost after commit")
        assertFailsWith<RuntimeException> { store.append("r", 0, listOf(signal(big))) }
        log.failAfterWriting = null
        assertEquals(listOf(big), payloads("r"))
    }

    @Test
    fun `a blob whose append was not written is an orphan, and is removed`() {
        log.failBeforeWriting = RuntimeException("process died before the append")
        assertFailsWith<RuntimeException> { store.append("r", 0, listOf(signal(big), signal(big + "x"))) }
        log.failBeforeWriting = null
        assertEquals(emptyList(), payloads("r"))
        assertEquals(2, blobs.keys().size, "a failure that may have been a commit keeps the blobs")

        store.append("r", 0, listOf(signal(big + "y")))
        blobs.clock.addAndGet(5_000)
        assertEquals(0, store.removeOrphans("r", Duration.ofSeconds(10)), "too young to be sure")
        assertEquals(2, store.removeOrphans("r", Duration.ofSeconds(1)))
        assertEquals(listOf(big + "y"), payloads("r"), "what the log refers to stays")
        assertEquals(1, blobs.keys().size)
    }

    @Test
    fun `an append that loses to another takes its blobs back`() {
        store.append("r", 0, listOf(signal("first")))
        assertFailsWith<ConcurrencyException> { store.append("r", 0, listOf(signal(big))) }
        assertEquals(emptySet(), blobs.keys())
    }

    @Test
    fun `an append to an erased log takes its blobs back`() {
        store.erase("r")
        assertFailsWith<LogErasedException> { store.append("r", 0, listOf(signal(big))) }
        assertEquals(emptySet(), blobs.keys())
    }

    @Test
    fun `a blob store that is down fails the append and leaves nothing`() {
        store.append("r", 0, listOf(signal("first")))
        blobs.failPuts = true
        assertFailsWith<IllegalStateException> { store.append("r", 1, listOf(signal(big))) }
        assertEquals(1L, store.nextSeq("r"))
    }

    @Test
    fun `erasing a run erases its blobs, and those of its subgraphs, and no others`() {
        store.append("r", 0, listOf(signal(big)))
        store.append("r_subgraph_s", 0, listOf(signal(big + "1")))
        store.append("r2", 0, listOf(signal(big + "2")))
        store.append("other", 0, listOf(signal(big + "3")))
        assertEquals(4, blobs.keys().size)

        assertTrue(store.erase("r"))

        assertEquals(2, blobs.keys().size)
        assertEquals(listOf(big + "2"), payloads("r2"))
        assertEquals(listOf(big + "3"), payloads("other"))
        assertEquals(emptyList(), payloads("r"))
    }

    @Test
    fun `erasing a subgraph's log alone takes only its own blobs`() {
        store.append("r", 0, listOf(signal(big)))
        store.append("r_subgraph_s", 0, listOf(signal(big + "1")))
        store.erase("r_subgraph_s")
        assertEquals(listOf(big), payloads("r"))
        assertEquals(1, blobs.keys().size)
    }

    @Test
    fun `an erasure that could not delete the blobs finishes when it is repeated`() {
        store.append("r", 0, listOf(signal(big), signal(big + "1")))
        blobs.failDeletes = true
        assertFailsWith<IllegalStateException> { store.erase("r") }
        assertEquals(emptyList(), stored("r"), "the log is already gone")
        assertEquals(2, blobs.keys().size)

        blobs.failDeletes = false
        assertTrue(store.erase("r", ifNextSeq = 0))
        assertEquals(emptySet(), blobs.keys())
    }

    @Test
    fun `what a writer adds while a shared log is being erased is not taken with it`() {
        store.append("shared", 0, listOf(signal(big)))
        // A writer gets in just after the log is emptied, as one may when it is not erased for ever.
        log.afterErase = { store.append("shared", 0, listOf(signal(big + "new"))) }
        assertTrue(store.erase("shared", forever = false))
        log.afterErase = null
        assertEquals(listOf(big + "new"), payloads("shared"))
    }

    @Test
    fun `an erasure that is refused takes nothing`() {
        store.append("r", 0, listOf(signal(big)))
        assertFalse(store.erase("r", ifNextSeq = 7))
        assertEquals(1, blobs.keys().size)
        assertEquals(listOf(big), payloads("r"))
    }

    @Test
    fun `a shared log erased not for ever keeps what is written after`() {
        store.append("shared", 0, listOf(signal(big)))
        assertTrue(store.erase("shared", forever = false))
        store.append("shared", 0, listOf(signal(big + "again")))
        assertEquals(listOf(big + "again"), payloads("shared"))
        assertEquals(1, blobs.keys().size)
    }

    @Test
    fun `a payload whose blob is gone says so`() {
        store.append("r", 0, listOf(signal(big)))
        blobs.inner.delete(blobs.keys().single())
        assertFailsWith<BlobMissingException> { store.read("r") }
    }

    @Test
    fun `a blob that was changed is not believed`() {
        store.append("r", 0, listOf(signal(big)))
        val key = blobs.keys().single()
        blobs.inner.put(key, big.replace('é', 'e').toByteArray())
        assertFailsWith<BlobCorruptException> { store.read("r") }
        blobs.inner.put(key, big.dropLast(1).toByteArray())
        assertFailsWith<BlobCorruptException> { store.read("r") }
    }

    @Test
    fun `offloads are counted and sized`() {
        store.append("r", 0, listOf(signal(big), signal("small")))
        assertEquals(1L, telemetry.total(Metric.BLOBS_OFFLOADED))
        assertEquals(listOf(big.toByteArray().size.toDouble()), telemetry.values(Metric.BLOB_BYTES))
    }

    @Test
    fun `a threshold smaller than a reference is refused`() {
        assertFailsWith<IllegalArgumentException> { BlobOffloadingStore(FlakyLog(), blobs, threshold = 999) }
    }

    @Test
    fun `text a database cannot hold is refused before anything is uploaded`() {
        assertFailsWith<IllegalArgumentException> { store.append("r", 0, listOf(signal(big + "\u0000"))) }
        assertEquals(emptySet(), blobs.keys())
    }
}
