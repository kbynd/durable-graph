package durable.testkit

import durable.ArchivePolicy
import durable.Archiver
import durable.ArchivingStore
import durable.BlobStore
import durable.Cleanup
import durable.ConversationRegistry
import durable.InMemoryBlobStore
import durable.Kind
import durable.LogArchivedException
import durable.NewEvent
import durable.Retention
import durable.RunQueue
import durable.RunStatus
import durable.Subject
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

private val DAY: Duration = Duration.ofDays(1)

/** [durable.Archiver] over one backend. The clock times the store's events and the archiver. */
abstract class ArchiverContract {
    protected class Backend(
        val raw: durable.HistoryStore,
        val registry: ConversationRegistry,
        val queue: RunQueue,
        /** An archiving store over [raw] with the given blob store. */
        val archiving: (BlobStore) -> ArchivingStore<*>,
    )

    protected abstract fun newBackend(clock: () -> Long): Backend

    private class ManualClock : Clock() {
        @Volatile
        var now: Instant = Instant.parse("2030-01-01T00:00:00Z")
        override fun instant(): Instant = now
        override fun getZone(): ZoneId = ZoneOffset.UTC
        override fun withZone(zone: ZoneId): Clock = this
        fun advance(by: Duration) {
            now += by
        }
    }

    private val clock = ManualClock()
    private val blobs = InMemoryBlobStore { clock.millis() }
    private val b by lazy { newBackend { clock.millis() } }
    private val store by lazy { b.archiving(blobs) }

    private val visitor = Subject.anonymous("v")
    private val ann = Subject.known("ann")
    private val thirtyDays = ArchivePolicy(anonymous = DAY.multipliedBy(30))

    private fun archiver(policy: ArchivePolicy = thirtyDays, queue: RunQueue? = b.queue) =
        Archiver(store, b.registry, queue, policy, clock)

    private fun write(id: String, payload: String = "x") =
        store.append(id, store.nextSeq(id), listOf(NewEvent(Kind.SIGNAL, payload = payload)))

    private fun start(id: String, subject: Subject = visitor, shared: Boolean = false) {
        b.registry.register(id, subject, clock.instant(), shared)
        write(id)
    }

    private fun later(days: Long) = clock.advance(DAY.multipliedBy(days))

    private fun inDatabase(id: String) = store.let { s ->
        // The raw log is one marker once archived.
        val field = ArchivingStore::class.java.getDeclaredField("log").also { it.isAccessible = true }
        (field.get(s) as durable.HistoryStore).read(id).map { it.kind }
    }

    private fun queued(id: String, status: RunStatus) {
        start(id)
        b.queue.submit(id)
        if (status != RunStatus.RUNNABLE) {
            val lease = b.queue.claim("w", 3_600_000, 1_000).single { it.runId == id }
            if (status != RunStatus.RUNNING) {
                b.queue.finish(lease, status, delayMillis = if (status == RunStatus.SLEEPING) 3_600_000 else 0)
            }
        }
        assertEquals(status, b.queue.get(id)!!.status)
    }

    @Test
    fun `nothing is archived unless a period is set`() {
        start("v")
        later(10_000)
        assertEquals(0, archiver(ArchivePolicy()).run().archived)
        assertEquals(listOf(Kind.SIGNAL), inDatabase("v"))
    }

    @Test
    fun `quiet conversations are archived once their kind's period is over, and stay readable`() {
        start("v")
        start("a", ann)
        later(31)
        start("recent")
        val report = archiver().run()

        assertEquals(1, report.archived)
        assertEquals(listOf(Kind.ARCHIVED), inDatabase("v"))
        assertEquals(listOf("x"), store.read("v").map { it.payload })
        assertEquals(1L, store.nextSeq("v"))
        assertEquals(listOf(Kind.SIGNAL), inDatabase("a"), "a known person's period is not set")
        assertEquals(listOf(Kind.SIGNAL), inDatabase("recent"))
        assertNotNull(b.registry.get("v")?.archivedAt)
        assertNull(b.registry.get("recent")?.archivedAt)
    }

    @Test
    fun `an archived conversation is written to no more`() {
        start("v")
        later(31)
        archiver().run()
        assertFailsWith<LogArchivedException> { write("v") }
    }

    @Test
    fun `a conversation is archived once, and a full batch does not hold up the next`() {
        listOf("a", "b", "c").forEach { start(it); later(1) }
        later(40)
        val a = archiver()
        val first = a.run(limit = 2)
        assertEquals(2, first.archived)
        assertTrue(first.more)
        assertEquals(1, a.run(limit = 2).archived, "the third, not the first two again")
        assertEquals(0, a.run(limit = 2).archived)
        assertEquals(3, listOf("a", "b", "c").count { b.registry.get(it)?.archivedAt != null })
    }

    @Test
    fun `work still pending keeps a conversation, and a waiting run only if the policy says so`() {
        queued("runnable", RunStatus.RUNNABLE)
        queued("running", RunStatus.RUNNING)
        queued("sleeping", RunStatus.SLEEPING)
        queued("waiting", RunStatus.WAITING)
        queued("done", RunStatus.DONE)
        queued("failed", RunStatus.FAILED)
        later(31)

        val report = archiver().run()
        assertEquals(2, report.archived)
        assertEquals(listOf(Kind.ARCHIVED), inDatabase("done"))
        assertEquals(listOf(Kind.ARCHIVED), inDatabase("failed"))
        assertEquals(listOf(Kind.SIGNAL), inDatabase("waiting"))

        later(1)
        assertEquals(1, archiver(ArchivePolicy(anonymous = DAY, includeWaiting = true)).run().archived)
        assertEquals(listOf(Kind.ARCHIVED), inDatabase("waiting"))
        assertEquals(listOf(Kind.SIGNAL), inDatabase("running"))
    }

    @Test
    fun `shared logs are never archived`() {
        start("shared", ann, shared = true)
        later(1_000)
        assertEquals(0, archiver(ArchivePolicy(known = DAY)).run().archived)
        assertEquals(listOf(Kind.SIGNAL), inDatabase("shared"))
    }

    @Test
    fun `a conversation written to behind the registry's back is kept`() {
        start("v")
        later(31)
        write("v")
        val report = archiver().run()
        assertEquals(0, report.archived)
        assertEquals(1, report.kept)
        assertEquals(listOf(Kind.SIGNAL, Kind.SIGNAL), inDatabase("v"))
    }

    @Test
    fun `a blob store that is down is reported, loses nothing, and is tried again`() {
        start("v")
        later(31)
        val down = WatchedBlobsFailing(blobs)
        val failing = Archiver(
            b.archiving(down), b.registry, b.queue, thirtyDays, clock, recheck = Duration.ofMinutes(5),
        )
        val report = failing.run()
        assertEquals(0, report.archived)
        assertEquals(setOf("v"), report.failures.keys)
        assertEquals(listOf(Kind.SIGNAL), inDatabase("v"))

        assertEquals(0, archiver().run().archived, "held back for the recheck period")
        clock.advance(Duration.ofMinutes(6))
        assertEquals(1, archiver().run().archived)
        assertEquals(listOf("x"), store.read("v").map { it.payload })
    }

    @Test
    fun `retention erases an archived conversation, archive included`() {
        start("v")
        later(31)
        archiver().run()
        assertEquals(1, blobs.list("").size)

        later(40)
        val erased = Cleanup(store, b.registry, b.queue, Retention(anonymous = DAY.multipliedBy(60)), clock).run()
        assertEquals(1, erased.erased)
        assertEquals(emptySet(), blobs.list("").map { it.key }.toSet())
        assertEquals(emptyList(), store.read("v"))
        assertNull(b.registry.get("v"))
    }

    @Test
    fun `an archived conversation is not erased by retention before its time`() {
        start("v")
        later(31)
        archiver().run()
        val report = Cleanup(store, b.registry, b.queue, Retention(anonymous = DAY.multipliedBy(60)), clock).run()
        assertEquals(0, report.erased)
        assertEquals(1, blobs.list("").size)
    }

    @Test
    fun `erasing a subject on request erases the archives`() {
        start("v1"); start("v2")
        later(31)
        archiver().run()
        assertEquals(2, blobs.list("").size)
        assertEquals(2, Cleanup(store, b.registry, b.queue, Retention(), clock).erase(visitor))
        assertEquals(0, blobs.list("").size)
    }

    /** A blob store that refuses to write. */
    private class WatchedBlobsFailing(val inner: BlobStore) : BlobStore by inner {
        override fun put(key: String, bytes: ByteArray) = error("the blob store is down")
    }
}
