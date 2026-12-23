package durable.testkit

import durable.Cleanup
import durable.Conversation
import durable.ConversationRegistry
import durable.ErasureListener
import durable.ErasableStore
import durable.Kind
import durable.LogErasedException
import durable.NewEvent
import durable.Retention
import durable.RunCatalog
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
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

private val DAY: Duration = Duration.ofDays(1)

/** [durable.Cleanup] over one backend. The clock times the store's events and the cleanup. */
abstract class CleanupContract {
    protected class Backend(val store: ErasableStore, val registry: ConversationRegistry, val queue: RunQueue)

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
    private val b by lazy { newBackend { clock.millis() } }

    private val visitor = Subject.anonymous("v")
    private val ann = Subject.known("ann")

    private val thirtyDays = Retention(anonymous = DAY.multipliedBy(30))

    private fun cleanup(
        retention: Retention = thirtyDays,
        queue: RunQueue? = b.queue,
        store: ErasableStore = b.store,
        listener: ErasureListener = ErasureListener {},
    ) = Cleanup(store, b.registry, queue, retention, clock, listener = listener)

    private fun write(id: String) = b.store.append(id, b.store.nextSeq(id), listOf(NewEvent(Kind.SIGNAL, payload = "x")))

    private fun start(id: String, subject: Subject = visitor, shared: Boolean = false) {
        b.registry.register(id, subject, clock.instant(), shared)
        write(id)
    }

    private fun kept() = (b.store as RunCatalog).runIds("").toSet()

    private fun later(days: Long) = clock.advance(DAY.multipliedBy(days))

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

    /** A listener that records what it is told, and what was still there when it was. */
    private inner class Told : ErasureListener {
        val ids = mutableListOf<String>()
        var failures = 0
        override fun erased(conversation: Conversation) {
            assertEquals(emptyList(), b.store.read(conversation.logId), "the log is gone by now")
            assertNotNull(b.registry.get(conversation.logId), "the record is not")
            ids += conversation.logId
            check(failures-- <= 0) { "the file store is down" }
        }
    }

    @Test
    fun `the listener is told of each conversation erased, by retention or on request, and of no other`() {
        queued("old", RunStatus.DONE)
        start("a", ann)
        queued("busy", RunStatus.RUNNING)
        later(31)
        start("recent")
        val told = Told()

        cleanup(listener = told).run()
        assertEquals(listOf("old"), told.ids)

        told.ids.clear()
        assertEquals(1, cleanup(listener = told).erase(ann))
        assertEquals(listOf("a"), told.ids)
    }

    @Test
    fun `a conversation that turns out to be in use is not reported`() {
        start("v")
        later(31)
        val written = object : ErasableStore by b.store {
            override fun erase(logId: String, forever: Boolean, ifNextSeq: Long?): Boolean {
                write(logId)
                return b.store.erase(logId, forever, ifNextSeq)
            }
        }
        val told = Told()
        assertEquals(0, cleanup(store = written, listener = told).run().erased)
        assertEquals(emptyList(), told.ids)
    }

    @Test
    fun `a listener that fails is told again, until it succeeds, even while the subject has other work`() {
        queued("done", RunStatus.DONE)
        later(31)
        queued("busy", RunStatus.RUNNING)
        val told = Told().apply { failures = 1 }

        val first = cleanup(listener = told).run()
        assertEquals(setOf("done"), first.failures.keys)
        assertEquals(0, first.erased)
        assertNotNull(b.registry.get("done"), "still recorded, so that it is found again")

        clock.advance(Duration.ofHours(2))
        assertEquals(1, cleanup(listener = told).run().erased)
        assertEquals(listOf("done", "done"), told.ids)
        assertNull(b.registry.get("done"))
        assertNull(b.queue.get("done"))
    }

    @Test
    fun `an erasure on request that the listener fails is finished by asking again`() {
        start("a", ann)
        start("b", ann)
        val told = Told().apply { failures = 1 }
        assertFailsWith<IllegalStateException> { cleanup(listener = told).erase(ann) }
        assertEquals(2, b.registry.of(ann).size, "nothing is forgotten about")

        assertEquals(2, cleanup(listener = told).erase(ann))
        assertEquals(emptyList(), b.registry.of(ann))
        assertEquals(setOf("a", "b"), told.ids.toSet())
    }

    @Test
    fun `nothing is erased unless a period is set`() {
        start("v")
        start("a", ann)
        later(10_000)
        assertEquals(0, cleanup(Retention()).run().erased)
        assertEquals(setOf("v", "a"), kept())
    }

    @Test
    fun `quiet conversations are erased once their kind's period is over`() {
        start("v")
        start("a", ann)
        later(29)
        assertEquals(0, cleanup().run().erased)
        later(1)
        val report = cleanup().run()
        assertEquals(1, report.erased)
        assertFalse(report.more)
        assertEquals(setOf("a"), kept())
        assertNull(b.registry.get("v"))
        assertFailsWith<LogErasedException> { write("v") }

        // A period set later applies to what was recorded before.
        assertEquals(1, cleanup(Retention(known = DAY.multipliedBy(7))).run().erased)
        assertEquals(emptySet(), kept())
    }

    @Test
    fun `a conversation still being written to is kept, and its activity noted`() {
        start("v")
        later(25)
        write("v")
        later(10)
        val report = cleanup().run()
        assertEquals(0 to 1, report.erased to report.kept)
        assertEquals(clock.instant() - DAY.multipliedBy(10), b.registry.get("v")!!.lastActiveAt)
        assertEquals(0, cleanup().run().kept, "not looked at again before it is due")
        later(20)
        assertEquals(1, cleanup().run().erased)
    }

    @Test
    fun `runs with work pending are kept, and waiting ones unless included`() {
        val all = listOf(RunStatus.RUNNING, RunStatus.SLEEPING, RunStatus.WAITING, RunStatus.DONE, RunStatus.FAILED, RunStatus.CANCELLED, RunStatus.RUNNABLE)
        all.forEach { queued(it.name, it) }
        later(40)
        val report = cleanup().run()
        assertEquals(3 to 4, report.erased to report.kept)
        assertEquals(setOf("RUNNING", "SLEEPING", "WAITING", "RUNNABLE"), kept())
        assertNull(b.queue.get("DONE"))
        assertNull(b.queue.get("FAILED"))
        assertNull(b.queue.get("CANCELLED"))

        later(1)
        assertEquals(1, cleanup(thirtyDays.copy(includeWaiting = true)).run().erased)
        assertNull(b.queue.get("WAITING"))
        assertEquals(setOf("RUNNING", "SLEEPING", "RUNNABLE"), kept())
    }

    /** A session, which is in no queue, beside a run of the same subject left in [status]. */
    private fun sessionBeside(status: RunStatus) {
        start("session")
        queued("run", status)
        later(40)
    }

    @Test
    fun `a session is kept while a run of its subject has work pending`() {
        for (status in listOf(RunStatus.RUNNABLE, RunStatus.RUNNING, RunStatus.SLEEPING, RunStatus.WAITING)) {
            val session = "session-$status"
            val owner = Subject.anonymous(status.name)
            start(session, owner)
            queued("run-$status", status)
            b.registry.remove("run-$status")
            b.registry.register("run-$status", owner, clock.instant())
        }
        later(40)
        val report = cleanup().run()
        assertEquals(0 to 8, report.erased to report.kept)
        assertEquals(8, kept().size)
        // Waiting runs no longer count once they may be erased themselves.
        later(1)
        assertEquals(2, cleanup(thirtyDays.copy(includeWaiting = true)).run().erased)
        assertFalse("session-WAITING" in kept())
        assertTrue("session-SLEEPING" in kept())
    }

    @Test
    fun `a session goes once its subject's run has ended`() {
        sessionBeside(RunStatus.SLEEPING)
        assertEquals(0, cleanup().run().erased)
        assertTrue(b.queue.wake("run"))
        b.queue.finish(b.queue.claim("w", 3_600_000, 10).single(), RunStatus.DONE)
        later(1)
        assertEquals(2, cleanup().run().erased)
        assertEquals(emptySet(), kept())
    }

    @Test
    fun `pending work keeps no other run, and no other subject's session`() {
        sessionBeside(RunStatus.SLEEPING)
        queued("finished", RunStatus.DONE)
        start("someone else's", ann)
        start("same id, other kind", Subject.known(visitor.id))
        later(40)
        assertEquals(3, cleanup(Retention(DAY, DAY)).run().erased)
        assertEquals(setOf("session", "run"), kept())
    }

    @Test
    fun `a conversation written to while it is looked at is kept`() {
        start("v")
        later(40)
        val racing = object : ErasableStore by b.store {
            override fun erase(logId: String, forever: Boolean, ifNextSeq: Long?): Boolean {
                write(logId)
                return b.store.erase(logId, forever, ifNextSeq)
            }
        }
        val report = cleanup(store = racing).run()
        assertEquals(0 to 1, report.erased to report.kept)
        assertEquals(2, b.store.read("v").size)
        assertNotNull(b.registry.get("v"))
    }

    @Test
    fun `runs in batches, and says when there may be more`() {
        repeat(5) { start("c$it") }
        later(40)
        val first = cleanup().run(limit = 2)
        assertEquals(2 to true, first.erased to first.more)
        assertEquals(2 to true, cleanup().run(limit = 2).let { it.erased to it.more })
        assertEquals(1 to false, cleanup().run(limit = 2).let { it.erased to it.more })
        assertEquals(emptySet(), kept())
    }

    @Test
    fun `a failure is reported, the rest are erased, and it is tried again`() {
        start("bad")
        start("good")
        later(40)
        var broken = true
        val flaky = object : ErasableStore by b.store {
            override fun erase(logId: String, forever: Boolean, ifNextSeq: Long?): Boolean {
                if (broken && logId == "bad") error("disk")
                return b.store.erase(logId, forever, ifNextSeq)
            }
        }
        val report = cleanup(store = flaky).run()
        assertEquals(1, report.erased)
        assertEquals(listOf("bad"), report.failures.keys.toList())
        broken = false
        // Past the hold of the run that took it, but not yet time to look again.
        clock.advance(Duration.ofMinutes(30))
        assertEquals(0, cleanup(store = flaky).run().erased, "held for a while")
        later(1)
        assertEquals(1, cleanup(store = flaky).run().erased)
    }

    @Test
    fun `an erasure cut short after the log is finished by a later run`() {
        queued("v", RunStatus.DONE)
        later(40)
        val stopsAfterTheLog = object : RunQueue by b.queue {
            override fun remove(runId: String): Boolean = error("stopped")
        }
        assertEquals(1, cleanup(queue = stopsAfterTheLog).run().failures.size)
        assertNotNull(b.registry.get("v"))
        later(1)
        assertEquals(1, cleanup().run().erased)
        assertNull(b.queue.get("v"))
        assertNull(b.registry.get("v"))
    }

    @Test
    fun `a shared log goes only after the subject's conversations, and can be used again`() {
        start("state", shared = true)
        later(10)
        start("chat")
        later(25)
        // The shared log is old enough, the chat is not.
        assertEquals(0, cleanup().run().erased)
        assertEquals(setOf("state", "chat"), kept())
        later(10)
        assertEquals(2, cleanup().run().erased)
        assertEquals(emptySet(), kept())
        start("state", shared = true)
        assertEquals(setOf("state"), kept())
    }

    @Test
    fun `erasing a subject takes everything of theirs at once, and only theirs`() {
        start("state", ann, shared = true)
        queued("busy", RunStatus.RUNNING)
        b.registry.reassign(visitor, ann)
        start("chat", ann)
        write("busy_subgraph_x")
        start("other", Subject.known("bob"))
        start("same-id", Subject.anonymous("ann"))

        assertEquals(3, cleanup(Retention(), queue = b.queue).erase(ann))

        assertEquals(setOf("other", "same-id"), kept())
        assertNull(b.queue.get("busy"))
        assertEquals(emptyList(), b.registry.of(ann))
        assertFailsWith<LogErasedException> { write("busy") }
        assertFailsWith<LogErasedException> { write("busy_subgraph_x") }
        assertFailsWith<LogErasedException> { write("chat") }
        write("state")
        assertEquals(0, cleanup().erase(ann))
        assertTrue(b.registry.of(Subject.known("bob")).isNotEmpty())
    }
}
