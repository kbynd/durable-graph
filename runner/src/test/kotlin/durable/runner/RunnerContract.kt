package durable.runner

import durable.HistoryStore
import durable.Cleanup
import durable.ConversationRegistry
import durable.ErasableStore
import durable.InMemoryConversationRegistry
import durable.Kind
import durable.LogErasedException
import durable.Subject
import durable.postgres.PostgresConversationRegistry
import durable.postgres.PostgresRunQueue
import durable.NewEvent
import durable.RunCatalog
import durable.RunInfo
import durable.RunQueue
import durable.RunStatus
import durable.saver.EventLogCheckpointSaver
import durable.saver.SubgraphStart
import durable.saver.Timer
import org.bsc.langgraph4j.checkpoint.Checkpoint
import java.sql.SQLException
import java.time.Duration
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

private val SHORT: Duration = Duration.ofMillis(300)

abstract class RunnerContract {
    protected abstract fun newBackend(): Backend

    private val workers = mutableListOf<Worker>()

    @AfterTest
    fun stop() = workers.forEach { it.runner.close(Duration.ofSeconds(5)) }

    private fun Worker.tracked() = also { workers.add(it) }

    private val calls = ConcurrentLinkedQueue<Call>()

    private fun called(runId: String) = calls.filter { it.runId == runId }.map { it.node }

    /** Claims whatever is due and waits for [runId] to be left [status]. */
    private fun Worker.drive(runId: String, status: RunStatus) = await("$runId to be $status") {
        runner.poll()
        runner.status(runId)?.status == status
    }

    @Test
    fun `a submitted run is run to the end with its input`() {
        val b = newBackend()
        val events = Events()
        val w = worker(b.store, b.queue, events) { chain(it, calls::add) }.tracked()

        assertTrue(w.runner.submit("r", mapOf(VISITS to listOf("input"))))
        assertEquals(RunStatus.RUNNABLE, w.runner.status("r")!!.status)
        assertFalse(w.runner.submit("r", mapOf(VISITS to listOf("ignored"))))
        w.drive("r", RunStatus.DONE)

        assertEquals(listOf("A", "B", "C"), called("r"))
        assertEquals(listOf("input", "A", "B", "C"), b.store.lastVisits("r"))
        assertEquals(listOf(Kind.RUN_SUBMITTED, Kind.RUN_CLAIMED), b.store.kinds("r").take(2))
        await("the listener") { events.finished.isNotEmpty() }
        assertEquals(RunStatus.DONE, events.finished.single().second)
        assertEquals(0, w.runner.poll())
    }

    @Test
    fun `a submission cut short is finished by submitting again`() {
        val b = newBackend()
        val w = worker(b.store, b.queue) { chain(it, calls::add) }.tracked()
        // Only the input was written before the process stopped.
        assertTrue(w.saver.submit("r", mapOf(VISITS to listOf("first"))))
        assertTrue(w.runner.submit("r", mapOf(VISITS to listOf("second"))))
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("first", "A", "B", "C"), b.store.lastVisits("r"))
    }

    @Test
    fun `a run started without a runner cannot be submitted`() {
        val b = newBackend()
        val w = worker(b.store, b.queue) { chain(it) }.tracked()
        b.store.append("r", 0, listOf(NewEvent(Kind.SIGNAL)))
        assertFailsWith<IllegalStateException> { w.runner.submit("r") }
    }

    @Test
    fun `a graph with another saver is refused`() {
        val b = newBackend()
        val one = worker(b.store, b.queue) { chain(it) }.tracked()
        val two = worker(b.store, b.queue) { chain(it) }.tracked()
        assertFailsWith<IllegalArgumentException> { Runner(one.app, two.saver, b.store, b.queue) }
    }

    @Test
    fun `many runs on 1, 4 and 16 runners run each node once`() {
        for (count in listOf(1, 4, 16)) {
            val b = newBackend()
            val runs = (0 until 60).map { "r$count-$it" }
            val pool = (1..count).map { worker(b.store, b.queue) { s -> chain(s, calls::add) }.tracked() }
            runs.forEach { pool.first().runner.submit(it) }
            pool.forEach { it.runner.start() }
            await("all runs with $count runners", 90) { runs.all { b.queue.status(it) == RunStatus.DONE } }
            runs.forEach {
                assertEquals(listOf("A", "B", "C"), called(it), it)
                assertEquals(listOf("A", "B", "C"), b.store.lastVisits(it), it)
                assertEquals(1, b.store.kinds(it).count { kind -> kind == Kind.RUN_CLAIMED }, it)
            }
            pool.forEach { it.runner.close(Duration.ofSeconds(5)) }
        }
    }

    @Test
    fun `a failing node fails the run, and waking it retries from there`() {
        val b = newBackend()
        val events = Events()
        val broken = AtomicBoolean(true)
        val w = worker(b.store, b.queue, events) { s ->
            chain(s, { calls.add(it); if (it.node == "B" && broken.get()) error("B is broken\u0000") })
        }.tracked()
        w.runner.submit("r")
        w.drive("r", RunStatus.FAILED)

        assertEquals("java.lang.IllegalStateException: B is broken", w.runner.status("r")!!.error)
        await("the listener") { events.finished.isNotEmpty() }
        assertNotNull(events.finished.single().third)
        assertEquals(0, w.runner.poll(), "a failed run is not retried by itself")
        assertFailsWith<IllegalArgumentException> { w.runner.wake("r", mapOf("x" to 1)) }

        broken.set(false)
        assertTrue(w.runner.wake("r"))
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("A", "B", "B", "C"), called("r"))
        assertEquals(1, calls.filter { it.node == "B" }.map { it.key }.toSet().size, "same key on retry")
        assertFalse(w.runner.wake("r"))
        assertFalse(w.runner.wake("unknown"))
    }

    /** Fails appends of [kind] while [failures] last. */
    private class FlakyStore(private val log: HistoryStore, private val kind: Kind, val failures: AtomicInteger) :
        HistoryStore by log {
        override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
            if (events.any { it.kind == kind } && failures.getAndDecrement() > 0) throw SQLException("database gone")
            return log.append(runId, expectedNextSeq, events)
        }
    }

    @Test
    fun `a database error leaves the run to be claimed again`() {
        val b = newBackend()
        val events = Events()
        val store = FlakyStore(b.store, Kind.CHECKPOINT_SAVED, AtomicInteger(1))
        val w = worker(store, b.queue, events, SHORT) { chain(it, calls::add) }.tracked()
        w.runner.submit("r")
        w.drive("r", RunStatus.DONE)

        assertEquals("r", events.abandoned.single().first)
        assertEquals(2L, w.runner.status("r")!!.epoch)
        assertEquals(listOf("A", "B", "C"), b.store.lastVisits("r"))
    }

    @Test
    fun `a run that never gets through is failed after the attempts allowed`() {
        val b = newBackend()
        val events = Events()
        val store = FlakyStore(b.store, Kind.CHECKPOINT_SAVED, AtomicInteger(Int.MAX_VALUE))
        val w = worker(store, b.queue, events, SHORT, maxAttempts = 3) { chain(it, calls::add) }.tracked()
        w.runner.submit("r")
        w.drive("r", RunStatus.FAILED)

        assertEquals("gave up after 3 claims that did not finish", w.runner.status("r")!!.error)
        assertEquals(3, events.abandoned.size)
        assertEquals(3, b.store.kinds("r").count { it == Kind.RUN_CLAIMED })
    }

    @Test
    fun `a node longer than the lease keeps its run`() {
        val b = newBackend()
        val slow = worker(b.store, b.queue, lease = SHORT) { s ->
            chain(s, { calls.add(it); if (it.node == "B") Thread.sleep(1_000) })
        }.tracked()
        val other = worker(b.store, b.queue) { chain(it, calls::add) }.tracked()
        slow.runner.submit("r")
        assertEquals(1, slow.runner.poll())
        await("B to start") { "B" in called("r") }
        while (b.queue.status("r") == RunStatus.RUNNING) {
            assertEquals(0, other.runner.poll())
            Thread.sleep(50)
        }
        assertEquals(RunStatus.DONE, b.queue.status("r"))
        assertEquals(listOf("A", "B", "C"), called("r"))
    }

    /** A worker whose heartbeats are lost, as when its process stalls or is cut off. */
    private class Stalled(private val queue: RunQueue) : RunQueue by queue {
        override fun heartbeat(lease: durable.Lease, leaseMillis: Long) = true
    }

    @Test
    fun `a replaced worker is rejected after the new owner finishes`() {
        val b = newBackend()
        val gate = Gate()
        val oldEvents = Events()
        val old = worker(b.store, Stalled(b.queue), oldEvents, SHORT) { s ->
            chain(s, { calls.add(it); if (it.node == "B") gate.pass() })
        }.tracked()
        val new = worker(b.store, b.queue) { chain(it, calls::add) }.tracked()
        old.runner.submit("r")
        old.runner.poll()
        gate.entered.await()

        new.drive("r", RunStatus.DONE)
        val log = b.store.read("r")
        gate.open()
        await("the old worker to give up") { oldEvents.abandoned.isNotEmpty() }

        assertEquals(log, b.store.read("r"), "the old worker wrote nothing")
        assertEquals(RunStatus.DONE, b.queue.status("r"))
        assertTrue(oldEvents.finished.isEmpty())
        assertEquals(listOf("A", "B", "C"), b.store.lastVisits("r"))
        assertEquals(1, calls.filter { it.node == "B" }.map { it.key }.toSet().size, "both ran B with one key")
    }

    @Test
    fun `a replaced worker is rejected before the new owner has saved anything`() {
        val b = newBackend()
        val oldGate = Gate()
        val newGate = Gate()
        val oldEvents = Events()
        val old = worker(b.store, Stalled(b.queue), oldEvents, SHORT) { s ->
            chain(s, { if (it.node == "B") oldGate.pass() })
        }.tracked()
        val new = worker(b.store, b.queue) { s -> chain(s, { if (it.node == "B") newGate.pass() }) }.tracked()
        old.runner.submit("r")
        old.runner.poll()
        oldGate.entered.await()
        await("the new owner to claim") { new.runner.poll() == 1 }
        newGate.entered.await()
        val log = b.store.read("r")
        assertEquals(Kind.RUN_CLAIMED, log.last().kind, "the claim is all the new owner has written")

        oldGate.open()
        await("the old worker to give up") { oldEvents.abandoned.isNotEmpty() }
        assertEquals(log, b.store.read("r"), "the old worker wrote nothing")
        assertEquals(RunStatus.RUNNING, b.queue.status("r"))

        newGate.open()
        await("the new owner to finish") { b.queue.status("r") == RunStatus.DONE }
        assertEquals(listOf("A", "B", "C"), b.store.lastVisits("r"))
    }

    @Test
    fun `a replaced worker stays rejected when its own runner wakes the run`() {
        val b = newBackend()
        val gate = Gate()
        val oldEvents = Events()
        val old = worker(b.store, Stalled(b.queue), oldEvents, SHORT) { s ->
            chain(s, { if (it.node == "B") gate.pass() }) { interruptBefore("C") }
        }.tracked()
        val new = worker(b.store, b.queue) { chain(it) { interruptBefore("C") } }.tracked()
        old.runner.submit("r")
        old.runner.poll()
        gate.entered.await()
        new.drive("r", RunStatus.WAITING)

        // The process whose copy of the run is out of date is the one asked to wake it.
        assertTrue(old.runner.wake("r"))
        new.drive("r", RunStatus.DONE)
        val log = b.store.read("r")
        gate.open()
        await("the old worker to give up") { oldEvents.abandoned.isNotEmpty() }

        assertEquals(log, b.store.read("r"), "the old worker wrote nothing")
        assertEquals(listOf("A", "B", "C"), b.store.lastVisits("r"))
    }

    @Test
    fun `a claim older than one in the log is refused`() {
        val b = newBackend()
        val w = worker(b.store, b.queue) { chain(it) }.tracked()
        w.saver.claim("r", 2, "new")
        val log = b.store.read("r")
        assertFailsWith<durable.ConcurrencyException> { w.saver.claim("r", 1, "old") }
        assertFailsWith<durable.ConcurrencyException> { w.saver.claim("r", 2, "other") }
        assertEquals(log, b.store.read("r"))
        w.saver.claim("r", 2, "new")
        w.saver.claim("r", 3, "a".repeat(500))
        assertFailsWith<durable.ConcurrencyException> { w.saver.claim("r", 3, "b") }
        w.saver.claim("r", 3, "a".repeat(500))
    }

    private fun pausedBefore(b: Backend, queue: RunQueue = b.queue, release: Boolean = true) =
        worker(b.store, queue, lease = SHORT) { s ->
            chain(s, calls::add) { interruptBefore("B").releaseThread(release) }
        }.tracked()

    @Test
    fun `a paused run waits until woken, and takes the update`() {
        val b = newBackend()
        val w = pausedBefore(b)
        w.runner.submit("r")
        w.drive("r", RunStatus.WAITING)
        assertEquals(listOf("A"), called("r"))
        assertEquals(0, w.runner.poll())

        assertTrue(w.runner.wake("r", mapOf(VISITS to listOf("approved"))))
        assertFalse(w.runner.wake("r", mapOf(VISITS to listOf("again"))), "already woken")
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("A", "B", "C"), called("r"))
        assertEquals(listOf("A", "approved", "B", "C"), b.store.lastVisits("r"))
    }

    private fun HistoryStore.signals(runId: String) = kinds(runId).count { it == Kind.SIGNAL }

    private fun visit(name: String) = mapOf<String, Any>(VISITS to listOf(name))

    @Test
    fun `a signal resumes a paused run once, however often it is delivered`() {
        val b = newBackend()
        val w = pausedBefore(b)
        w.runner.submit("r")
        w.drive("r", RunStatus.WAITING)

        assertEquals(SignalResult.DELIVERED, w.runner.signal("r", "approval-1", visit("approved")))
        assertEquals(SignalResult.DUPLICATE, w.runner.signal("r", "approval-1", visit("again")))
        w.drive("r", RunStatus.DONE)
        val log = b.store.read("r")
        assertEquals(SignalResult.DUPLICATE, w.runner.signal("r", "approval-1", visit("late")))

        assertEquals(log, b.store.read("r"), "a duplicate writes nothing")
        assertEquals(1, b.store.signals("r"))
        assertEquals(listOf("A", "approved", "B", "C"), b.store.lastVisits("r"))
        assertEquals(SignalResult.NOT_WAITING, w.runner.signal("r", "approval-2"), "finished")
    }

    private fun twoPauses(b: Backend) =
        worker(b.store, b.queue) { chain(it, calls::add) { interruptBefore("B", "C") } }.tracked()

    @Test
    fun `a signal delivered again does not answer the next pause`() {
        val b = newBackend()
        val w = twoPauses(b)
        w.runner.submit("r")
        w.drive("r", RunStatus.WAITING)
        w.runner.signal("r", "first", visit("one"))
        w.drive("r", RunStatus.WAITING)
        val log = b.store.read("r")

        // Also from a process that never ran it.
        val other = twoPauses(b)
        assertEquals(SignalResult.DUPLICATE, other.runner.signal("r", "first", visit("one")))
        assertEquals(RunStatus.WAITING, w.runner.status("r")!!.status)
        assertEquals(log, b.store.read("r"))

        assertEquals(SignalResult.DELIVERED, other.runner.signal("r", "second", visit("two")))
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("A", "one", "B", "two", "C"), b.store.lastVisits("r"))
    }

    @Test
    fun `a signal naming a node is taken only at that node's pause`() {
        val b = newBackend()
        val w = twoPauses(b)
        w.runner.submit("r")
        w.drive("r", RunStatus.WAITING)
        val log = b.store.read("r")

        assertEquals(SignalResult.NOT_WAITING, w.runner.signal("r", "s", visit("early"), node = "C"))
        assertEquals(log, b.store.read("r"))
        assertEquals(SignalResult.DELIVERED, w.runner.signal("r", "t", visit("one"), node = "B"))
        w.drive("r", RunStatus.WAITING)
        assertEquals(SignalResult.NOT_WAITING, w.runner.signal("r", "u", visit("stale"), node = "B"))
        assertEquals(SignalResult.DELIVERED, w.runner.signal("r", "s", visit("two"), node = "C"))
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("A", "one", "B", "two", "C"), b.store.lastVisits("r"))
    }

    @Test
    fun `a signal that arrives before the pause is refused and can be sent again`() {
        val b = newBackend()
        val w = pausedBefore(b)
        assertEquals(SignalResult.NOT_WAITING, w.runner.signal("r", "s"), "never submitted")
        assertEquals(emptyList(), b.store.read("r"))
        w.runner.submit("r")
        val log = b.store.read("r")

        assertEquals(SignalResult.NOT_WAITING, w.runner.signal("r", "s", visit("approved")))
        assertEquals(log, b.store.read("r"))

        w.drive("r", RunStatus.WAITING)
        assertEquals(SignalResult.DELIVERED, w.runner.signal("r", "s", visit("approved")))
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("A", "approved", "B", "C"), b.store.lastVisits("r"))
    }

    /** The queue cannot be told of the first wake. */
    private class LosesFirstWake(private val queue: RunQueue) : RunQueue by queue {
        private val lost = AtomicBoolean(false)
        override fun wake(runId: String): Boolean {
            if (!lost.getAndSet(true)) throw SQLException("gone")
            return queue.wake(runId)
        }
    }

    @Test
    fun `a signal recorded but never queued is finished by delivering it again`() {
        val b = newBackend()
        val w = pausedBefore(b, LosesFirstWake(b.queue))
        w.runner.submit("r")
        w.drive("r", RunStatus.WAITING)
        assertFailsWith<SQLException> { w.runner.signal("r", "s", visit("approved")) }
        assertEquals(RunStatus.WAITING, w.runner.status("r")!!.status)

        assertEquals(SignalResult.DUPLICATE, w.runner.signal("r", "s", visit("approved")))

        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("A", "approved", "B", "C"), b.store.lastVisits("r"))
    }

    @Test
    fun `a pause with an answer takes no other signal`() {
        val b = newBackend()
        val w = pausedBefore(b, LosesFirstWake(b.queue))
        w.runner.submit("r")
        w.drive("r", RunStatus.WAITING)
        assertFailsWith<SQLException> { w.runner.signal("r", "yes", visit("yes")) }
        val log = b.store.read("r")

        // It also tells the queue of the answer it found.
        assertEquals(SignalResult.NOT_WAITING, w.runner.signal("r", "no", visit("no")))

        assertEquals(log, b.store.read("r"))
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("A", "yes", "B", "C"), b.store.lastVisits("r"))
    }

    /** Runs [first] once, just before the first status is read. */
    private class Overtaken(private val queue: RunQueue, private val first: () -> Unit) : RunQueue by queue {
        private val done = AtomicBoolean(false)
        override fun get(runId: String): RunInfo? {
            if (!done.getAndSet(true)) first()
            return queue.get(runId)
        }
    }

    @Test
    fun `a delivery overtaken by the same signal is a duplicate`() {
        val b = newBackend()
        val w = pausedBefore(b)
        w.runner.submit("r")
        w.drive("r", RunStatus.WAITING)
        // After this caller has read the log, and before it reads the status.
        val slow = pausedBefore(b, Overtaken(b.queue) { w.runner.signal("r", "s", visit("approved")) })

        assertEquals(SignalResult.DUPLICATE, slow.runner.signal("r", "s", visit("approved")))

        assertEquals(1, b.store.signals("r"))
    }

    private fun together(count: Int, deliver: (Int) -> SignalResult): List<SignalResult> {
        val threads = Executors.newFixedThreadPool(count)
        try {
            val start = Gate()
            val results = (0 until count).map { n -> threads.submit<SignalResult> { start.pass(); deliver(n) } }
            start.open()
            return results.map { it.get(60, TimeUnit.SECONDS) }
        } finally {
            threads.shutdownNow()
        }
    }

    @Test
    fun `of many deliveries at once, one is taken`() {
        val b = newBackend()
        val w = pausedBefore(b)
        repeat(10) { round ->
            // Odd rounds send the same signal, even ones signals that compete for the pause.
            val same = round % 2 == 1
            val id = "r$round"
            w.runner.submit(id)
            w.drive(id, RunStatus.WAITING)

            val results = together(8) { w.runner.signal(id, if (same) "s" else "s$it", visit("approved")) }

            assertEquals(1, results.count { it == SignalResult.DELIVERED }, "$results")
            val refused = if (same) SignalResult.DUPLICATE else SignalResult.NOT_WAITING
            assertEquals(7, results.count { it == refused }, "$results")
            assertEquals(1, b.store.signals(id))
            w.drive(id, RunStatus.DONE)
            assertEquals(listOf("A", "approved", "B", "C"), b.store.lastVisits(id))
        }
    }

    @Test
    fun `a signal sent again does not resume a node that has interrupted itself again`() {
        val b = newBackend()
        val w = worker(b.store, b.queue) { saver -> approvalGraph(saver, calls::add) }.tracked()
        w.runner.submit("r")
        w.drive("r", RunStatus.WAITING)
        assertEquals(SignalResult.DELIVERED, w.runner.signal("r", "not-yet"))
        w.drive("r", RunStatus.WAITING)
        val log = b.store.read("r")

        assertEquals(SignalResult.DUPLICATE, w.runner.signal("r", "not-yet"))
        assertEquals(RunStatus.WAITING, w.runner.status("r")!!.status)
        assertEquals(log, b.store.read("r"))

        assertEquals(SignalResult.DELIVERED, w.runner.signal("r", "yes", mapOf("approved" to true)))
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("A"), called("r"))
    }

    @Test
    fun `a paused run is cancelled for good`() {
        val b = newBackend()
        val events = Events()
        val w = worker(b.store, b.queue, events) { saver -> approvalGraph(saver, calls::add) }.tracked()
        w.runner.submit("r")
        w.drive("r", RunStatus.WAITING)

        assertTrue(w.runner.cancel("r", "the customer withdrew"))
        val info = w.runner.status("r")!!
        assertEquals(RunStatus.CANCELLED to "the customer withdrew", info.status to info.error)
        assertEquals(Kind.RUN_CANCELLED, b.store.kinds("r").last())
        assertEquals(listOf("r"), events.finished.filter { it.second == RunStatus.CANCELLED }.map { it.first })

        assertFalse(w.runner.cancel("r"), "once")
        assertFalse(w.runner.wake("r"))
        assertEquals(SignalResult.NOT_WAITING, w.runner.signal("r", "late", mapOf("approved" to true)))
        assertEquals(0, w.runner.poll())
        assertEquals(emptyList(), called("r"))
        assertEquals(Kind.RUN_CANCELLED, b.store.kinds("r").last(), "nothing was written after it")
    }

    @Test
    fun `a run no worker has taken yet is cancelled before it starts`() {
        val b = newBackend()
        val w = worker(b.store, b.queue) { chain(it, calls::add) }.tracked()
        w.runner.submit("r")

        assertTrue(w.runner.cancel("r"))
        assertEquals(0, w.runner.poll())
        assertEquals(RunStatus.CANCELLED, w.runner.status("r")!!.status)
        assertEquals(emptyList(), called("r"))
        assertEquals(listOf(Kind.RUN_SUBMITTED, Kind.RUN_CANCELLED), b.store.kinds("r"))
    }

    @Test
    fun `a run that a worker is in the middle of runs its node to the end and writes nothing more`() {
        val b = newBackend()
        val events = Events()
        val gate = Gate()
        val w = worker(b.store, b.queue, events) { saver ->
            chain(saver, { calls.add(it); if (it.node == "B") gate.pass() })
        }.tracked()
        w.runner.submit("r")
        w.runner.poll()
        gate.entered.await()

        assertTrue(w.runner.cancel("r"))
        val log = b.store.read("r")
        gate.open()
        await("the worker to let go") { !w.runner.holds("r") }

        assertEquals(RunStatus.CANCELLED, b.queue.status("r"))
        assertEquals(log, b.store.read("r"), "the worker wrote nothing after the cancellation")
        assertEquals(listOf("A", "B"), called("r"), "C never ran")
        assertEquals(emptyList(), events.abandoned.toList(), "a cancellation is not a lost run")
        assertEquals(listOf("r" to RunStatus.CANCELLED), events.finished.map { it.first to it.second })
        assertEquals(0, w.runner.poll())
    }

    @Test
    fun `a run that is done, or unknown, cannot be cancelled`() {
        val b = newBackend()
        val w = worker(b.store, b.queue) { chain(it, calls::add) }.tracked()
        w.runner.submit("r")
        w.drive("r", RunStatus.DONE)

        assertFalse(w.runner.cancel("r"))
        assertEquals(RunStatus.DONE, w.runner.status("r")!!.status)
        assertFalse(w.runner.cancel("nobody"))
    }

    @Test
    fun `a cancellation that reached only the log is finished by a second call, or by the next claim`() {
        val b = newBackend()
        val events = Events()
        val w = worker(b.store, b.queue, events) { saver -> approvalGraph(saver, calls::add) }.tracked()
        w.runner.submit("one")
        w.runner.submit("two")
        w.drive("one", RunStatus.WAITING)
        w.drive("two", RunStatus.WAITING)

        // As if the process died between writing the log and telling the queue.
        w.saver.recordCancel("one", null)
        w.saver.recordCancel("two", null)
        assertEquals(RunStatus.WAITING, b.queue.status("one"))

        assertTrue(w.runner.cancel("one"), "the second call tells the queue")
        assertEquals(RunStatus.CANCELLED, b.queue.status("one"))

        // Or a wake gets there first: the claim finds the cancellation and ends the run.
        assertTrue(w.runner.wake("two"))
        w.drive("two", RunStatus.CANCELLED)
        assertEquals(emptyList(), called("two"), "the node never ran")
        // The queue says so a moment before the listener is told.
        await("the listener") { events.finished.any { it.first == "two" && it.second == RunStatus.CANCELLED } }
    }

    @Test
    fun `long signal ids are told apart, and an id must be usable`() {
        val b = newBackend()
        val w = twoPauses(b)
        val long = "event-".repeat(200)
        w.runner.submit("r")
        w.drive("r", RunStatus.WAITING)
        assertEquals(SignalResult.DELIVERED, w.runner.signal("r", long + "1"))
        w.drive("r", RunStatus.WAITING)

        assertEquals(SignalResult.DUPLICATE, w.runner.signal("r", long + "1"))
        assertEquals(SignalResult.DELIVERED, w.runner.signal("r", long + "2"))
        assertFailsWith<IllegalArgumentException> { w.runner.signal("r", " ") }
        assertFailsWith<IllegalArgumentException> { w.runner.signal("r", "two\nlines") }
    }

    @Test
    fun `a signal kept before the run starts answers its pause, and no other`() {
        val b = newBackend()
        val w = twoPauses(b)
        assertEquals(SignalResult.NOT_WAITING, w.runner.signalOrKeep("r", "s", "C"), "never submitted")
        w.runner.submit("r")
        val log = b.store.read("r")
        assertEquals(SignalResult.KEPT, w.runner.signalOrKeep("r", "s", "C", visit("two")))
        assertEquals(SignalResult.DUPLICATE, w.runner.signalOrKeep("r", "s", "C", visit("again")))
        assertEquals(log, b.store.read("r"), "the run's own log is left alone")

        w.drive("r", RunStatus.WAITING)
        assertEquals(listOf("A"), b.store.lastVisits("r"), "it waits before B, which has no answer")
        assertEquals(SignalResult.DELIVERED, w.runner.signalOrKeep("r", "t", "B", visit("one")))
        w.drive("r", RunStatus.DONE)

        assertEquals(listOf("A", "one", "B", "two", "C"), b.store.lastVisits("r"))
        assertEquals(SignalResult.DUPLICATE, w.runner.signal("r", "s"), "delivered, as if by signal")
        assertEquals(SignalResult.DUPLICATE, w.runner.signalOrKeep("r", "s", "C"))
        assertEquals(SignalResult.NOT_WAITING, w.runner.signalOrKeep("r", "u", "C"), "done")
    }

    @Test
    fun `a signal that arrives while the node before its pause runs is kept`() {
        val b = newBackend()
        val (running, go) = Gate() to Gate()
        val w = worker(b.store, b.queue) { s ->
            chain(s, { if (it.node == "A") { running.open(); go.pass() } }) { interruptBefore("B") }
        }.tracked()
        w.runner.submit("r")
        w.runner.poll()
        running.pass()
        assertEquals(SignalResult.KEPT, w.runner.signalOrKeep("r", "s", "B", visit("approved")))
        go.open()
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("A", "approved", "B", "C"), b.store.lastVisits("r"))
        assertEquals(1, b.store.signals("r"))
    }

    /** Runs [first] once, just before the run is put down: its worker has already looked for kept signals. */
    private class AboutToPause(private val queue: RunQueue, private val first: () -> Unit) : RunQueue by queue {
        private val done = AtomicBoolean(false)
        override fun finish(lease: durable.Lease, status: RunStatus, error: String?, delayMillis: Long): Boolean {
            if (!done.getAndSet(true)) first()
            return queue.finish(lease, status, error, delayMillis)
        }
    }

    @Test
    fun `a signal kept after the worker looked and before the run is paused is not missed`() {
        val b = newBackend()
        val sender = pausedBefore(b)
        val results = mutableListOf<SignalResult>()
        val w = pausedBefore(b, AboutToPause(b.queue) { results += sender.runner.signalOrKeep("r", "s", "B", visit("approved")) })
        w.runner.submit("r")
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf(SignalResult.KEPT), results)
        assertEquals(listOf("A", "approved", "B", "C"), b.store.lastVisits("r"))
    }

    /** The first worker to put a run down dies instead. */
    private class DiesOnFinish(private val queue: RunQueue) : RunQueue by queue {
        private val dead = AtomicBoolean(false)
        override fun finish(lease: durable.Lease, status: RunStatus, error: String?, delayMillis: Long): Boolean {
            if (!dead.getAndSet(true)) throw SQLException("gone")
            return queue.finish(lease, status, error, delayMillis)
        }
    }

    @Test
    fun `a kept signal whose worker dies after taking it is not lost, nor taken twice`() {
        val b = newBackend()
        val w = pausedBefore(b, DiesOnFinish(b.queue))
        w.runner.submit("r")
        w.runner.signalOrKeep("r", "s", "B", visit("approved"))
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("A", "approved", "B", "C"), b.store.lastVisits("r"))
        assertEquals(1, b.store.signals("r"))
    }

    @Test
    fun `kept signals answer the passes of a loop in order, one each`() {
        val b = newBackend()
        // Interrupts itself until approved, so each answer without approval brings it back.
        val w = worker(b.store, b.queue) { saver -> approvalGraph(saver, calls::add) }.tracked()
        w.runner.submit("r")
        assertEquals(SignalResult.KEPT, w.runner.signalOrKeep("r", "no", "A"))
        assertEquals(SignalResult.KEPT, w.runner.signalOrKeep("r", "yes", "A", mapOf("approved" to true)))
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("A"), called("r"))
        assertEquals(2, b.store.signals("r"))
    }

    @Test
    fun `a kept signal goes before the pause's timer`() {
        val b = newBackend()
        val w = worker(b.store, b.queue, timers = { _, _ -> Timer(Instant.now().plusSeconds(3600), visit("timer")) }) {
            chain(it, calls::add) { interruptBefore("B") }
        }.tracked()
        w.runner.submit("r")
        w.runner.signalOrKeep("r", "s", "B", visit("approved"))
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("A", "approved", "B", "C"), b.store.lastVisits("r"))

        // Kept after the worker looked: the timer is already set, and the run asleep.
        val late = worker(
            b.store, AboutToPause(b.queue) { w.runner.signalOrKeep("q", "s", "B", visit("approved")) },
            timers = { _, _ -> Timer(Instant.now().plusSeconds(3600), visit("timer")) },
        ) { chain(it, calls::add) { interruptBefore("B") } }.tracked()
        w.runner.submit("q")
        late.drive("q", RunStatus.DONE)
        assertEquals(listOf("A", "approved", "B", "C"), b.store.lastVisits("q"))
    }

    @Test
    fun `signals sent at any moment of a run are each taken once`() {
        val b = newBackend()
        val w = twoPauses(b)
        val sender = twoPauses(b)
        w.runner.start()
        repeat(25) { round ->
            val id = "r$round"
            w.runner.submit(id)
            val nodes = listOf("B", "C")
            together(4) { n ->
                Thread.sleep((round * 3 + n * 7) % 40L)
                // Each is sent twice, by two callers at once.
                sender.runner.signalOrKeep(id, "s${n % 2}", nodes[n % 2], visit("for ${nodes[n % 2]}"))
            }.let { results -> assertFalse(SignalResult.NOT_WAITING in results, "$results") }
            val end = w.runner.await(id, Duration.ofSeconds(20))
            assertEquals(listOf("A", "for B", "B", "for C", "C"), end.visits())
            assertEquals(2, b.store.signals(id))
        }
    }

    @Test
    fun `a signal is not kept for a run that has ended, nor for a node that is not there`() {
        val b = newBackend()
        val w = pausedBefore(b)
        w.runner.submit("r")
        assertFailsWith<IllegalArgumentException> { w.runner.signalOrKeep("r", "s", "Bee") }
        w.runner.cancel("r")
        assertEquals(SignalResult.NOT_WAITING, w.runner.signalOrKeep("r", "s", "B"))
        assertEquals(listOf("r"), (b.store as RunCatalog).runIds("r"), "nothing was written")
    }

    @Test
    fun `kept signals are erased with their run`() {
        val b = newBackend()
        val w = pausedBefore(b)
        w.runner.submit("r")
        w.runner.signalOrKeep("r", "s", "B", visit("something personal"))
        assertEquals(2, (b.store as RunCatalog).runIds("r").size)
        (b.store as ErasableStore).erase("r")
        assertEquals(emptyList(), (b.store as RunCatalog).runIds("r"))
        assertEquals(SignalResult.NOT_WAITING, w.runner.signalOrKeep("r", "t", "B"))
    }

    @Test
    fun `an erased run takes no signal`() {
        val b = newBackend()
        val w = pausedBefore(b)
        w.runner.submit("r")
        w.drive("r", RunStatus.WAITING)
        w.runner.signal("r", "s")
        (b.store as ErasableStore).erase("r")

        assertEquals(SignalResult.NOT_WAITING, w.runner.signal("r", "s"))
        assertEquals(SignalResult.NOT_WAITING, w.runner.signal("r", "t"))
        assertEquals(emptyList(), b.store.read("r"))
    }

    @Test
    fun `a node that fails after the pause is retried with the update, without pausing again`() {
        val b = newBackend()
        val broken = AtomicBoolean(true)
        val w = worker(b.store, b.queue) { s ->
            chain(s, { calls.add(it); if (it.node == "B" && broken.get()) error("no") }) { interruptBefore("B") }
        }.tracked()
        w.runner.submit("r")
        w.drive("r", RunStatus.WAITING)
        w.runner.wake("r", mapOf(VISITS to listOf("approved")))
        w.drive("r", RunStatus.FAILED)
        broken.set(false)
        w.runner.wake("r")
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("A", "approved", "B", "C"), b.store.lastVisits("r"))
    }

    /** The process stops after the graph returns, before the queue is told. */
    private class LosesFirstFinish(private val queue: RunQueue) : RunQueue by queue {
        private val lost = AtomicBoolean(false)
        override fun finish(lease: durable.Lease, status: RunStatus, error: String?, delayMillis: Long): Boolean {
            if (!lost.getAndSet(true)) throw SQLException("gone")
            return queue.finish(lease, status, error, delayMillis)
        }
    }

    @Test
    fun `a crash at a pause before a node does not skip the pause`() {
        val b = newBackend()
        val w = pausedBefore(b, LosesFirstFinish(b.queue))
        w.runner.submit("r")
        w.drive("r", RunStatus.WAITING)
        assertEquals(2L, w.runner.status("r")!!.epoch, "claimed twice")
        assertEquals(listOf("A"), called("r"), "B needs approval")
    }

    @Test
    fun `a crash at a pause after a node does not skip the pause`() {
        val b = newBackend()
        val w = worker(b.store, LosesFirstFinish(b.queue), lease = SHORT) { s ->
            chain(s, calls::add) { interruptAfter("A") }
        }.tracked()
        w.runner.submit("r")
        w.drive("r", RunStatus.WAITING)
        assertEquals(2L, w.runner.status("r")!!.epoch)
        assertEquals(listOf("A"), called("r"))
        w.runner.wake("r")
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("A", "B", "C"), called("r"))
    }

    private fun lostFinish(release: Boolean) {
        val b = newBackend()
        val w = worker(b.store, LosesFirstFinish(b.queue), lease = SHORT) { s ->
            chain(s, calls::add) { releaseThread(release) }
        }.tracked()
        w.runner.submit("r")
        w.drive("r", RunStatus.DONE)
        assertEquals(2L, w.runner.status("r")!!.epoch)
        assertEquals(listOf("A", "B", "C"), called("r"), "nothing ran twice")
    }

    @Test
    fun `a finished and released run is not started again`() = lostFinish(release = true)

    @Test
    fun `a finished run that keeps its checkpoints is not run again`() = lostFinish(release = false)

    @Test
    fun `a node that interrupts itself pauses until the state satisfies it`() {
        val b = newBackend()
        val w = worker(b.store, b.queue) { saver -> approvalGraph(saver, calls::add) }.tracked()
        w.runner.submit("r")
        w.drive("r", RunStatus.WAITING)
        w.runner.wake("r")
        w.drive("r", RunStatus.WAITING)
        assertEquals(emptyList(), called("r"))
        w.runner.wake("r", mapOf("approved" to true))
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("A"), called("r"))
    }

    @Test
    fun `a runner whose own lease ran out does not run the run twice at once`() {
        val b = newBackend()
        val gate = Gate()
        val w = worker(b.store, Stalled(b.queue), lease = SHORT) { s ->
            chain(s, { calls.add(it); if (it.node == "B") gate.pass() })
        }.tracked()
        w.runner.submit("r")
        w.runner.poll()
        gate.entered.await()
        Thread.sleep(SHORT.toMillis() * 2)
        assertEquals(0, w.runner.poll())
        gate.open()
        w.drive("r", RunStatus.DONE)
        assertEquals(listOf("A", "B", "C"), called("r"))
    }

    @Test
    fun `a replaced worker cannot write to a compiled subgraph's log`() {
        val b = newBackend()
        val oldGate = Gate()
        val newGate = Gate()
        val oldEvents = Events()
        fun nested(queue: RunQueue, events: Events, lease: Duration, gate: Gate) = worker(
            b.store, queue, events, lease,
            subgraphs = mapOf("sub" to SubgraphStart("X")),
        ) { s -> nestedGraph(s) { calls.add(it); if (it.node == "Y") gate.pass() } }.tracked()
        val old = nested(Stalled(b.queue), oldEvents, SHORT, oldGate)
        val new = nested(b.queue, Events(), Duration.ofSeconds(60), newGate)
        old.runner.submit("r")
        old.runner.poll()
        oldGate.entered.await()
        await("the new owner to claim") { new.runner.poll() == 1 }
        newGate.entered.await()
        val child = (b.store as RunCatalog).runIds("r_").single()
        val log = b.store.read(child)

        oldGate.open()
        await("the old worker to give up") { oldEvents.abandoned.isNotEmpty() }
        assertEquals(log, b.store.read(child), "the old worker wrote nothing")

        newGate.open()
        await("the new owner to finish") { b.queue.status("r") == RunStatus.DONE }
        assertEquals(listOf("X", "Y"), b.store.lastVisits("r"))
    }

    @Test
    fun `a parallel branch that outlives its failed run writes nothing`() {
        val b = newBackend()
        val gate = Gate()
        val executor = Executors.newFixedThreadPool(2)
        try {
            val w = worker(b.store, b.queue, configure = { it.addParallelNodeExecutor("A", executor) }) { s ->
                diamond(s) { call ->
                    if (call.node == "B") {
                        gate.entered.await()
                        error("B failed")
                    }
                    if (call.node == "C") gate.pass()
                }
            }.tracked()
            w.runner.submit("r")
            w.drive("r", RunStatus.FAILED)
            // The runner gives the run up just after finishing it.
            Thread.sleep(200)
            val log = b.store.read("r")
            gate.open()
            executor.shutdown()
            assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS))
            assertEquals(log, b.store.read("r"))
        } finally {
            gate.open()
            executor.shutdownNow()
        }
    }

    private fun lineWorker(b: Backend, events: Events, vararg names: String, pauseBefore: String? = null) =
        worker(b.store, b.queue, events) { s -> line(s, *names, pauseBefore = pauseBefore, onCall = calls::add) }.tracked()

    /** Submits [runId] to [old] and stops it before B. */
    private fun pausedOn(old: Worker, runId: String) {
        old.runner.submit(runId)
        old.drive(runId, RunStatus.WAITING)
        assertTrue(old.runner.wake(runId, mapOf(VISITS to listOf("approved"))))
    }

    @Test
    fun `a run goes on with a newer graph, and back with the older one`() {
        val b = newBackend()
        val old = lineWorker(b, Events(), "A", "B", "C", pauseBefore = "B")
        val new = lineWorker(b, Events(), "A", "B", "N", "C", pauseBefore = "N")

        pausedOn(old, "forward")
        new.drive("forward", RunStatus.WAITING)
        assertTrue(new.runner.wake("forward"))
        new.drive("forward", RunStatus.DONE)
        assertEquals(listOf("A", "B", "N", "C"), called("forward"))

        // Saved by the new graph at B, which the old one has.
        val newer = lineWorker(b, Events(), "A", "B", "C", "D", pauseBefore = "B")
        pausedOn(newer, "back")
        old.drive("back", RunStatus.DONE)
        assertEquals(listOf("A", "B", "C"), called("back"))
    }

    @Test
    fun `a run whose next node a graph lacks is left, untouched, for one that has it`() {
        val b = newBackend()
        val old = lineWorker(b, Events(), "A", "B", "C", pauseBefore = "B")
        pausedOn(old, "r")
        val events = Events()
        val renamed = lineWorker(b, events, "A", "B2", "C")
        val log = b.store.read("r")

        // More times than the attempt limit: being handed back is not an attempt.
        await("many hand-backs", 60) {
            renamed.runner.poll()
            events.handedBack.size > 7
        }
        await("the last hand-back") { b.queue.status("r") == RunStatus.RUNNABLE }
        assertEquals("r" to "B", events.handedBack.first())
        assertEquals("waiting for a runner whose graph has node B", renamed.runner.status("r")!!.error)
        assertEquals(0, renamed.runner.status("r")!!.attempts)
        assertEquals(log, b.store.read("r"))
        assertTrue(events.finished.isEmpty() && events.abandoned.isEmpty())

        old.drive("r", RunStatus.DONE)
        assertEquals(listOf("A", "B", "C"), called("r"))
        assertEquals(listOf("A", "approved", "B", "C"), b.store.lastVisits("r"))
    }

    @Test
    fun `a run is handed back if its old owner moved it to an unknown node during the claim`() {
        val b = newBackend()
        val old = lineWorker(b, Events(), "A", "B", "C", pauseBefore = "B")
        pausedOn(old, "r")
        // The new graph has B, until another writer saves a checkpoint heading elsewhere.
        val moved = AtomicBoolean()
        val racing = object : HistoryStore by b.store {
            override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
                if (events.single().kind == Kind.RUN_CLAIMED && moved.compareAndSet(false, true)) {
                    val saver = EventLogCheckpointSaver(b.store, serializer())
                    val latest = saver.get(config(runId)).get()
                    saver.put(
                        config(runId),
                        Checkpoint.builder().nodeId("A").nextNodeId("Z").state(latest.state()).build(),
                    )
                }
                return b.store.append(runId, expectedNextSeq, events)
            }
        }
        val events = Events()
        val w = worker(racing, b.queue, events) { s -> line(s, "A", "B", "C", onCall = calls::add) }.tracked()
        await("a hand-back") {
            w.runner.poll()
            events.handedBack.isNotEmpty()
        }
        assertEquals("r" to "Z", events.handedBack.first())
        assertEquals(listOf("A"), called("r"))
    }

    @Test
    fun `a graph that has lost a parallel group hands the run back`() {
        val b = newBackend()
        val old = worker(b.store, b.queue) { s -> diamond(s, calls::add) }.tracked()
        // Fail before the group, so that the run's next step is the group itself.
        val broken = worker(b.store, b.queue) { s ->
            diamond(s) { calls.add(it); if (it.node == "B") error("stop") }
        }.tracked()
        broken.runner.submit("r")
        broken.drive("r", RunStatus.FAILED)
        broken.runner.close()
        assertTrue(old.runner.wake("r"))
        val events = Events()
        val straight = lineWorker(b, events, "A", "B", "D")
        await("a hand-back") {
            straight.runner.poll()
            events.handedBack.isNotEmpty()
        }
        assertContains(events.handedBack.first().second, "PARALLEL")
        old.drive("r", RunStatus.DONE)
    }

    private fun Backend.conversations(): ConversationRegistry =
        (queue as? PostgresRunQueue)?.let { PostgresConversationRegistry(pool!!) } ?: InMemoryConversationRegistry()

    @Test
    fun `a submitted run is recorded as its subject's, and only theirs`() {
        val b = newBackend()
        val registry = b.conversations()
        val w = worker(b.store, b.queue, conversations = registry) { chain(it) }.tracked()
        val ann = Subject.known("ann")
        assertTrue(w.runner.submit("r", subject = ann))
        assertFalse(w.runner.submit("r", subject = ann))
        assertFailsWith<IllegalStateException> { w.runner.submit("r", subject = Subject.anonymous("v")) }
        w.runner.submit("nobody's")
        assertEquals(listOf("r"), registry.of(ann).map { it.logId })
        assertEquals(null, registry.get("nobody's"))
        val without = worker(b.store, b.queue) { chain(it) }.tracked()
        assertFailsWith<IllegalStateException> { without.runner.submit("x", subject = ann) }
        assertEquals(emptyList(), b.store.read("x"))
    }

    @Test
    fun `erasing a subject stops a run in progress, which leaves nothing behind`() {
        val b = newBackend()
        val registry = b.conversations()
        val gate = Gate()
        val events = Events()
        val w = worker(b.store, b.queue, events, conversations = registry) { s ->
            chain(s, { calls.add(it); if (it.node == "B") gate.pass() })
        }.tracked()
        val ann = Subject.known("ann")
        w.runner.submit("r", mapOf(VISITS to listOf("secret")), ann)
        w.runner.poll()
        gate.entered.await()

        assertEquals(1, Cleanup(b.store as ErasableStore, registry, b.queue).erase(ann))
        gate.open()
        await("the worker to let go") { events.abandoned.isNotEmpty() }

        assertEquals(emptyList(), b.store.read("r"))
        assertEquals(null, w.runner.status("r"))
        assertEquals(listOf("A", "B"), called("r"), "C never ran")
        assertTrue(events.finished.isEmpty())
        assertFailsWith<LogErasedException> { w.runner.submit("r", subject = ann) }
        assertEquals(emptyList(), registry.of(ann))
        assertEquals(null, w.runner.status("r"))
    }

    @Test
    fun `runs reuse the runner's threads`() {
        val b = newBackend()
        val threads = ConcurrentHashMap.newKeySet<String>()
        val w = worker(b.store, b.queue, concurrency = 2) { s ->
            chain(s, { threads.add(Thread.currentThread().name) })
        }.tracked()
        val runs = (0 until 100).map { "r$it" }
        runs.forEach { w.runner.submit(it) }
        w.runner.start()
        await("the runs", 60) { runs.all { b.queue.status(it) == RunStatus.DONE } }
        assertTrue(threads.all { it.startsWith("durable-") }, "$threads")
        // A thread can still be ending one run as the next one starts.
        assertTrue(threads.size <= 8, "${threads.size} threads for 100 runs, two at a time")
    }

    @Test
    fun `retries and timers work on the real clock`() {
        val b = newBackend()
        val failures = AtomicInteger(2)
        val w = worker(
            b.store, b.queue,
            retry = RetryPolicy.exponential(3, Duration.ofMillis(100)),
            timers = { _, _ -> Timer(Instant.now().plusMillis(300), mapOf(VISITS to listOf("timed out"))) },
        ) { s ->
            chain(s, { calls.add(it); if (it.node == "C" && failures.getAndDecrement() > 0) error("C") }) { interruptBefore("B") }
        }.tracked()
        val started = System.nanoTime()
        w.runner.submit("r")
        w.runner.start()
        await("the run") { b.queue.status("r") == RunStatus.DONE }
        assertTrue(Duration.ofNanos(System.nanoTime() - started) >= Duration.ofMillis(600), "timer, then 100 and 200 ms")
        assertEquals(listOf("A", "B", "C", "C", "C"), called("r"))
        assertEquals(listOf("A", "timed out", "B", "C"), b.store.lastVisits("r"))
    }

    @Test
    fun `closing waits for the runs in progress and claims no more`() {
        val b = newBackend()
        val w = worker(b.store, b.queue) { s -> chain(s, { Thread.sleep(100) }) }.tracked()
        w.runner.submit("r")
        w.runner.poll()
        w.runner.close()
        assertEquals(RunStatus.DONE, b.queue.status("r"))
        w.runner.submit("later")
        assertEquals(0, w.runner.poll())
        assertFailsWith<IllegalStateException> { w.runner.start() }
    }
}

class InMemoryRunnerTest : RunnerContract() {
    override fun newBackend() = memoryBackend()

    /** Only in memory: runs must end quickly enough to end while [Runner.poll] is looking at them. */
    @Test
    fun `polling is safe while runs are ending`() {
        val b = newBackend()
        val w = worker(b.store, b.queue) { chain(it) }
        try {
            repeat(3_000) {
                w.runner.submit("r$it")
                while (b.queue.status("r$it") != RunStatus.DONE) w.runner.poll()
            }
        } finally {
            w.runner.close(Duration.ofSeconds(5))
        }
    }
}

class PostgresRunnerTest : RunnerContract() {
    override fun newBackend() = postgresBackend()
}
