package durable.testkit

import durable.Backlog
import durable.RunQueue
import durable.RunStatus
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

private const val LONG = 60_000L

/** What every [RunQueue] must do. */
abstract class RunQueueContract {
    protected abstract fun newQueue(): RunQueue

    private fun RunQueue.claimOne(owner: String = "w", lease: Long = LONG) = claim(owner, lease, 1).single()

    /** A claim whose lease has already run out. */
    private fun RunQueue.claimAndExpire(owner: String = "w") = claimOne(owner, 1).also { Thread.sleep(30) }

    @Test
    fun `a claim says how long the run had been due, not how long it was held back on purpose`() {
        val q = newQueue()
        q.submit("r")
        Thread.sleep(120)
        val first = q.claimOne()
        assertTrue(first.dueForMillis in 100..3_000, "due for ${first.dueForMillis} ms")

        q.finish(first, RunStatus.RUNNABLE, delayMillis = 1_000)
        Thread.sleep(1_150)
        val second = q.claimOne()
        assertTrue(second.dueForMillis in 50..700, "due for ${second.dueForMillis} ms, of 1150 since it was finished")
    }

    @Test
    fun `the backlog counts the runs a claim would give out, and how long the oldest has been due`() {
        val q = newQueue()
        assertEquals(Backlog(0, 0), q.backlog())
        listOf("a", "b", "c").forEach { q.submit(it) }
        Thread.sleep(60)
        val waiting = q.backlog()
        assertEquals(3, waiting.due)
        assertTrue(waiting.oldestDueForMillis >= 50, "oldest ${waiting.oldestDueForMillis} ms")

        val held = q.claimOne()
        assertEquals(2, q.backlog().due, "a run with a lease that holds is not waiting")
        q.finish(held, RunStatus.RUNNABLE, delayMillis = 60_000)
        assertEquals(2, q.backlog().due, "nor is one held back")
        q.finish(q.claimOne(), RunStatus.DONE)
        assertEquals(1, q.backlog().due, "nor a finished one")

        val last = q.claimAndExpire()
        assertEquals(1, q.backlog().due, "a run whose lease ran out is waiting again: ${last.runId}")
    }

    @Test
    fun `a run is submitted once`() {
        val q = newQueue()
        assertNull(q.get("r"))
        assertTrue(q.submit("r"))
        assertFalse(q.submit("r"))
        val info = q.get("r")!!
        assertEquals(RunStatus.RUNNABLE, info.status)
        assertEquals(0L to 0, info.epoch to info.attempts)
    }

    @Test
    fun `a claimed run is not claimed again while its lease holds`() {
        val q = newQueue()
        q.submit("r")
        val lease = q.claimOne("a")
        assertEquals(listOf("r", "a", 1L, 1), listOf(lease.runId, lease.owner, lease.epoch, lease.attempt))
        assertEquals(emptyList(), q.claim("b", LONG, 10))
        assertEquals(RunStatus.RUNNING to "a", q.get("r")!!.let { it.status to it.owner })
    }

    @Test
    fun `claims take the longest due first, up to the limit, leaving excluded runs`() {
        val q = newQueue()
        listOf("c", "a", "b", "d").forEach { q.submit(it); Thread.sleep(5) }
        assertEquals(setOf("c", "b"), q.claim("w", LONG, 2, setOf("a")).map { it.runId }.toSet())
        assertEquals(listOf("a"), q.claim("w", LONG, 1).map { it.runId })
        assertEquals(listOf("d"), q.claim("w", LONG, 5).map { it.runId })
    }

    @Test
    fun `an expired lease passes to the next claimer and the old one stops working`() {
        val q = newQueue()
        q.submit("r")
        val old = q.claimAndExpire("a")
        val new = q.claimOne("b")
        assertEquals(2L to 2, new.epoch to new.attempt)
        assertFalse(q.heartbeat(old, LONG))
        assertFalse(q.finish(old, RunStatus.DONE))
        assertEquals(RunStatus.RUNNING to "b", q.get("r")!!.let { it.status to it.owner })
        assertTrue(q.heartbeat(new, LONG))
        assertTrue(q.finish(new, RunStatus.DONE))
    }

    @Test
    fun `a run handed back is claimed again only after the delay, and the claim is not counted`() {
        val q = newQueue()
        q.submit("r")
        val first = q.claimOne("a")
        assertTrue(q.handBack(first, 200, "not for me"))
        val info = q.get("r")!!
        assertEquals(listOf(RunStatus.RUNNABLE, null, 1L, 0, "not for me"), listOf(info.status, info.owner, info.epoch, info.attempts, info.error))
        assertEquals(emptyList(), q.claim("b", LONG, 10))
        assertFalse(q.heartbeat(first, LONG))
        assertFalse(q.finish(first, RunStatus.DONE))
        Thread.sleep(300)
        val second = q.claimOne("b")
        assertEquals(2L to 1, second.epoch to second.attempt)
        assertNull(q.get("r")!!.error)
    }

    @Test
    fun `handing back keeps the attempts counted before, and needs the lease`() {
        val q = newQueue()
        q.submit("r")
        val old = q.claimAndExpire("a")
        val new = q.claimOne("b")
        assertFalse(q.handBack(old, 0, "late"))
        assertEquals(RunStatus.RUNNING, q.get("r")!!.status)
        assertTrue(q.handBack(new, 0, "not for me"))
        assertEquals(1, q.get("r")!!.attempts)
        assertFalse(q.handBack(new, 0, "twice"))
    }

    @Test
    fun `a run left with a delay is claimed only once it is over`() {
        for (status in listOf(RunStatus.RUNNABLE, RunStatus.SLEEPING)) {
            val q = newQueue()
            q.submit("r")
            assertTrue(q.finish(q.claimOne(), status, "later", 300))
            assertEquals(Triple(status, 0, "later"), q.get("r")!!.let { Triple(it.status, it.attempts, it.error) })
            assertEquals(emptyList(), q.claim("w", LONG, 10))
            Thread.sleep(400)
            val again = q.claimOne()
            assertEquals(2L to 1, again.epoch to again.attempt)
            assertEquals(RunStatus.RUNNING, q.get("r")!!.status)
        }
    }

    @Test
    fun `a sleeping run can be woken early, but not a run waiting out a delay`() {
        val q = newQueue()
        q.submit("sleeping")
        q.finish(q.claimOne(), RunStatus.SLEEPING, delayMillis = LONG)
        assertTrue(q.wake("sleeping"))
        assertEquals("sleeping", q.claimOne().runId)

        q.submit("retrying")
        q.finish(q.claimOne(), RunStatus.RUNNABLE, delayMillis = LONG)
        assertFalse(q.wake("retrying"))
        assertEquals(emptyList(), q.claim("w", LONG, 10))
    }

    @Test
    fun `only runnable and sleeping runs take a delay, and not a negative one`() {
        val q = newQueue()
        q.submit("r")
        val lease = q.claimOne()
        for (status in listOf(RunStatus.WAITING, RunStatus.DONE, RunStatus.FAILED)) {
            assertFailsWith<IllegalArgumentException> { q.finish(lease, status, delayMillis = 1) }
        }
        assertFailsWith<IllegalArgumentException> { q.finish(lease, RunStatus.SLEEPING, delayMillis = -1) }
        assertEquals(RunStatus.RUNNING, q.get("r")!!.status)
    }

    @Test
    fun `the statuses of many runs are read at once, leaving out unknown ones`() {
        val q = newQueue()
        listOf("a", "b_%", "c").forEach { q.submit(it) }
        q.finish(q.claim("w", LONG, 1, setOf("b_%", "c")).single(), RunStatus.DONE)
        assertEquals(
            mapOf("a" to RunStatus.DONE, "b_%" to RunStatus.RUNNABLE),
            q.statuses(listOf("a", "b_%", "unknown", "a")),
        )
        assertEquals(emptyMap(), q.statuses(emptyList()))
    }

    @Test
    fun `an earlier lease stops working even if the same owner claimed again`() {
        val q = newQueue()
        q.submit("r")
        val old = q.claimAndExpire("a")
        val new = q.claimOne("a")
        assertFalse(q.heartbeat(old, LONG))
        assertFalse(q.finish(old, RunStatus.DONE))
        assertEquals(RunStatus.RUNNING, q.get("r")!!.status)
        assertTrue(q.finish(new, RunStatus.DONE))
    }

    @Test
    fun `an expired run is not claimed by someone who excludes it`() {
        val q = newQueue()
        q.submit("r")
        q.claimAndExpire()
        assertEquals(emptyList(), q.claim("w", LONG, 1, setOf("r")))
    }

    @Test
    fun `a heartbeat keeps a run`() {
        val q = newQueue()
        q.submit("r")
        val lease = q.claimOne("a", 300)
        repeat(4) {
            Thread.sleep(100)
            assertTrue(q.heartbeat(lease, 300))
        }
        assertEquals(emptyList(), q.claim("b", LONG, 1))
    }

    @Test
    fun `an expired lease that nobody took can be extended`() {
        val q = newQueue()
        q.submit("r")
        val lease = q.claimAndExpire()
        assertTrue(q.heartbeat(lease, LONG))
        assertEquals(emptyList(), q.claim("b", LONG, 1))
    }

    @Test
    fun `a finished run is claimed only if left runnable`() {
        val q = newQueue()
        for (status in listOf(RunStatus.WAITING, RunStatus.DONE, RunStatus.FAILED, RunStatus.RUNNABLE)) {
            q.submit(status.name)
            val lease = q.claim("w", LONG, 1).single()
            assertTrue(q.finish(lease, status, if (status == RunStatus.FAILED) "boom 'quoted' é" else null))
            val info = q.get(status.name)!!
            assertEquals(status, info.status)
            assertNull(info.owner)
            assertEquals(0, info.attempts)
            assertEquals(if (status == RunStatus.FAILED) "boom 'quoted' é" else null, info.error)
            assertFalse(q.heartbeat(lease, LONG))
            assertFalse(q.finish(lease, RunStatus.DONE))
        }
        assertEquals(listOf(RunStatus.RUNNABLE.name), q.claim("w", LONG, 10).map { it.runId })
    }

    @Test
    fun `cancelling ends a run that has not ended, whatever it is doing, for good`() {
        val q = newQueue()
        // Waiting for a worker, paused, sleeping, failed: none of them can be claimed or woken after.
        for (status in listOf(RunStatus.RUNNABLE, RunStatus.WAITING, RunStatus.SLEEPING, RunStatus.FAILED)) {
            val id = status.name
            q.submit(id)
            if (status != RunStatus.RUNNABLE) q.finish(q.claimOne(), status)
            assertTrue(q.cancel(id, "no longer wanted: 'é'"), id)
            val info = q.get(id)!!
            assertEquals(RunStatus.CANCELLED, info.status, id)
            assertNull(info.owner)
            assertEquals("no longer wanted: 'é'", info.error)
            assertFalse(q.wake(id), "a cancelled run is not woken: $id")
            assertFalse(q.cancel(id), "nor cancelled twice: $id")
        }
        assertEquals(emptyList(), q.claim("w", LONG, 10), "and never claimed")
        assertEquals(0, q.backlog().due)
    }

    @Test
    fun `cancelling a run that a worker has takes it away from the worker`() {
        val q = newQueue()
        q.submit("CANCEL_RUNNING")
        val lease = q.claimOne()
        assertTrue(q.cancel("CANCEL_RUNNING"))
        assertEquals(RunStatus.CANCELLED, q.get("CANCEL_RUNNING")!!.status)
        assertFalse(q.heartbeat(lease, LONG))
        assertFalse(q.finish(lease, RunStatus.DONE))
        assertFalse(q.handBack(lease, 0, "not now"))
        assertEquals(RunStatus.CANCELLED, q.get("CANCEL_RUNNING")!!.status)
        assertEquals(emptyList(), q.claim("x", LONG, 10))
    }

    @Test
    fun `a run that is done, or unknown, is not cancelled`() {
        val q = newQueue()
        q.submit("d")
        q.finish(q.claimOne(), RunStatus.DONE)
        assertFalse(q.cancel("d"))
        assertEquals(RunStatus.DONE, q.get("d")!!.status)
        assertFalse(q.cancel("unknown"))
    }

    @Test
    fun `waking makes a waiting or failed run runnable, once`() {
        val q = newQueue()
        for (status in listOf(RunStatus.WAITING, RunStatus.FAILED)) {
            q.submit(status.name)
            q.finish(q.claimOne(), status, "e")
            assertTrue(q.wake(status.name))
            assertFalse(q.wake(status.name))
            assertNull(q.get(status.name)!!.error)
            val lease = q.claimOne()
            assertEquals(2L to 1, lease.epoch to lease.attempt)
            assertFalse(q.wake(status.name), "running")
            q.finish(lease, RunStatus.DONE)
            assertFalse(q.wake(status.name), "done")
        }
        assertFalse(q.wake("unknown"))
    }

    @Test
    fun `a run nudged while a worker has it is not left paused, but runnable at once`() {
        for (status in listOf(RunStatus.WAITING, RunStatus.SLEEPING)) {
            val q = newQueue()
            q.submit("r")
            val first = q.claimOne()
            assertTrue(q.nudge("r"))
            assertEquals(RunStatus.RUNNING, q.get("r")!!.status, "the worker keeps it")
            assertTrue(q.finish(first, status, delayMillis = if (status == RunStatus.SLEEPING) LONG else 0))
            assertEquals(RunStatus.RUNNABLE, q.get("r")!!.status)

            // The claim used it up.
            assertTrue(q.finish(q.claimOne(), status, delayMillis = if (status == RunStatus.SLEEPING) LONG else 0))
            assertEquals(status, q.get("r")!!.status)
        }
    }

    @Test
    fun `a nudge changes no other ending, and nothing without a worker`() {
        val q = newQueue()
        assertFalse(q.nudge("r"), "unknown")
        q.submit("r")
        assertFalse(q.nudge("r"), "runnable")
        val retried = q.claimOne()
        q.nudge("r")
        q.finish(retried, RunStatus.RUNNABLE, delayMillis = LONG)
        assertEquals(emptyList(), q.claim("w", LONG, 1), "still held back")

        for (status in listOf(RunStatus.DONE, RunStatus.FAILED)) {
            q.submit("$status")
            val lease = q.claimOne()
            q.nudge("$status")
            q.finish(lease, status)
            assertEquals(status, q.get("$status")!!.status)
        }
        q.submit("w")
        q.finish(q.claimOne(), RunStatus.WAITING)
        assertFalse(q.nudge("w"), "waiting")
        assertEquals(RunStatus.WAITING, q.get("w")!!.status)
    }

    @Test
    fun `bad input is refused`() {
        val q = newQueue()
        assertFailsWith<IllegalArgumentException> { q.submit("a\u0000b") }
        q.submit("r")
        val lease = q.claimOne()
        assertFailsWith<IllegalArgumentException> { q.finish(lease, RunStatus.RUNNING) }
        assertFailsWith<IllegalArgumentException> { q.finish(lease, RunStatus.FAILED, "a\u0000b") }
        assertEquals(RunStatus.RUNNING, q.get("r")!!.status)
        assertFailsWith<IllegalArgumentException> { q.list(RunStatus.RUNNABLE, limit = 0) }
        assertFailsWith<IllegalArgumentException> { q.list(RunStatus.RUNNABLE, limit = -1) }
    }

    @Test
    fun `runs can be listed by status in pages and counted`() {
        val q = newQueue()
        assertEquals(emptyMap(), q.counts())
        assertEquals(emptyList(), q.list(RunStatus.FAILED))

        listOf("f3", "f1", "f2", "f4").forEach {
            q.submit(it)
            q.finish(q.claimOne(), RunStatus.FAILED, "err-$it")
        }
        q.submit("w1")
        q.finish(q.claimOne(), RunStatus.WAITING)
        q.submit("d1")
        q.finish(q.claimOne(), RunStatus.DONE)
        q.submit("r1")

        assertEquals(
            mapOf(RunStatus.FAILED to 4, RunStatus.WAITING to 1, RunStatus.DONE to 1, RunStatus.RUNNABLE to 1),
            q.counts(),
        )

        val page1 = q.list(RunStatus.FAILED, limit = 2)
        assertEquals(listOf("f1", "f2"), page1.map { it.runId })
        assertEquals(listOf("err-f1", "err-f2"), page1.map { it.error })

        val page2 = q.list(RunStatus.FAILED, limit = 2, after = page1.last().runId)
        assertEquals(listOf("f3", "f4"), page2.map { it.runId })

        val page3 = q.list(RunStatus.FAILED, limit = 2, after = page2.last().runId)
        assertEquals(emptyList(), page3)

        assertEquals(listOf("w1"), q.list(RunStatus.WAITING).map { it.runId })
        assertEquals(emptyList(), q.list(RunStatus.SLEEPING))
    }

    @Test
    fun `concurrent claimers never get the same run, among many idle ones`() {
        val q = newQueue()
        // Mostly idle runs: waiting ones must never be handed out.
        repeat(10_000) { q.submit("idle-$it") }
        q.claim("setup", LONG, 10_000).forEach { q.finish(it, RunStatus.WAITING) }
        val runnable = (0 until 300).map { "run-$it" }
        runnable.forEach { q.submit(it) }

        val claimed = ConcurrentLinkedQueue<String>()
        val pool = Executors.newFixedThreadPool(16)
        repeat(16) { w ->
            pool.execute {
                var empty = 0
                // A claimer can come away empty while others hold the rows, so ask a few times.
                while (empty < 3) {
                    val got = q.claim("w$w", LONG, 7)
                    if (got.isEmpty()) empty++ else claimed.addAll(got.map { it.runId })
                }
            }
        }
        pool.shutdown()
        assertTrue(pool.awaitTermination(60, TimeUnit.SECONDS))
        assertEquals(runnable.sorted(), claimed.sorted())
    }
}
