package durable.runner

import durable.InMemoryHistoryStore
import durable.InMemoryRunQueue
import durable.Kind
import durable.RunQueue
import durable.RunStatus
import durable.saver.EventLogCheckpointSaver
import durable.saver.Timer
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.state.AgentState
import java.sql.SQLException
import java.time.Duration
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import org.bsc.langgraph4j.CompileConfig
import java.util.concurrent.CompletableFuture
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.StateGraph

private val SECOND: Duration = Duration.ofSeconds(1)
private val DAY: Duration = Duration.ofDays(1)

/** The runner and its queue share one clock, which moves only when a test moves it. */
class TimerAndRetryTest {
    private val clock = ManualClock()
    private val backend = Backend(InMemoryHistoryStore(), InMemoryRunQueue { clock.millis() })
    private val calls = ConcurrentLinkedQueue<Call>()
    private val events = Events()
    private val workers = mutableListOf<Worker>()

    @AfterTest
    fun stop() = workers.forEach { it.runner.close(Duration.ofSeconds(5)) }

    private fun called() = calls.map { it.node }

    /** How often each node is still to fail. */
    private val failing = ConcurrentHashMap<String, AtomicInteger>()

    private fun fail(node: String, times: Int) {
        failing[node] = AtomicInteger(times)
    }

    private val onCall: (Call) -> Unit = {
        calls.add(it)
        if ((failing[it.node]?.getAndDecrement() ?: 0) > 0) error("${it.node} failed")
    }

    private fun runner(
        retry: RetryPolicy = RetryPolicy.NONE,
        timers: TimerPolicy<AgentState>? = null,
        queue: RunQueue = backend.queue,
        nodeRetry: Map<String, RetryPolicy> = emptyMap(),
        graph: (EventLogCheckpointSaver<AgentState>) -> CompiledGraph<AgentState> = { chain(it, onCall) },
    ) = worker(backend.store, queue, events, retry = retry, nodeRetry = nodeRetry, timers = timers, clock = clock, graph = graph)
        .also { workers.add(it) }

    private fun pausing(timers: TimerPolicy<AgentState>, queue: RunQueue = backend.queue) =
        runner(timers = timers, queue = queue) { chain(it, onCall) { interruptBefore("B") } }

    /** Lets the runner claim what is due now, and waits for it to finish with it. */
    private fun Worker.step(): Int {
        val claimed = runner.poll()
        await("the run to be put down") { runner.status("r")!!.status != RunStatus.RUNNING && !runner.holds("r") }
        return claimed
    }

    private fun Worker.status() = runner.status("r")!!.status

    private fun count(kind: Kind) = backend.store.kinds("r").count { it == kind }

    private fun backoff(attempts: Int) = RetryPolicy.exponential(attempts, Duration.ofSeconds(10))

    @Test
    fun `a failing node is retried with growing delays until it succeeds`() {
        fail("B", 3)
        val w = runner(backoff(5))
        w.runner.submit("r")
        w.step()
        for (delay in listOf(10L, 20L, 40L)) {
            assertEquals(RunStatus.RUNNABLE, w.status())
            assertContains(w.runner.status("r")!!.error!!, "B failed")
            assertFalse(w.runner.wake("r"), "nothing to wake: it is due by itself")
            clock.advance(Duration.ofSeconds(delay) - SECOND)
            assertEquals(0, w.step(), "not due before $delay s")
            clock.advance(SECOND)
            assertEquals(1, w.step(), "due after $delay s")
        }
        assertEquals(RunStatus.DONE, w.status())
        assertEquals(listOf("A", "B", "B", "B", "B", "C"), called())
        assertEquals(1, calls.filter { it.node == "B" }.map { it.key }.toSet().size, "every try used one key")
        assertEquals(listOf(10L, 20L, 40L), events.retrying.map { it.second.seconds })
        assertEquals(3, count(Kind.RUN_FAILED))
    }

    @Test
    fun `the attempt limit fails the run, and waking it starts a new count`() {
        fail("B", 100)
        val w = runner(backoff(3))
        w.runner.submit("r")
        repeat(3) {
            assertEquals(1, w.step())
            clock.advance(DAY)
        }
        assertEquals(RunStatus.FAILED, w.status())
        assertEquals(0, w.step())
        assertEquals(3, calls.count { it.node == "B" })

        assertTrue(w.runner.wake("r"))
        repeat(3) {
            assertEquals(1, w.step())
            clock.advance(DAY)
        }
        assertEquals(RunStatus.FAILED, w.status())
        assertEquals(6, calls.count { it.node == "B" })
    }

    @Test
    fun `each step of a run gets its own count`() {
        fail("B", 2)
        fail("C", 2)
        val w = runner(backoff(3))
        w.runner.submit("r")
        repeat(5) {
            w.step()
            clock.advance(DAY)
        }
        assertEquals(RunStatus.DONE, w.status())
        assertEquals(listOf("A", "B", "B", "B", "C", "C", "C"), called())
    }

    @Test
    fun `retries are counted across runners`() {
        fail("B", 100)
        repeat(3) {
            val w = runner(backoff(3))
            w.runner.submit("r")
            assertEquals(1, w.step())
            w.runner.close()
            clock.advance(DAY)
        }
        assertEquals(RunStatus.FAILED, backend.queue.status("r"))
        assertEquals(3, calls.count { it.node == "B" })
    }

    @Test
    fun `a node's own policy replaces the global one for that node only`() {
        fail("B", 1)
        fail("C", 1)
        val w = runner(backoff(5), nodeRetry = mapOf("B" to RetryPolicy.exponential(3, SECOND)))
        w.runner.submit("r")
        w.step()
        // B's own delay, one second, and not the global ten.
        clock.advance(SECOND)
        assertEquals(1, w.step())
        assertEquals(RunStatus.RUNNABLE, w.status(), "now C failed")
        clock.advance(SECOND)
        assertEquals(0, w.step(), "C waits the global ten seconds")
        clock.advance(Duration.ofSeconds(9))
        w.step()
        assertEquals(RunStatus.DONE, w.status())
        assertEquals(listOf("A", "B", "B", "C", "C"), called())
        assertEquals(listOf(1L, 10L), events.retrying.map { it.second.seconds })
    }

    @Test
    fun `a node that is never retried fails its run at once, whatever the global policy`() {
        fail("B", 1)
        val w = runner(backoff(5), nodeRetry = mapOf("B" to RetryPolicy.NONE))
        w.runner.submit("r")
        w.step()
        assertEquals(RunStatus.FAILED, w.status())
        assertEquals(listOf("A", "B"), called())
        assertEquals(0, count(Kind.RUN_FAILED))
        assertTrue(events.retrying.isEmpty())
    }

    @Test
    fun `a node's attempt limit is its own`() {
        fail("B", 100)
        val w = runner(backoff(5), nodeRetry = mapOf("B" to RetryPolicy.exponential(2, SECOND)))
        w.runner.submit("r")
        repeat(2) {
            assertEquals(1, w.step())
            clock.advance(DAY)
        }
        assertEquals(RunStatus.FAILED, w.status())
        assertEquals(2, calls.count { it.node == "B" })
    }

    @Test
    fun `the policy of a parallel group is named by the group`() {
        fail("B", 1)
        val group = "__PARALLEL__(A)"
        val w = runner(backoff(5), nodeRetry = mapOf(group to RetryPolicy.exponential(2, SECOND))) { diamond(it, onCall) }
        w.runner.submit("r")
        w.step()
        assertEquals(listOf(1L), events.retrying.map { it.second.seconds })
    }

    private fun diamondRetrying(nodeRetry: Map<String, RetryPolicy>) =
        runner(backoff(5), nodeRetry = nodeRetry) { diamond(it, onCall) }

    @Test
    fun `naming one branch gives its whole group the policy, whichever branch fails`() {
        for (named in listOf("B", "C")) {
            calls.clear()
            events.retrying.clear()
            fail("B", 1)
            val w = worker(
                InMemoryHistoryStore(), InMemoryRunQueue { clock.millis() }, events, retry = backoff(5), clock = clock,
                nodeRetry = mapOf(named to RetryPolicy.exponential(2, SECOND)),
            ) { diamond(it, onCall) }.also { workers.add(it) }
            w.runner.submit("r")
            w.runner.poll()
            await("the retry") { events.retrying.isNotEmpty() }
            assertEquals(listOf(1L), events.retrying.map { it.second.seconds }, "named $named")
        }
    }

    @Test
    fun `a branch that is never to be retried is not retried by the global policy`() {
        fail("B", 1)
        val w = diamondRetrying(mapOf("B" to RetryPolicy.NONE))
        w.runner.submit("r")
        w.step()
        assertEquals(RunStatus.FAILED, w.status())
    }

    @Test
    fun `branches of one group cannot name different policies`() {
        val one = RetryPolicy.exponential(2, SECOND)
        val other = RetryPolicy.exponential(3, SECOND)
        for (bad in listOf(mapOf("B" to one, "C" to other), mapOf("__PARALLEL__(A)" to one, "C" to RetryPolicy.NONE))) {
            val error = assertFailsWith<IllegalArgumentException> { diamondRetrying(bad) }
            assertContains(error.message!!, "retried together")
        }
        diamondRetrying(mapOf("B" to one, "C" to one, "__PARALLEL__(A)" to one))
    }

    @Test
    fun `listeners are told which node threw, and what it threw`() {
        fail("C", 1)
        val w = diamondRetrying(emptyMap())
        w.runner.submit("r")
        w.step()
        val (node, cause) = events.nodeFailures.single()
        assertEquals("C", node, "the branch, not the group")
        assertEquals("C failed", cause.message)
        assertEquals(IllegalStateException::class, cause::class)
        assertEquals(listOf(cause), events.retryCauses.toList())
    }

    @Test
    fun `a run that fails reports what the node threw, with a cause of its own kept`() {
        val own = IllegalStateException("the service is down", java.io.IOException("reset"))
        val w = runner { chain(it, { call -> if (call.node == "B") throw own }) }
        w.runner.submit("r")
        w.step()
        assertEquals(RunStatus.FAILED, w.status())
        assertTrue(events.finished.single().third === own, "the exception itself: ${events.finished.single().third}")
        assertEquals("B", events.nodeFailures.single().first)
        assertContains(w.runner.status("r")!!.error!!, "reset", message = "the stored error is the innermost cause, as before")
    }

    @Test
    fun `without a trace the listener still gets what the node threw, and no node`() {
        val own = IllegalStateException("no trace here")
        val w = runner { saver ->
            val g = StateGraph<AgentState>(channels, serializer())
            g.addNode("A", AsyncNodeActionWithConfig<AgentState> { _, _ -> CompletableFuture.failedFuture(own) })
            g.addEdge(START, "A").addEdge("A", END)
            g.compile(CompileConfig.builder().checkpointSaver(saver).build())
        }
        w.runner.submit("r")
        w.step()
        assertTrue(events.finished.single().third === own, "${events.finished.single().third}")
        assertEquals(0, events.nodeFailures.size)
    }

    @Test
    fun `a node the graph does not have is refused, so a misspelt name cannot leave a node unprotected`() {
        val error = assertFailsWith<IllegalArgumentException> {
            runner(nodeRetry = mapOf("charge" to RetryPolicy.NONE, "B" to RetryPolicy.NONE))
        }
        assertContains(error.message!!, "charge")
        assertFalse("B" in error.message!!.substringAfter(":"))
    }

    @Test
    fun `an error not worth retrying fails the run at once, writing nothing more`() {
        fail("B", 1)
        val w = runner(RetryPolicy.exponential(5, SECOND) { it !is IllegalStateException })
        w.runner.submit("r")
        w.step()
        assertEquals(RunStatus.FAILED, w.status())
        assertEquals(0, count(Kind.RUN_FAILED))
    }

    @Test
    fun `the policy is told the node and the cause, and a broken one fails the run`() {
        fail("B", 1)
        val seen = ConcurrentLinkedQueue<Triple<Int, String?, String?>>()
        val w = runner({ failure, node, cause -> seen.add(Triple(failure, node, cause.message)); error("broken") })
        w.runner.submit("r")
        w.step()
        assertEquals(RunStatus.FAILED, w.status())
        assertEquals(Triple<Int, String?, String?>(1, "B", "B failed"), seen.single())
        assertContains(w.runner.status("r")!!.error!!, "broken")
    }

    @Test
    fun `the exponential policy doubles up to its cap, however late`() {
        val policy = RetryPolicy.exponential(10_000, SECOND, max = Duration.ofSeconds(5))
        val cause = Exception()
        assertEquals(listOf(1L, 2L, 4L, 5L, 5L), (1..5).map { policy.delayAfter(it, null, cause)!!.seconds })
        assertEquals(Duration.ofSeconds(5), policy.delayAfter(9_999, null, cause))
        assertEquals(null, policy.delayAfter(10_000, null, cause))
        assertFailsWith<IllegalArgumentException> { RetryPolicy.exponential(0, SECOND) }
    }

    @Test
    fun `the exponential policy supports random jitter within the cap`() {
        val cause = Exception()
        val policy = RetryPolicy.exponential(10, Duration.ofSeconds(10), max = Duration.ofSeconds(20), jitter = 0.5)
        val samples = (1..40).map { policy.delayAfter(2, null, cause)!!.toMillis() }
        assertTrue(samples.all { it in 10_000L..20_000L }, "delays outside [10s, 20s]: $samples")
        assertTrue(samples.distinct().size > 1, "expected jittered delays to vary: $samples")

        val full = RetryPolicy.exponential(10, Duration.ofSeconds(10), jitter = 1.0)
        val fullSamples = (1..40).map { full.delayAfter(1, null, cause)!!.toMillis() }
        assertTrue(fullSamples.all { it in 0L..10_000L }, "full jitter outside [0, 10s]: $fullSamples")

        // Zero initial delay never produces NaN even on very late attempts.
        val zero = RetryPolicy.exponential(10_000, Duration.ZERO, jitter = 0.5)
        assertEquals(Duration.ZERO, zero.delayAfter(9_999, null, cause))

        for (bad in listOf(-0.01, 1.01, Double.NaN)) {
            assertFailsWith<IllegalArgumentException>("$bad") { RetryPolicy.exponential(3, SECOND, jitter = bad) }
        }
    }

    private fun tomorrow(update: Map<String, Any> = emptyMap()) =
        TimerPolicy<AgentState> { _, _ -> Timer(clock.instant() + DAY, update) }

    @Test
    fun `a pause with a timer goes on at its time, with the timer's update`() {
        val asked = ConcurrentLinkedQueue<Pair<String, List<String>>>()
        val w = pausing({ node, state ->
            asked.add(node to state.visits())
            Timer(clock.instant() + DAY, mapOf(VISITS to listOf("timed out")))
        })
        w.runner.submit("r")
        w.step()
        assertEquals(RunStatus.SLEEPING, w.status())
        assertEquals("B" to listOf("A"), asked.single())

        clock.advance(DAY - SECOND)
        assertEquals(0, w.step())
        clock.advance(SECOND)
        assertEquals(1, w.step())
        assertEquals(RunStatus.DONE, w.status())
        assertEquals(listOf("A", "timed out", "B", "C"), backend.store.lastVisits("r"))
        assertEquals(1, count(Kind.TIMER_SET))
        assertEquals(1, count(Kind.TIMER_FIRED))
    }

    @Test
    fun `a timer that came due while no runner was running fires once`() {
        val first = pausing(tomorrow())
        first.runner.submit("r")
        first.step()
        first.runner.close()
        clock.advance(DAY.multipliedBy(30))

        val later = listOf(pausing(tomorrow()), pausing(tomorrow()))
        assertEquals(1, later.sumOf { it.runner.poll() })
        await("the run") { backend.queue.status("r") == RunStatus.DONE }
        clock.advance(DAY.multipliedBy(30))
        assertEquals(0, later.sumOf { it.runner.poll() })
        assertEquals(listOf("A", "B", "C"), called())
        assertEquals(1, count(Kind.TIMER_FIRED))
    }

    @Test
    fun `waking a sleeping run sets its timer aside`() {
        val w = pausing(tomorrow(mapOf(VISITS to listOf("timed out"))))
        w.runner.submit("r")
        w.step()
        assertTrue(w.runner.wake("r", mapOf(VISITS to listOf("approved"))))
        w.step()
        assertEquals(RunStatus.DONE, w.status())
        assertEquals(listOf("A", "approved", "B", "C"), backend.store.lastVisits("r"))
        assertEquals(0, count(Kind.TIMER_FIRED))
        clock.advance(DAY.multipliedBy(2))
        assertEquals(0, w.step())
    }

    /** The process stops after the timer is recorded, before the queue is told. */
    private class LosesFirstFinish(private val queue: RunQueue) : RunQueue by queue {
        private val lost = AtomicBoolean(false)
        override fun finish(lease: durable.Lease, status: RunStatus, error: String?, delayMillis: Long): Boolean {
            if (!lost.getAndSet(true)) throw SQLException("gone")
            return queue.finish(lease, status, error, delayMillis)
        }
    }

    @Test
    fun `a recorded timer stands after a crash`() {
        val asked = AtomicInteger()
        // A later answer each time it is asked, which must not move the timer.
        val w = pausing(
            { _, _ -> Timer(clock.instant() + DAY.multipliedBy(asked.incrementAndGet().toLong())) },
            LosesFirstFinish(backend.queue),
        )
        w.runner.submit("r")
        w.runner.poll()
        await("the crash") { events.abandoned.isNotEmpty() }
        await("the runner to let go") {
            clock.advance(Duration.ofMinutes(2))
            w.runner.poll() == 1
        }
        await("the run to sleep") { w.status() == RunStatus.SLEEPING }
        assertEquals(listOf("A"), called(), "not before its time")
        clock.advance(DAY)
        w.step()
        assertEquals(RunStatus.DONE, w.status())
        assertEquals(1, asked.get())
    }

    @Test
    fun `a pause found after a crash gets its timer`() {
        val saver = EventLogCheckpointSaver(backend.store, serializer())
        val w = pausing(tomorrow())
        w.runner.submit("r")
        // The graph paused, and the process stopped before asking for a timer.
        chain(saver, onCall) { interruptBefore("B") }
            .invoke(org.bsc.langgraph4j.GraphInput.args(emptyMap()), config("r"))
        w.step()
        assertEquals(RunStatus.SLEEPING, w.status())
        assertEquals(listOf("A"), called())
    }

    @Test
    fun `a node that fails after its timer fired is retried without waiting again`() {
        fail("B", 1)
        val w = runner(backoff(3), tomorrow(mapOf(VISITS to listOf("timed out")))) {
            chain(it, onCall) { interruptBefore("B") }
        }
        w.runner.submit("r")
        w.step()
        clock.advance(DAY)
        w.step()
        assertEquals(RunStatus.RUNNABLE, w.status())
        clock.advance(Duration.ofSeconds(10))
        w.step()
        assertEquals(RunStatus.DONE, w.status())
        assertEquals(listOf("A", "timed out", "B", "C"), backend.store.lastVisits("r"))
        assertEquals(1, count(Kind.TIMER_FIRED))
    }

    @Test
    fun `a node that interrupts again gets a new timer, with the new update`() {
        val asked = AtomicInteger()
        // The first time out does not approve; the second does.
        val w = runner(
            timers = { _, _ -> Timer(clock.instant() + DAY, mapOf("approved" to (asked.incrementAndGet() > 1))) },
        ) { approvalGraph(it, onCall) }
        w.runner.submit("r")
        w.step()
        assertTrue(w.runner.wake("r", mapOf("approved" to false)))
        w.step()
        assertEquals(RunStatus.SLEEPING, w.status())
        clock.advance(DAY)
        w.step()
        assertEquals(RunStatus.DONE, w.status())
        assertEquals(listOf("A"), called())
        assertEquals(2, asked.get())
    }

    @Test
    fun `a timer between two ticks of the queue waits for the later one`() {
        val w = pausing({ _, _ -> Timer(clock.instant() + DAY + Duration.ofNanos(500_000)) })
        w.runner.submit("r")
        w.step()
        clock.advance(DAY)
        assertEquals(0, w.step(), "claiming now would only put it back to sleep")
        clock.advance(Duration.ofMillis(1))
        w.step()
        assertEquals(RunStatus.DONE, w.status())
    }

    @Test
    fun `a runner whose clock is behind puts the run back to sleep`() {
        val behind = ManualClock(clock.instant() - Duration.ofMinutes(5))
        val w = worker(
            backend.store, backend.queue, timers = { _, _ -> Timer(behind.instant() + DAY) }, clock = behind,
        ) { chain(it, onCall) { interruptBefore("B") } }.also { workers.add(it) }
        w.runner.submit("r")
        w.step()
        clock.advance(DAY)
        assertEquals(1, w.step(), "due by the queue's clock")
        assertEquals(RunStatus.SLEEPING, w.status())
        assertEquals(listOf("A"), called())
        behind.advance(DAY)
        clock.advance(DAY)
        w.step()
        assertEquals(RunStatus.DONE, w.status())
    }

    @Test
    fun `a time already past fires at the next poll, and a far one does not overflow`() {
        val w = pausing({ _, _ -> Timer(Instant.EPOCH) })
        w.runner.submit("r")
        w.step()
        assertEquals(RunStatus.SLEEPING, w.status())
        w.step()
        assertEquals(RunStatus.DONE, w.status())

        val far = pausing({ _, _ -> Timer(Instant.MAX) })
        far.runner.submit("far")
        far.runner.poll()
        await("the run to sleep") { backend.queue.status("far") == RunStatus.SLEEPING }
        clock.advance(DAY.multipliedBy(400))
        far.runner.poll()
        await("the run to sleep again") { backend.queue.get("far")!!.let { it.epoch == 2L && it.status == RunStatus.SLEEPING } }
    }

    @Test
    fun `a signal sets a sleeping run's timer aside`() {
        val w = pausing({ _, _ -> Timer(clock.instant() + DAY, mapOf(VISITS to listOf("timer"))) })
        w.runner.submit("r")
        w.step()
        assertEquals(RunStatus.SLEEPING, w.status())

        assertEquals(SignalResult.DELIVERED, w.runner.signal("r", "s", mapOf(VISITS to listOf("signal"))))
        w.step()

        assertEquals(RunStatus.DONE, w.status())
        assertEquals(listOf("A", "signal", "B", "C"), backend.store.lastVisits("r"))
        clock.advance(DAY)
        assertEquals(0, w.step())
        assertEquals(0, count(Kind.TIMER_FIRED))
    }

}
