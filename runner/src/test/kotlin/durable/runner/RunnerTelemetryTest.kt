package durable.runner

import durable.Backlog
import durable.InMemoryHistoryStore
import durable.InMemoryRunQueue
import durable.Metric
import durable.RunQueue
import durable.RunStatus
import durable.saver.EventLogCheckpointSaver
import durable.testkit.RecordingTelemetry
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.state.AgentState
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** What a runner reports, with the queue and the runner on one clock that a test moves. */
class RunnerTelemetryTest {
    private val clock = ManualClock()
    private val telemetry = RecordingTelemetry()
    private val backend = Backend(InMemoryHistoryStore(telemetry = telemetry), InMemoryRunQueue { clock.millis() })
    private val workers = mutableListOf<Worker>()
    private val failing = ConcurrentHashMap<String, AtomicInteger>()

    @AfterTest
    fun stop() = workers.forEach { it.runner.close(Duration.ofSeconds(5)) }

    private fun runner(retry: RetryPolicy = RetryPolicy.NONE) = worker(
        backend.store, backend.queue, retry = retry, clock = clock, telemetry = telemetry,
        graph = { saver: EventLogCheckpointSaver<AgentState> ->
            chain(saver, { if ((failing[it.node]?.getAndDecrement() ?: 0) > 0) error("${it.node} failed") })
        },
    ).also { workers.add(it) }

    private fun Worker.step(runId: String = "r"): Int {
        val claimed = runner.poll()
        await("the run to be put down") { runner.status(runId)!!.status != RunStatus.RUNNING && !runner.holds(runId) }
        return claimed
    }

    @Test
    fun `a run that is claimed and finished reports its claim, its resume, its end and its log`() {
        val w = runner()
        w.runner.submit("r")
        clock.advance(Duration.ofSeconds(3))
        w.step()

        assertEquals(RunStatus.DONE, w.runner.status("r")!!.status)
        assertEquals(1, telemetry.total(Metric.CLAIMS))
        assertEquals(listOf(3000.0), telemetry.values(Metric.CLAIM_DELAY), "due since it was submitted")
        assertEquals(1, telemetry.values(Metric.RESUME_TIME).size)
        assertTrue(telemetry.values(Metric.RESUME_TIME).single() >= 0)
        assertEquals(1, telemetry.count(Metric.RUNS_FINISHED, mapOf("status" to "done")))
        val events = telemetry.values(Metric.LOG_EVENTS).single()
        assertEquals(backend.store.nextSeq("r").toDouble(), events)
        assertTrue(telemetry.count(Metric.APPENDS, mapOf("kind" to "checkpoint_saved")) >= 3, "one save for each node")
    }

    @Test
    fun `a run is a span from its claim to its end, with its outcome`() {
        val w = runner()
        w.runner.submit("r")
        w.step()
        val span = assertNotNull(telemetry.spans.singleOrNull())
        assertEquals(Metric.RUN_SPAN, span.name)
        assertEquals("r", span.attributes["run.id"])
        assertEquals("1", span.attributes["epoch"])
        assertEquals("done", span.attributes["status"])
        assertTrue(span.ended)
        assertNull(span.failure)
    }

    @Test
    fun `a retry's back-off is not claim delay, and a failure is a span's failure`() {
        failing["B"] = AtomicInteger(1)
        val w = runner(RetryPolicy.exponential(3, Duration.ofSeconds(10)))
        w.runner.submit("r")
        w.step()
        assertEquals(1, telemetry.total(Metric.RETRIES))
        assertEquals(RunStatus.RUNNABLE, w.runner.status("r")!!.status)

        clock.advance(Duration.ofSeconds(12))
        w.step()
        assertEquals(listOf(0.0, 2000.0), telemetry.values(Metric.CLAIM_DELAY), "the 10 s it was held back are not counted")
        assertEquals(2, telemetry.total(Metric.CLAIMS))
        assertEquals(1, telemetry.spans.count { it.failure != null }, "the first hold failed")
        assertEquals(listOf("runnable", "done"), telemetry.spans.map { it.attributes["status"] })
    }

    @Test
    fun `a run that failed for good is counted as failed`() {
        failing["B"] = AtomicInteger(1)
        val w = runner()
        w.runner.submit("r")
        w.step()
        assertEquals(1, telemetry.count(Metric.RUNS_FINISHED, mapOf("status" to "failed")))
        assertNotNull(telemetry.spans.single().failure)
    }

    @Test
    fun `the backlog is read from the queue when it is asked for`() {
        val w = runner()
        w.runner.start()
        w.runner.close(Duration.ofSeconds(5))
        val backlog = telemetry.gauges.getValue(Metric.BACKLOG)
        val age = telemetry.gauges.getValue(Metric.BACKLOG_AGE)
        assertEquals(0.0, backlog())
        listOf("a", "b", "c").forEach { backend.queue.submit(it) }
        clock.advance(Duration.ofSeconds(5))
        assertEquals(3.0, backlog())
        assertEquals(5000.0, age())
        backend.queue.claim("other", 60_000, 1)
        assertEquals(2.0, backlog())
    }

    @Test
    fun `reading both backlog gauges together queries the queue once`() {
        val reads = AtomicInteger()
        val counted = object : RunQueue by backend.queue {
            override fun backlog(): Backlog {
                reads.incrementAndGet()
                return backend.queue.backlog()
            }
        }
        val w = worker(
            backend.store, counted, clock = clock, telemetry = telemetry,
            graph = { saver: EventLogCheckpointSaver<AgentState> -> chain(saver, {}) },
        ).also { workers.add(it) }
        w.runner.start()
        w.runner.close(Duration.ofSeconds(5))

        val backlog = telemetry.gauges.getValue(Metric.BACKLOG)
        val age = telemetry.gauges.getValue(Metric.BACKLOG_AGE)
        backend.queue.submit("a")
        clock.advance(Duration.ofSeconds(4))

        assertEquals(1.0, backlog())
        assertEquals(4000.0, age())
        assertEquals(1, reads.get(), "one query served the pair")

        // The next pair reads fresh again, in either order.
        backend.queue.submit("b")
        assertEquals(4000.0, age())
        assertEquals(2.0, backlog())
        assertEquals(2, reads.get())

        // Reading only one gauge twice reads fresh each time.
        assertEquals(2.0, backlog())
        assertEquals(3, reads.get())
    }
}
