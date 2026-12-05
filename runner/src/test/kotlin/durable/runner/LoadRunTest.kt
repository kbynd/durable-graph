package durable.runner

import durable.Kind
import durable.Metric
import durable.NewEvent
import durable.RunStatus
import durable.appendRetrying
import durable.postgres.PostgresHistoryStore
import durable.postgres.PostgresRunQueue
import durable.testkit.RecordingTelemetry
import durable.testkit.TestPostgres
import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Many runs at once through four runners on one Postgres, with the telemetry on,
 * and a writer that appends to some runs' logs behind their workers' backs. The
 * metrics must show what happened: the backlog it built, how long runs waited for
 * a worker, what resuming cost, how long saves took, and the appends that lost.
 */
class LoadRunTest {
    private fun percentile(values: List<Double>, p: Double) = values.sorted()[((values.size - 1) * p).toInt()]

    @Test
    fun `a load run shows append conflicts, claim delay, resume time and the backlog`() {
        val runs = 300
        val telemetry = RecordingTelemetry()
        val pool = HikariDataSource(
            HikariConfig().apply {
                dataSource = TestPostgres.dataSource(TestPostgres.newDatabaseUrl())
                maximumPoolSize = 30
                minimumIdle = 0
                idleTimeout = 10_000
            },
        )
        val store = PostgresHistoryStore(pool, telemetry = telemetry).apply { migrate() }
        val queue = PostgresRunQueue(pool)
        val workers = List(4) {
            worker(store, queue, lease = Duration.ofMillis(300), concurrency = 2, telemetry = telemetry) { saver ->
                chain(saver, { Thread.sleep(2) })
            }
        }
        try {
            val ids = List(runs) { "load-$it" }
            ids.forEach { workers[0].runner.submit(it) }

            // What a monitoring system would see, sampled while the runs go through.
            val backlog = telemetry.gauges.let { workers.forEach { it.runner.start() }; it }
            val maxBacklog = AtomicLong()
            val maxAge = AtomicLong()
            val sampling = AtomicBoolean(true)
            val sampler = Thread {
                while (sampling.get()) {
                    runCatching {
                        maxBacklog.accumulateAndGet(backlog.getValue(Metric.BACKLOG)().toLong(), ::maxOf)
                        maxAge.accumulateAndGet(backlog.getValue(Metric.BACKLOG_AGE)().toLong(), ::maxOf)
                    }
                    Thread.sleep(20)
                }
            }.apply { isDaemon = true; start() }

            // Appends behind the workers' backs, so that some of theirs lose.
            val pest = Thread {
                var hits = 0
                val random = java.util.Random(7)
                while (hits < 30 && sampling.get()) {
                    // Only a run a worker has right now can be made to lose.
                    val id = ids[random.nextInt(runs)]
                    if (queue.get(id)?.status == RunStatus.RUNNING) {
                        runCatching { store.appendRetrying(id, listOf(NewEvent(Kind.SESSION_EVENT, payload = "pest"))) }
                        hits++
                    }
                    Thread.sleep(3)
                }
            }.apply { isDaemon = true; start() }

            await("every run to finish", seconds = 180) { queue.statuses(ids).values.count { it == RunStatus.DONE } == runs }
            sampling.set(false)
            pest.join()
            sampler.join()

            val delays = telemetry.values(Metric.CLAIM_DELAY)
            val resumes = telemetry.values(Metric.RESUME_TIME)
            val saves = telemetry.records.filter { it.name == Metric.APPEND_TIME && it.attributes["kind"] == "checkpoint_saved" }.map { it.value }
            val conflicts = telemetry.total(Metric.APPEND_CONFLICTS)
            val appends = telemetry.total(Metric.APPENDS)
            val logEvents = telemetry.values(Metric.LOG_EVENTS)
            println(
                "LOAD RUN: $runs runs, 4 runners x 2 workers, Postgres\n" +
                    "  claims ${telemetry.total(Metric.CLAIMS)}, abandoned ${telemetry.total(Metric.ABANDONED)}\n" +
                    "  claim delay ms: p50 ${percentile(delays, 0.5).toLong()}, p99 ${percentile(delays, 0.99).toLong()}\n" +
                    "  resume ms: p50 ${"%.1f".format(percentile(resumes, 0.5))}, p99 ${"%.1f".format(percentile(resumes, 0.99))}\n" +
                    "  save ms: p50 ${"%.1f".format(percentile(saves, 0.5))}, p99 ${"%.1f".format(percentile(saves, 0.99))}\n" +
                    "  append conflicts $conflicts of $appends\n" +
                    "  backlog: largest $maxBacklog, oldest waited ${maxAge.get()} ms\n" +
                    "  log events per run: p50 ${percentile(logEvents, 0.5).toLong()}, max ${logEvents.max().toLong()}",
            )

            assertTrue(telemetry.total(Metric.CLAIMS) >= runs, "every run was claimed")
            assertEquals(telemetry.total(Metric.CLAIMS).toInt(), delays.size, "each claim reports its delay")
            assertEquals(telemetry.total(Metric.CLAIMS).toInt(), resumes.size, "each claim reports its resume time")
            assertTrue(maxBacklog.get() > runs / 2, "the backlog built up: ${maxBacklog.get()}")
            assertTrue(maxAge.get() > 0, "and had an age")
            assertEquals(0, queue.backlog().due, "and ended empty")
            assertTrue(saves.size >= runs * 3, "each node saved")
            assertTrue(conflicts > 0, "appends behind a worker's back made its next one lose")
            assertTrue(conflicts < appends / 4, "conflicts are the exception: $conflicts of $appends")
            assertEquals(runs, telemetry.count(Metric.RUNS_FINISHED, mapOf("status" to "done")).toInt())
        } finally {
            workers.forEach { it.runner.close(Duration.ofSeconds(10)) }
            pool.close()
        }
    }
}
