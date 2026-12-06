package durable.runner

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.Kind
import durable.Metric
import durable.RunStatus
import durable.postgres.PostgresHistoryStore
import durable.postgres.PostgresRunQueue
import durable.testkit.RecordingTelemetry
import durable.testkit.TestPostgres
import durable.trace.langgraph4j.addTracing
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.state.AgentState
import java.time.Duration
import java.util.concurrent.CompletableFuture
import org.junit.jupiter.api.Assumptions.assumeTrue
import kotlin.math.ln
import kotlin.test.Test
import kotlin.test.assertTrue

/**
 * What a run costs in storage as it gets longer, on Postgres. Off unless DURABLE_GROWTH is set. Every checkpoint holds the whole
 * state, so a value that grows should make the total grow faster than the number of steps, and a
 * large value that never changes should be written again at every step. This measures both, with
 * the library's own tracing on, and models what a delta design would store from the same sizes.
 * The model is arithmetic on the measured sizes, not an implementation.
 */
class CheckpointGrowthTest {
    private class Measured(
        val steps: Int,
        val rows: Int,
        val totalChars: Long,
        /** What Postgres keeps on disk for the same payloads, which it compresses when they are large. */
        val storedBytes: Long,
        val checkpointChars: List<Long>,
        val saveP50: Double,
        val saveP99: Double,
        val resumeMillis: Double,
    ) {
        /** What would be stored if each checkpoint kept what the step added, and a whole one every [k] steps. */
        fun deltaChars(k: Int): Long = checkpointChars.withIndex().sumOf { (i, size) ->
            if (i % k == 0) size else maxOf(0, size - checkpointChars[i - 1])
        }
    }

    private fun percentile(values: List<Double>, p: Double) = values.sorted()[((values.size - 1) * p).toInt()]

    private fun measure(steps: Int, messageChars: Int, bigChars: Int, snapshotEvery: Int = 0): Measured {
        val pool = HikariDataSource(
            HikariConfig().apply {
                dataSource = TestPostgres.dataSource(TestPostgres.newDatabaseUrl())
                maximumPoolSize = 10
                minimumIdle = 0
            },
        )
        val telemetry = RecordingTelemetry()
        val store = PostgresHistoryStore(pool, telemetry = telemetry).apply { migrate() }
        val queue = PostgresRunQueue(pool)
        val w = worker(store, queue, telemetry = telemetry, stepLimit = steps + 10, snapshotEvery = snapshotEvery) { saver ->
            val g = StateGraph<AgentState>(channels, serializer())
            val names = List(steps) { "step$it" }
            names.forEachIndexed { i, name ->
                // Each message differs: LangGraph4j's list channel drops a value it already holds.
                val message = "$i:" + noise(messageChars - 4, i.toLong())
                g.addNode(name, AsyncNodeActionWithConfig<AgentState> { _, _ ->
                    CompletableFuture.completedFuture(mapOf<String, Any>(VISITS to listOf(message)))
                })
            }
            (listOf(START) + names + END).zipWithNext().forEach { (from, to) -> g.addEdge(from, to) }
            g.addTracing()
            // Paused before the last step, so that resuming it is what is timed.
            g.compile(CompileConfig.builder().checkpointSaver(saver).interruptBefore(names.last()).build())
        }
        try {
            val input = if (bigChars > 0) mapOf<String, Any>("big" to noise(bigChars, 99)) else emptyMap()
            w.runner.submit("r", input)
            w.runner.start()
            try {
                await("the run to pause", seconds = 20) { queue.status("r") == RunStatus.WAITING }
            } catch (e: IllegalStateException) {
                error("${e.message}: ${queue.get("r")}")
            }
            w.runner.wake("r")
            await("the run to finish") { queue.status("r") == RunStatus.DONE }

            val rows = store.read("r")
            val saves = telemetry.records.filter { it.name == Metric.APPEND_TIME && it.attributes["kind"] == "checkpoint_saved" }.map { it.value }
            return Measured(
                steps = steps,
                rows = rows.size,
                totalChars = rows.sumOf { (it.payload?.length ?: 0).toLong() },
                storedBytes = pool.connection.use { c ->
                    c.createStatement().use { st ->
                        st.executeQuery("SELECT COALESCE(SUM(pg_column_size(payload)), 0) FROM workflow_events WHERE run_id = 'r'").use { it.next(); it.getLong(1) }
                    }
                },
                checkpointChars = rows.filter { it.kind == Kind.CHECKPOINT_SAVED }.map { (it.payload?.length ?: 0).toLong() },
                saveP50 = percentile(saves, 0.5),
                saveP99 = percentile(saves, 0.99),
                // The second claim is the resume of the paused run.
                resumeMillis = telemetry.values(Metric.RESUME_TIME).last(),
            )
        } finally {
            w.runner.close(Duration.ofSeconds(10))
            pool.close()
        }
    }

    /** Text that does not compress, as a photo or a model's answer nearly does not. */
    private fun noise(length: Int, seed: Long): String {
        val bytes = ByteArray(length * 3 / 4 + 3).also { java.util.Random(seed).nextBytes(it) }
        return java.util.Base64.getEncoder().encodeToString(bytes).take(length)
    }

    private fun kb(chars: Long) = "%,d".format(chars / 1_000)

    private fun report(title: String, whole: List<Measured>, ten: List<Measured>, twentyFive: List<Measured>): String {
        val exponent = ln(whole.last().totalChars.toDouble() / whole.first().totalChars) / ln(whole.last().steps.toDouble() / whole.first().steps)
        val rows = whole.indices.joinToString("\n") { i ->
            val w = whole[i]
            val a = ten[i]
            val b = twentyFive[i]
            "  %4d steps | whole: %8s KB, save p50 %4.1f, resume %5.1f ms | every 10th whole: %7s KB (model %7s), save p50 %4.1f, resume %5.1f ms | every 25th: %7s KB (model %7s), save p50 %4.1f, resume %5.1f ms".format(
                w.steps, kb(w.totalChars), w.saveP50, w.resumeMillis,
                kb(a.totalChars), kb(w.deltaChars(10)), a.saveP50, a.resumeMillis,
                kb(b.totalChars), kb(w.deltaChars(25)), b.saveP50, b.resumeMillis,
            )
        }
        return "$title\n$rows\n  whole checkpoints: total grows as steps^${"%.2f".format(exponent)} (1 is linear, 2 is quadratic)"
    }

    @Test
    fun `how the storage of a run grows with its steps`() {
        assumeTrue(System.getenv("DURABLE_GROWTH") != null, "set DURABLE_GROWTH to run this measurement")
        val stepCounts = listOf(5, 20, 50, 100)
        fun series(messageChars: Int, bigChars: Int, every: Int) = stepCounts.map { measure(it, messageChars, bigChars, every) }
        val growing = series(1_000, 0, 0)
        val growingTen = series(1_000, 0, 10)
        val growingTwentyFive = series(1_000, 0, 25)
        val unchanging = series(50, 200_000, 0)
        val unchangingTen = series(50, 200_000, 10)
        val unchangingTwentyFive = series(50, 200_000, 25)
        println(
            "CHECKPOINT GROWTH on Postgres (characters stored in the log, tracing on)\n" +
                report("A growing list: one message of 1,000 characters added at each step", growing, growingTen, growingTwentyFive) + "\n" +
                report("A large value that never changes: 200,000 characters, and a 50 character message at each step", unchanging, unchangingTen, unchangingTwentyFive),
        )

        assertTrue(growingTen.last().totalChars < growing.last().totalChars / 3, "changes are much smaller than whole states")
        assertTrue(growing.zipWithNext().all { (a, b) -> b.totalChars > a.totalChars }, "longer runs store more")
        assertTrue(unchanging.last().totalChars > 100 * 200_000, "the large value is stored again at every step")
    }
}
