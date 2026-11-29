package durable.saver

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.postgres.PostgresHistoryStore
import durable.testkit.TestPostgres
import org.bsc.langgraph4j.checkpoint.Checkpoint
import java.util.concurrent.Callable
import java.util.concurrent.Executors
import kotlin.random.Random
import kotlin.system.exitProcess
import kotlin.system.measureNanoTime

/**
 * Plan step 2.6. Saves checkpoints of a given state size into Postgres, from
 * several runs at once, then resumes each run with a saver that has not seen it.
 * Postgres runs on the same machine, so network time is not included.
 */
fun main() {
    val url = TestPostgres.newDatabaseUrl()
    val pool = HikariDataSource(
        HikariConfig().apply {
            dataSource = TestPostgres.dataSource(url)
            maximumPoolSize = 16
        },
    )
    val store = PostgresHistoryStore(pool).apply { migrate() }
    fun bytes() = pool.connection.use { c ->
        c.createStatement().use { st ->
            st.executeQuery("SELECT pg_total_relation_size('workflow_events')").use { rs -> rs.next(); rs.getLong(1) }
        }
    }

    // Random text, so that Postgres compression does not flatter the log size.
    fun text(length: Int) = String(CharArray(length) { 'a' + Random.nextInt(26) })

    fun percentile(sorted: List<Double>, p: Int) = sorted[((sorted.size - 1) * p) / 100]

    fun measure(label: String, stateSize: Int, steps: Int, concurrent: Int, runs: Int, report: Boolean = true) {
        val executor = Executors.newFixedThreadPool(concurrent)
        val before = bytes()
        val state = mapOf<String, Any>("text" to text(stateSize))
        val ids = (1..runs).map { "$label-$stateSize-$steps-$concurrent-$it" }
        var saves: List<Double> = emptyList()
        val wall = measureNanoTime {
            saves = executor.invokeAll(
                ids.map { id ->
                    Callable {
                        val saver = saver(store)
                        (1..steps).map { step ->
                            val checkpoint = Checkpoint.builder().nodeId("n$step").nextNodeId("n").state(state).build()
                            measureNanoTime { saver.put(config(id), checkpoint) } / 1e6
                        }
                    }
                },
            ).flatMap { it.get() }.sorted()
        }
        val grown = bytes() - before
        val resumes = executor.invokeAll(
            ids.map { id ->
                // Reading the state is part of a resume: it is decoded only when used.
                Callable { measureNanoTime { check(saver(store).get(config(id)).get().state()["text"] != null) } / 1e6 }
            },
        ).map { it.get() }.sorted()
        executor.shutdown()
        if (report) {
            println(
                "| %d | %d | %d | %.0f | %.1f | %.1f | %.1f | %.1f | %.2f |".format(
                    stateSize / 1000, steps, concurrent, saves.size / (wall / 1e9),
                    percentile(saves, 50), percentile(saves, 99), percentile(resumes, 50), percentile(resumes, 99),
                    grown / 1e6 / runs,
                ),
            )
        }
    }

    measure("warmup", 10_000, 50, 8, 32, report = false)
    println("| State (KB) | Checkpoints per run | Runs at once | Saves/s | Save p50 (ms) | Save p99 (ms) | Resume p50 (ms) | Resume p99 (ms) | Log per run (MB) |")
    println("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for (concurrent in listOf(1, 16)) measure("a", 1_000, 20, concurrent, 64)
    for (concurrent in listOf(1, 16)) measure("b", 100_000, 20, concurrent, 32)
    for (steps in listOf(100, 500)) measure("c", 10_000, steps, 8, 16)
    measure("d", 1_000_000, 20, 4, 8)
    pool.close()
    exitProcess(0)
}
