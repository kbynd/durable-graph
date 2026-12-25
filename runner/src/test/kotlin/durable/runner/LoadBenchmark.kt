package durable.runner

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.Metric
import durable.RunStatus
import durable.postgres.PostgresHistoryStore
import durable.postgres.PostgresRunQueue
import durable.saver.EventLogCheckpointSaver
import durable.testkit.RecordingTelemetry
import durable.testkit.TestPostgres
import durable.trace.langgraph4j.addTracing
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.checkpoint.Checkpoint
import org.bsc.langgraph4j.state.AgentState
import java.io.File
import java.lang.management.ManagementFactory
import java.time.Duration
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random
import kotlin.system.measureNanoTime

/**
 * Plan step 2.6, end to end: runs through [Runner] on a Postgres queue and log, with several
 * runners at once, and how a resume grows with the length of a log. Each scenario is repeated on a
 * fresh database, and the report gives the median and the range, with what the machine was.
 *
 * Without `load.url`, Postgres is a throwaway local one that shares the machine with the load
 * generator: read those numbers as a floor, and as noisy. For numbers to compare, use the machine and
 * script of `docs/load-testing.md`, which give Postgres cores of its own.
 *
 *     ./gradlew :runner:load                                 # a local run, five repeats
 *     scripts/load/run.sh                                    # the controlled machine
 *
 * Properties: `load.url` (a JDBC URL of the server's `postgres` database, user and password in it),
 * `load.profile` (`full`, `quick`, or `calibrate`: one scenario ten times, to see how steady the
 * machine is), `load.repeats`, `load.out` (the report's path), `load.commit`, `load.pinned`.
 */
fun main() {
    val profile = System.getProperty("load.profile", "full")
    val repeats = System.getProperty("load.repeats")?.toInt() ?: when (profile) { "quick" -> 1; "calibrate" -> 10; else -> 5 }
    val baseUrl = System.getProperty("load.url")
    val out = File(System.getProperty("load.out", "build/load/report.json"))
    val random = Random(42)
    val databases = AtomicInteger()

    fun text(length: Int) = String(CharArray(length) { 'a' + random.nextInt(26) })
    fun percentile(values: List<Double>, p: Int) = values.sorted().let { if (it.isEmpty()) Double.NaN else it[((it.size - 1) * p) / 100] }
    fun median(values: List<Double>) = percentile(values, 50)

    /** One database, pool, log and queue: a scenario's repetition starts from nothing, so tables do not grow from one to the next. */
    class Env(val url: String, val name: String?) : AutoCloseable {
        val pool = HikariDataSource(
            HikariConfig().apply {
                jdbcUrl = url
                maximumPoolSize = 80
                connectionTimeout = 30_000
            },
        )
        val store = PostgresHistoryStore(pool).apply { migrate() }
        val queue = PostgresRunQueue(pool)

        fun scalar(sql: String): String = pool.connection.use { c ->
            c.createStatement().use { st -> st.executeQuery(sql).use { rs -> rs.next(); rs.getString(1) } }
        }

        fun bytes() = scalar("SELECT pg_total_relation_size('workflow_events')").toLong()
        fun events() = scalar("SELECT count(*) FROM workflow_events").toLong()

        override fun close() {
            pool.close()
            if (name != null && baseUrl != null) {
                java.sql.DriverManager.getConnection(baseUrl).use { c ->
                    c.createStatement().use { it.execute("DROP DATABASE IF EXISTS $name WITH (FORCE)") }
                }
            }
        }
    }

    fun freshEnv(): Env {
        if (baseUrl == null) return Env(TestPostgres.newDatabaseUrl(), null)
        val name = "load_${System.currentTimeMillis()}_${databases.incrementAndGet()}"
        java.sql.DriverManager.getConnection(baseUrl).use { c -> c.createStatement().use { it.execute("CREATE DATABASE $name") } }
        return Env(baseUrl.replace(Regex("(jdbc:postgresql://[^/]+/)[^?]+"), "$1$name"), name)
    }

    fun chainGraph(names: List<String>): (durable.saver.EventLogCheckpointSaver<AgentState>) -> org.bsc.langgraph4j.CompiledGraph<AgentState> = { saver ->
        val g = StateGraph<AgentState>(channels, serializer())
        names.forEach { g.addNode(it, saver.reusing(node(it))) }
        g.addEdge(START, names.first())
        names.zipWithNext().forEach { (a, b) -> g.addEdge(a, b) }
        g.addEdge(names.last(), END)
        g.addTracing()
        g.compile(CompileConfig.builder().checkpointSaver(saver).build())
    }

    /** A burst of [runs] runs, as fast as the fleet takes them: throughput. */
    fun throughput(env: Env, runners: Int, concurrency: Int, nodes: Int, stateBytes: Int, snapshotEvery: Int, runs: Int): Map<String, Double> {
        val tag = "r${databases.incrementAndGet()}"
        val telemetry = RecordingTelemetry()
        val finished = AtomicInteger()
        val listener = object : RunnerListener {
            override fun finished(runId: String, status: RunStatus, cause: Throwable?) {
                if (runId.startsWith(tag) && status == RunStatus.DONE) finished.incrementAndGet()
            }
        }
        val names = (1..nodes).map { "n$it" }
        val workers = (1..runners).map {
            worker(env.store, env.queue, listener, concurrency = concurrency, telemetry = telemetry, snapshotEvery = snapshotEvery, graph = chainGraph(names))
        }
        val input = mapOf<String, Any>("payload" to text(stateBytes))
        val eventsBefore = env.events()
        val bytesBefore = env.bytes()
        val wall = measureNanoTime {
            workers.forEach { it.runner.start() }
            repeat(runs) { workers[it % runners].runner.submit("$tag-$it", input) }
            val deadline = System.nanoTime() + 300_000_000_000
            while (finished.get() < runs) {
                check(System.nanoTime() < deadline) { "$tag: only ${finished.get()} of $runs runs finished" }
                Thread.sleep(20)
            }
        }
        workers.forEach { it.runner.close(Duration.ofSeconds(10)) }
        val delays = telemetry.values(Metric.CLAIM_DELAY)
        return linkedMapOf(
            "runs_per_s" to runs / (wall / 1e9),
            "steps_per_s" to runs * nodes / (wall / 1e9),
            "events_per_run" to (env.events() - eventsBefore).toDouble() / runs,
            "claim_delay_p50_ms" to percentile(delays, 50),
            "claim_delay_p99_ms" to percentile(delays, 99),
            "resume_p50_ms" to percentile(telemetry.values(Metric.RESUME_TIME), 50),
            "log_kb_per_run" to (env.bytes() - bytesBefore) / 1e3 / runs,
        )
    }

    /** Runs arrive at [rate] a second for [seconds], below what the fleet can take: latency, not throughput. */
    fun steady(env: Env, runners: Int, concurrency: Int, nodes: Int, rate: Int, seconds: Int): Map<String, Double> {
        val tag = "a${databases.incrementAndGet()}"
        val telemetry = RecordingTelemetry()
        val submitted = ConcurrentHashMap<String, Long>()
        val latencies = ConcurrentLinkedQueue<Double>()
        val listener = object : RunnerListener {
            override fun finished(runId: String, status: RunStatus, cause: Throwable?) {
                val start = submitted[runId] ?: return
                if (status == RunStatus.DONE) latencies.add((System.nanoTime() - start) / 1e6)
            }
        }
        val names = (1..nodes).map { "n$it" }
        val workers = (1..runners).map {
            worker(env.store, env.queue, listener, concurrency = concurrency, telemetry = telemetry, graph = chainGraph(names))
        }
        workers.forEach { it.runner.start() }
        val total = rate * seconds
        val begin = System.nanoTime()
        for (i in 0 until total) {
            val due = begin + i * (1_000_000_000L / rate)
            while (System.nanoTime() < due) Thread.sleep(0, 200_000)
            val id = "$tag-$i"
            submitted[id] = System.nanoTime()
            workers[i % runners].runner.submit(id, mapOf("payload" to text(1_000)))
        }
        val deadline = System.nanoTime() + 120_000_000_000
        while (latencies.size < total) {
            check(System.nanoTime() < deadline) { "$tag: only ${latencies.size} of $total runs finished" }
            Thread.sleep(20)
        }
        workers.forEach { it.runner.close(Duration.ofSeconds(10)) }
        val delays = telemetry.values(Metric.CLAIM_DELAY)
        return linkedMapOf(
            "start_to_done_p50_ms" to percentile(latencies.toList(), 50),
            "start_to_done_p99_ms" to percentile(latencies.toList(), 99),
            "claim_delay_p50_ms" to percentile(delays, 50),
            "claim_delay_p99_ms" to percentile(delays, 99),
        )
    }

    /** How long a resume takes, against how many checkpoints the log holds. */
    fun resume(env: Env, length: Int, snapshotEvery: Int, stateBytes: Int): Map<String, Double> {
        val id = "long-${databases.incrementAndGet()}"
        val writer = EventLogCheckpointSaver(env.store, serializer(), snapshotEvery = snapshotEvery)
        var state = mapOf<String, Any>("payload" to text(stateBytes), "visits" to emptyList<String>())
        repeat(length) { step ->
            state = state + ("visits" to (state["visits"] as List<*>).takeLast(5) + "n$step")
            writer.put(config(id), Checkpoint.builder().nodeId("n$step").nextNodeId("n").state(state).build())
        }
        val times = (1..5).map {
            measureNanoTime { check(EventLogCheckpointSaver(env.store, serializer(), snapshotEvery = snapshotEvery).get(config(id)).get().state()["payload"] != null) } / 1e6
        }
        return linkedMapOf("resume_p50_ms" to median(times), "resume_max_ms" to times.max(), "log_kb" to env.bytes() / 1e3)
    }

    class Scenario(val name: String, val kind: String, val params: Map<String, Int>, val run: (Env) -> Map<String, Double>)

    fun burst(runners: Int, concurrency: Int, nodes: Int, kb: Int, snapshotEvery: Int, runs: Int) = Scenario(
        "throughput ${runners}x$concurrency, $nodes nodes, $kb KB" + if (snapshotEvery > 0) ", snapshotEvery $snapshotEvery" else "", "throughput",
        mapOf("runners" to runners, "workers_each" to concurrency, "nodes" to nodes, "state_kb" to kb, "snapshot_every" to snapshotEvery, "runs" to runs),
    ) { throughput(it, runners, concurrency, nodes, kb * 1000, snapshotEvery, runs) }

    fun arrivals(rate: Int) = Scenario(
        "steady arrivals $rate/s on 3x16, 5 nodes", "latency",
        mapOf("runners" to 3, "workers_each" to 16, "nodes" to 5, "arrivals_per_s" to rate, "seconds" to 20),
    ) { steady(it, 3, 16, 5, rate, 20) }

    fun resumeAt(length: Int, snapshotEvery: Int) = Scenario(
        "resume at $length checkpoints, snapshotEvery $snapshotEvery, 10 KB", "resume",
        mapOf("checkpoints" to length, "snapshot_every" to snapshotEvery, "state_kb" to 10),
    ) { resume(it, length, snapshotEvery, 10_000) }

    val scenarios: List<Scenario> = when (profile) {
        "calibrate" -> listOf(burst(1, 16, 5, 1, 0, 400), burst(3, 16, 5, 1, 0, 800))
        "quick" -> listOf(burst(1, 16, 5, 1, 0, 200), burst(3, 16, 5, 1, 0, 400), resumeAt(200, 0))
        else -> listOf(
            burst(1, 4, 5, 1, 0, 400), burst(1, 16, 5, 1, 0, 400), burst(1, 32, 5, 1, 0, 600),
            burst(3, 16, 5, 1, 0, 800), burst(3, 32, 5, 1, 0, 1200), burst(6, 32, 5, 1, 0, 1800),
            burst(3, 32, 20, 1, 0, 400), burst(3, 32, 5, 20, 0, 600),
            burst(3, 32, 20, 20, 0, 300), burst(3, 32, 20, 20, 10, 300),
            arrivals(50), arrivals(150), arrivals(300),
        ) + listOf(20, 200, 1000, 3000).flatMap { listOf(resumeAt(it, 0), resumeAt(it, 10)) }
    }

    val os = ManagementFactory.getOperatingSystemMXBean()
    fun cpuModel(): String = runCatching {
        File("/proc/cpuinfo").readLines().firstOrNull { it.startsWith("model name") }?.substringAfter(':')?.trim()
            ?: ProcessBuilder("sysctl", "-n", "machdep.cpu.brand_string").start().inputStream.bufferedReader().readText().trim()
    }.getOrDefault("unknown")

    val startedAt = Instant.now()
    val loadBefore = os.systemLoadAverage
    val results = mutableListOf<Map<String, Any?>>()
    var serverSettings: Map<String, String> = emptyMap()

    // Warm the JVM and Postgres, and report nothing.
    freshEnv().use { env ->
        throughput(env, 1, 8, 3, 1_000, 0, 100)
        serverSettings = listOf("shared_buffers", "max_connections", "synchronous_commit", "fsync", "checkpoint_timeout", "max_wal_size")
            .associateWith { env.scalar("SHOW $it") } + ("version" to env.scalar("SELECT version()"))
    }

    for (scenario in scenarios) {
        val samples = (1..repeats).map { n ->
            val before = os.systemLoadAverage
            val sample = freshEnv().use { scenario.run(it) }
            println("  ${scenario.name} [$n/$repeats]: " + sample.entries.joinToString { "%s %.1f".format(it.key, it.value) } + "  (load %.1f)".format(before))
            sample
        }
        val summary = samples.first().keys.associateWith { metric ->
            val values = samples.map { it.getValue(metric) }
            mapOf("median" to median(values), "min" to values.min(), "max" to values.max())
        }
        results += mapOf("name" to scenario.name, "kind" to scenario.kind, "params" to scenario.params, "repeats" to repeats, "metrics" to summary)
        val headline = summary.entries.first()
        println("${scenario.name}: ${headline.key} median %.1f (%.1f to %.1f)".format(headline.value["median"], headline.value["min"], headline.value["max"]))
    }

    val report = mapOf(
        "started" to startedAt.toString(),
        "commit" to System.getProperty("load.commit", "unknown"),
        "profile" to profile,
        "repeats" to repeats,
        "environment" to mapOf(
            "pinned" to System.getProperty("load.pinned", "no"),
            "external_postgres" to (baseUrl != null),
            "os" to "${System.getProperty("os.name")} ${System.getProperty("os.version")} ${System.getProperty("os.arch")}",
            "cpu" to cpuModel(),
            "logical_cpus_seen_by_jvm" to Runtime.getRuntime().availableProcessors(),
            "jvm" to "${System.getProperty("java.vm.name")} ${System.getProperty("java.version")}",
            "jvm_max_heap_mb" to Runtime.getRuntime().maxMemory() / 1_048_576,
            "load_average_before" to loadBefore,
            "load_average_after" to os.systemLoadAverage,
            "postgres" to serverSettings,
        ),
        "results" to results,
    )
    out.absoluteFile.parentFile.mkdirs()
    out.writeText(json(report) + "\n")
    println("Report: ${out.absolutePath}")
    System.exit(0)
}

/** JSON for maps, lists, strings, numbers and booleans: enough for a report, with no library. */
internal fun json(value: Any?, indent: String = ""): String = when (value) {
    null -> "null"
    is Map<*, *> -> if (value.isEmpty()) "{}" else value.entries.joinToString(",\n", "{\n", "\n$indent}") {
        "$indent  ${json(it.key.toString())}: ${json(it.value, "$indent  ")}"
    }
    is List<*> -> if (value.isEmpty()) "[]" else value.joinToString(",\n", "[\n", "\n$indent]") { "$indent  ${json(it, "$indent  ")}" }
    is Double -> if (value.isNaN() || value.isInfinite()) "null" else "%.3f".format(java.util.Locale.ROOT, value)
    is Number, is Boolean -> value.toString()
    else -> "\"" + value.toString().replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\""
}
