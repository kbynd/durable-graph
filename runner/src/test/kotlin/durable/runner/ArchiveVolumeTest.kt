package durable.runner

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.ArchivePolicy
import durable.Archiver
import durable.ArchivingStore
import durable.FileBlobStore
import durable.Metric
import durable.RunStatus
import durable.postgres.PostgresConversationRegistry
import durable.postgres.PostgresHistoryStore
import durable.postgres.PostgresRunQueue
import durable.testkit.RecordingTelemetry
import durable.testkit.TestPostgres
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.postgresql.PGConnection
import java.io.StringReader
import java.nio.file.Files
import java.time.Clock
import java.time.Duration
import java.util.Base64
import java.util.Random
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Archiving at volume. Off unless DURABLE_VOLUME is set, since it fills a database: the
 * size is DURABLE_VOLUME_CONVERSATIONS (default 10,000), each with 20 events, 90% of them
 * quiet for 90 days. It reports how live runs behave on the full table, what archiving
 * costs, what the database holds afterwards, and what reading an archived log costs.
 */
class ArchiveVolumeTest {
    private fun percentile(values: List<Double>, p: Double) = values.sorted()[((values.size - 1) * p).toInt()]

    private fun stats(values: List<Double>) =
        "p50 ${"%.1f".format(percentile(values, 0.5))}, p99 ${"%.1f".format(percentile(values, 0.99))}"

    @Test
    fun `live runs and archived reads on a database of many conversations`() {
        assumeTrue(System.getenv("DURABLE_VOLUME") != null, "set DURABLE_VOLUME to run this")
        val conversations = System.getenv("DURABLE_VOLUME_CONVERSATIONS")?.toInt() ?: 10_000
        val eventsEach = 20
        val oldShare = 0.9
        val now = System.currentTimeMillis()
        val ninetyDays = now - Duration.ofDays(90).toMillis()
        val oneDay = now - Duration.ofDays(1).toMillis()

        val pool = HikariDataSource(
            HikariConfig().apply {
                dataSource = TestPostgres.dataSource(TestPostgres.newDatabaseUrl())
                maximumPoolSize = 30
                minimumIdle = 0
                idleTimeout = 10_000
            },
        )
        val raw = PostgresHistoryStore(pool).apply { migrate() }
        val registry = PostgresConversationRegistry(pool)
        val queue = PostgresRunQueue(pool)
        val blobDir = Files.createTempDirectory("archives")
        val blobs = FileBlobStore(blobDir)
        val store = ArchivingStore(raw, blobs, cacheSize = 0)

        fun scalar(sql: String) = pool.connection.use { c -> c.createStatement().use { st -> st.executeQuery(sql).use { it.next(); it.getLong(1) } } }
        fun execute(sql: String) = pool.connection.use { c -> c.createStatement().use { it.execute(sql) } }
        fun tableMb() = scalar("SELECT pg_total_relation_size('workflow_events')") / 1_048_576
        fun dirMb() = Files.walk(blobDir).use { w -> w.filter { Files.isRegularFile(it) }.mapToLong { Files.size(it) }.sum() } / 1_048_576

        // Seeded with COPY, which is how a real backfill would be done.
        val seedStart = System.nanoTime()
        val random = Random(1)
        fun text(length: Int): String {
            val bytes = ByteArray(length * 3 / 4)
            random.nextBytes(bytes)
            return Base64.getEncoder().encodeToString(bytes)
        }
        pool.connection.use { c ->
            val copy = c.unwrap(PGConnection::class.java).copyAPI
            for (from in 0 until conversations step 2_000) {
                val rows = StringBuilder()
                val registryRows = StringBuilder()
                for (i in from until minOf(conversations, from + 2_000)) {
                    val old = i < conversations * oldShare
                    val ts = if (old) ninetyDays else oneDay
                    for (seq in 0 until eventsEach) {
                        // Seven checkpoints of about 1 KB among small events: the shape of a short run.
                        val checkpoint = seq in 3..17 step 2
                        val kind = if (seq == 0) "RUN_STARTED" else if (checkpoint) "CHECKPOINT_SAVED" else "NODE_COMPLETED"
                        val payload = text(if (checkpoint) 1_000 else 60)
                        rows.append("old-$i\t$seq\t$kind\tnode\t${if (seq == 0) "" else seq - 1}\t$payload\tf\t1\t$ts\n")
                    }
                    registryRows.append("old-$i\tANONYMOUS\tvisitor-$i\tf\t$ts\t$ts\t0\n")
                }
                copy.copyIn(
                    "COPY workflow_events (run_id, seq, kind, node, parents, payload, conversational, schema_version, ts_millis) FROM STDIN",
                    StringReader(rows.toString()),
                )
                copy.copyIn(
                    "COPY durable_conversations (log_id, subject_kind, subject_id, shared, started_at, last_active_at, held_until) FROM STDIN",
                    StringReader(registryRows.toString()),
                )
            }
        }
        execute("ANALYZE")
        val seedSeconds = (System.nanoTime() - seedStart) / 1e9

        fun liveWorkload(label: String, runs: Int = 200): String {
            val telemetry = RecordingTelemetry()
            val workers = List(2) {
                worker(ArchivingStore(PostgresHistoryStore(pool, telemetry = telemetry), blobs, cacheSize = 0), queue, concurrency = 4, telemetry = telemetry) { saver ->
                    chain(saver)
                }
            }
            val ids = List(runs) { "$label-$it" }
            try {
                workers.forEach { it.runner.start() }
                ids.forEach { workers[0].runner.submit(it) }
                await("the live runs to finish", seconds = 300) { queue.statuses(ids).values.count { it == RunStatus.DONE } == runs }
            } finally {
                workers.forEach { it.runner.close(Duration.ofSeconds(10)) }
            }
            val saves = telemetry.records.filter { it.name == Metric.APPEND_TIME && it.attributes["kind"] == "checkpoint_saved" }.map { it.value }
            return "$runs live runs: save ms ${stats(saves)}; resume ms ${stats(telemetry.values(Metric.RESUME_TIME))}; " +
                "claim delay ms ${stats(telemetry.values(Metric.CLAIM_DELAY))}"
        }

        val beforeMb = tableMb()
        val before = liveWorkload("hot")

        // Archive, with four archivers at once, as a deployment might.
        val archiveStart = System.nanoTime()
        val policy = ArchivePolicy(anonymous = Duration.ofDays(30))
        val archivers = Executors.newFixedThreadPool(4)
        val totals = List(4) {
            archivers.submit<Int> {
                val archiver = Archiver(ArchivingStore(raw, blobs, cacheSize = 0), registry, null, policy, Clock.systemUTC())
                var archived = 0
                while (true) {
                    val report = archiver.run(500)
                    check(report.failures.isEmpty()) { report.failures.toString() }
                    archived += report.archived
                    if (report.archived == 0 && !report.more) break
                }
                archived
            }
        }.sumOf { it.get() }
        archivers.shutdown()
        archivers.awaitTermination(1, TimeUnit.MINUTES)
        val archiveSeconds = (System.nanoTime() - archiveStart) / 1e9

        val afterRows = scalar("SELECT count(*) FROM workflow_events")
        val afterDeleteMb = tableMb()
        execute("VACUUM (ANALYZE) workflow_events")
        val afterVacuumMb = tableMb()
        execute("VACUUM FULL workflow_events")
        val afterFullMb = tableMb()
        val after = liveWorkload("after")

        // Reading what was archived, one cold log at a time.
        val archivedIds = (0 until (conversations * oldShare).toInt()).shuffled(Random(2)).take(1_000).map { "old-$it" }
        val archivedReads = archivedIds.map { id ->
            val start = System.nanoTime()
            val read = store.read(id)
            assertEquals(eventsEach, read.size)
            assertEquals(eventsEach.toLong(), store.nextSeq(id))
            (System.nanoTime() - start) / 1e6
        }
        val hotIds = (conversations * 9 / 10 until conversations).shuffled(Random(3)).take(1_000).map { "old-$it" }
        val hotReads = hotIds.map { id ->
            val start = System.nanoTime()
            assertEquals(eventsEach, store.read(id).size)
            (System.nanoTime() - start) / 1e6
        }

        println(
            "ARCHIVE VOLUME: $conversations conversations x $eventsEach events (${conversations * eventsEach} rows), 90% quiet for 90 days\n" +
                "  seeded in ${"%.0f".format(seedSeconds)} s; events table ${beforeMb} MB\n" +
                "  before: $before\n" +
                "  archived $totals conversations in ${"%.0f".format(archiveSeconds)} s with 4 archivers (${"%.0f".format(totals / archiveSeconds)} per second); archive files ${dirMb()} MB\n" +
                "  events table: $beforeMb MB before; $afterDeleteMb MB after archiving; $afterVacuumMb MB after VACUUM; $afterFullMb MB after VACUUM FULL; $afterRows rows left\n" +
                "  after:  $after\n" +
                "  read of one archived log, cold, ms: ${stats(archivedReads)}; of one hot log: ${stats(hotReads)}",
        )

        val archivedExpected = (conversations * oldShare).toInt()
        assertEquals(archivedExpected, totals)
        assertTrue(afterRows < conversations.toLong() * eventsEach)
        pool.close()
    }
}
