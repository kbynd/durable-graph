package durable.postgres

import java.sql.Connection
import javax.sql.DataSource

/** The queue of runs submitted without naming one, and before queues had names. */
internal const val DEFAULT_QUEUE = "default"

/**
 * Brings a database up to the current schema. Safe to call at every start, and
 * from several processes at once. Migrations are only ever added: never change
 * one that has been released.
 */
internal object PostgresSchema {
    private val migrations: List<List<String>> = listOf(
        // 1: the event log. IF NOT EXISTS adopts a table made before migrations were recorded.
        listOf(
            """
            CREATE TABLE IF NOT EXISTS workflow_events (
                run_id         TEXT    NOT NULL,
                seq            BIGINT  NOT NULL,
                kind           TEXT    NOT NULL,
                node           TEXT,
                parents        TEXT    NOT NULL DEFAULT '',
                payload        TEXT,
                conversational BOOLEAN NOT NULL DEFAULT FALSE,
                schema_version INT     NOT NULL,
                ts_millis      BIGINT  NOT NULL,
                PRIMARY KEY (run_id, seq)
            )
            """.trimIndent(),
            "CREATE INDEX IF NOT EXISTS workflow_events_kind ON workflow_events (run_id, kind, seq DESC)",
        ),
        // 2: listing runs by prefix, which the primary key cannot serve under most collations.
        listOf("CREATE INDEX workflow_events_run_prefix ON workflow_events (run_id text_pattern_ops)"),
        // 3: the run queue. Unlike the log, its rows are updated: they say who has a run now.
        listOf(
            """
            CREATE TABLE durable_runs (
                run_id   TEXT        PRIMARY KEY,
                status   TEXT        NOT NULL,
                owner    TEXT,
                epoch    BIGINT      NOT NULL DEFAULT 0,
                attempts INT         NOT NULL DEFAULT 0,
                due_at   TIMESTAMPTZ NOT NULL,
                error    TEXT
            )
            """.trimIndent(),
            "CREATE INDEX durable_runs_due ON durable_runs (due_at) WHERE status IN ('RUNNABLE', 'RUNNING')",
        ),
        // 4: sleeping runs are claimed when due, so the index of due runs must hold them.
        listOf(
            "DROP INDEX durable_runs_due",
            "CREATE INDEX durable_runs_due ON durable_runs (due_at) WHERE status IN ('RUNNABLE', 'RUNNING', 'SLEEPING')",
        ),
        // 5: whose each conversation is, and the marks of erased logs. Times are epoch milliseconds.
        listOf(
            """
            CREATE TABLE durable_conversations (
                log_id         TEXT    PRIMARY KEY,
                subject_kind   TEXT    NOT NULL,
                subject_id     TEXT    NOT NULL,
                shared         BOOLEAN NOT NULL,
                started_at     BIGINT  NOT NULL,
                last_active_at BIGINT  NOT NULL,
                held_until     BIGINT  NOT NULL DEFAULT 0
            )
            """.trimIndent(),
            "CREATE INDEX durable_conversations_subject ON durable_conversations (subject_kind, subject_id)",
            "CREATE INDEX durable_conversations_quiet ON durable_conversations (subject_kind, last_active_at)",
            "CREATE TABLE durable_erased (mark TEXT PRIMARY KEY, erased_at BIGINT NOT NULL)",
        ),
        // 6: logs moved to the archive. NULL: not archived. Archiving is held back apart from erasing.
        listOf(
            "ALTER TABLE durable_conversations ADD COLUMN archived_at BIGINT",
            "ALTER TABLE durable_conversations ADD COLUMN archive_held_until BIGINT NOT NULL DEFAULT 0",
            "CREATE INDEX durable_conversations_to_archive ON durable_conversations (subject_kind, last_active_at) WHERE archived_at IS NULL AND NOT shared",
        ),
        // 7: several queues in one database, each for the runs of one graph.
        listOf(
            "ALTER TABLE durable_runs ADD COLUMN queue TEXT NOT NULL DEFAULT '$DEFAULT_QUEUE'",
            "DROP INDEX durable_runs_due",
            "CREATE INDEX durable_runs_due ON durable_runs (queue, due_at) WHERE status IN ('RUNNABLE', 'RUNNING', 'SLEEPING')",
        ),
        // 8: a run to look at again when its worker leaves it paused.
        listOf("ALTER TABLE durable_runs ADD COLUMN nudged BOOLEAN NOT NULL DEFAULT FALSE"),
        // 9: listing and counting runs of a queue by status, ordered by run id.
        listOf("CREATE INDEX durable_runs_queue_status ON durable_runs (queue, status, run_id COLLATE \"C\")"),
    )

    val version = migrations.size

    /** Arbitrary, but fixed: the advisory lock that serialises migrating processes. */
    private const val LOCK = 7_266_110_914L

    fun migrate(ds: DataSource, upTo: Int = version) = ds.connection.use { c ->
        c.transaction {
            c.createStatement().use { st ->
                val encoding = st.executeQuery("SHOW server_encoding").use { rs -> rs.next(); rs.getString(1) }
                check(encoding == "UTF8") { "The database encoding is $encoding; it must be UTF8" }
                st.execute("SELECT pg_advisory_xact_lock($LOCK)")
                st.execute("CREATE TABLE IF NOT EXISTS durable_migrations (version INT PRIMARY KEY)")
                val applied = st.executeQuery("SELECT COALESCE(MAX(version), 0) FROM durable_migrations")
                    .use { rs -> rs.next(); rs.getInt(1) }
                check(applied <= version) {
                    "The database is at schema version $applied, newer than this library's $version"
                }
                for (v in applied + 1..upTo) {
                    migrations[v - 1].forEach { st.execute(it) }
                    st.execute("INSERT INTO durable_migrations (version) VALUES ($v)")
                }
            }
        }
    }
}

/** Commits [work], or rolls it back, and leaves the connection as it was found. */
internal fun <T> Connection.transaction(work: () -> T): T {
    val before = autoCommit
    autoCommit = false
    try {
        return work().also { commit() }
    } catch (e: Throwable) {
        runCatching { rollback() }.onFailure { e.addSuppressed(it) }
        throw e
    } finally {
        runCatching { autoCommit = before }
    }
}
