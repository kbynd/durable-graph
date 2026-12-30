package durable.postgres

import durable.Backlog
import durable.Kind
import durable.Lease
import durable.NewEvent
import durable.RunInfo
import durable.RunQueue
import durable.RunStatus
import durable.requireFinishable
import durable.requireStorable
import java.sql.PreparedStatement
import java.sql.ResultSet
import javax.sql.DataSource

private const val HELD = "WHERE run_id = ? AND status = 'RUNNING' AND epoch = ? AND owner = ?"

/**
 * Postgres-backed [RunQueue]. Workers claim with `SKIP LOCKED`, so they do not
 * wait for each other, and leases are timed by the database clock.
 *
 * **Several graphs in one database** need a queue each, told apart by [name]: a runner takes any
 * new run of its queue, whatever graph it was meant for. The name says which runs are [submit]ted,
 * [claim]ed and counted in the [backlog]. A run id is unique in the database, and everything that
 * is given one works from any queue, so [durable.Cleanup] and [durable.Archiver] need only one of them.
 *
 * Call [migrate] before first use.
 */
public class PostgresRunQueue(private val ds: DataSource, private val name: String) : RunQueue {
    /** The queue without a name of its own, for a database with one graph. */
    public constructor(ds: DataSource) : this(ds, DEFAULT_QUEUE)

    init {
        require(name.isNotBlank()) { "a queue's name cannot be blank" }
    }

    /** Creates or upgrades the tables, the event log's too. Safe to call at every start. */
    public fun migrate() {
        PostgresSchema.migrate(ds)
    }

    override fun submit(runId: String): Boolean {
        requireStorable(runId, emptyList())
        return update(
            "INSERT INTO durable_runs (run_id, queue, status, due_at) VALUES (?, ?, 'RUNNABLE', clock_timestamp()) " +
                "ON CONFLICT (run_id) DO NOTHING",
        ) {
            setString(1, runId)
            setString(2, name)
        }
    }

    override fun claim(owner: String, leaseMillis: Long, limit: Int, excluding: Set<String>): List<Lease> =
        ds.connection.use { c ->
            c.transaction {
                c.prepareStatement(
                    """
                    WITH due AS (
                        SELECT run_id, due_at FROM durable_runs
                        WHERE queue = ? AND status IN ('RUNNABLE', 'RUNNING', 'SLEEPING') AND due_at <= clock_timestamp()
                            AND run_id <> ALL (?)
                        ORDER BY due_at
                        LIMIT ?
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE durable_runs r
                    SET status = 'RUNNING', owner = ?, epoch = r.epoch + 1, attempts = r.attempts + 1,
                        error = NULL, nudged = FALSE, due_at = clock_timestamp() + ? * INTERVAL '1 millisecond'
                    FROM due
                    WHERE r.run_id = due.run_id
                    RETURNING r.run_id, r.epoch, r.attempts,
                        GREATEST(0, (EXTRACT(EPOCH FROM clock_timestamp() - due.due_at) * 1000)::bigint)
                    """.trimIndent(),
                ).use { ps ->
                    ps.setString(1, name)
                    ps.setArray(2, c.createArrayOf("text", excluding.toTypedArray()))
                    ps.setInt(3, limit)
                    ps.setString(4, owner)
                    ps.setLong(5, leaseMillis)
                    ps.executeQuery().use { rs ->
                        generateSequence {
                            if (rs.next()) Lease(rs.getString(1), owner, rs.getLong(2), rs.getInt(3), rs.getLong(4)) else null
                        }.toList()
                    }
                }
            }
        }

    override fun heartbeat(lease: Lease, leaseMillis: Long): Boolean = update(
        "UPDATE durable_runs SET due_at = clock_timestamp() + ? * INTERVAL '1 millisecond' $HELD",
    ) {
        setLong(1, leaseMillis)
        held(2, lease)
    }

    override fun finish(lease: Lease, status: RunStatus, error: String?, delayMillis: Long): Boolean {
        requireFinishable(status, delayMillis)
        requireStorable(lease.runId, listOf(NewEvent(Kind.NODE_FAILED, payload = error)))
        // One statement, so that a nudge comes either before it, and counts, or after, and finds the run paused.
        val pauses = status == RunStatus.WAITING || status == RunStatus.SLEEPING
        return update(
            "UPDATE durable_runs SET status = CASE WHEN nudged AND ? THEN 'RUNNABLE' ELSE ? END, owner = NULL, attempts = 0, " +
                "error = ?, due_at = clock_timestamp() + CASE WHEN nudged AND ? THEN 0 ELSE ? END * INTERVAL '1 millisecond' $HELD",
        ) {
            setBoolean(1, pauses)
            setString(2, status.name)
            setString(3, error)
            setBoolean(4, pauses)
            setLong(5, delayMillis)
            held(6, lease)
        }
    }

    override fun handBack(lease: Lease, delayMillis: Long, reason: String): Boolean {
        requireStorable(lease.runId, listOf(NewEvent(Kind.NODE_FAILED, payload = reason)))
        return update(
            "UPDATE durable_runs SET status = 'RUNNABLE', owner = NULL, attempts = ?, error = ?, " +
                "due_at = clock_timestamp() + ? * INTERVAL '1 millisecond' $HELD",
        ) {
            setInt(1, lease.attempt - 1)
            setString(2, reason)
            setLong(3, delayMillis)
            held(4, lease)
        }
    }

    override fun cancel(runId: String, reason: String?): Boolean {
        requireStorable(runId, listOf(NewEvent(Kind.NODE_FAILED, payload = reason)))
        return update(
            "UPDATE durable_runs SET status = 'CANCELLED', owner = NULL, attempts = 0, error = ? " +
                "WHERE run_id = ? AND status NOT IN ('DONE', 'CANCELLED')",
        ) {
            setString(1, reason)
            setString(2, runId)
        }
    }

    override fun wake(runId: String): Boolean = update(
        "UPDATE durable_runs SET status = 'RUNNABLE', attempts = 0, error = NULL, due_at = clock_timestamp() " +
            "WHERE run_id = ? AND status IN ('WAITING', 'SLEEPING', 'FAILED')",
    ) { setString(1, runId) }

    override fun nudge(runId: String): Boolean =
        update("UPDATE durable_runs SET nudged = TRUE WHERE run_id = ? AND status = 'RUNNING'") { setString(1, runId) }

    override fun get(runId: String): RunInfo? = ds.connection.use { c ->
        c.prepareStatement("SELECT * FROM durable_runs WHERE run_id = ?").use { ps ->
            ps.setString(1, runId)
            ps.executeQuery().use { rs -> if (rs.next()) info(rs) else null }
        }
    }

    override fun backlog(): Backlog = ds.connection.use { c ->
        c.prepareStatement(
            """
            SELECT count(*), COALESCE(MAX((EXTRACT(EPOCH FROM clock_timestamp() - due_at) * 1000)::bigint), 0)
            FROM durable_runs
            WHERE queue = ? AND status IN ('RUNNABLE', 'RUNNING', 'SLEEPING') AND due_at <= clock_timestamp()
            """.trimIndent(),
        ).use { ps -> ps.setString(1, name); ps.executeQuery().use { rs -> rs.next(); Backlog(rs.getInt(1), rs.getLong(2)) } }
    }

    override fun statuses(runIds: Collection<String>): Map<String, RunStatus> = ds.connection.use { c ->
        c.prepareStatement("SELECT run_id, status FROM durable_runs WHERE run_id = ANY (?)").use { ps ->
            ps.setArray(1, c.createArrayOf("text", runIds.toTypedArray()))
            ps.executeQuery().use { rs ->
                generateSequence { if (rs.next()) rs.getString(1) to RunStatus.valueOf(rs.getString(2)) else null }.toMap()
            }
        }
    }

    override fun list(status: RunStatus, limit: Int, after: String?): List<RunInfo> {
        require(limit > 0) { "limit must be positive" }
        return ds.connection.use { c ->
            val sql = if (after == null) {
                "SELECT * FROM durable_runs WHERE queue = ? AND status = ? ORDER BY run_id COLLATE \"C\" LIMIT ?"
            } else {
                "SELECT * FROM durable_runs WHERE queue = ? AND status = ? AND run_id COLLATE \"C\" > ? ORDER BY run_id COLLATE \"C\" LIMIT ?"
            }
            c.prepareStatement(sql).use { ps ->
                ps.setString(1, name)
                ps.setString(2, status.name)
                if (after == null) {
                    ps.setInt(3, limit)
                } else {
                    ps.setString(3, after)
                    ps.setInt(4, limit)
                }
                ps.executeQuery().use { rs -> generateSequence { if (rs.next()) info(rs) else null }.toList() }
            }
        }
    }

    override fun counts(): Map<RunStatus, Int> = ds.connection.use { c ->
        c.prepareStatement("SELECT status, count(*) FROM durable_runs WHERE queue = ? GROUP BY status").use { ps ->
            ps.setString(1, name)
            ps.executeQuery().use { rs ->
                val result = LinkedHashMap<RunStatus, Int>()
                while (rs.next()) result[RunStatus.valueOf(rs.getString(1))] = rs.getInt(2)
                result
            }
        }
    }

    override fun remove(runId: String): Boolean =
        update("DELETE FROM durable_runs WHERE run_id = ?") { setString(1, runId) }

    private fun info(rs: ResultSet) = RunInfo(
        runId = rs.getString("run_id"),
        status = RunStatus.valueOf(rs.getString("status")),
        owner = rs.getString("owner"),
        epoch = rs.getLong("epoch"),
        attempts = rs.getInt("attempts"),
        error = rs.getString("error"),
    )

    private fun PreparedStatement.held(from: Int, lease: Lease) {
        setString(from, lease.runId)
        setLong(from + 1, lease.epoch)
        setString(from + 2, lease.owner)
    }

    /** Runs one statement in its own transaction; true if it changed a row. */
    private fun update(sql: String, bind: PreparedStatement.() -> Unit): Boolean = ds.connection.use { c ->
        c.transaction { c.prepareStatement(sql).use { it.bind(); it.executeUpdate() > 0 } }
    }
}
