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

/**
 * Postgres-backed [RunQueue]. Workers claim with `SKIP LOCKED`, so they do not
 * wait for each other, and leases are timed by the database clock.
 *
 * Call [migrate] before first use.
 */
public class PostgresRunQueue(private val ds: DataSource) : RunQueue {

    /** Creates or upgrades the tables, the event log's too. Safe to call at every start. */
    public fun migrate() {
        PostgresSchema.migrate(ds)
    }

    override fun submit(runId: String): Boolean {
        requireStorable(runId, emptyList())
        return update(
            "INSERT INTO durable_runs (run_id, status, due_at) VALUES (?, 'RUNNABLE', clock_timestamp()) " +
                "ON CONFLICT (run_id) DO NOTHING",
        ) { setString(1, runId) }
    }

    override fun claim(owner: String, leaseMillis: Long, limit: Int, excluding: Set<String>): List<Lease> =
        ds.connection.use { c ->
            c.transaction {
                c.prepareStatement(
                    """
                    WITH due AS (
                        SELECT run_id, due_at FROM durable_runs
                        WHERE status IN ('RUNNABLE', 'RUNNING', 'SLEEPING') AND due_at <= clock_timestamp()
                            AND run_id <> ALL (?)
                        ORDER BY due_at
                        LIMIT ?
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE durable_runs r
                    SET status = 'RUNNING', owner = ?, epoch = r.epoch + 1, attempts = r.attempts + 1,
                        error = NULL, due_at = clock_timestamp() + ? * INTERVAL '1 millisecond'
                    FROM due
                    WHERE r.run_id = due.run_id
                    RETURNING r.run_id, r.epoch, r.attempts,
                        GREATEST(0, (EXTRACT(EPOCH FROM clock_timestamp() - due.due_at) * 1000)::bigint)
                    """.trimIndent(),
                ).use { ps ->
                    ps.setArray(1, c.createArrayOf("text", excluding.toTypedArray()))
                    ps.setInt(2, limit)
                    ps.setString(3, owner)
                    ps.setLong(4, leaseMillis)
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
        return update(
            "UPDATE durable_runs SET status = ?, owner = NULL, attempts = 0, error = ?, " +
                "due_at = clock_timestamp() + ? * INTERVAL '1 millisecond' $HELD",
        ) {
            setString(1, status.name)
            setString(2, error)
            setLong(3, delayMillis)
            held(4, lease)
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
            WHERE status IN ('RUNNABLE', 'RUNNING', 'SLEEPING') AND due_at <= clock_timestamp()
            """.trimIndent(),
        ).use { ps -> ps.executeQuery().use { rs -> rs.next(); Backlog(rs.getInt(1), rs.getLong(2)) } }
    }

    override fun statuses(runIds: Collection<String>): Map<String, RunStatus> = ds.connection.use { c ->
        c.prepareStatement("SELECT run_id, status FROM durable_runs WHERE run_id = ANY (?)").use { ps ->
            ps.setArray(1, c.createArrayOf("text", runIds.toTypedArray()))
            ps.executeQuery().use { rs ->
                generateSequence { if (rs.next()) rs.getString(1) to RunStatus.valueOf(rs.getString(2)) else null }.toMap()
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

    private companion object {
        const val HELD = "WHERE run_id = ? AND status = 'RUNNING' AND epoch = ? AND owner = ?"
    }
}
