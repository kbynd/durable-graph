package durable.postgres

import durable.ConcurrencyException
import durable.ArchivableStore
import durable.LogErasedException
import durable.erasureMark
import durable.logFamily
import durable.subgraphPrefix
import durable.HeadReading
import durable.Kind
import durable.Telemetry
import durable.metered
import durable.NewEvent
import durable.RunCatalog
import durable.SCHEMA_VERSION
import durable.WorkflowEvent
import durable.requireStorable
import java.sql.Connection
import java.sql.ResultSet
import java.sql.SQLException
import javax.sql.DataSource

/** The first key of the advisory locks on logs; the second is a hash of the run. */
private const val LOCKS = 726_611

/**
 * Postgres-backed [HistoryStore]. Needs only a [DataSource]; the JDBC driver is
 * the caller's dependency. Concurrency control is the (run_id, seq) primary key:
 * two writers appending the same seq cannot both commit.
 *
 * Call [migrate] before first use.
 */
public class PostgresHistoryStore @JvmOverloads constructor(
    private val ds: DataSource,
    private val clock: () -> Long = System::currentTimeMillis,
    private val telemetry: Telemetry = Telemetry.NONE,
) : ArchivableStore, RunCatalog, HeadReading {
    /** For Java callers supplying [telemetry] with the system clock. */
    public constructor(ds: DataSource, telemetry: Telemetry) : this(ds, System::currentTimeMillis, telemetry)

    /** Creates or upgrades the tables. Safe to call at every start. */
    public fun migrate() {
        PostgresSchema.migrate(ds)
    }

    private fun startingWith(prefix: String) =
        prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"

    override fun runIds(prefix: String): List<String> {
        val pattern = startingWith(prefix)
        return ds.connection.use { c ->
            c.prepareStatement(
                "SELECT DISTINCT run_id COLLATE \"C\" AS id FROM workflow_events WHERE run_id LIKE ? ORDER BY id",
            ).use { ps ->
                ps.setString(1, pattern)
                ps.executeQuery().use { rs -> generateSequence { if (rs.next()) rs.getString(1) else null }.toList() }
            }
        }
    }

    override fun nextSeq(runId: String): Long = ds.connection.use { nextSeq(it, runId) }

    private fun nextSeq(c: Connection, runId: String): Long =
        c.prepareStatement("SELECT COALESCE(MAX(seq) + 1, 0) FROM workflow_events WHERE run_id = ?").use { ps ->
            ps.setString(1, runId)
            ps.executeQuery().use { rs -> rs.next(); rs.getLong(1) }
        }

    override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long =
        metered(telemetry, events) { write(runId, expectedNextSeq, events) }

    private fun write(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
        requireStorable(runId, events)
        try {
            ds.connection.use { c ->
                c.transaction {
                    // Shared among appends, and exclusive to an erasure of the same run. Must stay a
                    // separate statement from writablePosition: under READ COMMITTED, Postgres takes a
                    // query's MVCC snapshot before evaluating its functions, so combining them would let
                    // an append that waited on an erasure miss the tombstone it just committed.
                    lock(c, runId, shared = true)
                    val actual = writablePosition(c, runId)
                    if (actual != expectedNextSeq) {
                        throw ConcurrencyException("run $runId: expected seq $expectedNextSeq but log is at $actual")
                    }
                    insert(c, runId, expectedNextSeq, events)
                }
            }
        } catch (e: SQLException) {
            // 23505 = unique_violation: a concurrent writer took one of these seqs.
            if (e.sqlState == "23505") throw ConcurrencyException("run $runId: concurrent append at $expectedNextSeq")
            throw e
        }
        return expectedNextSeq + events.size
    }

    override fun erase(logId: String, forever: Boolean, ifNextSeq: Long?): Boolean = ds.connection.use { c ->
        c.transaction {
            lock(c, logId, shared = false)
            if (ifNextSeq != null && nextSeq(c, logId) != ifNextSeq) return@transaction false
            if (forever) {
                c.prepareStatement(
                    "INSERT INTO durable_erased (mark, erased_at) VALUES (?, ?) ON CONFLICT (mark) DO NOTHING",
                ).use { ps ->
                    ps.setString(1, erasureMark(logId))
                    ps.setLong(2, clock())
                    ps.executeUpdate()
                }
            }
            val prefix = subgraphPrefix(logId)
            val children = if (prefix == null) "" else " OR run_id LIKE ?"
            c.prepareStatement("DELETE FROM workflow_events WHERE run_id = ?$children").use { ps ->
                ps.setString(1, logId)
                if (prefix != null) ps.setString(2, startingWith(prefix))
                ps.executeUpdate()
            }
            true
        }
    }

    override fun collapse(logId: String, ifNextSeq: Long, marker: NewEvent): Boolean {
        requireStorable(logId, listOf(marker))
        return ds.connection.use { c ->
            c.transaction {
                // Exclusive, so that no append can slip in between the delete and the marker.
                lock(c, logId, shared = false)
                val actual = writablePosition(c, logId)
                if (ifNextSeq == 0L || actual != ifNextSeq) return@transaction false
                c.prepareStatement("DELETE FROM workflow_events WHERE run_id = ?").use { ps ->
                    ps.setString(1, logId)
                    ps.executeUpdate()
                }
                insert(c, logId, 0, listOf(marker))
                true
            }
        }
    }

    /** Held to the end of the transaction. */
    private fun lock(c: Connection, logId: String, shared: Boolean) {
        val function = if (shared) "pg_advisory_xact_lock_shared" else "pg_advisory_xact_lock"
        c.prepareStatement("SELECT $function($LOCKS, hashtext(?))").use { ps ->
            ps.setString(1, logFamily(logId))
            ps.executeQuery().close()
        }
    }

    /** The next seq of a log that may be written to, in one statement. */
    private fun writablePosition(c: Connection, logId: String): Long = c.prepareStatement(
        "SELECT EXISTS (SELECT 1 FROM durable_erased WHERE mark IN (?, ?)), " +
            "(SELECT COALESCE(MAX(seq) + 1, 0) FROM workflow_events WHERE run_id = ?)",
    ).use { ps ->
        ps.setString(1, erasureMark(logId))
        ps.setString(2, erasureMark(logFamily(logId)))
        ps.setString(3, logId)
        ps.executeQuery().use { rs ->
            rs.next()
            if (rs.getBoolean(1)) throw LogErasedException(logId)
            rs.getLong(2)
        }
    }

    private fun insert(c: Connection, runId: String, firstSeq: Long, events: List<NewEvent>) {
        val now = clock()
        c.prepareStatement(
            "INSERT INTO workflow_events " +
                "(run_id, seq, kind, node, parents, payload, conversational, schema_version, ts_millis) " +
                "VALUES (?,?,?,?,?,?,?,?,?)",
        ).use { ps ->
            events.forEachIndexed { i, e ->
                ps.setString(1, runId)
                ps.setLong(2, firstSeq + i)
                ps.setString(3, e.kind.name)
                ps.setString(4, e.node)
                ps.setString(5, e.parents.joinToString(","))
                ps.setString(6, e.payload)
                ps.setBoolean(7, e.conversational)
                ps.setInt(8, SCHEMA_VERSION)
                ps.setLong(9, now)
                ps.addBatch()
            }
            ps.executeBatch()
        }
    }

    override fun read(runId: String, fromSeq: Long, limit: Int): List<WorkflowEvent> =
        ds.connection.use { c ->
            c.prepareStatement(
                "SELECT * FROM workflow_events WHERE run_id = ? AND seq >= ? ORDER BY seq LIMIT ?",
            ).use { ps ->
                ps.setString(1, runId)
                ps.setLong(2, fromSeq)
                ps.setInt(3, limit)
                ps.executeQuery().use { rs -> generateSequence { if (rs.next()) row(rs) else null }.toList() }
            }
        }

    /** In a UTF-8 database, which [migrate] insists on, `LEFT` counts code points. */
    override fun readHeads(runId: String, headLength: Int): List<WorkflowEvent> =
        ds.connection.use { c ->
            c.prepareStatement(
                "SELECT run_id, seq, kind, node, parents, LEFT(payload, ?) AS payload, conversational, " +
                    "schema_version, ts_millis FROM workflow_events WHERE run_id = ? ORDER BY seq",
            ).use { ps ->
                ps.setInt(1, headLength)
                ps.setString(2, runId)
                ps.executeQuery().use { rs -> generateSequence { if (rs.next()) row(rs) else null }.toList() }
            }
        }

    override fun latest(runId: String, kind: Kind): WorkflowEvent? =
        ds.connection.use { c ->
            c.prepareStatement(
                "SELECT * FROM workflow_events WHERE run_id = ? AND kind = ? ORDER BY seq DESC LIMIT 1",
            ).use { ps ->
                ps.setString(1, runId)
                ps.setString(2, kind.name)
                ps.executeQuery().use { rs -> if (rs.next()) row(rs) else null }
            }
        }

    private fun row(rs: ResultSet): WorkflowEvent {
        val runId = rs.getString("run_id")
        val seq = rs.getLong("seq")
        val schemaVersion = rs.getInt("schema_version")
        val kind = rs.getString("kind")
        check(schemaVersion <= SCHEMA_VERSION && Kind.entries.any { it.name == kind }) {
            "run $runId #$seq was written by a newer version of this library (schema $schemaVersion, kind $kind)"
        }
        return WorkflowEvent(
            runId = runId,
            seq = seq,
            kind = Kind.valueOf(kind),
            node = rs.getString("node"),
            parents = rs.getString("parents").let { s ->
                if (s.isBlank()) emptyList() else s.split(",").map { it.toLong() }
            },
            payload = rs.getString("payload"),
            conversational = rs.getBoolean("conversational"),
            schemaVersion = schemaVersion,
            tsMillis = rs.getLong("ts_millis"),
        )
    }
}
