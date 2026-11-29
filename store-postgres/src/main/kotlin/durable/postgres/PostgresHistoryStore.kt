package durable.postgres

import durable.ConcurrencyException
import durable.HeadReading
import durable.HistoryStore
import durable.Kind
import durable.NewEvent
import durable.RunCatalog
import durable.SCHEMA_VERSION
import durable.WorkflowEvent
import durable.requireStorable
import java.sql.Connection
import java.sql.ResultSet
import java.sql.SQLException
import javax.sql.DataSource

/**
 * Postgres-backed [HistoryStore]. Needs only a [DataSource]; the JDBC driver is
 * the caller's dependency. Concurrency control is the (run_id, seq) primary key:
 * two writers appending the same seq cannot both commit.
 *
 * Call [migrate] before first use.
 */
class PostgresHistoryStore(
    private val ds: DataSource,
    private val clock: () -> Long = System::currentTimeMillis,
) : HistoryStore, RunCatalog, HeadReading {

    /** Creates or upgrades the tables. Safe to call at every start. */
    fun migrate() {
        PostgresSchema.migrate(ds)
    }

    override fun runIds(prefix: String): List<String> {
        val pattern = prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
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

    override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
        requireStorable(runId, events)
        try {
            ds.connection.use { c ->
                c.transaction {
                    val actual = nextSeq(c, runId)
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
