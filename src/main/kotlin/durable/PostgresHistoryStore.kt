package durable

import java.sql.Connection
import java.sql.ResultSet
import java.sql.SQLException
import javax.sql.DataSource

/**
 * Postgres-backed [HistoryStore]. Needs only a [DataSource]; the JDBC driver is
 * the caller's dependency. Concurrency control is the (run_id, seq) primary key:
 * two writers appending the same seq cannot both commit.
 *
 * NOTE: not yet exercised against a real database in this repo's tests.
 */
class PostgresHistoryStore(
    private val ds: DataSource,
    private val clock: () -> Long = System::currentTimeMillis,
) : HistoryStore {

    fun createSchema() {
        ds.connection.use { c ->
            c.createStatement().use { st ->
                st.execute(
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
                )
                st.execute("CREATE INDEX IF NOT EXISTS workflow_events_kind ON workflow_events (run_id, kind, seq DESC)")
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
        ds.connection.use { c ->
            c.autoCommit = false
            try {
                val actual = nextSeq(c, runId)
                if (actual != expectedNextSeq) {
                    throw ConcurrencyException("run $runId: expected seq $expectedNextSeq but log is at $actual")
                }
                val now = clock()
                c.prepareStatement(
                    "INSERT INTO workflow_events " +
                        "(run_id, seq, kind, node, parents, payload, conversational, schema_version, ts_millis) " +
                        "VALUES (?,?,?,?,?,?,?,?,?)",
                ).use { ps ->
                    events.forEachIndexed { i, e ->
                        ps.setString(1, runId)
                        ps.setLong(2, expectedNextSeq + i)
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
                c.commit()
                return expectedNextSeq + events.size
            } catch (e: SQLException) {
                c.rollback()
                // 23505 = unique_violation: a concurrent writer took one of these seqs.
                if (e.sqlState == "23505") throw ConcurrencyException("run $runId: concurrent append at $expectedNextSeq")
                throw e
            } catch (e: Throwable) {
                c.rollback()
                throw e
            }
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

    private fun row(rs: ResultSet) = WorkflowEvent(
        runId = rs.getString("run_id"),
        seq = rs.getLong("seq"),
        kind = Kind.valueOf(rs.getString("kind")),
        node = rs.getString("node"),
        parents = rs.getString("parents").let { s ->
            if (s.isBlank()) emptyList() else s.split(",").map { it.toLong() }
        },
        payload = rs.getString("payload"),
        conversational = rs.getBoolean("conversational"),
        schemaVersion = rs.getInt("schema_version"),
        tsMillis = rs.getLong("ts_millis"),
    )
}
