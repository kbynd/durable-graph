package durable.postgres

import durable.Conversation
import durable.ConversationRegistry
import durable.Subject
import durable.SubjectKind
import durable.requireRegistrable
import durable.requireStorable
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.time.Instant
import javax.sql.DataSource

/** Postgres-backed [ConversationRegistry]. Call [migrate] before first use. */
public class PostgresConversationRegistry(private val ds: DataSource) : ConversationRegistry {

    /** Creates or upgrades the tables, the event log's too. Safe to call at every start. */
    public fun migrate() {
        PostgresSchema.migrate(ds)
    }

    override fun register(logId: String, subject: Subject, at: Instant, shared: Boolean): Conversation {
        requireRegistrable(logId, subject)
        // Again if the record is removed between finding it there and reading it.
        while (true) {
            update(
                "INSERT INTO durable_conversations " +
                    "(log_id, subject_kind, subject_id, shared, started_at, last_active_at) " +
                    "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (log_id) DO NOTHING",
            ) {
                setString(1, logId)
                setString(2, subject.kind.name)
                setString(3, subject.id)
                setBoolean(4, shared)
                setLong(5, at.toEpochMilli())
                setLong(6, at.toEpochMilli())
            }
            get(logId)?.let { return it }
        }
    }

    override fun get(logId: String): Conversation? =
        query("SELECT * FROM durable_conversations WHERE log_id = ?") { setString(1, logId) }.singleOrNull()

    override fun of(subject: Subject): List<Conversation> = query(
        "SELECT * FROM durable_conversations WHERE subject_kind = ? AND subject_id = ? ORDER BY started_at, log_id",
    ) {
        setString(1, subject.kind.name)
        setString(2, subject.id)
    }

    override fun reassign(from: Subject, to: Subject): Int {
        requireStorable(to.id, emptyList())
        return update(
            "UPDATE durable_conversations SET subject_kind = ?, subject_id = ? " +
                "WHERE subject_kind = ? AND subject_id = ?",
        ) {
            setString(1, to.kind.name)
            setString(2, to.id)
            setString(3, from.kind.name)
            setString(4, from.id)
        }
    }

    override fun claimQuiet(
        now: Instant,
        anonymousCutoff: Instant?,
        knownCutoff: Instant?,
        limit: Int,
        holdUntil: Instant,
    ): List<Conversation> = query(
        """
        WITH quiet AS (
            SELECT log_id FROM durable_conversations
            WHERE ((subject_kind = 'ANONYMOUS' AND last_active_at <= ?)
                OR (subject_kind = 'KNOWN' AND last_active_at <= ?))
                AND held_until <= ?
            ORDER BY last_active_at
            LIMIT ?
            FOR UPDATE SKIP LOCKED
        )
        UPDATE durable_conversations c SET held_until = ?
        FROM quiet
        WHERE c.log_id = quiet.log_id
        RETURNING c.*
        """.trimIndent(),
    ) {
        // No time is that early, so a null cutoff selects nothing.
        setLong(1, anonymousCutoff?.toEpochMilli() ?: Long.MIN_VALUE)
        setLong(2, knownCutoff?.toEpochMilli() ?: Long.MIN_VALUE)
        setLong(3, now.toEpochMilli())
        setInt(4, limit)
        setLong(5, holdUntil.toEpochMilli())
    }.sortedBy { it.lastActiveAt }

    override fun claimToArchive(
        now: Instant,
        anonymousCutoff: Instant?,
        knownCutoff: Instant?,
        limit: Int,
        holdUntil: Instant,
    ): List<Conversation> = query(
        """
        WITH quiet AS (
            SELECT log_id FROM durable_conversations
            WHERE archived_at IS NULL AND NOT shared
                AND ((subject_kind = 'ANONYMOUS' AND last_active_at <= ?)
                OR (subject_kind = 'KNOWN' AND last_active_at <= ?))
                AND archive_held_until <= ?
            ORDER BY last_active_at
            LIMIT ?
            FOR UPDATE SKIP LOCKED
        )
        UPDATE durable_conversations c SET archive_held_until = ?
        FROM quiet
        WHERE c.log_id = quiet.log_id
        RETURNING c.*
        """.trimIndent(),
    ) {
        setLong(1, anonymousCutoff?.toEpochMilli() ?: Long.MIN_VALUE)
        setLong(2, knownCutoff?.toEpochMilli() ?: Long.MIN_VALUE)
        setLong(3, now.toEpochMilli())
        setInt(4, limit)
        setLong(5, holdUntil.toEpochMilli())
    }.sortedBy { it.lastActiveAt }

    override fun archived(logId: String, at: Instant) {
        update("UPDATE durable_conversations SET archived_at = ? WHERE log_id = ?") {
            setLong(1, at.toEpochMilli())
            setString(2, logId)
        }
    }

    override fun holdArchive(logId: String, until: Instant) {
        update("UPDATE durable_conversations SET archive_held_until = ? WHERE log_id = ?") {
            setLong(1, until.toEpochMilli())
            setString(2, logId)
        }
    }

    override fun active(logId: String, at: Instant) {
        update("UPDATE durable_conversations SET last_active_at = GREATEST(last_active_at, ?) WHERE log_id = ?") {
            setLong(1, at.toEpochMilli())
            setString(2, logId)
        }
    }

    override fun hold(logId: String, until: Instant) {
        update("UPDATE durable_conversations SET held_until = ? WHERE log_id = ?") {
            setLong(1, until.toEpochMilli())
            setString(2, logId)
        }
    }

    override fun remove(logId: String) {
        update("DELETE FROM durable_conversations WHERE log_id = ?") { setString(1, logId) }
    }

    private fun row(rs: ResultSet) = Conversation(
        logId = rs.getString("log_id"),
        subject = Subject(SubjectKind.valueOf(rs.getString("subject_kind")), rs.getString("subject_id")),
        startedAt = Instant.ofEpochMilli(rs.getLong("started_at")),
        lastActiveAt = Instant.ofEpochMilli(rs.getLong("last_active_at")),
        shared = rs.getBoolean("shared"),
        archivedAt = rs.getLong("archived_at").takeUnless { rs.wasNull() }?.let(Instant::ofEpochMilli),
    )

    private fun query(sql: String, bind: PreparedStatement.() -> Unit): List<Conversation> = ds.connection.use { c ->
        c.transaction {
            c.prepareStatement(sql).use { ps ->
                ps.bind()
                ps.executeQuery().use { rs -> generateSequence { if (rs.next()) row(rs) else null }.toList() }
            }
        }
    }

    private fun update(sql: String, bind: PreparedStatement.() -> Unit): Int = ds.connection.use { c ->
        c.transaction { c.prepareStatement(sql).use { it.bind(); it.executeUpdate() } }
    }
}
