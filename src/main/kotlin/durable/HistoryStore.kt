package durable

/** Another writer appended first, or the caller's view of the log was stale. Reload and retry. */
class ConcurrencyException(message: String) : RuntimeException(message)

/**
 * Append-only log per run. Deliberately small so any backend (Postgres,
 * SQLite, DynamoDB, an ADK session service) can implement it.
 */
interface HistoryStore {
    /** The seq the next appended event will get (0 for an empty run). */
    fun nextSeq(runId: String): Long

    /**
     * Appends [events] at [expectedNextSeq], atomically and in order.
     * Throws [ConcurrencyException] if the log has moved on. Returns the new next seq.
     */
    fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long

    /** Events with seq >= [fromSeq], oldest first. */
    fun read(runId: String, fromSeq: Long = 0, limit: Int = Int.MAX_VALUE): List<WorkflowEvent>

    /** The newest event of [kind], or null. Used to find the latest checkpoint or snapshot. */
    fun latest(runId: String, kind: Kind): WorkflowEvent?
}
