package durable

import java.security.MessageDigest

/** The log was erased: nothing more can be written to it. */
class LogErasedException(logId: String) : ConcurrencyException("log ${logId} was erased")

/**
 * A store that can erase whole logs. Events are never edited: a log is either
 * kept as written or removed altogether.
 *
 * A log named `<id>_subgraph_<name>` holds a compiled subgraph of run `<id>` and
 * goes with it. This does not apply to ids that start with `adk/`.
 */
interface ErasableStore : HistoryStore {
    /**
     * Removes every event of [logId] and of its subgraph logs, atomically.
     *
     * With [forever], every later append to any of them throws
     * [LogErasedException], so that a writer that had not noticed cannot bring
     * the data back. The store keeps only a hash of the id to know this. Without
     * [forever] the id can be written to again.
     *
     * With [ifNextSeq], does nothing and returns false unless [logId] itself is
     * still at that position.
     */
    fun erase(logId: String, forever: Boolean = true, ifNextSeq: Long? = null): Boolean
}

private const val SUBGRAPH = "_subgraph_"

/** The run a log belongs to: itself, unless it is a compiled subgraph's. */
fun logFamily(logId: String): String = if (logId.startsWith("adk/")) logId else logId.substringBefore(SUBGRAPH)

/** The prefix of the ids of [logId]'s subgraph logs, or null if it cannot have any. */
fun subgraphPrefix(logId: String): String? = if (logId.startsWith("adk/")) null else logId + SUBGRAPH

/** What a store remembers about an erased log, in place of its id. */
fun erasureMark(logId: String): String = MessageDigest.getInstance("SHA-256")
    .digest(logId.toByteArray())
    .joinToString("") { "%02x".format(it) }
