package durable

import java.time.Clock
import java.time.Duration
import java.time.Instant

/**
 * How long a deployment keeps quiet conversations. Null keeps them for ever,
 * which is the default: nothing is erased by age unless a period is set. A period
 * applies to conversations that were recorded before it was set, too.
 */
data class Retention(
    val anonymous: Duration? = null,
    val known: Duration? = null,
    /** Whether a run paused until someone wakes it may be erased. */
    val includeWaiting: Boolean = false,
) {
    init {
        require(listOfNotNull(anonymous, known).none { it.isNegative }) { "a retention period cannot be negative" }
    }
}

/** What one [Cleanup.run] did. */
data class CleanupReport(
    val erased: Int,
    /** Quiet long enough by the registry, but still in use, so kept. */
    val kept: Int,
    /** Could not be dealt with; a later run tries again. */
    val failures: Map<String, Exception>,
    /** The batch was full: there may be more to do now. */
    val more: Boolean,
)

/**
 * Erases conversations: those past their [Retention] when [run], and all of one
 * subject's on request with [erase]. Run it apart from the runners, as often as
 * the deployment needs, such as daily. Runs may overlap, and one that stops
 * part way is finished by a later one.
 *
 * [run] erases only what is no longer active: the log has had no event for the
 * retention period and, where a [queue] is given, its run has no work pending: it
 * is not runnable, running or sleeping, nor waiting unless
 * [Retention.includeWaiting]. A conversation that is not in the queue, such as an
 * ADK session, is also kept while any run of the same subject has work pending,
 * since that run may need it. A log that is written to while it is being looked
 * at is kept. A shared log is erased only once the subject has no other
 * conversation left.
 *
 * Pass the [queue] whenever runs go through one: erasing a run removes it from
 * the queue, and without it paused work looks the same as finished work.
 *
 * What this erases is the logs, the queue's rows and the registry's records.
 * Backups, application logs, and anything nodes sent elsewhere are not reached.
 */
class Cleanup(
    private val store: ErasableStore,
    private val conversations: ConversationRegistry,
    private val queue: RunQueue? = null,
    private val retention: Retention = Retention(),
    private val clock: Clock = Clock.systemUTC(),
    /** How long a run of the cleanup keeps others off the conversations it took. */
    private val hold: Duration = Duration.ofMinutes(10),
    /** How long before looking again at a conversation that was in use or failed. */
    private val recheck: Duration = Duration.ofHours(1),
) {
    /** Deals with up to [limit] conversations that have been quiet for their retention period. */
    fun run(limit: Int = 1_000): CleanupReport {
        require(limit > 0) { "limit must be positive" }
        val now = clock.instant()
        val anonymousCutoff = retention.anonymous?.let { now - it }
        val knownCutoff = retention.known?.let { now - it }
        if (anonymousCutoff == null && knownCutoff == null) return CleanupReport(0, 0, emptyMap(), false)

        val taken = conversations.claimQuiet(now, anonymousCutoff, knownCutoff, limit, now + hold)
        var erased = 0
        var kept = 0
        val failures = LinkedHashMap<String, Exception>()
        // Shared logs last, so that a subject's last conversation and its shared logs can go together.
        for (c in taken.sortedBy { it.shared }) {
            try {
                val cutoff = if (c.subject.kind == SubjectKind.ANONYMOUS) anonymousCutoff!! else knownCutoff!!
                if (eraseIfQuiet(c, cutoff, now)) erased++ else kept++
            } catch (e: Exception) {
                failures[c.logId] = e
                runCatching { conversations.hold(c.logId, now + recheck) }
            }
        }
        return CleanupReport(erased, kept, failures, taken.size == limit)
    }

    /**
     * Erases everything recorded for [subject], however recent, including runs in
     * progress: their further writes are rejected, though a node that is running
     * runs to its end. Returns how many conversations were erased. If it throws,
     * call it again.
     */
    fun erase(subject: Subject): Int {
        val theirs = conversations.of(subject).sortedBy { it.shared }
        theirs.forEach { remove(it, ifNextSeq = null) }
        return theirs.size
    }

    private fun eraseIfQuiet(c: Conversation, cutoff: Instant, now: Instant): Boolean {
        // The position first: anything written after this makes the erasure refuse.
        val position = store.nextSeq(c.logId)
        val newest = if (position == 0L) null else store.read(c.logId, position - 1, 1).firstOrNull()
        val lastWrite = newest?.let { Instant.ofEpochMilli(it.tsMillis) }
        if (lastWrite != null && lastWrite > cutoff) {
            conversations.active(c.logId, lastWrite)
            conversations.hold(c.logId, now)
            return false
        }
        val inUse = queue != null && queue.hasWorkFor(c)
        val stillNeeded = c.shared && conversations.of(c.subject).any { !it.shared }
        if (inUse || stillNeeded || !remove(c, position)) {
            conversations.hold(c.logId, now + recheck)
            return false
        }
        return true
    }

    /** Whether work is pending on [c], or, if it is no run of the queue's, on any run of its subject. */
    private fun RunQueue.hasWorkFor(c: Conversation): Boolean {
        val own = get(c.logId)?.status
        if (own != null) return own.isPending()
        return statuses(conversations.of(c.subject).map { it.logId }).values.any { it.isPending() }
    }

    private fun RunStatus.isPending() = when (this) {
        RunStatus.RUNNABLE, RunStatus.RUNNING, RunStatus.SLEEPING -> true
        RunStatus.WAITING -> !retention.includeWaiting
        RunStatus.DONE, RunStatus.FAILED -> false
    }

    /**
     * The log first, which stops further writes; the record last, so that an
     * erasure cut short is found again.
     */
    private fun remove(c: Conversation, ifNextSeq: Long?): Boolean {
        // A shared log's id is used again if the subject comes back.
        if (!store.erase(c.logId, forever = !c.shared, ifNextSeq = ifNextSeq)) return false
        queue?.remove(c.logId)
        conversations.remove(c.logId)
        return true
    }
}
