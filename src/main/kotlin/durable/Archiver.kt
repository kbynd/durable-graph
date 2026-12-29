package durable

import java.time.Clock
import java.time.Duration
import java.time.Instant

/**
 * How long a conversation is quiet before its log is moved to the archive. Null archives none
 * of that kind, which is the default: nothing is archived unless a period is set.
 */
public class ArchivePolicy @JvmOverloads constructor(
    public val anonymous: Duration? = null,
    public val known: Duration? = null,
    /** Whether a run paused until someone wakes it may be archived. It could then never be woken. */
    public val includeWaiting: Boolean = false,
) {
    init {
        require(listOfNotNull(anonymous, known).none { it.isNegative }) { "an archive period cannot be negative" }
    }

    /** The same, with another period for anonymous conversations. */
    public fun withAnonymous(period: Duration?): ArchivePolicy = ArchivePolicy(period, known, includeWaiting)

    /** The same, with another period for known subjects' conversations. */
    public fun withKnown(period: Duration?): ArchivePolicy = ArchivePolicy(anonymous, period, includeWaiting)

    /** The same, with [includeWaiting] set. */
    public fun withIncludeWaiting(include: Boolean): ArchivePolicy = ArchivePolicy(anonymous, known, include)

    override fun equals(other: Any?): Boolean = other is ArchivePolicy &&
        anonymous == other.anonymous &&
        known == other.known &&
        includeWaiting == other.includeWaiting

    override fun hashCode(): Int = java.util.Objects.hash(anonymous, known, includeWaiting)

    override fun toString(): String = "ArchivePolicy(anonymous=$anonymous, known=$known, includeWaiting=$includeWaiting)"
}

/** What one [Archiver.run] did. */
public class ArchiveReport(
    public val archived: Int,
    /** Quiet long enough, but in use or written to, so kept. */
    public val kept: Int,
    /** Could not be dealt with; a later run tries again. */
    public val failures: Map<String, Exception>,
    /** The batch was full: there may be more to do now. */
    public val more: Boolean,
) {
    override fun equals(other: Any?): Boolean = other is ArchiveReport &&
        archived == other.archived &&
        kept == other.kept &&
        failures == other.failures &&
        more == other.more

    override fun hashCode(): Int = java.util.Objects.hash(archived, kept, failures, more)

    override fun toString(): String = "ArchiveReport(archived=$archived, kept=$kept, failures=$failures, more=$more)"
}

/**
 * Archives conversations that have been quiet for the period of the [policy]: their logs,
 * and their subgraphs', go to the [ArchivingStore]'s blob store, and stay readable. Run it
 * apart from the runners, as often as the deployment needs, such as daily. Runs may overlap, and
 * one that stops part way is finished by a later one.
 *
 * Like [Cleanup], it archives only what is no longer active: the log has had no event for the
 * period, and where a [queue] is given the run has no work pending: not runnable, running or
 * sleeping, nor waiting unless [ArchivePolicy.includeWaiting]. A log that is written to while it
 * is being looked at is kept. Shared logs, such as an ADK user's state, are never archived. **An
 * archived run cannot be resumed or written to.**
 *
 * Archive before the retention period of [Cleanup] ends, not after: erasing an archived
 * conversation erases its archive too.
 */
public class Archiver @JvmOverloads constructor(
    private val store: ArchivingStore<*>,
    private val conversations: ConversationRegistry,
    private val queue: RunQueue? = null,
    private val policy: ArchivePolicy = ArchivePolicy(),
    private val clock: Clock = Clock.systemUTC(),
    /** How long a run of the archiver keeps others off the conversations it took. */
    private val hold: Duration = Duration.ofMinutes(10),
    /** How long before looking again at a conversation that was in use or failed. */
    private val recheck: Duration = Duration.ofHours(1),
) {
    /** Deals with up to [limit] conversations that have been quiet for the policy's period. */
    @JvmOverloads
    public fun run(limit: Int = 1_000): ArchiveReport {
        require(limit > 0) { "limit must be positive" }
        val now = clock.instant()
        val anonymousCutoff = policy.anonymous?.let { now - it }
        val knownCutoff = policy.known?.let { now - it }
        if (anonymousCutoff == null && knownCutoff == null) return ArchiveReport(0, 0, emptyMap(), false)

        val taken = conversations.claimToArchive(now, anonymousCutoff, knownCutoff, limit, now + hold)
        var archived = 0
        var kept = 0
        val failures = LinkedHashMap<String, Exception>()
        for (c in taken) {
            try {
                val cutoff = if (c.subject.kind == SubjectKind.ANONYMOUS) anonymousCutoff!! else knownCutoff!!
                if (archiveIfQuiet(c, cutoff, now)) archived++ else kept++
            } catch (e: Exception) {
                failures[c.logId] = e
                runCatching { conversations.holdArchive(c.logId, now + recheck) }
            }
        }
        return ArchiveReport(archived, kept, failures, taken.size == limit)
    }

    private fun archiveIfQuiet(c: Conversation, cutoff: Instant, now: Instant): Boolean {
        // The position first: anything written after this makes the archiving refuse.
        val position = store.nextSeq(c.logId)
        val newest = if (position == 0L) null else store.read(c.logId, position - 1, 1).firstOrNull()
        val lastWrite = newest?.let { Instant.ofEpochMilli(it.tsMillis) }
        if (lastWrite != null && lastWrite > cutoff) {
            conversations.active(c.logId, lastWrite)
            conversations.holdArchive(c.logId, now)
            return false
        }
        if (queue != null && hasWork(queue, c)) {
            conversations.holdArchive(c.logId, now + recheck)
            return false
        }
        return when (store.archiveRun(c.logId, position.takeIf { it > 0 })) {
            ArchiveOutcome.ARCHIVED, ArchiveOutcome.ALREADY -> {
                conversations.archived(c.logId, now)
                true
            }
            ArchiveOutcome.CHANGED, ArchiveOutcome.EMPTY -> {
                conversations.holdArchive(c.logId, now + recheck)
                false
            }
        }
    }

    private fun hasWork(queue: RunQueue, c: Conversation): Boolean {
        val own = queue.get(c.logId)?.status
        if (own != null) return own.isPending()
        return queue.statuses(conversations.of(c.subject).map { it.logId }).values.any { it.isPending() }
    }

    private fun RunStatus.isPending() = when (this) {
        RunStatus.RUNNABLE, RunStatus.RUNNING, RunStatus.SLEEPING -> true
        RunStatus.WAITING -> !policy.includeWaiting
        RunStatus.DONE, RunStatus.FAILED, RunStatus.CANCELLED -> false
    }
}
