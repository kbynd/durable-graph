package durable

import java.time.Instant

/** Whether the application knows who a person is. Each can be kept for a different time. */
public enum class SubjectKind { KNOWN, ANONYMOUS }

/** Whose data a conversation is. [id] is the application's: a user id, or one it made up for a visitor. */
public data class Subject(val kind: SubjectKind, val id: String) {
    init {
        require(id.isNotBlank()) { "a subject needs an id" }
    }

    public companion object {
        @JvmStatic public fun known(id: String): Subject = Subject(SubjectKind.KNOWN, id)
        @JvmStatic public fun anonymous(id: String): Subject = Subject(SubjectKind.ANONYMOUS, id)
    }
}

/**
 * A log that holds one subject's data. [shared] marks one that serves several of
 * the subject's conversations, such as an ADK user's state. [lastActiveAt] is
 * when it was last known to be in use: the log itself may have newer events.
 */
public class Conversation @JvmOverloads constructor(
    public val logId: String,
    public val subject: Subject,
    public val startedAt: Instant,
    public val lastActiveAt: Instant,
    public val shared: Boolean = false,
    /** When its log was moved to the archive, or null. See [Archiver]. */
    public val archivedAt: Instant? = null,
) {
    override fun equals(other: Any?): Boolean = other is Conversation &&
        logId == other.logId &&
        subject == other.subject &&
        startedAt == other.startedAt &&
        lastActiveAt == other.lastActiveAt &&
        shared == other.shared &&
        archivedAt == other.archivedAt

    override fun hashCode(): Int = java.util.Objects.hash(logId, subject, startedAt, lastActiveAt, shared, archivedAt)

    override fun toString(): String = "Conversation(logId=$logId, subject=$subject, startedAt=$startedAt, lastActiveAt=$lastActiveAt, shared=$shared, archivedAt=$archivedAt)"

    /** A copy with some fields changed. */
    internal fun copy(
        logId: String = this.logId,
        subject: Subject = this.subject,
        startedAt: Instant = this.startedAt,
        lastActiveAt: Instant = this.lastActiveAt,
        shared: Boolean = this.shared,
        archivedAt: Instant? = this.archivedAt,
    ): Conversation = Conversation(logId, subject, startedAt, lastActiveAt, shared, archivedAt)
}

/**
 * Who each conversation belongs to, so that a person's data can be found and
 * erased. Unlike the event log it changes in place. It holds no retention rule:
 * see [Cleanup].
 *
 * Times are the callers', and are kept to the millisecond.
 */
public interface ConversationRegistry {
    /**
     * Records that [logId] belongs to [subject], unless it is already recorded.
     * Returns the record that now stands, which may name another subject.
     * [logId] must not be a subgraph's: that goes with its run.
     */
    public fun register(logId: String, subject: Subject, at: Instant, shared: Boolean = false): Conversation

    public fun get(logId: String): Conversation?

    /** Everything recorded for [subject], oldest first. */
    public fun of(subject: Subject): List<Conversation>

    /** Gives all of [from]'s conversations to [to], as when a visitor signs in. Returns how many. */
    public fun reassign(from: Subject, to: Subject): Int

    /**
     * Up to [limit] conversations last active no later than the cutoff for their
     * kind, longest quiet first. A null cutoff selects none of that kind. Each is
     * then held until [holdUntil]: no call with an earlier [now] returns it.
     */
    public fun claimQuiet(
        now: Instant,
        anonymousCutoff: Instant?,
        knownCutoff: Instant?,
        limit: Int,
        holdUntil: Instant,
    ): List<Conversation>

    /**
     * Like [claimQuiet], for archiving: up to [limit] conversations that are not shared and
     * not archived, last active no later than the cutoff for their kind, longest quiet first.
     * Each is held for archiving until [holdUntil], apart from the hold of [claimQuiet].
     */
    public fun claimToArchive(
        now: Instant,
        anonymousCutoff: Instant?,
        knownCutoff: Instant?,
        limit: Int,
        holdUntil: Instant,
    ): List<Conversation>

    /** Records that the conversation's log was archived at [at]. [claimToArchive] never returns it again. */
    public fun archived(logId: String, at: Instant)

    /** Keeps [claimToArchive] from returning the conversation before [until]. */
    public fun holdArchive(logId: String, until: Instant)

    /** Notes that the conversation was in use at [at]. Never moves its last activity back. */
    public fun active(logId: String, at: Instant)

    /** Keeps [claimQuiet] from returning the conversation before [until]. */
    public fun hold(logId: String, until: Instant)

    public fun remove(logId: String)
}

/** The checks every registry makes on [ConversationRegistry.register]. */
@InternalDurableApi public fun requireRegistrable(logId: String, subject: Subject) {
    requireStorable(logId, listOf(NewEvent(Kind.SIGNAL, payload = subject.id)))
    require(logFamily(logId) == logId) { "$logId is a subgraph's log: register its run" }
}

/** For tests and single-process use. Same contract as any durable registry. */
public class InMemoryConversationRegistry : ConversationRegistry {
    private class Entry(var conversation: Conversation, var heldUntil: Instant, var archiveHeldUntil: Instant = Instant.EPOCH)

    private val entries = LinkedHashMap<String, Entry>()

    private fun Instant.millis() = Instant.ofEpochMilli(toEpochMilli())

    @Synchronized
    override fun register(logId: String, subject: Subject, at: Instant, shared: Boolean): Conversation {
        requireRegistrable(logId, subject)
        return entries.getOrPut(logId) {
            Entry(Conversation(logId, subject, at.millis(), at.millis(), shared), Instant.EPOCH)
        }.conversation
    }

    @Synchronized
    override fun get(logId: String): Conversation? = entries[logId]?.conversation

    @Synchronized
    override fun of(subject: Subject): List<Conversation> =
        entries.values.map { it.conversation }.filter { it.subject == subject }.sortedBy { it.startedAt }

    @Synchronized
    override fun reassign(from: Subject, to: Subject): Int {
        requireStorable(to.id, emptyList())
        val theirs = entries.values.filter { it.conversation.subject == from }
        theirs.forEach { it.conversation = it.conversation.copy(subject = to) }
        return theirs.size
    }

    @Synchronized
    override fun claimQuiet(
        now: Instant,
        anonymousCutoff: Instant?,
        knownCutoff: Instant?,
        limit: Int,
        holdUntil: Instant,
    ): List<Conversation> = entries.values
        .filter { entry ->
            val c = entry.conversation
            val cutoff = if (c.subject.kind == SubjectKind.ANONYMOUS) anonymousCutoff else knownCutoff
            cutoff != null && c.lastActiveAt <= cutoff.millis() && entry.heldUntil <= now.millis()
        }
        .sortedBy { it.conversation.lastActiveAt }
        .take(limit)
        .onEach { it.heldUntil = holdUntil.millis() }
        .map { it.conversation }

    @Synchronized
    override fun claimToArchive(
        now: Instant,
        anonymousCutoff: Instant?,
        knownCutoff: Instant?,
        limit: Int,
        holdUntil: Instant,
    ): List<Conversation> = entries.values
        .filter { entry ->
            val c = entry.conversation
            val cutoff = if (c.subject.kind == SubjectKind.ANONYMOUS) anonymousCutoff else knownCutoff
            cutoff != null && !c.shared && c.archivedAt == null &&
                c.lastActiveAt <= cutoff.millis() && entry.archiveHeldUntil <= now.millis()
        }
        .sortedBy { it.conversation.lastActiveAt }
        .take(limit)
        .onEach { it.archiveHeldUntil = holdUntil.millis() }
        .map { it.conversation }

    @Synchronized
    override fun archived(logId: String, at: Instant) {
        val entry = entries[logId] ?: return
        entry.conversation = entry.conversation.copy(archivedAt = at.millis())
    }

    @Synchronized
    override fun holdArchive(logId: String, until: Instant) {
        entries[logId]?.archiveHeldUntil = until.millis()
    }

    @Synchronized
    override fun active(logId: String, at: Instant) {
        val entry = entries[logId] ?: return
        if (at.millis() > entry.conversation.lastActiveAt) {
            entry.conversation = entry.conversation.copy(lastActiveAt = at.millis())
        }
    }

    @Synchronized
    override fun hold(logId: String, until: Instant) {
        entries[logId]?.heldUntil = until.millis()
    }

    @Synchronized
    override fun remove(logId: String) {
        entries.remove(logId)
    }
}
