package durable

/** Bump when the stored shape of [WorkflowEvent] changes; every event carries it. */
@InternalDurableApi public const val SCHEMA_VERSION: Int = 1

public enum class Kind {
    RUN_STARTED,
    NODE_SCHEDULED,
    NODE_COMPLETED,
    NODE_FAILED,
    /** A signal delivered to a paused run, appended with the wake it caused. The payload holds its id. */
    SIGNAL,
    TIMER_FIRED,
    SNAPSHOT,
    CONTEXT_COMPACTED,
    RUN_COMPLETED,
    /** A whole LangGraph4j checkpoint: a new one, or a replacement of an earlier one. */
    CHECKPOINT_SAVED,
    /** The checkpoints saved so far no longer resume the run; they stay in the log. */
    CHECKPOINTS_RELEASED,
    /** An ADK session was created; the payload is its initial state. */
    SESSION_CREATED,
    /** What a node returned, kept so a rerun before the next checkpoint can skip the work. */
    NODE_RESULT,
    /** A change to state that ADK sessions share, per app or per user. */
    SHARED_STATE,
    /** One ADK event of a session, as JSON. Compaction summaries use [CONTEXT_COMPACTED]. */
    SESSION_EVENT,
    /** The input of a run handed to a runner. */
    RUN_SUBMITTED,
    /** A worker took the run over: writers that read the log earlier are now rejected. */
    RUN_CLAIMED,
    /** A paused run may go on from one checkpoint, with a state update. */
    RUN_WOKEN,
    /** When a run paused at one checkpoint goes on by itself, and with what state update. */
    TIMER_SET,
    /** A node threw, and the run is to be retried or given up. */
    RUN_FAILED,
    /**
     * The run was cancelled. Appended before the queue says so, so that a worker still going,
     * which cannot be stopped, is rejected at its next write. Nothing may follow it but a claim.
     */
    RUN_CANCELLED,
    /**
     * A step of a destructive node's work: it is about to call out, it did, or it
     * is known not to have. Written before the call, so that a crash leaves a trace.
     */
    EFFECT,
    /**
     * Stands for a whole log that was moved to an archive: the only event left in it, at seq 0.
     * Nothing may be appended after it. See [ArchivingStore].
     */
    ARCHIVED,
}

/** What a caller appends. The store assigns `seq` and the timestamp. */
public data class NewEvent @JvmOverloads constructor(
    val kind: Kind,
    val node: String? = null,
    /** Seqs of the events this one causally follows (the adjacency list). */
    val parents: List<Long> = emptyList(),
    val payload: String? = null,
    /**
     * True for events a context builder (e.g. ADK) may show the model.
     * Scheduling and timer noise stays false.
     */
    val conversational: Boolean = false,
)

/** What a store returns. Append-only and immutable once written. */
public class WorkflowEvent(
    public val runId: String,
    public val seq: Long,
    public val kind: Kind,
    public val node: String?,
    public val parents: List<Long>,
    public val payload: String?,
    public val conversational: Boolean,
    public val schemaVersion: Int,
    public val tsMillis: Long,
) {
    override fun equals(other: Any?): Boolean = other is WorkflowEvent &&
        runId == other.runId &&
        seq == other.seq &&
        kind == other.kind &&
        node == other.node &&
        parents == other.parents &&
        payload == other.payload &&
        conversational == other.conversational &&
        schemaVersion == other.schemaVersion &&
        tsMillis == other.tsMillis

    override fun hashCode(): Int = java.util.Objects.hash(runId, seq, kind, node, parents, payload, conversational, schemaVersion, tsMillis)

    override fun toString(): String = "WorkflowEvent(runId=$runId, seq=$seq, kind=$kind, node=$node, parents=$parents, payload=$payload, conversational=$conversational, schemaVersion=$schemaVersion, tsMillis=$tsMillis)"

    /** For this library's own modules: a copy with some fields changed. */
    @InternalDurableApi public fun copy(
        runId: String = this.runId,
        seq: Long = this.seq,
        kind: Kind = this.kind,
        node: String? = this.node,
        parents: List<Long> = this.parents,
        payload: String? = this.payload,
        conversational: Boolean = this.conversational,
        schemaVersion: Int = this.schemaVersion,
        tsMillis: Long = this.tsMillis,
    ): WorkflowEvent = WorkflowEvent(runId, seq, kind, node, parents, payload, conversational, schemaVersion, tsMillis)
}
