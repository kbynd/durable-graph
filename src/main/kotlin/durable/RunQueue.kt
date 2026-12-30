package durable

/**
 * [RUNNABLE] waits for a worker, perhaps not before a delay is over. [RUNNING]
 * has one, until its lease expires. [WAITING] is paused until woken, and
 * [SLEEPING] until woken or until its time comes. [DONE], [FAILED] and [CANCELLED]
 * have ended; a failed run can be woken to try again, the others are final.
 */
public enum class RunStatus {
    RUNNABLE, RUNNING, WAITING, SLEEPING, DONE, FAILED,

    /** Ended on request, by [RunQueue.cancel]. Final: it is never woken or claimed again. */
    CANCELLED,
}

public class RunInfo(
    public val runId: String,
    public val status: RunStatus,
    /** Who has the run, while it is [RunStatus.RUNNING]. */
    public val owner: String?,
    /** How many times the run has been claimed. */
    public val epoch: Long,
    /** Claims since a worker last finished with the run, not counting runs handed back. */
    public val attempts: Int,
    public val error: String?,
) {
    override fun equals(other: Any?): Boolean = other is RunInfo &&
        runId == other.runId &&
        status == other.status &&
        owner == other.owner &&
        epoch == other.epoch &&
        attempts == other.attempts &&
        error == other.error

    override fun hashCode(): Int = java.util.Objects.hash(runId, status, owner, epoch, attempts, error)

    override fun toString(): String = "RunInfo(runId=$runId, status=$status, owner=$owner, epoch=$epoch, attempts=$attempts, error=$error)"

    /** A copy with some fields changed. */
    internal fun copy(
        runId: String = this.runId,
        status: RunStatus = this.status,
        owner: String? = this.owner,
        epoch: Long = this.epoch,
        attempts: Int = this.attempts,
        error: String? = this.error,
    ): RunInfo = RunInfo(runId, status, owner, epoch, attempts, error)
}

/**
 * One worker's hold on a run. [epoch] grows with every claim, so a later holder has a higher one.
 * [dueForMillis] is how long the run was due before it was claimed, by the queue's clock: a delay
 * the run was held back for on purpose is not part of it.
 */
public class Lease @JvmOverloads constructor(public val runId: String, public val owner: String, public val epoch: Long, public val attempt: Int, public val dueForMillis: Long = 0) {
    override fun equals(other: Any?): Boolean = other is Lease &&
        runId == other.runId &&
        owner == other.owner &&
        epoch == other.epoch &&
        attempt == other.attempt &&
        dueForMillis == other.dueForMillis

    override fun hashCode(): Int = java.util.Objects.hash(runId, owner, epoch, attempt, dueForMillis)

    override fun toString(): String = "Lease(runId=$runId, owner=$owner, epoch=$epoch, attempt=$attempt, dueForMillis=$dueForMillis)"
}

/** Runs that are due and not claimed, and how long the one waiting longest has been due. */
public class Backlog(public val due: Int, public val oldestDueForMillis: Long) {
    override fun equals(other: Any?): Boolean = other is Backlog &&
        due == other.due &&
        oldestDueForMillis == other.oldestDueForMillis

    override fun hashCode(): Int = java.util.Objects.hash(due, oldestDueForMillis)

    override fun toString(): String = "Backlog(due=$due, oldestDueForMillis=$oldestDueForMillis)"
}

/**
 * Which runs need a worker, and who has them. Unlike the event log this changes
 * in place. It does not by itself stop a worker that lost its lease from writing:
 * the new holder does that by claiming the run's log.
 *
 * Leases are timed by the queue's own clock, so workers' clocks do not matter.
 */
public interface RunQueue {
    /** Adds a runnable run. False, changing nothing, if the queue already has it. */
    public fun submit(runId: String): Boolean

    /**
     * Gives [owner] up to [limit] runs that are runnable or sleeping and due,
     * or whose lease has expired, longest due first. No two callers get the same run. Runs in
     * [excluding] are left alone.
     */
    public fun claim(owner: String, leaseMillis: Long, limit: Int, excluding: Set<String> = emptySet()): List<Lease>

    /**
     * Extends a lease. False if it no longer holds: the run was claimed again or
     * finished. An expired lease that nobody else has claimed can be extended.
     */
    public fun heartbeat(lease: Lease, leaseMillis: Long): Boolean

    /**
     * Ends a lease, leaving the run in any status but [RunStatus.RUNNING]. A
     * run left [RunStatus.RUNNABLE] or [RunStatus.SLEEPING] is not claimed for
     * [delayMillis]; other statuses take no delay. A run that was [nudge]d is not
     * left to wait or sleep, but runnable at once. False, changing nothing, if
     * the lease no longer holds. [error] must pass [requireStorable].
     */
    public fun finish(lease: Lease, status: RunStatus, error: String? = null, delayMillis: Long = 0): Boolean

    /**
     * Ends a lease without having worked on the run: it is runnable again, but
     * not for [delayMillis], so that another worker can take it. The claim does
     * not count as an attempt. False, changing nothing, if the lease no longer
     * holds. [reason] is kept as the run's error until it is next claimed, and
     * must pass [requireStorable].
     */
    public fun handBack(lease: Lease, delayMillis: Long, reason: String): Boolean

    /**
     * Ends a run that has not ended, whatever it is doing: it becomes [RunStatus.CANCELLED], is never
     * claimed or woken again, and keeps [reason] as its error (which must pass [requireStorable]).
     * A worker that has it can no longer heartbeat or finish it. False, changing nothing, if the
     * run is unknown, [RunStatus.DONE] or already [RunStatus.CANCELLED]. A [RunStatus.FAILED] run
     * can be cancelled, which closes it.
     */
    public fun cancel(runId: String, reason: String? = null): Boolean

    /** Makes a waiting, sleeping or failed run runnable at once. False, changing nothing, otherwise. */
    public fun wake(runId: String): Boolean

    /**
     * Has a run that a worker holds looked at again: when the worker leaves it [RunStatus.WAITING]
     * or [RunStatus.SLEEPING], it is [RunStatus.RUNNABLE] at once instead. For something written
     * for the run that its worker may have just missed. The next claim forgets it, since whoever
     * claims the run looks afresh. False, changing nothing, if no worker has the run.
     */
    public fun nudge(runId: String): Boolean

    public fun get(runId: String): RunInfo?

    /**
     * The runs [claim] would give out now, and how long the longest waiting has been
     * due. A run whose lease has expired counts. It may be slow on a large queue:
     * ask now and then, not for every run.
     */
    public fun backlog(): Backlog

    /** The status of each of [runIds] that the queue has. */
    public fun statuses(runIds: Collection<String>): Map<String, RunStatus> =
        runIds.mapNotNull { id -> get(id)?.let { id to it.status } }.toMap()

    /**
     * Up to [limit] runs of this queue in [status], ordered by run id (code point),
     * starting strictly after [after] when given. [limit] must be positive.
     */
    public fun list(status: RunStatus, limit: Int = 100, after: String? = null): List<RunInfo>

    /** How many runs of this queue are in each status. Statuses with none may be left out. */
    public fun counts(): Map<RunStatus, Int>

    /** Forgets a run, whatever its status: a worker that has it can no longer finish it. False if unknown. */
    public fun remove(runId: String): Boolean
}

/** The checks every queue makes on [RunQueue.finish]. */
@InternalDurableApi public fun requireFinishable(status: RunStatus, delayMillis: Long) {
    require(status != RunStatus.RUNNING) { "a run cannot be finished as running" }
    require(delayMillis >= 0) { "a delay cannot be negative" }
    require(delayMillis == 0L || status == RunStatus.RUNNABLE || status == RunStatus.SLEEPING) {
        "a run left $status takes no delay"
    }
}
