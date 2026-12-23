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

public data class RunInfo(
    val runId: String,
    val status: RunStatus,
    /** Who has the run, while it is [RunStatus.RUNNING]. */
    val owner: String?,
    /** How many times the run has been claimed. */
    val epoch: Long,
    /** Claims since a worker last finished with the run, not counting runs handed back. */
    val attempts: Int,
    val error: String?,
)

/**
 * One worker's hold on a run. [epoch] grows with every claim, so a later holder has a higher one.
 * [dueForMillis] is how long the run was due before it was claimed, by the queue's clock: a delay
 * the run was held back for on purpose is not part of it.
 */
public data class Lease(val runId: String, val owner: String, val epoch: Long, val attempt: Int, val dueForMillis: Long = 0)

/** Runs that are due and not claimed, and how long the one waiting longest has been due. */
public data class Backlog(val due: Int, val oldestDueForMillis: Long)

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
     * [delayMillis]; other statuses take no delay. False, changing nothing, if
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
