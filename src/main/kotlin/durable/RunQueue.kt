package durable

/**
 * [RUNNABLE] waits for a worker. [RUNNING] has one, until its lease expires.
 * [WAITING] is paused until woken. [DONE] and [FAILED] have ended; a failed run
 * can be woken to try again.
 */
enum class RunStatus { RUNNABLE, RUNNING, WAITING, DONE, FAILED }

data class RunInfo(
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

/** One worker's hold on a run. [epoch] grows with every claim, so a later holder has a higher one. */
data class Lease(val runId: String, val owner: String, val epoch: Long, val attempt: Int)

/**
 * Which runs need a worker, and who has them. Unlike the event log this changes
 * in place. It does not by itself stop a worker that lost its lease from writing:
 * the new holder does that by claiming the run's log.
 *
 * Leases are timed by the queue's own clock, so workers' clocks do not matter.
 */
interface RunQueue {
    /** Adds a runnable run. False, changing nothing, if the queue already has it. */
    fun submit(runId: String): Boolean

    /**
     * Gives [owner] up to [limit] runs that are runnable or whose lease has
     * expired, longest due first. No two callers get the same run. Runs in
     * [excluding] are left alone.
     */
    fun claim(owner: String, leaseMillis: Long, limit: Int, excluding: Set<String> = emptySet()): List<Lease>

    /**
     * Extends a lease. False if it no longer holds: the run was claimed again or
     * finished. An expired lease that nobody else has claimed can be extended.
     */
    fun heartbeat(lease: Lease, leaseMillis: Long): Boolean

    /**
     * Ends a lease, leaving the run [RunStatus.RUNNABLE], [RunStatus.WAITING],
     * [RunStatus.DONE] or [RunStatus.FAILED]. False, changing nothing, if the
     * lease no longer holds. [error] must pass [requireStorable].
     */
    fun finish(lease: Lease, status: RunStatus, error: String? = null): Boolean

    /**
     * Ends a lease without having worked on the run: it is runnable again, but
     * not for [delayMillis], so that another worker can take it. The claim does
     * not count as an attempt. False, changing nothing, if the lease no longer
     * holds. [reason] is kept as the run's error until it is next claimed, and
     * must pass [requireStorable].
     */
    fun handBack(lease: Lease, delayMillis: Long, reason: String): Boolean

    /** Makes a waiting or failed run runnable. False, changing nothing, otherwise. */
    fun wake(runId: String): Boolean

    fun get(runId: String): RunInfo?
}
