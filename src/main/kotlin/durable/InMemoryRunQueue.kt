package durable

/** For tests and single-process use. Same contract as any durable queue. */
public class InMemoryRunQueue @JvmOverloads constructor(private val clock: () -> Long = System::currentTimeMillis) : RunQueue {
    private class Entry(var info: RunInfo, var dueAt: Long, var nudged: Boolean = false)

    private val runs = LinkedHashMap<String, Entry>()

    @Synchronized
    override fun submit(runId: String): Boolean {
        requireStorable(runId, emptyList())
        if (runId in runs) return false
        runs[runId] = Entry(RunInfo(runId, RunStatus.RUNNABLE, null, 0, 0, null), clock())
        return true
    }

    @Synchronized
    override fun claim(owner: String, leaseMillis: Long, limit: Int, excluding: Set<String>): List<Lease> {
        val now = clock()
        return runs.values
            .filter { it.info.status in CLAIMABLE }
            .filter { it.dueAt <= now && it.info.runId !in excluding }
            .sortedBy { it.dueAt }
            .take(limit)
            .map { entry ->
                val due = entry.dueAt
                val info = entry.info
                entry.info = info.copy(
                    status = RunStatus.RUNNING,
                    owner = owner,
                    epoch = info.epoch + 1,
                    attempts = info.attempts + 1,
                    error = null,
                )
                entry.dueAt = now + leaseMillis
                entry.nudged = false
                Lease(info.runId, owner, entry.info.epoch, entry.info.attempts, maxOf(0, now - due))
            }
    }

    private fun held(lease: Lease): Entry? = runs[lease.runId]?.takeIf {
        it.info.status == RunStatus.RUNNING && it.info.epoch == lease.epoch && it.info.owner == lease.owner
    }

    @Synchronized
    override fun heartbeat(lease: Lease, leaseMillis: Long): Boolean {
        val entry = held(lease) ?: return false
        entry.dueAt = clock() + leaseMillis
        return true
    }

    @Synchronized
    override fun finish(lease: Lease, status: RunStatus, error: String?, delayMillis: Long): Boolean {
        requireFinishable(status, delayMillis)
        requireStorable(lease.runId, listOf(NewEvent(Kind.NODE_FAILED, payload = error)))
        val entry = held(lease) ?: return false
        val again = entry.nudged && (status == RunStatus.WAITING || status == RunStatus.SLEEPING)
        entry.info = entry.info.copy(status = if (again) RunStatus.RUNNABLE else status, owner = null, attempts = 0, error = error)
        entry.dueAt = clock() + if (again) 0 else delayMillis
        return true
    }

    @Synchronized
    override fun handBack(lease: Lease, delayMillis: Long, reason: String): Boolean {
        requireStorable(lease.runId, listOf(NewEvent(Kind.NODE_FAILED, payload = reason)))
        val entry = held(lease) ?: return false
        entry.info = entry.info.copy(status = RunStatus.RUNNABLE, owner = null, attempts = lease.attempt - 1, error = reason)
        entry.dueAt = clock() + delayMillis
        return true
    }

    @Synchronized
    override fun cancel(runId: String, reason: String?): Boolean {
        requireStorable(runId, listOf(NewEvent(Kind.NODE_FAILED, payload = reason)))
        val entry = runs[runId] ?: return false
        if (entry.info.status == RunStatus.DONE || entry.info.status == RunStatus.CANCELLED) return false
        entry.info = entry.info.copy(status = RunStatus.CANCELLED, owner = null, attempts = 0, error = reason)
        return true
    }

    @Synchronized
    override fun wake(runId: String): Boolean {
        val entry = runs[runId] ?: return false
        if (entry.info.status !in WAKEABLE) return false
        entry.info = entry.info.copy(status = RunStatus.RUNNABLE, attempts = 0, error = null)
        entry.dueAt = clock()
        return true
    }

    @Synchronized
    override fun nudge(runId: String): Boolean {
        val entry = runs[runId]?.takeIf { it.info.status == RunStatus.RUNNING } ?: return false
        entry.nudged = true
        return true
    }

    @Synchronized
    override fun get(runId: String): RunInfo? = runs[runId]?.info

    @Synchronized
    override fun backlog(): Backlog {
        val now = clock()
        val due = runs.values.filter { it.info.status in CLAIMABLE && it.dueAt <= now }
        return Backlog(due.size, due.minOfOrNull { it.dueAt }?.let { now - it } ?: 0)
    }

    @Synchronized
    override fun list(status: RunStatus, limit: Int, after: String?): List<RunInfo> {
        require(limit > 0) { "limit must be positive" }
        return runs.values
            .asSequence()
            .map { it.info }
            .filter { it.status == status && (after == null || it.runId > after) }
            .sortedBy { it.runId }
            .take(limit)
            .toList()
    }

    @Synchronized
    override fun counts(): Map<RunStatus, Int> =
        runs.values.groupingBy { it.info.status }.eachCount()

    @Synchronized
    override fun remove(runId: String): Boolean = runs.remove(runId) != null

    private companion object {
        val CLAIMABLE = setOf(RunStatus.RUNNABLE, RunStatus.RUNNING, RunStatus.SLEEPING)
        val WAKEABLE = setOf(RunStatus.WAITING, RunStatus.SLEEPING, RunStatus.FAILED)
    }
}
