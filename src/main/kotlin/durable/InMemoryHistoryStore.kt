package durable

import java.util.concurrent.ConcurrentHashMap

/** For tests and single-process use. Same contract as any durable store. */
public class InMemoryHistoryStore @JvmOverloads constructor(
    private val clock: () -> Long = System::currentTimeMillis,
    private val telemetry: Telemetry = Telemetry.NONE,
) : ArchivableStore, RunCatalog, HeadReading {
    /** For Java callers supplying [telemetry] with the system clock. */
    public constructor(telemetry: Telemetry) : this(System::currentTimeMillis, telemetry)
    private val logs = ConcurrentHashMap<String, MutableList<WorkflowEvent>>()
    /** Marks of the logs erased for ever. Guarded, with each family's logs, by its [lock]. */
    private val erased = ConcurrentHashMap.newKeySet<String>()
    private val locks = Array(64) { Any() }

    private fun lock(logId: String) = locks[Math.floorMod(logFamily(logId).hashCode(), locks.size)]

    override fun erase(logId: String, forever: Boolean, ifNextSeq: Long?): Boolean = synchronized(lock(logId)) {
        if (ifNextSeq != null && nextSeq(logId) != ifNextSeq) return false
        if (forever) erased.add(erasureMark(logId))
        val prefix = subgraphPrefix(logId)
        logs.keys.filter { it == logId || prefix != null && it.startsWith(prefix) }.forEach { id ->
            val l = log(id)
            synchronized(l) { l.clear() }
        }
        true
    }

    override fun collapse(logId: String, ifNextSeq: Long, marker: NewEvent): Boolean {
        requireStorable(logId, listOf(marker))
        val l = log(logId)
        synchronized(lock(logId)) { synchronized(l) {
            if (isErased(logId)) throw LogErasedException(logId)
            if (ifNextSeq == 0L || l.size.toLong() != ifNextSeq) return false
            val now = clock()
            l.clear()
            l += WorkflowEvent(
                logId, 0, marker.kind, marker.node, marker.parents, marker.payload,
                marker.conversational, SCHEMA_VERSION, now,
            )
            return true
        } }
    }

    private fun isErased(logId: String) =
        erasureMark(logId) in erased || erasureMark(logFamily(logId)) in erased

    private fun log(runId: String) = logs.computeIfAbsent(runId) { mutableListOf() }

    override fun nextSeq(runId: String): Long {
        val l = log(runId)
        return synchronized(l) { l.size.toLong() }
    }

    override fun readHeads(runId: String, headLength: Int): List<WorkflowEvent> = read(runId).map { event ->
        val payload = event.payload
        if (payload == null || payload.codePointCount(0, payload.length) <= headLength) {
            event
        } else {
            event.copy(payload = payload.substring(0, payload.offsetByCodePoints(0, headLength)))
        }
    }

    override fun runIds(prefix: String): List<String> =
        logs.entries.filter { (id, log) -> id.startsWith(prefix) && synchronized(log) { log.isNotEmpty() } }
            .map { it.key }.sorted()

    override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long =
        metered(telemetry, events) { write(runId, expectedNextSeq, events) }

    private fun write(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
        requireStorable(runId, events)
        val l = log(runId)
        synchronized(lock(runId)) { synchronized(l) {
            if (isErased(runId)) throw LogErasedException(runId)
            if (l.size.toLong() != expectedNextSeq) {
                throw ConcurrencyException("run $runId: expected seq $expectedNextSeq but log is at ${l.size}")
            }
            val now = clock()
            events.forEachIndexed { i, e ->
                l += WorkflowEvent(
                    runId = runId,
                    seq = expectedNextSeq + i,
                    kind = e.kind,
                    node = e.node,
                    parents = e.parents,
                    payload = e.payload,
                    conversational = e.conversational,
                    schemaVersion = SCHEMA_VERSION,
                    tsMillis = now,
                )
            }
            return l.size.toLong()
        } }
    }

    override fun read(runId: String, fromSeq: Long, limit: Int): List<WorkflowEvent> {
        val l = log(runId)
        return synchronized(l) { l.drop(fromSeq.toInt()).take(limit) }
    }

    override fun latest(runId: String, kind: Kind): WorkflowEvent? {
        val l = log(runId)
        return synchronized(l) { l.lastOrNull { it.kind == kind } }
    }
}
