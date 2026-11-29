package durable

import java.util.concurrent.ConcurrentHashMap

/** For tests and single-process use. Same contract as any durable store. */
class InMemoryHistoryStore(
    private val clock: () -> Long = System::currentTimeMillis,
) : HistoryStore, RunCatalog, HeadReading {
    private val logs = ConcurrentHashMap<String, MutableList<WorkflowEvent>>()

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

    override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
        requireStorable(runId, events)
        val l = log(runId)
        synchronized(l) {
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
        }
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
