package durable

/**
 * The causal DAG as an adjacency list: each NODE_COMPLETED / NODE_FAILED event
 * already lists the seqs of its parents, so the trace is just the log read backwards.
 */
internal class Trace(events: List<WorkflowEvent>) {
    private val bySeq: Map<Long, WorkflowEvent> = events
        .filter { it.kind == Kind.RUN_STARTED || it.kind == Kind.NODE_COMPLETED || it.kind == Kind.NODE_FAILED }
        .associateBy { it.seq }

    fun parentsOf(seq: Long): List<Long> = bySeq[seq]?.parents.orEmpty()

    /** [seq] and everything that causally led to it, oldest first. */
    fun ancestors(seq: Long): List<WorkflowEvent> {
        val seen = sortedSetOf<Long>()
        val stack = ArrayDeque(listOf(seq))
        while (stack.isNotEmpty()) {
            val s = stack.removeLast()
            if (seen.add(s)) stack.addAll(parentsOf(s))
        }
        return seen.mapNotNull { bySeq[it] }
    }

    /** The most recent failure, if any. */
    fun lastFailure(): WorkflowEvent? = bySeq.values.filter { it.kind == Kind.NODE_FAILED }.maxByOrNull { it.seq }

    fun render(seq: Long): String = ancestors(seq).joinToString("\n") { e ->
        val label = if (e.kind == Kind.RUN_STARTED) "start" else e.node
        val from = if (e.parents.isEmpty()) "" else "  <- " + e.parents.joinToString(", ") { "#$it" }
        "#${e.seq} ${e.kind.name.lowercase()} $label$from"
    }

    companion object {
        fun of(store: HistoryStore, runId: String) = Trace(store.read(runId))
    }
}
