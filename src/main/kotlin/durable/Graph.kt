package durable

import java.security.MessageDigest

/** Pseudo-node every entry point hangs off. It counts as completed once the run starts. */
const val START = "__start__"

class GraphMismatchException(message: String) : RuntimeException(message)

/**
 * A static graph: edges are data, so hydrating a run is a fold over its events,
 * not a replay of user code. Conditional routing is not modelled yet; a run is
 * complete when every node has completed.
 */
class GraphDef(val edges: Map<String, List<String>>) {
    val nodes: Set<String> = (edges.keys + edges.values.flatten()) - START

    /** node -> nodes that must complete first (START included for entry nodes). */
    val preds: Map<String, List<String>> = buildMap {
        nodes.forEach { put(it, mutableListOf<String>()) }
        edges.forEach { (from, tos) -> tos.forEach { to -> (getValue(to) as MutableList<String>).add(from) } }
    }

    /** Stored in RUN_STARTED so a run refuses to hydrate against a different graph. */
    val hash: String = MessageDigest.getInstance("SHA-256")
        .digest(edges.toSortedMap().map { (k, v) -> "$k>${v.sorted().joinToString(",")}" }.joinToString(";").toByteArray())
        .joinToString("") { "%02x".format(it) }
        .take(16)
}

/** The folded view of a run's history. Cheap to rebuild; never the source of truth. */
data class RunState(
    val graphHash: String?,
    val nextSeq: Long,
    val startSeq: Long?,
    /** node -> seq of its NODE_COMPLETED event (START -> seq of RUN_STARTED). */
    val completed: Map<String, Long>,
    /** node -> seq of its NODE_SCHEDULED event; in flight, or interrupted by a crash. */
    val scheduled: Map<String, Long>,
    val failed: Map<String, Long>,
    val finished: Boolean,
) {
    fun apply(e: WorkflowEvent): RunState {
        val n = e.node
        val next = e.seq + 1
        return when (e.kind) {
            Kind.RUN_STARTED -> copy(
                nextSeq = next,
                startSeq = e.seq,
                graphHash = e.payload?.lineSequence()?.firstOrNull()?.removePrefix("graph:"),
                completed = completed + (START to e.seq),
            )
            Kind.NODE_SCHEDULED -> copy(nextSeq = next, scheduled = scheduled + (n!! to e.seq), failed = failed - n)
            Kind.NODE_COMPLETED -> copy(
                nextSeq = next,
                completed = completed + (n!! to e.seq),
                scheduled = scheduled - n,
                failed = failed - n,
            )
            Kind.NODE_FAILED -> copy(nextSeq = next, failed = failed + (n!! to e.seq), scheduled = scheduled - n)
            Kind.RUN_COMPLETED -> copy(nextSeq = next, finished = true)
            Kind.SIGNAL, Kind.TIMER_FIRED, Kind.SNAPSHOT, Kind.CONTEXT_COMPACTED -> copy(nextSeq = next)
        }
    }

    /** Nodes whose predecessors are all done and that nothing is running or failed on. */
    fun ready(g: GraphDef): List<String> = g.nodes.filter { n ->
        n !in completed && n !in scheduled && n !in failed && g.preds.getValue(n).all { it in completed }
    }.sorted()

    fun encode(): String = buildList {
        add("g\t${graphHash.orEmpty()}")
        add("s\t${startSeq ?: -1}")
        add("f\t${if (finished) 1 else 0}")
        completed.forEach { (k, v) -> add("c\t$k\t$v") }
        scheduled.forEach { (k, v) -> add("i\t$k\t$v") }
        failed.forEach { (k, v) -> add("x\t$k\t$v") }
    }.joinToString("\n")

    companion object {
        fun empty() = RunState(null, 0, null, emptyMap(), emptyMap(), emptyMap(), false)

        fun decode(text: String): RunState {
            var s = empty()
            var completed = mapOf<String, Long>()
            var scheduled = mapOf<String, Long>()
            var failed = mapOf<String, Long>()
            for (line in text.lines()) {
                val p = line.split("\t")
                when (p[0]) {
                    "g" -> s = s.copy(graphHash = p[1].ifEmpty { null })
                    "s" -> s = s.copy(startSeq = p[1].toLong().takeIf { it >= 0 })
                    "f" -> s = s.copy(finished = p[1] == "1")
                    "c" -> completed = completed + (p[1] to p[2].toLong())
                    "i" -> scheduled = scheduled + (p[1] to p[2].toLong())
                    "x" -> failed = failed + (p[1] to p[2].toLong())
                }
            }
            return s.copy(completed = completed, scheduled = scheduled, failed = failed)
        }
    }
}

/** Rebuilds [RunState] from the latest snapshot plus the events after it. */
class Hydrator(private val graph: GraphDef, private val store: HistoryStore) {
    fun hydrate(runId: String): RunState {
        val snap = store.latest(runId, Kind.SNAPSHOT)
        var state = snap?.payload?.let(RunState::decode) ?: RunState.empty()
        // Re-reading from the snapshot's own seq bumps nextSeq past it (SNAPSHOT is a no-op fold).
        for (e in store.read(runId, snap?.seq ?: 0)) state = state.apply(e)
        val h = state.graphHash
        if (h != null && h != graph.hash) {
            throw GraphMismatchException("run $runId was started with graph $h but this graph is ${graph.hash}")
        }
        return state
    }
}
