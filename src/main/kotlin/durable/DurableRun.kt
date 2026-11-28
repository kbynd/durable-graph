package durable

/**
 * Drives one run: every transition is an appended event, and every decision is
 * made from the hydrated state, so a restarted worker just builds a new
 * DurableRun for the same runId and carries on.
 *
 * Node bodies (LLM calls, tools) run outside this class. Run them as
 * "activities": schedule, execute with [idempotencyKey], then complete or fail.
 */
class DurableRun(
    val runId: String,
    val graph: GraphDef,
    private val store: HistoryStore,
) {
    private val hydrator = Hydrator(graph, store)

    fun state(): RunState = hydrator.hydrate(runId)

    private fun append(s: RunState, vararg events: NewEvent) {
        store.append(runId, s.nextSeq, events.toList())
    }

    fun start(input: String? = null) {
        val s = state()
        require(s.startSeq == null) { "run $runId already started" }
        append(s, NewEvent(Kind.RUN_STARTED, payload = "graph:${graph.hash}\n${input.orEmpty()}", conversational = true))
    }

    fun ready(): List<String> = state().ready(graph)

    /** Records that [node] is about to run. Returns the seq used in [idempotencyKey]. */
    fun schedule(node: String): Long {
        val s = state()
        require(node in graph.nodes) { "unknown node $node" }
        require(node !in s.completed) { "$node already completed" }
        require(node !in s.scheduled) { "$node already scheduled" }
        require(graph.preds.getValue(node).all { it in s.completed }) { "$node has unfinished predecessors" }
        append(s, NewEvent(Kind.NODE_SCHEDULED, node = node))
        return s.nextSeq
    }

    /** Stable across restarts: use it so a re-dispatched node does not repeat its side effects. */
    fun idempotencyKey(node: String): String {
        val seq = requireNotNull(state().scheduled[node]) { "$node is not scheduled" }
        return "$runId:$node:$seq"
    }

    fun complete(node: String, payload: String? = null, conversational: Boolean = true) {
        val s = state()
        require(node in s.scheduled) { "$node is not scheduled" }
        val parents = graph.preds.getValue(node).map { s.completed.getValue(it) }
        val done = s.completed.keys - START + node
        val events = mutableListOf(NewEvent(Kind.NODE_COMPLETED, node, parents, payload, conversational))
        if (done == graph.nodes) events += NewEvent(Kind.RUN_COMPLETED)
        append(s, *events.toTypedArray())
    }

    fun fail(node: String, error: String) {
        val s = state()
        require(node in s.scheduled) { "$node is not scheduled" }
        val parents = graph.preds.getValue(node).map { s.completed.getValue(it) }
        append(s, NewEvent(Kind.NODE_FAILED, node, parents, error, conversational = true))
    }

    /** External input (human approval, webhook). */
    fun signal(name: String, payload: String? = null) {
        append(state(), NewEvent(Kind.SIGNAL, node = name, payload = payload, conversational = true))
    }

    /** Checkpoint so hydration folds only what came after. Safe to call any time. */
    fun snapshot() {
        val s = state()
        append(s, NewEvent(Kind.SNAPSHOT, payload = s.encode()))
    }
}
