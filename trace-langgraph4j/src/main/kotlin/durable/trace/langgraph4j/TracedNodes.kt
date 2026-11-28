package durable.trace.langgraph4j

import durable.GraphDef
import durable.trace.TraceStep
import durable.trace.TraceSteps
import durable.trace.TracedFailure
import org.bsc.langgraph4j.action.AsyncNodeAction
import org.bsc.langgraph4j.action.NodeAction
import org.bsc.langgraph4j.state.AgentState
import org.bsc.langgraph4j.state.Channel
import org.bsc.langgraph4j.state.Channels
import org.bsc.langgraph4j.state.Reducer

const val TRACE_KEY = "trace"
const val TRACE_CAP = 500

/**
 * The channel to register under [TRACE_KEY]. Merges steps by id and trims to [max]
 * with [TraceSteps.cap], so state and checkpoints stay bounded.
 *
 * Merging by id matters: a compiled subgraph returns its whole state, so the
 * reducer is handed steps it already holds.
 *
 * A compiled subgraph used as a parallel branch must use [uncappedTraceChannel]
 * and leave capping to the outer graph. If it trims, LangGraph4j takes its list
 * as a replacement and steps from sibling branches can be lost.
 */
fun traceChannel(max: Int = TRACE_CAP): Channel<List<TraceStep>> = Channels.base(
    Reducer<List<TraceStep>> { old, new ->
        val held = old.mapTo(HashSet()) { it.id }
        // A subgraph's cap may have marked a step we hold as followed.
        val followed = new.filter { it.followed }.mapTo(HashSet()) { it.id }
        val kept = old.map { if (it.id in followed) it.copy(followed = true) else it }
        TraceSteps.cap(kept + new.filter { it.id !in held }, max)
    },
) { ArrayList() }

/** A trace channel that never trims, for compiled subgraphs. See [traceChannel]. */
fun uncappedTraceChannel(): Channel<List<TraceStep>> = traceChannel(Int.MAX_VALUE)

/** The trace held in this state, oldest first. */
fun AgentState.trace(): List<TraceStep> = value<List<TraceStep>>(TRACE_KEY).orElse(emptyList())

/**
 * State with only a trace channel, for graphs that have no schema of their own.
 * Otherwise add `TRACE_KEY to traceChannel()` to the existing schema.
 */
class TracedState(init: Map<String, Any>) : AgentState(init) {
    companion object {
        val SCHEMA: Map<String, Channel<*>> = mapOf(TRACE_KEY to traceChannel())
    }
}

/**
 * Wraps a node body so it appends one [TraceStep]. Predecessors come from the static
 * [graph], so nothing about topology is recorded at runtime beyond "which step ran".
 *
 * Wrap the action passed to `addNode`: LangGraph4j's node hooks do not reach
 * parallel branches.
 *
 * On failure the state update is lost, so the failing step travels on [TracedFailure];
 * find it with [tracedFailure] and render it with the checkpointed trace.
 */
fun <S : AgentState> traced(
    stage: String,
    graph: GraphDef,
    body: (S) -> Map<String, Any>,
): AsyncNodeAction<S> = AsyncNodeAction.node_async(
    NodeAction<S> { state ->
        val existing = state.trace()
        val preds = graph.preds[stage].orEmpty()
        val update = try {
            body(state)
        } catch (e: Exception) {
            throw TracedFailure(TraceSteps.next(stage, preds, existing, ok = false, note = e.message), e)
        }
        update + (TRACE_KEY to listOf(TraceSteps.next(stage, preds, existing)))
    },
)

/** The [TracedFailure] behind an exception thrown by a graph run, however deeply it is wrapped. */
fun Throwable.tracedFailure(): TracedFailure? =
    generateSequence(this) { it.cause }.take(32).filterIsInstance<TracedFailure>().firstOrNull()
