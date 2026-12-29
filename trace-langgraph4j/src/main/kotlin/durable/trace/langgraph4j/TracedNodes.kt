package durable.trace.langgraph4j

import durable.GraphDef
import durable.trace.TraceStep
import durable.trace.TraceSteps
import durable.trace.TracedFailure
import org.bsc.langgraph4j.action.AsyncNodeAction
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.action.NodeAction
import org.bsc.langgraph4j.action.NodeActionWithConfig
import org.bsc.langgraph4j.state.AgentState
import org.bsc.langgraph4j.state.Channel
import org.bsc.langgraph4j.state.Channels
import org.bsc.langgraph4j.state.Reducer

public const val TRACE_KEY: String = "trace"
public const val TRACE_CAP: Int = 500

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
@JvmOverloads
public fun traceChannel(max: Int = TRACE_CAP): Channel<List<TraceStep>> = Channels.base(
    Reducer<List<TraceStep>> { old, new ->
        val held = old.mapTo(HashSet()) { it.id }
        // A subgraph's cap may have marked a step we hold as followed.
        val followed = new.filter { it.followed }.mapTo(HashSet()) { it.id }
        val kept = old.map { if (it.id in followed) it.copy(followed = true) else it }
        TraceSteps.cap(kept + new.filter { it.id !in held }, max)
    },
) { ArrayList() }

/** A trace channel that never trims, for compiled subgraphs. See [traceChannel]. */
public fun uncappedTraceChannel(): Channel<List<TraceStep>> = traceChannel(Int.MAX_VALUE)

/** The trace held in this state, oldest first. */
public fun AgentState.trace(): List<TraceStep> = value<List<TraceStep>>(TRACE_KEY).orElse(emptyList())

/**
 * State with only a trace channel, for graphs that have no schema of their own.
 * Otherwise add `TRACE_KEY to traceChannel()` to the existing schema.
 */
public class TracedState(init: Map<String, Any>) : AgentState(init) {
    public companion object {
        @JvmField public val SCHEMA: Map<String, Channel<*>> = mapOf(TRACE_KEY to traceChannel())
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
public fun <S : AgentState> traced(
    stage: String,
    graph: GraphDef,
    body: (S) -> Map<String, Any>,
): AsyncNodeAction<S> = AsyncNodeAction.node_async(
    NodeAction<S> { state -> step(stage, graph, state) { body(state) } },
)

/**
 * [traced] for a node with side effects: [body] also receives the step's
 * [TraceSteps.idempotencyKey], to pass to the system it calls. A rerun after a
 * crash or failure gets the same key; each pass through a loop gets a new one.
 *
 * The run id is the thread id, so every run needs its own. A key repeats if a
 * thread id is used again after its checkpoints are released, which LangGraph4j
 * does by default when a run finishes. Stage names must be unique in the graph,
 * subgraphs included, and a subgraph's state must carry the trace channel. A
 * compiled subgraph with its own saver runs under its own thread id.
 *
 * The node fails if the run has no thread id.
 */
public fun <S : AgentState> tracedWithKey(
    stage: String,
    graph: GraphDef,
    body: (S, String) -> Map<String, Any>,
): AsyncNodeActionWithConfig<S> = AsyncNodeActionWithConfig.node_async(
    NodeActionWithConfig<S> { state, config ->
        step(stage, graph, state) { id ->
            val runId = checkNotNull(config.threadId().orElse(null)) {
                "An idempotency key needs a thread id: set RunnableConfig.threadId to the run id"
            }
            body(state, TraceSteps.idempotencyKey(runId, id))
        }
    },
)

/** Runs [body] with the id of the step being taken and records that step. */
private fun step(
    stage: String,
    graph: GraphDef,
    state: AgentState,
    body: (stepId: String) -> Map<String, Any>,
): Map<String, Any> {
    val existing = state.trace()
    val next = TraceSteps.next(stage, graph.preds[stage].orEmpty(), existing)
    val update = try {
        body(next.id)
    } catch (e: Exception) {
        throw TracedFailure(next.copy(ok = false, note = e.message), e)
    }
    return update + (TRACE_KEY to listOf(next))
}

/** The [TracedFailure] behind an exception thrown by a graph run, however deeply it is wrapped. */
public fun Throwable.tracedFailure(): TracedFailure? =
    generateSequence(this) { it.cause }.take(32).filterIsInstance<TracedFailure>().firstOrNull()
