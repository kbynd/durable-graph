// UNVERIFIED: written against the LangGraph4j docs (1.8.x / 1.9.0-beta) but not compiled,
// because Maven Central is unreachable from the cloud workspace. Check API names against
// your pinned version. Not part of the Gradle source sets on purpose.
//
// Needs: org.bsc.langgraph4j:langgraph4j-core

package durable.integration.langgraph4j

import durable.GraphDef
import durable.trace.TraceStep
import durable.trace.TraceSteps
import durable.trace.TracedFailure
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeAction
import org.bsc.langgraph4j.action.NodeAction
import org.bsc.langgraph4j.state.AgentState
import org.bsc.langgraph4j.state.Channel
import org.bsc.langgraph4j.state.Channels

const val TRACE_KEY = "trace"
const val TRACE_CAP = 500

/** State with a trace channel. Parallel branches append to it; the reducer merges them. */
class TracedState(init: Map<String, Any>) : AgentState(init) {
    fun trace(): List<TraceStep> = value<List<TraceStep>>(TRACE_KEY).orElse(emptyList())

    companion object {
        val SCHEMA: Map<String, Channel<*>> = mapOf(
            TRACE_KEY to Channels.appender<TraceStep> { ArrayList() },
        )
    }
}

/**
 * Wraps a node body so it appends one [TraceStep]. Predecessors come from the static
 * [graph], so nothing about topology is recorded at runtime beyond "which step ran".
 *
 * On failure the state update is lost, so the failing step travels on [TracedFailure];
 * catch it at the call site and render it with the checkpointed trace.
 */
fun <S : AgentState> traced(
    stage: String,
    graph: GraphDef,
    body: (S) -> Map<String, Any>,
): AsyncNodeAction<S> = AsyncNodeAction.node_async(
    NodeAction<S> { state ->
        val existing = state.value<List<TraceStep>>(TRACE_KEY).orElse(emptyList())
        val preds = graph.preds[stage].orEmpty()
        try {
            body(state) + (TRACE_KEY to TraceSteps.next(stage, preds, existing))
        } catch (e: Exception) {
            throw TracedFailure(TraceSteps.next(stage, preds, existing, ok = false, note = e.message), e)
        }
    },
)

/*
 * Wiring example:
 *
 *   val def = GraphDef(mapOf(START to listOf("intent"), "intent" to listOf("search"), ...))
 *   val g = StateGraph(TracedState.SCHEMA) { TracedState(it) }
 *       .addNode("intent", traced("intent", def) { s -> mapOf("intent" to classify(s)) })
 *       .addNode("search", traced("search", def) { s -> mapOf("hits" to search(s)) })
 *       .addEdge(StateGraph.START, "intent")
 *       .addEdge("intent", "search")
 *       .addEdge("search", StateGraph.END)
 *
 * Keep the GraphDef and the StateGraph edges generated from one source so they cannot drift.
 * Cap growth in a node or at checkpoint time with TraceSteps.cap(trace, TRACE_CAP).
 */
