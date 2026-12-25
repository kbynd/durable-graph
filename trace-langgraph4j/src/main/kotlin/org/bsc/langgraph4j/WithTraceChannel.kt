// In LangGraph4j's package because a graph's hooks and mappers are package-private there.
package org.bsc.langgraph4j

import durable.InternalDurableApi
import durable.trace.langgraph4j.TRACE_KEY
import durable.trace.langgraph4j.traceChannel
import org.bsc.langgraph4j.state.AgentState

/**
 * This graph if its schema has the trace channel, or else a copy that has it. The schema of a
 * graph cannot be changed, and only its nodes and edges are copied, so a graph with hooks or
 * mappers is refused: add the channel to its schema instead.
 */
@InternalDurableApi public fun <S : AgentState> StateGraph<S>.withTraceChannel(): StateGraph<S> {
    if (TRACE_KEY in channels()) return this
    // One by one: what these six have in common is a class only LangGraph4j's hook package may name.
    val unhooked = with(nodeHooks) { beforeCalls.isEmpty() && wrapCalls.isEmpty() && afterCalls.isEmpty() } &&
        with(edgeHooks) { beforeCalls.isEmpty() && wrapCalls.isEmpty() && afterCalls.isEmpty() }
    require(unhooked && inputMapper == null && outputMapper == null) {
        "The graph has hooks or mappers, so the trace channel cannot be added to it: put TRACE_KEY to traceChannel() in its schema"
    }
    val copy = StateGraph(channels() + (TRACE_KEY to traceChannel()), stateSerializer())
    copy.nodes.elements.addAll(nodes.elements)
    copy.edges.elements.addAll(edges.elements)
    return copy
}
