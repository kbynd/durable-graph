package durable.runner

import durable.saver.EventLogCheckpointSaver
import durable.trace.langgraph4j.addTracing
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.state.AgentState

private fun graph() = StateGraph<AgentState>(channels, serializer())

private fun compile(g: StateGraph<AgentState>, saver: EventLogCheckpointSaver<AgentState>) =
    g.compile(CompileConfig.builder().checkpointSaver(saver).build())

/** START -> sub (a compiled graph, X -> Y) -> END. */
fun nestedGraph(saver: EventLogCheckpointSaver<AgentState>, onCall: (Call) -> Unit): CompiledGraph<AgentState> {
    val inner = graph()
    inner.addNode("X", node("X", onCall)).addNode("Y", node("Y", onCall))
    inner.addEdge(START, "X").addEdge("X", "Y").addEdge("Y", END)
    val outer = graph()
    outer.addNode("sub", compile(inner, saver))
    outer.addEdge(START, "sub").addEdge("sub", END)
    return compile(outer, saver)
}

/** A -> (B, C) -> D, with every node reusing its result. */
fun diamond(saver: EventLogCheckpointSaver<AgentState>, onCall: (Call) -> Unit): CompiledGraph<AgentState> {
    val g = graph()
    listOf("A", "B", "C", "D").forEach { g.addNode(it, saver.reusing(node(it, onCall))) }
    g.addEdge(START, "A").addEdge("A", "B").addEdge("A", "C")
    g.addEdge("B", "D").addEdge("C", "D").addEdge("D", END)
    g.addTracing()
    return compile(g, saver)
}
