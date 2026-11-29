package durable.spike

import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeAction
import org.bsc.langgraph4j.action.NodeAction
import org.bsc.langgraph4j.serializer.std.ObjectStreamStateSerializer
import org.bsc.langgraph4j.state.AgentState
import org.bsc.langgraph4j.state.Channel
import org.bsc.langgraph4j.state.Channels

const val VISITS = "visits"

val channels: Map<String, Channel<*>> = mapOf(VISITS to Channels.appender<String> { ArrayList() })

fun serializer() = ObjectStreamStateSerializer { data -> AgentState(data) }

fun AgentState.visits(): List<String> = value<List<String>>(VISITS).orElse(emptyList())

fun config(runId: String): RunnableConfig = RunnableConfig.builder().threadId(runId).build()

/** A node that calls [onRun] and then records its own name in state. */
fun node(name: String, onRun: (String) -> Unit = {}): AsyncNodeAction<AgentState> =
    AsyncNodeAction.node_async(NodeAction<AgentState> { onRun(name); mapOf(VISITS to listOf(name)) })

/** A -> (B, C) -> D : fan-out then fan-in. */
fun diamond(onRun: (String) -> Unit = {}): StateGraph<AgentState> {
    val g = StateGraph<AgentState>(channels, serializer())
    listOf("A", "B", "C", "D").forEach { g.addNode(it, node(it, onRun)) }
    g.addEdge(START, "A").addEdge("A", "B").addEdge("A", "C")
    g.addEdge("B", "D").addEdge("C", "D").addEdge("D", END)
    return g
}

fun compileConfig(
    saver: org.bsc.langgraph4j.checkpoint.BaseCheckpointSaver,
    interruptBefore: String? = null,
    releaseThread: Boolean = false,
): CompileConfig {
    val b = CompileConfig.builder().checkpointSaver(saver).releaseThread(releaseThread)
    if (interruptBefore != null) b.interruptBefore(interruptBefore)
    return b.build()
}
