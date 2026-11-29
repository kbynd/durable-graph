package durable.runner

import durable.saver.EventLogCheckpointSaver
import durable.trace.langgraph4j.addTracing
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.action.InterruptibleAction
import org.bsc.langgraph4j.action.InterruptionMetadata
import org.bsc.langgraph4j.state.AgentState
import java.util.Optional

/** One node that refuses to run until the state says `approved`. */
fun approvalGraph(saver: EventLogCheckpointSaver<AgentState>, onCall: (Call) -> Unit): CompiledGraph<AgentState> {
    val body = node("A", onCall)
    val gated = object : AsyncNodeActionWithConfig<AgentState> by body, InterruptibleAction<AgentState> {
        override fun interrupt(
            nodeId: String,
            state: AgentState,
            config: RunnableConfig,
        ): Optional<InterruptionMetadata<AgentState>> =
            if (state.value<Boolean>("approved").orElse(false)) {
                Optional.empty()
            } else {
                Optional.of(InterruptionMetadata.builder(nodeId, state).build())
            }
    }
    val g = StateGraph<AgentState>(channels, serializer())
    g.addNode("A", saver.reusing(gated))
    g.addEdge(START, "A").addEdge("A", END)
    g.addTracing()
    return g.compile(CompileConfig.builder().checkpointSaver(saver).build())
}
