package durable.saver

import durable.trace.langgraph4j.addTracing
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.checkpoint.Checkpoint
import org.bsc.langgraph4j.state.AgentState
import java.io.File
import java.util.concurrent.CompletableFuture
import kotlin.system.exitProcess

const val HALTED = 42

fun describe(c: Checkpoint) = "${c.id()} ${c.nodeId()} ${c.nextNodeId()} ${c.state().toSortedMap()}"

/** A -> (B, C) -> D with every node reusing its result. [onCall] runs inside the node, after the call is logged. */
fun crashGraph(
    saver: EventLogCheckpointSaver<AgentState>,
    onCall: (String) -> Unit,
): CompiledGraph<AgentState> {
    val g = graph()
    listOf("A", "B", "C", "D").forEach { name ->
        g.addNode(
            name,
            saver.reusing(
                AsyncNodeActionWithConfig<AgentState> { _, _ ->
                    onCall(name)
                    CompletableFuture.completedFuture(mapOf<String, Any>(VISITS to listOf(name)))
                },
            ),
        )
    }
    g.addEdge(START, "A").addEdge("A", "B").addEdge("A", "C")
    g.addEdge("B", "D").addEdge("C", "D").addEdge("D", END)
    g.addTracing()
    return g.compile(compileConfig(saver))
}

/**
 * Child process: `<jdbc url> <node to halt in> <calls file> <checkpoint file>`.
 * Halts the JVM inside the node, having written down the latest saved checkpoint.
 */
fun main(args: Array<String>) {
    val (url, haltIn, calls, checkpoint) = args
    val saver = saver(postgresStore(url))
    val app = crashGraph(saver) { name ->
        File(calls).appendText("$name\n")
        if (name == haltIn) {
            File(checkpoint).writeText(describe(saver.get(config("r")).get()))
            Runtime.getRuntime().halt(HALTED)
        }
    }
    app.invoke(GraphInput.args(emptyMap()), config("r"))
    exitProcess(0)
}
