package durable.saver

import durable.HistoryStore
import durable.NewEvent
import durable.RunCatalog
import durable.trace.langgraph4j.TRACE_KEY
import durable.trace.langgraph4j.traceChannel
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeAction
import org.bsc.langgraph4j.action.NodeAction
import org.bsc.langgraph4j.checkpoint.BaseCheckpointSaver
import org.bsc.langgraph4j.serializer.std.ObjectStreamStateSerializer
import org.bsc.langgraph4j.state.AgentState
import org.bsc.langgraph4j.state.Channel
import org.bsc.langgraph4j.state.Channels

const val VISITS = "visits"
const val PASSES = "passes"

val channels: Map<String, Channel<*>> =
    mapOf(VISITS to Channels.appender<String> { ArrayList() }, TRACE_KEY to traceChannel())

fun serializer() = ObjectStreamStateSerializer { data -> AgentState(data) }

fun AgentState.visits(): List<String> = value<List<String>>(VISITS).orElse(emptyList())

fun AgentState.passes(): Int = value<Int>(PASSES).orElse(0)

fun config(runId: String): RunnableConfig = RunnableConfig.builder().threadId(runId).build()

/** Set by the `deltaTest` task, which runs the same tests with checkpoints stored as changes. */
val snapshotEvery: Int = System.getProperty("durable.snapshotEvery")?.toInt() ?: 0

/** The classes these tests put in state. [Tripwire] is deliberately not one. */
val testStateClasses = listOf("durable.saver.Counted", "durable.saver.Hit", "durable.saver.Sloppy")

fun saver(store: HistoryStore, subgraphs: Map<String, SubgraphStart> = emptyMap()) =
    EventLogCheckpointSaver(store, serializer(), subgraphs, snapshotEvery, testStateClasses)

fun graph() = StateGraph<AgentState>(channels, serializer())

/** A node that calls [onRun] and then records its own name in state. */
fun node(name: String, onRun: (String) -> Unit = {}): AsyncNodeAction<AgentState> =
    AsyncNodeAction.node_async(NodeAction<AgentState> { onRun(name); mapOf(VISITS to listOf(name)) })

/** A -> (B, C) -> D : fan-out then fan-in. */
fun diamond(onRun: (String) -> Unit = {}): StateGraph<AgentState> {
    val g = graph()
    listOf("A", "B", "C", "D").forEach { g.addNode(it, node(it, onRun)) }
    g.addEdge(START, "A").addEdge("A", "B").addEdge("A", "C")
    g.addEdge("B", "D").addEdge("C", "D").addEdge("D", END)
    return g
}

fun compileConfig(
    saver: BaseCheckpointSaver,
    interruptBefore: String? = null,
    interruptAfter: String? = null,
    releaseThread: Boolean = false,
): CompileConfig {
    val b = CompileConfig.builder().checkpointSaver(saver).releaseThread(releaseThread)
    if (interruptBefore != null) b.interruptBefore(interruptBefore)
    if (interruptAfter != null) b.interruptAfter(interruptAfter)
    return b.build()
}

/** A store that fails the [nth] append to [runId], once: the log is then what a killed process would leave. */
class CrashingStore(private val log: HistoryStore, private val runId: String, private val nth: Int) : HistoryStore by log {
    private var count = 0
    var crashed = false
        private set

    override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
        if (!crashed && runId == this.runId && ++count == nth) {
            crashed = true
            error("crash")
        }
        return log.append(runId, expectedNextSeq, events)
    }

    fun runIds() = (log as RunCatalog).runIds("")
}

fun rootMessage(t: Throwable?): String? = generateSequence(t) { it.cause }.lastOrNull()?.message
