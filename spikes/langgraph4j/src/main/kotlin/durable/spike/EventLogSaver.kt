package durable.spike

import durable.HistoryStore
import durable.Kind
import durable.NewEvent
import durable.WorkflowEvent
import org.bsc.langgraph4j.GraphDefinition
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.action.InterruptionMetadata
import org.bsc.langgraph4j.action.SubGraphNodeAction
import org.bsc.langgraph4j.checkpoint.AbstractCheckpointSaver
import org.bsc.langgraph4j.checkpoint.BaseCheckpointSaver
import org.bsc.langgraph4j.checkpoint.Checkpoint
import org.bsc.langgraph4j.serializer.StateSerializer
import org.bsc.langgraph4j.state.AgentState
import java.time.Instant
import java.util.LinkedList
import java.util.Optional
import java.util.concurrent.CompletableFuture

/** How a compiled subgraph starts: its first node, and defaults for state only it declares. */
class SubgraphStart(val entry: String, val defaults: Map<String, Any> = emptyMap())

/**
 * SPIKE (plan step 1.2): a LangGraph4j checkpoint saver whose only storage is
 * the append-only event log. The thread id is the run id.
 *
 * An instance owns the runs it has loaded: it reads a run's log once and then
 * appends only at the seq it last saw. [AbstractCheckpointSaver] calls
 * [loadCheckpoints] before every get and put, so re-reading there would let a
 * stale worker silently catch up and overwrite the new owner. After a rejected
 * append the instance keeps its stale view, so every later append fails too.
 *
 * [subgraphs], keyed by the parent's node id, lets a parent resume at a compiled
 * subgraph that has no checkpoint: see [startSubgraph].
 */
class EventLogSaver<S : AgentState>(
    private val store: HistoryStore,
    private val serializer: StateSerializer<S>,
    private val subgraphs: Map<String, SubgraphStart> = emptyMap(),
) : AbstractCheckpointSaver() {

    /** Newest checkpoint first, as LangGraph4j expects. */
    private class Run(var nextSeq: Long, val checkpoints: LinkedList<Checkpoint>)

    private val runs = HashMap<String, Run>()

    private fun run(runId: String): Run = runs.getOrPut(runId) {
        val events = store.read(runId)
        Run(events.lastOrNull()?.let { it.seq + 1 } ?: 0, fold(events).current)
    }

    /** A copy: the base class mutates the list before we know the append succeeded. */
    override fun loadCheckpoints(config: RunnableConfig): LinkedList<Checkpoint> {
        val run = run(threadId(config))
        if (run.checkpoints.isEmpty()) startSubgraph(config)
        return LinkedList(run.checkpoints)
    }

    /**
     * A parent that resumes at a compiled subgraph makes LangGraph4j resume the
     * subgraph too. The subgraph has no checkpoint if the run stopped before it
     * saved one, or after it finished and released them but before the parent
     * saved. Then append the checkpoint it would have started with, built from
     * the parent's latest one, so that it runs from its first node.
     */
    private fun startSubgraph(config: RunnableConfig) {
        val threadId = threadId(config)
        for ((nodeId, start) in subgraphs) {
            // LangGraph4j sets this only while it resumes that subgraph.
            if (!config.metadata(SubGraphNodeAction.resumeSubGraphId(nodeId)).isPresent) continue
            val suffix = "_" + SubGraphNodeAction.subGraphId(nodeId)
            if (!threadId.endsWith(suffix)) continue
            val parent = fold(store.read(threadId.removeSuffix(suffix))).current.firstOrNull() ?: continue
            if (parent.nextNodeId() != nodeId) continue
            val checkpoint = Checkpoint.builder()
                .nodeId(GraphDefinition.START)
                .nextNodeId(start.entry)
                .state(start.defaults + parent.state())
                .build()
            save(config, LinkedList(listOf(checkpoint)), checkpoint, replaces = null)
        }
    }

    override fun insertedCheckpoint(config: RunnableConfig, checkpoints: LinkedList<Checkpoint>, checkpoint: Checkpoint) =
        save(config, checkpoints, checkpoint, replaces = null)

    /** `config.checkPointId` names the checkpoint being replaced; the new one may have another id. */
    override fun updatedCheckpoint(config: RunnableConfig, checkpoints: LinkedList<Checkpoint>, checkpoint: Checkpoint) =
        save(config, checkpoints, checkpoint, replaces = config.checkPointId().get())

    private fun save(config: RunnableConfig, checkpoints: LinkedList<Checkpoint>, checkpoint: Checkpoint, replaces: String?) {
        val runId = threadId(config)
        val stamped = checkpoint.withSavedAtIfUnset(Instant.now())
        append(runId, NewEvent(Kind.CHECKPOINT_SAVED, node = stamped.nodeId(), payload = encode(stamped, replaces)))
        checkpoints[checkpoints.indexOf(checkpoint)] = stamped
        run(runId).checkpoints.apply { clear(); addAll(checkpoints) }
    }

    private fun append(runId: String, event: NewEvent) {
        val run = run(runId)
        run.nextSeq = store.append(runId, run.nextSeq, listOf(event))
    }

    override fun releaseCheckpoints(
        config: RunnableConfig,
        checkpoints: LinkedList<Checkpoint>,
        message: String?,
    ): BaseCheckpointSaver.Tag {
        val runId = threadId(config)
        append(runId, NewEvent(Kind.CHECKPOINTS_RELEASED, payload = message))
        run(runId).checkpoints.clear()
        return tag(config, null).get()
    }

    override fun releaseCheckpointsOnError(
        config: RunnableConfig,
        checkpoints: LinkedList<Checkpoint>,
        exception: Throwable,
    ): BaseCheckpointSaver.Tag = releaseCheckpoints(config, checkpoints, exception.message)

    /** Released generations are numbered from 1; a null version means the latest. */
    override fun tag(config: RunnableConfig, version: Int?): Optional<BaseCheckpointSaver.Tag> {
        val runId = threadId(config)
        val released = fold(store.read(runId)).released
        val v = version ?: released.size
        return Optional.ofNullable(released.getOrNull(v - 1)?.let { BaseCheckpointSaver.Tag(runId, v, it) })
    }

    override fun <T : AgentState> registerInterruption(
        config: RunnableConfig,
        interruptionMetadata: InterruptionMetadata<T>,
    ): CompletableFuture<InterruptionMetadata<T>> = CompletableFuture.completedFuture(interruptionMetadata)

    private class Folded(val current: LinkedList<Checkpoint>, val released: List<List<Checkpoint>>)

    /** The hydrator: the checkpoints a run can resume from are a fold over its events. */
    private fun fold(events: List<WorkflowEvent>): Folded {
        var current = LinkedList<Checkpoint>()
        val released = mutableListOf<List<Checkpoint>>()
        for (e in events) {
            when (e.kind) {
                Kind.CHECKPOINT_SAVED -> {
                    val (checkpoint, replaces) = decode(e.payload!!)
                    if (replaces == null) {
                        current.addFirst(checkpoint)
                    } else {
                        val i = current.indexOfFirst { it.id() == replaces }
                        check(i >= 0) { "run ${e.runId} #${e.seq} replaces unknown checkpoint $replaces" }
                        current[i] = checkpoint
                    }
                }
                Kind.CHECKPOINTS_RELEASED -> {
                    released += current
                    current = LinkedList()
                }
                else -> Unit
            }
        }
        return Folded(current, released)
    }

    // Header lines, then the state exactly as the graph's serializer writes it.
    private fun encode(c: Checkpoint, replaces: String?): String {
        val header = listOf(FORMAT, c.id(), replaces.orEmpty(), c.nodeId(), c.nextNodeId(), c.savedAt().toString())
        require(header.none { '\n' in it }) { "checkpoint ids and node names must not contain newlines" }
        return (header + serializer.writeDataAsString(c.state())).joinToString("\n")
    }

    private fun decode(payload: String): Pair<Checkpoint, String?> {
        val p = payload.split("\n", limit = 7)
        check(p[0] == FORMAT) { "unknown checkpoint format ${p[0]}" }
        val checkpoint = Checkpoint.builder()
            .id(p[1])
            .nodeId(p[3])
            .nextNodeId(p[4])
            .savedAt(Instant.parse(p[5]))
            .state(serializer.readDataFromString(p[6]).data())
            .build()
        return checkpoint to p[2].ifEmpty { null }
    }

    private companion object {
        const val FORMAT = "cp1"
    }
}
