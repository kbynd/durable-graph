package durable.saver

import durable.HistoryStore
import durable.Kind
import durable.NewEvent
import durable.WorkflowEvent
import durable.trace.langgraph4j.idempotencyKey
import org.bsc.async.AsyncGenerator
import org.bsc.langgraph4j.GraphDefinition
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.action.InterruptibleAction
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

/**
 * How a compiled subgraph starts: its first node, which must not depend on a
 * condition, and the defaults of any state that only the subgraph declares.
 */
class SubgraphStart(val entry: String, val defaults: Map<String, Any> = emptyMap())

/**
 * A LangGraph4j checkpoint saver whose only storage is the append-only event
 * log. The thread id is the run id.
 *
 * **Ownership.** An instance reads a run's log once and then appends only at
 * the position it last saw, so that a worker that has been replaced cannot
 * overwrite its successor: after a rejected append every later one fails too.
 * Call [forget] to give a run up, or to take it over again after reading it
 * afresh. An instance keeps what it has read in memory until then, or until
 * LangGraph4j releases the run.
 *
 * Until the new owner of a run has written something, an old one can still
 * write. Closing that gap needs a claim event, which a runner must add.
 *
 * **Compiled subgraphs.** Give the parent and every subgraph this same instance
 * and list each subgraph, by its node id, in [subgraphs]. Without that, resume
 * can fail, or return a previous pass through a loop. Subgraphs without a
 * checkpoint saver cannot be resumed at all, and compiled subgraphs run as
 * parallel branches are not supported. Flattened subgraphs need nothing.
 */
class EventLogCheckpointSaver<S : AgentState>(
    private val store: HistoryStore,
    private val serializer: StateSerializer<S>,
    private val subgraphs: Map<String, SubgraphStart> = emptyMap(),
) : AbstractCheckpointSaver() {

    private class Run(
        var nextSeq: Long,
        /** Newest first, as LangGraph4j expects. */
        val checkpoints: LinkedList<Checkpoint>,
        /** Node results recorded since the last checkpoint, by idempotency key. */
        val results: MutableMap<String, String>,
    )

    private val runs = HashMap<String, Run>()

    /** Drops what this instance knows about a run, so that its next use reads the log again. */
    @Synchronized
    fun forget(runId: String) {
        runs.remove(runId)
    }

    @Synchronized
    private fun run(runId: String): Run = runs.getOrPut(runId) {
        val events = store.read(runId)
        val folded = fold(events)
        Run(events.lastOrNull()?.let { it.seq + 1 } ?: 0, folded.current, folded.results)
    }

    @Synchronized
    private fun append(runId: String, vararg events: NewEvent) {
        val run = run(runId)
        run.nextSeq = store.append(runId, run.nextSeq, events.toList())
    }

    /** A copy: the base class changes the list before we know the append succeeded. */
    @Synchronized
    override fun loadCheckpoints(config: RunnableConfig): LinkedList<Checkpoint> {
        val run = run(threadId(config))
        if (run.checkpoints.isEmpty()) startSubgraph(config)
        return LinkedList(run.checkpoints)
    }

    override fun insertedCheckpoint(config: RunnableConfig, checkpoints: LinkedList<Checkpoint>, checkpoint: Checkpoint) =
        save(config, checkpoints, checkpoint, replaces = null)

    /** `config.checkPointId` names the checkpoint being replaced; the new one may have another id. */
    override fun updatedCheckpoint(config: RunnableConfig, checkpoints: LinkedList<Checkpoint>, checkpoint: Checkpoint) =
        save(config, checkpoints, checkpoint, replaces = config.checkPointId().get())

    @Synchronized
    private fun save(config: RunnableConfig, checkpoints: LinkedList<Checkpoint>, checkpoint: Checkpoint, replaces: String?) {
        val runId = threadId(config)
        val stamped = checkpoint.withSavedAtIfUnset(Instant.now())
        // Before the parent's checkpoint: if only this happens, the subgraph runs again.
        releaseFinishedSubgraph(runId, stamped.nodeId())
        append(runId, NewEvent(Kind.CHECKPOINT_SAVED, node = stamped.nodeId(), payload = encode(stamped, replaces)))
        checkpoints[checkpoints.indexOf(checkpoint)] = stamped
        run(runId).apply {
            this.checkpoints.clear()
            this.checkpoints.addAll(checkpoints)
            results.clear()
        }
    }

    /**
     * Once the parent moves past a subgraph, the subgraph's checkpoints must not
     * be resumed from again. LangGraph4j releases them itself unless the subgraph
     * was compiled with `releaseThread(false)`.
     */
    private fun releaseFinishedSubgraph(parentRunId: String, nodeId: String) {
        if (nodeId !in subgraphs) return
        val childRunId = subgraphRunId(parentRunId, nodeId)
        if (run(childRunId).checkpoints.isEmpty()) return
        append(childRunId, NewEvent(Kind.CHECKPOINTS_RELEASED, payload = "parent moved on"))
        run(childRunId).apply {
            checkpoints.clear()
            results.clear()
        }
    }

    /**
     * A parent that resumes at a compiled subgraph makes LangGraph4j resume the
     * subgraph too. The subgraph has no checkpoint if the run stopped before it
     * saved one, or after it finished and released them but before the parent
     * saved. Then append the checkpoint it would have started with, built from
     * the parent's latest one, so that it runs from its first node.
     */
    private fun startSubgraph(config: RunnableConfig) {
        val runId = threadId(config)
        for ((nodeId, start) in subgraphs) {
            // LangGraph4j sets this only while it resumes that subgraph.
            if (!config.metadata(SubGraphNodeAction.resumeSubGraphId(nodeId)).isPresent) continue
            val suffix = subgraphRunId("", nodeId)
            if (!runId.endsWith(suffix)) continue
            val parent = fold(store.read(runId.removeSuffix(suffix))).current.firstOrNull() ?: continue
            if (parent.nextNodeId() != nodeId) continue
            val checkpoint = Checkpoint.builder()
                .nodeId(GraphDefinition.START)
                .nextNodeId(start.entry)
                .state(start.defaults + parent.state())
                .build()
            save(config, LinkedList(listOf(checkpoint)), checkpoint, replaces = null)
        }
    }

    /** LangGraph4j's thread id for a subgraph that has its own saver. */
    private fun subgraphRunId(parentRunId: String, nodeId: String) =
        "${parentRunId}_${SubGraphNodeAction.subGraphId(nodeId)}"

    @Synchronized
    override fun releaseCheckpoints(
        config: RunnableConfig,
        checkpoints: LinkedList<Checkpoint>,
        message: String?,
    ): BaseCheckpointSaver.Tag {
        val runId = threadId(config)
        if (run(runId).checkpoints.isNotEmpty()) {
            append(runId, NewEvent(Kind.CHECKPOINTS_RELEASED, payload = message))
        }
        // The run is finished, so there is nothing left to own.
        runs.remove(runId)
        val released = fold(store.read(runId)).released
        return BaseCheckpointSaver.Tag(runId, released.size, released.lastOrNull().orEmpty())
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

    /**
     * Wraps a costly node so that, once it has returned, a rerun before the next
     * checkpoint takes the recorded result and does not call it again. This is
     * what saves finished parallel branches when another branch, or the process,
     * fails. A change of state, a new checkpoint, runs the node again.
     *
     * The graph must be traced with `addTracing()`, which supplies the key, and
     * the run must have a thread id. The node's update must be serialisable;
     * updates that remove or reset state, or stream, are not recorded.
     *
     * A node can still run twice if the process stops after the node did its work
     * and before the result was recorded: send side effects the idempotency key.
     */
    fun reusing(action: AsyncNodeActionWithConfig<S>): AsyncNodeActionWithConfig<S> {
        val reusing = AsyncNodeActionWithConfig<S> { state, config ->
            val key = config.idempotencyKey().orElseThrow {
                IllegalStateException("reusing() needs the idempotency key: call addTracing() and set a thread id")
            }
            val runId = threadId(config)
            val recorded = synchronized(this) { run(runId).results[key] }
            if (recorded != null) {
                CompletableFuture.completedFuture(serializer.readDataFromString(recorded).data())
            } else {
                action.apply(state, config).thenApply { update ->
                    if (update.values.none { it.cannotBeRecorded() }) record(runId, key, update)
                    update
                }
            }
        }
        // LangGraph4j asks the action itself whether to interrupt, so that must survive wrapping.
        @Suppress("UNCHECKED_CAST")
        val interruptible = action as? InterruptibleAction<S> ?: return reusing
        return object : AsyncNodeActionWithConfig<S> by reusing, InterruptibleAction<S> {
            override fun interrupt(nodeId: String, state: S, config: RunnableConfig): Optional<InterruptionMetadata<S>> =
                interruptible.interrupt(nodeId, state, config)
        }
    }

    private fun Any?.cannotBeRecorded() =
        this is AsyncGenerator<*> || this === AgentState.MARK_FOR_REMOVAL || this === AgentState.MARK_FOR_RESET

    @Synchronized
    private fun record(runId: String, key: String, update: Map<String, Any>) {
        require('\n' !in key) { "idempotency keys must not contain newlines" }
        val data = serializer.writeDataAsString(update)
        append(runId, NewEvent(Kind.NODE_RESULT, payload = "$RESULT_FORMAT\n$key\n$data"))
        run(runId).results[key] = data
    }

    private class Folded(
        val current: LinkedList<Checkpoint>,
        val released: List<List<Checkpoint>>,
        val results: MutableMap<String, String>,
    )

    /** The hydrator: what a run can resume from is a fold over its events. */
    private fun fold(events: List<WorkflowEvent>): Folded {
        var current = LinkedList<Checkpoint>()
        val released = mutableListOf<List<Checkpoint>>()
        val results = HashMap<String, String>()
        for (e in events) {
            when (e.kind) {
                Kind.CHECKPOINT_SAVED -> {
                    val (checkpoint, replaces) = decode(e)
                    if (replaces == null) {
                        current.addFirst(checkpoint)
                    } else {
                        val i = current.indexOfFirst { it.id() == replaces }
                        check(i >= 0) { "run ${e.runId} #${e.seq} replaces unknown checkpoint $replaces" }
                        current[i] = checkpoint
                    }
                    results.clear()
                }
                Kind.CHECKPOINTS_RELEASED -> {
                    released.add(current)
                    current = LinkedList()
                    results.clear()
                }
                Kind.NODE_RESULT -> {
                    val (format, key, data) = e.payload!!.split("\n", limit = 3)
                    check(format == RESULT_FORMAT) { "run ${e.runId} #${e.seq}: unknown node result format $format" }
                    results[key] = data
                }
                else -> Unit
            }
        }
        return Folded(current, released, results)
    }

    // Header lines, then the state exactly as the graph's serializer writes it.
    private fun encode(c: Checkpoint, replaces: String?): String {
        val header = listOf(CHECKPOINT_FORMAT, c.id(), replaces.orEmpty(), c.nodeId(), c.nextNodeId(), c.savedAt().toString())
        require(header.none { '\n' in it }) { "checkpoint ids and node names must not contain newlines" }
        return (header + serializer.writeDataAsString(c.state())).joinToString("\n")
    }

    private fun decode(e: WorkflowEvent): Pair<Checkpoint, String?> {
        val p = e.payload!!.split("\n", limit = 7)
        check(p[0] == CHECKPOINT_FORMAT) { "run ${e.runId} #${e.seq}: unknown checkpoint format ${p[0]}" }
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
        const val CHECKPOINT_FORMAT = "cp1"
        const val RESULT_FORMAT = "res1"
    }
}
