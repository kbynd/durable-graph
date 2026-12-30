package durable.saver

import durable.ConcurrencyException
import durable.HeadReading
import durable.HistoryStore
import durable.InternalDurableApi
import durable.Kind
import durable.LogErasedException
import durable.NewEvent
import durable.WorkflowEvent
import durable.trace.TraceStep
import durable.trace.langgraph4j.idempotencyKey
import org.bsc.async.AsyncGenerator
import org.bsc.langgraph4j.GraphDefinition
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.action.InterruptibleAction
import org.bsc.langgraph4j.action.InterruptionMetadata
import org.bsc.langgraph4j.action.SubGraphNodeAction
import org.bsc.langgraph4j.checkpoint.BaseCheckpointSaver
import org.bsc.langgraph4j.checkpoint.Checkpoint
import org.bsc.langgraph4j.serializer.StateSerializer
import org.bsc.langgraph4j.serializer.std.StdStateSerializer
import org.bsc.langgraph4j.state.AgentState
import java.io.ByteArrayInputStream
import java.io.InvalidClassException
import java.io.ObjectInputFilter
import java.io.ObjectInputStream
import java.time.Instant
import java.util.Base64
import java.util.LinkedList
import java.util.Optional
import java.util.TreeMap
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.locks.ReentrantLock

/**
 * How a compiled subgraph starts: its first node, which must not depend on a
 * condition, and the defaults of any state that only the subgraph declares.
 */
public class SubgraphStart @JvmOverloads constructor(public val entry: String, public val defaults: Map<String, Any> = emptyMap())

/** A paused run goes on by itself [at] this time, with [update] applied to its state. */
public class Timer @JvmOverloads constructor(public val at: Instant, public val update: Map<String, Any> = emptyMap())

/**
 * What a new owner finds in a run's log. [finished] means the graph completed
 * and released the run. [wakeUpdate] is not null if the run was woken, by a
 * caller or by its timer, at its [latest] checkpoint. [timer] is the one set at
 * that checkpoint, if any.
 */
@InternalDurableApi public class ClaimedRun(
    public val latest: Checkpoint?,
    public val finished: Boolean,
    public val wakeUpdate: Map<String, Any>?,
    public val timer: Timer? = null,
    /** The run was cancelled: it must go no further. */
    public val cancelled: Boolean = false,
)

/** What a run's log says about a destructive node's work for one idempotency key. */
@InternalDurableApi public sealed interface EffectState {
    /** Nothing was recorded: the work was never started. */
    @InternalDurableApi public object NotStarted : EffectState

    /** It was started and nothing says how it ended: it may or may not have happened. */
    @InternalDurableApi public object Unknown : EffectState

    /** It happened, and the node returned [update]. */
    @InternalDurableApi public class Done(public val update: Map<String, Any>) : EffectState
}

/** A destructive node's work whose outcome nobody has recorded. */
public class UnresolvedEffect(public val node: String, public val key: String) {
    override fun equals(other: Any?): Boolean = other is UnresolvedEffect &&
        node == other.node &&
        key == other.key

    override fun hashCode(): Int = java.util.Objects.hash(node, key)

    override fun toString(): String = "UnresolvedEffect(node=$node, key=$key)"
}

/** What [EventLogCheckpointSaver.recordCancel] found. */
@InternalDurableApi public enum class CancelRecord {
    /** The cancellation was appended to the log. */
    RECORDED,

    /** The log already says the run was cancelled. */
    ALREADY,

    /** The run was never submitted, or has finished: there is nothing to cancel. */
    ENDED,
}

/**
 * What a run's log says about delivering a signal to it, as read up to
 * [nextSeq]. [delivered] means this signal is already in it. [woken] means a
 * wake is in it that no worker has claimed the run since. [nextNode] is where the
 * latest checkpoint goes on, if there is one.
 */
@InternalDurableApi public class SignalPoint(
    public val nextSeq: Long,
    public val delivered: Boolean,
    public val woken: Boolean,
    public val nextNode: String?,
    internal val checkpointId: String?,
)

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
 * **Reading.** A checkpoint's state is decoded only when it is used, so a resume
 * decodes one of them however long the run. With a store that is [HeadReading],
 * as both stores here are, only that one state is transferred too.
 *
 * Until the new owner of a run has written something, an old one can still
 * write. [claim] closes that gap: a runner calls it before it resumes a run.
 *
 * **Compiled subgraphs.** Give the parent and every subgraph this same instance
 * and list each subgraph, by its node id, in [subgraphs]. Without that, resume
 * can fail, or return a previous pass through a loop. Subgraphs without a
 * checkpoint saver cannot be resumed at all, and compiled subgraphs run as
 * parallel branches are not supported. Flattened subgraphs need nothing.
 */
public class EventLogCheckpointSaver<S : AgentState> @JvmOverloads constructor(
    private val store: HistoryStore,
    private val serializer: StateSerializer<S>,
    private val subgraphs: Map<String, SubgraphStart> = emptyMap(),
    /**
     * How checkpoints are stored. 0, the default, stores the whole state in each. Above 1, a
     * checkpoint stores only what changed since the one before it, and every [snapshotEvery]th
     * is whole, so that rebuilding a state replays fewer than that many changes.
     *
     * The log then grows with what a run adds, not with the size of its state times its steps:
     * a list that gains an item a step, or a large value that never changes, is stored once. A
     * resume decodes up to [snapshotEvery] states, not one. 10 to 25 suits most graphs.
     *
     * Only values that are equal are taken to be unchanged, and only for strings, numbers,
     * booleans, enums, lists and maps of those, and trace steps: any other value is stored
     * whole whenever it appears. Do not change a value in place after a node returned it.
     *
     * Checkpoints written either way are read either way, so this can be switched on or off at
     * any time, but **older versions of this library cannot read the changes** ("unknown
     * checkpoint format cp2"): upgrade every process before turning it on.
     */
    private val snapshotEvery: Int = 0,
    /**
     * The classes a saved state may contain besides the ones this library and the JDK's plain
     * value types need (strings, numbers, collections, `java.time`, trace steps). Patterns as in
     * the JDK's serialization filters: an exact name (`com.acme.Order`), a package
     * (`com.acme.refunds.*`) or a package with everything below it (`com.acme.**`). Anything
     * else in a stored state is refused when it is read, with an error, and is never created.
     *
     * **The log is trusted input.** Whoever can append to it chooses what is created when a run
     * resumes: with Java serialization, a class with a harmful `readObject` somewhere on the
     * classpath is enough. List what your states hold and no more. `"**"` allows everything,
     * and so is the same as no protection. Only the default serializer (LangGraph4j's
     * `ObjectStreamStateSerializer`, which is Java serialization) is filtered: a serializer that
     * is not built on it is used as it is.
     */
    allowedStateClasses: List<String> = emptyList(),
) : BaseCheckpointSaver {
    init {
        require(snapshotEvery >= 0) { "snapshotEvery cannot be negative" }
    }

    private val stateFilter: ObjectInputFilter? =
        if (serializer is StdStateSerializer<*>) stateFilter(allowedStateClasses) else null

    /** A state or an update as stored, through the filter where there is one. */
    private fun decode(data: String): S {
        val filter = stateFilter ?: return serializer.readDataFromString(data)
        @Suppress("UNCHECKED_CAST")
        val std = serializer as StdStateSerializer<S>
        var refused: String? = null
        return try {
            ObjectInputStream(ByteArrayInputStream(Base64.getDecoder().decode(data))).use { input ->
                input.objectInputFilter = ObjectInputFilter { info ->
                    filter.checkInput(info).also { if (it == ObjectInputFilter.Status.REJECTED) refused = refused ?: info.serialClass()?.name }
                }
                std.read(input)
            }
        } catch (e: InvalidClassException) {
            val name = refused ?: throw e
            throw InvalidClassException(
                "$name is not an allowed state class: add it to allowedStateClasses if your graph's state holds it, " +
                    "or the log has been written by someone else",
            ).apply { initCause(e) }
        }
    }


    private class Run(
        var nextSeq: Long,
        /** Newest first, as LangGraph4j expects. */
        val checkpoints: LinkedList<Checkpoint>,
        /** Node results recorded since the last checkpoint, by idempotency key. */
        val results: MutableMap<String, Lazy<String>>,
        /** Retries since the last checkpoint was saved or released, or the run was given up. */
        var failures: Int,
        /** Destructive work recorded since the last checkpoint, by idempotency key. */
        val effects: MutableMap<String, EffectEntry>,
        /** How many changes each checkpoint is from the last whole one, by checkpoint id. */
        val depths: MutableMap<String, Int>,
    )

    private val runs = ConcurrentHashMap<String, Run>()
    private val subGraphSavers = ConcurrentHashMap<String, TreeMap<String, BaseCheckpointSaver>>()
    private val locks = FamilyLocks()

    /** The parent run id for a subgraph log, or [runId] itself, so a run and its subgraphs share one lock. */
    private fun familyOf(runId: String): String {
        for (nodeId in subgraphs.keys) {
            val suffix = subgraphRunId("", nodeId)
            if (runId.endsWith(suffix)) return runId.removeSuffix(suffix)
        }
        return runId
    }

    private fun <T> withRunLock(runId: String, body: () -> T): T = locks.withLock(familyOf(runId), body)

    /** Drops what this instance knows about a run, so that its next use reads the log again. */
    public fun forget(runId: String): Unit = withRunLock(runId) {
        runs.remove(runId)
        subGraphSavers.remove(runId)
        subgraphs.keys.forEach { runs.remove(subgraphRunId(runId, it)) }
    }

    /**
     * Takes a run over by appending a claim event to its log, and to the log of
     * each of its [subgraphs], so that every writer that read them earlier is
     * rejected from now on. [epoch] must grow each time the run changes hands: a
     * claim older than one already in the log throws [ConcurrencyException].
     *
     * Do not claim a run that this instance is still executing.
     */
    @InternalDurableApi public fun claim(runId: String, epoch: Long, owner: String): ClaimedRun = withRunLock(runId) {
        require('\n' !in owner) { "an owner must not contain newlines" }
        val folded = claimLog(runId, epoch, owner)
        subgraphs.keys.forEach { claimLog(subgraphRunId(runId, it), epoch, owner) }
        val latest = folded.current.firstOrNull()
        ClaimedRun(
            latest = latest,
            finished = latest == null && folded.released.isNotEmpty(),
            wakeUpdate = latest?.let { folded.wakes[it.id()] }?.let { read(it.value) },
            timer = latest?.let { folded.timers[it.id()] }?.let { Timer(it.at, read(it.update.value)) },
            cancelled = folded.cancelled,
        )
    }

    /**
     * Records that the run is cancelled, by appending to its log from outside: a worker that
     * still holds the run has its next write rejected, as if it had lost the run. It does not
     * change what this instance holds. See [CancelRecord] for what it says.
     */
    @InternalDurableApi public fun recordCancel(runId: String, reason: String?): CancelRecord {
        repeat(CANCEL_ATTEMPTS) {
            val folded = load(runId)
            if (folded.cancelled) return CancelRecord.ALREADY
            // Never submitted, or finished: there is nothing left to cancel.
            if (folded.nextSeq == 0L || folded.current.isEmpty() && folded.released.isNotEmpty()) return CancelRecord.ENDED
            try {
                store.append(runId, folded.nextSeq, listOf(NewEvent(Kind.RUN_CANCELLED, payload = "$CANCEL_FORMAT\n${reason.orEmpty()}")))
                return CancelRecord.RECORDED
            } catch (e: ConcurrencyException) {
                // A worker wrote in between: look again.
            }
        }
        throw ConcurrencyException("run $runId: its log kept changing while cancelling it")
    }

    private fun claimLog(runId: String, epoch: Long, owner: String): Folded {
        val event = NewEvent(Kind.RUN_CLAIMED, payload = "$CLAIM_FORMAT\n$epoch\n$owner")
        repeat(CLAIM_ATTEMPTS) {
            val folded = load(runId)
            val held = folded.claim
            if (held != null && (held.epoch > epoch || held.epoch == epoch && held.owner != owner)) {
                throw ConcurrencyException("run $runId: claimed by ${held.owner} at epoch ${held.epoch}, after $epoch")
            }
            try {
                val next = store.append(runId, folded.nextSeq, listOf(event))
                runs[runId] = Run(next, folded.current, folded.results, folded.failures, folded.effects, folded.depths)
                return folded
            } catch (e: ConcurrencyException) {
                // The old owner wrote in between: read again.
            }
        }
        throw ConcurrencyException("run $runId: could not claim it in $CLAIM_ATTEMPTS attempts")
    }

    /**
     * Writes a run's input as the first event of its log. False if the run was
     * already submitted, in which case the first input stands.
     */
    @InternalDurableApi public fun submit(runId: String, input: Map<String, Any>): Boolean {
        val event = NewEvent(Kind.RUN_SUBMITTED, payload = "$INPUT_FORMAT\n${serializer.writeDataAsString(input)}")
        try {
            store.append(runId, 0, listOf(event))
            return true
        } catch (e: LogErasedException) {
            throw e
        } catch (e: ConcurrencyException) {
            check(store.read(runId, 0, 1).single().kind == Kind.RUN_SUBMITTED) {
                "run $runId already has a log that was not started by submitting it"
            }
            return false
        }
    }

    /** The input a run was submitted with. */
    @InternalDurableApi public fun submittedInput(runId: String): Map<String, Any> {
        val first = store.read(runId, 0, 1).singleOrNull()
        check(first?.kind == Kind.RUN_SUBMITTED) { "run $runId was never submitted" }
        val (format, data) = first!!.payload!!.split("\n", limit = 2)
        check(format == INPUT_FORMAT) { "run $runId: unknown input format $format" }
        return read(data)
    }

    /** The state a finished run ended with, or null if it has not finished. Changes nothing, held runs included. */
    @InternalDurableApi public fun finalState(runId: String): Map<String, Any>? =
        load(runId).takeIf { it.current.isEmpty() }?.released?.lastOrNull()?.firstOrNull()?.state()

    /**
     * The state a run was last saved with, whether it is still going or has finished, or null if
     * it has never saved a checkpoint. Changes nothing, held runs included.
     */
    @InternalDurableApi public fun latestState(runId: String): Map<String, Any>? {
        val folded = load(runId)
        val checkpoint = folded.current.firstOrNull() ?: folded.released.lastOrNull()?.firstOrNull() ?: return null
        return checkpoint.state()
    }

    /**
     * The next node saved in the run's latest active checkpoint, or null if the run has finished,
     * has never saved a checkpoint, or was erased. Reads event heads only, without decoding state
     * or changing held runs.
     */
    @InternalDurableApi public fun nextNode(runId: String): String? =
        load(runId).current.firstOrNull()?.nextNodeId()

    /**
     * Records that a paused run may go on from its latest checkpoint, applying
     * [update] to its state. Appends at [expectedNextSeq], so that it fails if
     * anything was written after the caller looked. The last wake of a
     * checkpoint wins.
     *
     * What this instance holds stays as it was, since it may still be executing a
     * copy of the run that has been replaced: if it holds the run, [claim] or
     * [forget] it before resuming.
     */
    @InternalDurableApi public fun recordWake(runId: String, expectedNextSeq: Long, update: Map<String, Any>) {
        val latest = checkNotNull(load(runId).current.firstOrNull()) { "run $runId has no checkpoint to wake" }
        store.append(runId, expectedNextSeq, listOf(wake(latest.id(), update)))
    }

    private fun wake(checkpointId: String, update: Map<String, Any>) = NewEvent(
        Kind.RUN_WOKEN,
        payload = "$WAKE_FORMAT\n$checkpointId\n${serializer.writeDataAsString(update)}",
    )

    /** What to decide from before [recordSignal]. Changes nothing, held runs included. */
    @InternalDurableApi public fun signalPoint(runId: String, signalId: String): SignalPoint {
        val folded = load(runId)
        val latest = folded.current.firstOrNull()
        return SignalPoint(
            nextSeq = folded.nextSeq,
            delivered = folded.signals.any { it.value == signalId },
            woken = folded.woken,
            nextNode = latest?.nextNodeId(),
            checkpointId = latest?.id(),
        )
    }

    /**
     * Records a signal and the wake it causes in one append, as [recordWake]
     * does, at the position [at] was read. Throws [ConcurrencyException] if the log
     * has moved on: read the point again. A signal id must not contain newlines.
     */
    @InternalDurableApi public fun recordSignal(runId: String, at: SignalPoint, signalId: String, update: Map<String, Any>) {
        require('\n' !in signalId) { "a signal id must not contain newlines" }
        val checkpointId = checkNotNull(at.checkpointId) { "run $runId has no checkpoint to signal" }
        val signal = NewEvent(Kind.SIGNAL, payload = "$SIGNAL_FORMAT\n$signalId")
        store.append(runId, at.nextSeq, listOf(signal, wake(checkpointId, update)))
    }

    /**
     * Keeps a signal for the run's next pause before [node], in a log beside the run's: the run's
     * own log can be written only by its worker while it has one. False if one with this id is
     * kept already. The log is named like a subgraph's, so that it is erased and archived with the run.
     */
    @InternalDurableApi public fun keepSignal(runId: String, signalId: String, node: String, update: Map<String, Any>): Boolean {
        require('\n' !in signalId && '\n' !in node) { "a signal's id and node must not contain newlines" }
        val payload = "$KEPT_FORMAT\n$signalId\n$node\n${serializer.writeDataAsString(update)}"
        repeat(KEEP_ATTEMPTS) {
            val kept = store.read(keptSignals(runId))
            if (kept.any { it.payload!!.split("\n", limit = 3)[1] == signalId }) return false
            try {
                store.append(keptSignals(runId), kept.size.toLong(), listOf(NewEvent(Kind.SIGNAL, node = node, payload = payload)))
                return true
            } catch (e: LogErasedException) {
                throw e
            } catch (e: ConcurrencyException) {
                // Another signal was kept in between: look again, it may be this one.
            }
        }
        throw ConcurrencyException("run $runId: too many signals are being kept for it at once")
    }

    /**
     * Answers the pause the held run is at with the first signal kept for it that was never
     * delivered, recording it as [recordSignal] does. False, writing nothing, if there is none.
     */
    @InternalDurableApi public fun deliverKeptSignal(runId: String): Boolean = withRunLock(runId) {
        val latest = checkNotNull(held(runId).checkpoints.peek()) { "run $runId has no checkpoint" }
        val kept = store.read(keptSignals(runId)).filter { it.node == latest.nextNodeId() }
        if (kept.isEmpty()) return@withRunLock false
        val delivered = load(runId).signals.map { it.value }.toSet()
        for (signal in kept) {
            val (format, signalId, _, update) = signal.payload!!.split("\n", limit = 4)
            check(format == KEPT_FORMAT) { "run $runId: unknown kept signal format $format" }
            if (signalId in delivered) continue
            append(runId, NewEvent(Kind.SIGNAL, payload = "$SIGNAL_FORMAT\n$signalId"), wake(latest.id(), read(update)))
            return@withRunLock true
        }
        false
    }

    /** No node can be meant: LangGraph4j's own subgraph logs end in a node's name. */
    private fun keptSignals(runId: String) = "${runId}_subgraph_/signals"

    private fun read(data: String): Map<String, Any> = decode(data).data()

    private fun run(runId: String): Run = withRunLock(runId) {
        runs.getOrPut(runId) {
            val folded = load(runId)
            Run(folded.nextSeq, folded.current, folded.results, folded.failures, folded.effects, folded.depths)
        }
    }

    /*
     * The methods below are for whoever claimed the run. They write only at the
     * position this instance holds, and never read a run it has given up: that
     * would let it write after a new owner.
     */

    private fun held(runId: String): Run =
        runs[runId] ?: throw ConcurrencyException("run $runId: this saver no longer holds it")

    private fun latestId(runId: String): String =
        checkNotNull(held(runId).checkpoints.peek()) { "run $runId has no checkpoint" }.id()

    /** Records when the held run, paused at its latest checkpoint, is to go on. */
    @InternalDurableApi public fun recordTimer(runId: String, timer: Timer): Unit = withRunLock(runId) {
        val data = serializer.writeDataAsString(timer.update)
        val payload = "$TIMER_FORMAT\n${latestId(runId)}\n${timer.at}\n$data"
        append(runId, NewEvent(Kind.TIMER_SET, payload = payload))
    }

    /** Records that the held run's timer fired, which wakes it with the timer's update. */
    @InternalDurableApi public fun recordTimerFired(runId: String, timer: Timer): Unit = withRunLock(runId) {
        val payload = "$WAKE_FORMAT\n${latestId(runId)}\n${serializer.writeDataAsString(timer.update)}"
        append(runId, NewEvent(Kind.TIMER_FIRED, payload = payload))
    }

    /** Retries of the held run since it last got further, or null if this instance does not hold it. */
    @InternalDurableApi public fun failures(runId: String): Int? = withRunLock(runId) { runs[runId]?.failures }

    /** Records a failure of the held run. [retrying] counts it; otherwise the count starts again. */
    @InternalDurableApi public fun recordFailure(runId: String, retrying: Boolean, error: String): Unit = withRunLock(runId) {
        val run = held(runId)
        val payload = "$FAILURE_FORMAT\n${if (retrying) RETRYING else GIVEN_UP}\n$error"
        append(runId, NewEvent(Kind.RUN_FAILED, payload = payload))
        run.failures = if (retrying) run.failures + 1 else 0
    }


    /**
     * What the held run's log says about the destructive work for [key]. Throws
     * [ConcurrencyException] if this instance no longer holds the run, so that
     * a replaced worker finds out before it calls anything.
     */
    @InternalDurableApi public fun effectState(runId: String, key: String): EffectState = withRunLock(runId) {
        val entry = held(runId).effects[key] ?: return@withRunLock EffectState.NotStarted
        entry.update?.let { EffectState.Done(read(it.value)) } ?: EffectState.Unknown
    }

    /**
     * Records that the held run is about to do the destructive work for [key] at
     * [node]. Call it before calling out: it is rejected if the run was taken
     * over, and then nothing may be called.
     */
    @InternalDurableApi public fun recordEffectStarted(runId: String, key: String, node: String): Unit = withRunLock(runId) {
        held(runId)
        append(runId, effectEvent(key, node, EFFECT_STARTED, ""))
        held(runId).effects[key] = EffectEntry(node, null)
    }

    /** Records that the work for [key] happened and the node returned [update], which must be serialisable. */
    @InternalDurableApi public fun recordEffectDone(runId: String, key: String, node: String, update: Map<String, Any>): Unit = withRunLock(runId) {
        held(runId)
        val data = serializer.writeDataAsString(update)
        append(runId, effectEvent(key, node, EFFECT_DONE, data))
        held(runId).effects[key] = EffectEntry(node, lazyOf(data))
    }

    /** Records that the work for [key] is known not to have happened, so that it counts as never started. */
    @InternalDurableApi public fun recordEffectNotDone(runId: String, key: String, node: String): Unit = withRunLock(runId) {
        held(runId)
        append(runId, effectEvent(key, node, EFFECT_NOT_DONE, ""))
        held(runId).effects.remove(key)
    }

    /** The destructive work in the run's log that was started and never recorded as happened or not. */
    @InternalDurableApi public fun unresolvedEffects(runId: String): List<UnresolvedEffect> =
        load(runId).effects.filterValues { it.update == null }.map { (key, entry) -> UnresolvedEffect(entry.node, key) }

    /**
     * Settles the work for [key], which a person has found out about: [done] is
     * what the node would have returned if it happened, or null if it did not. It
     * is recorded with the wake that sends the run on, at [expectedNextSeq] as
     * [recordWake] does. False if [key] has no unresolved work.
     */
    @InternalDurableApi public fun recordEffectResolution(runId: String, expectedNextSeq: Long, key: String, done: Map<String, Any>?): Boolean {
        val folded = load(runId)
        val entry = folded.effects[key]?.takeIf { it.update == null } ?: return false
        val latest = checkNotNull(folded.current.firstOrNull()) { "run $runId has no checkpoint to wake" }
        val resolution = if (done == null) {
            effectEvent(key, entry.node, EFFECT_NOT_DONE, "")
        } else {
            effectEvent(key, entry.node, EFFECT_DONE, serializer.writeDataAsString(done))
        }
        store.append(runId, expectedNextSeq, listOf(resolution, wake(latest.id(), emptyMap())))
        return true
    }

    private fun effectEvent(key: String, node: String, status: String, data: String): NewEvent {
        require('\n' !in key) { "idempotency keys must not contain newlines" }
        return NewEvent(Kind.EFFECT, node = node, payload = "$EFFECT_FORMAT\n$key\n$status\n$data")
    }

    private fun append(runId: String, vararg events: NewEvent) = withRunLock(runId) {
        val run = run(runId)
        run.nextSeq = store.append(runId, run.nextSeq, events.toList())
    }

    /** A copy so a failed append never leaves partial mutations in the cached list. */
    private fun loadCheckpoints(config: RunnableConfig): LinkedList<Checkpoint> = withRunLock(threadId(config)) {
        val run = run(threadId(config))
        if (run.checkpoints.isEmpty()) startSubgraph(config)
        LinkedList(run.checkpoints)
    }

    override fun list(config: RunnableConfig): Collection<Checkpoint> = loadCheckpoints(config)

    override fun get(config: RunnableConfig): Optional<Checkpoint> = withRunLock(threadId(config)) {
        val checkpoints = loadCheckpoints(config)
        val id = config.checkPointId().orElse(null)
        if (id != null) {
            Optional.ofNullable(checkpoints.firstOrNull { it.id() == id })
        } else {
            Optional.ofNullable(checkpoints.peek())
        }
    }

    override fun put(config: RunnableConfig, checkpoint: Checkpoint): RunnableConfig = withRunLock(threadId(config)) {
        val checkpoints = loadCheckpoints(config)
        val id = config.checkPointId().orElse(null)
        if (id != null) {
            val index = checkpoints.indexOfFirst { it.id() == id }
            if (index < 0) throw NoSuchElementException("Checkpoint with id $id not found!")
            checkpoints[index] = checkpoint
            save(config, checkpoints, checkpoint, replaces = id)
            config
        } else {
            checkpoints.push(checkpoint)
            save(config, checkpoints, checkpoint, replaces = null)
            RunnableConfig.builder(config).checkPointId(checkpoint.id()).build()
        }
    }

    override fun putSubGraphSaver(
        parentConfig: RunnableConfig,
        subGraphConfig: RunnableConfig,
        subGraphSaver: BaseCheckpointSaver,
    ) {
        val parentThreadId = threadId(parentConfig)
        val subThreadId = threadId(subGraphConfig)
        withRunLock(parentThreadId) {
            subGraphSavers.computeIfAbsent(parentThreadId) { TreeMap() }[subThreadId] = subGraphSaver
        }
    }

    override fun listSubGraphSaver(parentConfig: RunnableConfig): Collection<BaseCheckpointSaver.SubGraphSaver> {
        val parentThreadId = threadId(parentConfig)
        return withRunLock(parentThreadId) {
            subGraphSavers[parentThreadId]?.entries?.map { BaseCheckpointSaver.SubGraphSaver(it.key, it.value) }.orEmpty()
        }
    }

    private fun save(config: RunnableConfig, checkpoints: LinkedList<Checkpoint>, checkpoint: Checkpoint, replaces: String?) {
        withRunLock(threadId(config)) {
            val runId = threadId(config)
            val stamped = checkpoint.withSavedAtIfUnset(Instant.now())
            // Before the parent's checkpoint: if only this happens, the subgraph runs again.
            releaseFinishedSubgraph(runId, stamped.nodeId())
            val before = run(runId)
            val base = before.checkpoints.firstOrNull()
            val (payload, depth) = encode(stamped, replaces, base, base?.let { before.depths[it.id()] } ?: 0)
            append(runId, NewEvent(Kind.CHECKPOINT_SAVED, node = stamped.nodeId(), payload = payload))
            checkpoints[checkpoints.indexOf(checkpoint)] = stamped
            run(runId).apply {
                this.checkpoints.clear()
                this.checkpoints.addAll(checkpoints)
                depths[stamped.id()] = depth
                depths.keys.retainAll(checkpoints.map { it.id() }.toSet())
                results.clear()
                effects.clear()
                failures = 0
            }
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
            effects.clear()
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
            val parent = load(runId.removeSuffix(suffix)).current.firstOrNull() ?: continue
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

    override fun release(config: RunnableConfig): BaseCheckpointSaver.Tag = release(config, null)

    override fun release(config: RunnableConfig, message: String?): BaseCheckpointSaver.Tag {
        val runId = threadId(config)
        withRunLock(runId) {
            subGraphSavers.remove(runId)?.forEach { (subThreadId, subSaver) ->
                subSaver.release(RunnableConfig.builder(config).threadId(subThreadId).build())
            }
            releaseCheckpoints(runId, message)
        }
        val released = load(runId).released
        return BaseCheckpointSaver.Tag(runId, released.size, released.lastOrNull().orEmpty())
    }

    override fun releaseOnError(config: RunnableConfig, exception: Throwable): BaseCheckpointSaver.Tag {
        val runId = threadId(config)
        withRunLock(runId) {
            subGraphSavers.remove(runId)?.forEach { (subThreadId, subSaver) ->
                subSaver.releaseOnError(RunnableConfig.builder(config).threadId(subThreadId).build(), exception)
            }
            releaseCheckpoints(runId, exception.message)
        }
        val released = load(runId).released
        return BaseCheckpointSaver.Tag(runId, released.size, released.lastOrNull().orEmpty())
    }

    private fun releaseCheckpoints(runId: String, message: String?) {
        if (run(runId).checkpoints.isNotEmpty()) {
            append(runId, NewEvent(Kind.CHECKPOINTS_RELEASED, payload = message))
        }
        if (isSubgraphOfHeldRun(runId)) {
            // Kept, at this position: read afresh, a parent that has been replaced
            // could write after the new owner.
            run(runId).apply {
                this.checkpoints.clear()
                results.clear()
                effects.clear()
            }
        } else {
            // The run is finished, so there is nothing left to own.
            forget(runId)
        }
    }

    private fun isSubgraphOfHeldRun(runId: String) = subgraphs.keys.any { nodeId ->
        val suffix = subgraphRunId("", nodeId)
        runId.endsWith(suffix) && runs.containsKey(runId.removeSuffix(suffix))
    }

    /** Released generations are numbered from 1; a null version means the latest. */
    override fun tag(config: RunnableConfig, version: Int?): Optional<BaseCheckpointSaver.Tag> {
        val runId = threadId(config)
        val released = load(runId).released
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
    public fun reusing(action: AsyncNodeActionWithConfig<S>): AsyncNodeActionWithConfig<S> {
        val reusing = AsyncNodeActionWithConfig<S> { state, config ->
            val key = config.idempotencyKey().orElseThrow {
                IllegalStateException("reusing() needs the idempotency key: call addTracing() and set a thread id")
            }
            val runId = threadId(config)
            // LangGraph4j loads a run before it calls a node. If this one is not
            // loaded, it was given up before this parallel branch started.
            val (held, found) = withRunLock(runId) { runs[runId].let { it to it?.results?.get(key) } }
            val recorded = found?.value
            if (recorded != null) {
                CompletableFuture.completedFuture(read(recorded))
            } else if (held == null) {
                action.apply(state, config)
            } else {
                action.apply(state, config).thenApply { update ->
                    if (update.values.none { it.cannotBeRecorded() }) record(runId, held, key, update)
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

    /**
     * A parallel branch can finish after its run failed and was given up. Its
     * result is then dropped: writing it would disturb whoever has the run now.
     */
    private fun record(runId: String, held: Run, key: String, update: Map<String, Any>) = withRunLock(runId) {
        require('\n' !in key) { "idempotency keys must not contain newlines" }
        if (runs[runId] !== held) return@withRunLock
        val data = serializer.writeDataAsString(update)
        append(runId, NewEvent(Kind.NODE_RESULT, payload = "$RESULT_FORMAT\n$key\n$data"))
        run(runId).results[key] = lazyOf(data)
    }

    private class Folded(
        val nextSeq: Long,
        val current: LinkedList<Checkpoint>,
        val released: List<List<Checkpoint>>,
        val results: MutableMap<String, Lazy<String>>,
        /** The claim with the highest epoch. */
        val claim: Claim?,
        /** Wake updates by checkpoint id, from callers and from timers that fired. */
        val wakes: Map<String, Lazy<String>>,
        val timers: Map<String, SetTimer>,
        val failures: Int,
        /** The ids of every signal in the log. */
        val signals: List<Lazy<String>>,
        /** Whether a wake follows the last claim. */
        val woken: Boolean,
        val effects: MutableMap<String, EffectEntry>,
        val depths: MutableMap<String, Int>,
        val cancelled: Boolean,
    )

    /** [update] is null while the outcome is unknown. */
    private class EffectEntry(val node: String, val update: Lazy<String>?)

    private class SetTimer(val at: Instant, val update: Lazy<String>)

    private class Claim(val epoch: Long, val owner: String)

    private fun load(runId: String): Folded = fold(
        if (store is HeadReading) store.readHeads(runId, HEAD_LENGTH) else store.read(runId),
        headsOnly = store is HeadReading,
    )

    /** The hydrator: what a run can resume from is a fold over its events. */
    private fun fold(events: List<WorkflowEvent>, headsOnly: Boolean): Folded {
        var current = LinkedList<Checkpoint>()
        val released = mutableListOf<List<Checkpoint>>()
        val results = HashMap<String, Lazy<String>>()
        var claim: Claim? = null
        val wakes = HashMap<String, Lazy<String>>()
        val timers = HashMap<String, SetTimer>()
        var failures = 0
        val signals = mutableListOf<Lazy<String>>()
        var woken = false
        val effects = HashMap<String, EffectEntry>()
        val depths = HashMap<String, Int>()
        var cancelled = false
        for (e in events) {
            when (e.kind) {
                Kind.CHECKPOINT_SAVED -> {
                    val (checkpoint, replaces, depth) = decode(e, headsOnly, current.firstOrNull())
                    depths[checkpoint.id()] = depth
                    if (replaces == null) {
                        current.addFirst(checkpoint)
                    } else {
                        val i = current.indexOfFirst { it.id() == replaces }
                        check(i >= 0) { "run ${e.runId} #${e.seq} replaces unknown checkpoint $replaces" }
                        current[i] = checkpoint
                    }
                    results.clear()
                    effects.clear()
                    failures = 0
                }
                Kind.CHECKPOINTS_RELEASED -> {
                    released.add(current)
                    current = LinkedList()
                    results.clear()
                    effects.clear()
                    failures = 0
                }
                Kind.EFFECT -> {
                    val parts = parts(e, headsOnly, count = 4)
                    check(parts.fields[0] == EFFECT_FORMAT) { "run ${e.runId} #${e.seq}: unknown effect format ${parts.fields[0]}" }
                    val key = parts.fields[1]
                    when (parts.fields[2]) {
                        EFFECT_STARTED -> effects[key] = EffectEntry(e.node.orEmpty(), null)
                        EFFECT_DONE -> effects[key] = EffectEntry(e.node.orEmpty(), parts.rest)
                        EFFECT_NOT_DONE -> effects.remove(key)
                        else -> error("run ${e.runId} #${e.seq}: unknown effect status ${parts.fields[2]}")
                    }
                }
                Kind.NODE_RESULT -> {
                    val parts = parts(e, headsOnly, count = 3)
                    check(parts.fields[0] == RESULT_FORMAT) { "run ${e.runId} #${e.seq}: unknown node result format ${parts.fields[0]}" }
                    results[parts.fields[1]] = parts.rest
                }
                Kind.RUN_CLAIMED -> {
                    val parts = parts(e, headsOnly, count = 3)
                    check(parts.fields[0] == CLAIM_FORMAT) { "run ${e.runId} #${e.seq}: unknown claim format ${parts.fields[0]}" }
                    val epoch = parts.fields[1].toLong()
                    if (epoch >= (claim?.epoch ?: epoch)) claim = Claim(epoch, parts.rest.value)
                    woken = false
                }
                // Only ours: applications and tests may have written other signals.
                Kind.SIGNAL -> if (e.payload?.startsWith("$SIGNAL_FORMAT\n") == true) {
                    signals.add(parts(e, headsOnly, count = 2).rest)
                }
                Kind.RUN_WOKEN, Kind.TIMER_FIRED -> {
                    val parts = parts(e, headsOnly, count = 3)
                    check(parts.fields[0] == WAKE_FORMAT) { "run ${e.runId} #${e.seq}: unknown wake format ${parts.fields[0]}" }
                    wakes[parts.fields[1]] = parts.rest
                    if (e.kind == Kind.RUN_WOKEN) woken = true
                }
                Kind.TIMER_SET -> {
                    val parts = parts(e, headsOnly, count = 4)
                    check(parts.fields[0] == TIMER_FORMAT) { "run ${e.runId} #${e.seq}: unknown timer format ${parts.fields[0]}" }
                    timers[parts.fields[1]] = SetTimer(Instant.parse(parts.fields[2]), parts.rest)
                    // A node that interrupts again after a wake pauses anew: that wake is used up.
                    wakes.remove(parts.fields[1])
                }
                Kind.RUN_CANCELLED -> cancelled = true
                Kind.RUN_FAILED -> {
                    val parts = parts(e, headsOnly, count = 3)
                    check(parts.fields[0] == FAILURE_FORMAT) { "run ${e.runId} #${e.seq}: unknown failure format ${parts.fields[0]}" }
                    failures = if (parts.fields[1] == RETRYING) failures + 1 else 0
                }
                else -> Unit
            }
        }
        val nextSeq = events.lastOrNull()?.let { it.seq + 1 } ?: 0
        return Folded(nextSeq, current, released, results, claim, wakes, timers, failures, signals, woken, effects, depths, cancelled)
    }

    /** A payload's leading lines, and its last part, which is read only when needed. */
    private class Parts(val fields: List<String>, val rest: Lazy<String>)

    /**
     * Splits a payload of [count] newline separated parts. A head that was cut
     * before its last part began is replaced by the whole payload.
     */
    private fun parts(e: WorkflowEvent, headsOnly: Boolean, count: Int): Parts {
        var payload = e.payload!!
        // A payload shorter than a head is all there.
        var cut = headsOnly && payload.codePointCount(0, payload.length) >= HEAD_LENGTH
        var split = payload.split("\n", limit = count)
        if (cut && split.size < count) {
            payload = payload(e.runId, e.seq)
            split = payload.split("\n", limit = count)
            cut = false
        }
        if (split.size < count) return Parts(split + List(count - split.size) { "" }, lazyOf(""))
        if (!cut) return Parts(split, lazyOf(split.last()))
        val runId = e.runId
        val seq = e.seq
        return Parts(split, lazy { payload(runId, seq).split("\n", limit = count).last() })
    }

    /** Events never change, so reading one again does not move this instance's position. */
    private fun payload(runId: String, seq: Long): String = store.read(runId, seq, 1).single().payload!!

    /**
     * Header lines, then the state exactly as the graph's serializer writes it, or, for a
     * checkpoint stored as a change, the depth and the change. Returns the payload and the
     * checkpoint's depth: how many changes it is from a whole state.
     */
    private fun encode(c: Checkpoint, replaces: String?, base: Checkpoint?, baseDepth: Int): Pair<String, Int> {
        val header = listOf(CHECKPOINT_FORMAT, c.id(), replaces.orEmpty(), c.nodeId(), c.nextNodeId(), c.savedAt().toString())
        require(header.none { '\n' in it }) { "checkpoint ids and node names must not contain newlines" }
        if (snapshotEvery <= 1 || base == null || baseDepth + 1 >= snapshotEvery) {
            return (header + serializer.writeDataAsString(c.state())).joinToString("\n") to 0
        }
        val depth = baseDepth + 1
        val change = change(base.state(), c.state())
        // A state that is mostly replaced gains nothing, and would cost a resume more.
        if (change.getValue(CHANGE_REPLACED).let { (it as Map<*, *>).size * 2 > c.state().size }) {
            return (header + serializer.writeDataAsString(c.state())).joinToString("\n") to 0
        }
        return (listOf(CHANGE_FORMAT) + header.drop(1) + depth.toString() + serializer.writeDataAsString(change)).joinToString("\n") to depth
    }

    /** What turns [before] into [after]: entries replaced, items appended to lists, entries removed. */
    private fun change(before: Map<String, Any>, after: Map<String, Any>): Map<String, Any> {
        val replaced = HashMap<String, Any>()
        val appended = HashMap<String, Any>()
        for ((key, now) in after) {
            val was = before[key]
            when {
                same(was, now) -> Unit
                was is List<*> && now is List<*> && now.size > was.size && same(now.subList(0, was.size), was) ->
                    appended[key] = ArrayList(now.subList(was.size, now.size))
                else -> replaced[key] = now
            }
        }
        return mapOf(CHANGE_REPLACED to replaced, CHANGE_APPENDED to appended, CHANGE_REMOVED to ArrayList(before.keys - after.keys))
    }

    /**
     * Whether two values are certainly the same. A class with an equals that is not known to
     * compare everything could call a changed value unchanged, and the state would be lost: such
     * values are never taken to be the same.
     */
    private fun same(a: Any?, b: Any?): Boolean = when {
        a == null || b == null -> false
        a is String && b is String -> a == b
        a is Number && b is Number -> a.javaClass == b.javaClass && a == b
        a is Boolean && b is Boolean -> a == b
        a is Char && b is Char -> a == b
        a is Enum<*> && b is Enum<*> -> a === b
        a is TraceStep && b is TraceStep -> a == b
        a is List<*> && b is List<*> -> a.size == b.size && a.indices.all { same(a[it], b[it]) }
        a is Map<*, *> && b is Map<*, *> -> a.size == b.size && a.all { (k, v) -> b.containsKey(k) && same(v, b[k]) }
        else -> false
    }

    private fun applied(before: Map<String, Any>, change: Map<String, Any>): Map<String, Any> {
        @Suppress("UNCHECKED_CAST")
        val replaced = change.getValue(CHANGE_REPLACED) as Map<String, Any>
        @Suppress("UNCHECKED_CAST")
        val appended = change.getValue(CHANGE_APPENDED) as Map<String, Any>
        @Suppress("UNCHECKED_CAST")
        val removed = change.getValue(CHANGE_REMOVED) as List<String>
        val after = HashMap(before)
        removed.forEach(after::remove)
        after.putAll(replaced)
        for ((key, more) in appended) after[key] = ArrayList(after[key] as List<*>) + (more as List<*>)
        return after
    }

    private class Decoded(val checkpoint: Checkpoint, val replaces: String?, val depth: Int) {
        operator fun component1() = checkpoint
        operator fun component2() = replaces
        operator fun component3() = depth
    }

    private fun decode(e: WorkflowEvent, headsOnly: Boolean, base: Checkpoint?): Decoded {
        val format = e.payload!!.substringBefore('\n')
        val isChange = format == CHANGE_FORMAT
        val parts = parts(e, headsOnly, count = if (isChange) 8 else 7)
        val p = parts.fields
        check(p[0] == CHECKPOINT_FORMAT || isChange) { "run ${e.runId} #${e.seq}: unknown checkpoint format ${p[0]}" }
        val state = if (isChange) {
            checkNotNull(base) { "run ${e.runId} #${e.seq}: a change to a checkpoint that is not there" }
            state(e.runId, e.seq, parts.rest) { applied(base.state(), it) }
        } else {
            state(e.runId, e.seq, parts.rest) { it }
        }
        val checkpoint = Checkpoint.builder()
            .id(p[1])
            .nodeId(p[3])
            .nextNodeId(p[4])
            .savedAt(Instant.parse(p[5]))
            .state(state)
            .build()
        return Decoded(checkpoint, p[2].ifEmpty { null }, if (isChange) p[6].toInt() else 0)
    }

    private fun state(runId: String, seq: Long, data: Lazy<String>, build: (Map<String, Any>) -> Map<String, Any>) = LazyState {
        try {
            build(decode(data.value).data())
        } catch (e: Exception) {
            throw IllegalStateException("run $runId #$seq: cannot read the saved state", e)
        }
    }
}

/** One reentrant lock per run family, evicted as soon as nothing waits on it. */
private class FamilyLocks {
    private class Entry {
        val lock = ReentrantLock()
        var users = 0
    }

    private val entries = HashMap<String, Entry>()

    fun <T> withLock(family: String, body: () -> T): T {
        val entry = synchronized(entries) {
            entries.getOrPut(family) { Entry() }.also { it.users++ }
        }
        entry.lock.lock()
        try {
            return body()
        } finally {
            entry.lock.unlock()
            synchronized(entries) {
                if (--entry.users == 0) entries.remove(family)
            }
        }
    }
}

private const val CHECKPOINT_FORMAT = "cp1"
private const val CHANGE_FORMAT = "cp2"
private const val CHANGE_REPLACED = "replaced"
private const val CHANGE_APPENDED = "appended"
private const val CHANGE_REMOVED = "removed"
private const val RESULT_FORMAT = "res1"
private const val INPUT_FORMAT = "in1"
private const val CLAIM_FORMAT = "claim1"
private const val WAKE_FORMAT = "wake1"
private const val CANCEL_FORMAT = "cancel1"
private const val TIMER_FORMAT = "timer1"
private const val FAILURE_FORMAT = "fail1"
private const val SIGNAL_FORMAT = "sig1"
private const val KEPT_FORMAT = "kept1"
private const val EFFECT_FORMAT = "eff1"
private const val EFFECT_STARTED = "started"
private const val EFFECT_DONE = "done"
private const val EFFECT_NOT_DONE = "notdone"
private const val RETRYING = "retry"
private const val GIVEN_UP = "final"

private const val CLAIM_ATTEMPTS = 20
private const val KEEP_ATTEMPTS = 100
private const val CANCEL_ATTEMPTS = 20

/** Enough for a checkpoint's header lines unless node names are very long. */
private const val HEAD_LENGTH = 300

/** What a state may hold without being listed: plain values, and this library's own types. */
private val BUILT_IN_STATE_CLASSES = listOf(
    "java.lang.*", "java.math.*", "java.time.*", "java.util.*", "java.util.concurrent.ConcurrentHashMap",
    "kotlin.collections.*", "durable.trace.TraceStep",
)

/** Allows [BUILT_IN_STATE_CLASSES] and [allowed], and refuses every other class. */
private fun stateFilter(allowed: List<String>): ObjectInputFilter {
    allowed.forEach {
        require(it.isNotBlank() && it.none { c -> c == ';' || c == '=' || c.isWhitespace() } && !it.startsWith("!")) {
            "allowedStateClasses: \"$it\" is not a class name or pattern such as com.acme.* or com.acme.**"
        }
    }
    return ObjectInputFilter.Config.createFilter((BUILT_IN_STATE_CLASSES + allowed + "!*").joinToString(";"))
}
