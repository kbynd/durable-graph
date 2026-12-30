package durable.runner

import durable.Backlog
import durable.ConcurrencyException
import durable.ConversationRegistry
import durable.HistoryStore
import durable.Lease
import durable.LogErasedException
import durable.RunInfo
import durable.RunQueue
import durable.RunStatus
import durable.Metric
import durable.Span
import durable.Subject
import durable.Telemetry
import durable.saver.CancelRecord
import durable.saver.ClaimedRun
import durable.saver.EventLogCheckpointSaver
import durable.saver.Timer
import durable.saver.UnresolvedEffect
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.canGoTo
import java.util.concurrent.ExecutionException
import java.util.concurrent.CompletionException
import org.bsc.langgraph4j.parallelGroups
import org.bsc.langgraph4j.untracedEffects
import org.bsc.langgraph4j.GraphRunnerException
import durable.trace.langgraph4j.tracedFailure
import durable.trace.TracedFailure
import org.bsc.langgraph4j.checkpoint.Checkpoint
import org.bsc.langgraph4j.state.AgentState
import java.sql.SQLException
import java.time.Clock
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.ThreadFactory
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger

/** How many steps a worker may take on a run before it must pause or finish, unless [Runner] is told otherwise: LangGraph4j's own limit. */
public const val DEFAULT_STEP_LIMIT: Int = 25

/** How often [Runner.signal] tries again when another writer got to the log first. */
private const val SIGNAL_ATTEMPTS = 20

/**
 * Classes of SQLSTATE for a statement that is wrong or refused, not a database in trouble: not
 * supported, wrong number of values, bad data, broken constraint, syntax or access, check option.
 */
private val LASTING_SQL_ERRORS = setOf("0A", "21", "22", "23", "42", "44")

/** Told what a [Runner] does. Called on its threads; exceptions are ignored. */
public interface RunnerListener {
    /** A run was left [status]. [cause] is why it failed: what the node threw, if a node did. */
    public fun finished(runId: String, status: RunStatus, cause: Throwable?) {}

    /**
     * [node] threw [cause]. Called before [retrying] or [finished], which say what becomes
     * of the run. [node] is the node itself, a branch of a parallel group included. Only
     * for graphs traced with `addTracing()`.
     */
    public fun nodeFailed(runId: String, node: String, cause: Throwable) {}

    /** A node threw [cause], and the run is to be tried again in [delay]. */
    public fun retrying(runId: String, delay: Duration, cause: Throwable) {}

    /**
     * The runner stopped working on a run without finishing it: another worker has
     * it, or the database failed. It is claimed again once its lease expires.
     */
    public fun abandoned(runId: String, cause: Throwable?) {}

    /**
     * The run was left for another runner: it goes on at [node], which this
     * runner's graph does not have.
     */
    public fun handedBack(runId: String, node: String) {}

    /**
     * Called once when the runner starts: its destructive nodes and what each
     * does when it is retried or its outcome is unknown. Empty if it has none.
     */
    public fun effectNodes(effects: Map<String, Effect>) {}

    /**
     * A run is waiting for a person to say whether [node]'s work, sent with [key],
     * happened: see [Runner.resolveEffect].
     */
    public fun effectOutcomeUnknown(runId: String, node: String, key: String) {}

    /** Looking for work failed; the runner will look again. */
    public fun pollFailed(cause: Throwable) {}
}

/** What [Runner.signal] did with a signal. */
public enum class SignalResult {
    /** It was recorded, and the run goes on with its update. */
    DELIVERED,

    /** A signal with this id was recorded before. Nothing changed. */
    DUPLICATE,

    /**
     * The run is not at a pause that can take it: it is not paused (yet, or any
     * more), its pause already has an answer, or it is paused elsewhere than
     * asked. Nothing was recorded, so the signal can be sent again.
     */
    NOT_WAITING,

    /** Only from [Runner.signalOrKeep]: the run has not reached the pause yet, and will take it there. */
    KEPT,
}

/**
 * Runs a graph's runs: claims those that need a worker, resumes each from its
 * checkpoint, and keeps its lease alive while the graph runs. Start any number of
 * runners, in any number of processes, on the same store and queue.
 *
 * **Setup.** [graph] must be compiled with [saver], and each runner needs a saver
 * of its own.
 *
 * **Changed graphs.** Runners that share a queue may run different versions of a
 * graph. A run goes on at the node saved in its checkpoint. A runner whose graph
 * lacks that node leaves the run [RunStatus.RUNNABLE] for another, for
 * [handBackDelay], and writes nothing to its log. Only the graph's own nodes are
 * checked, not those inside compiled subgraphs.
 *
 * **Losing a run.** A runner that cannot heartbeat for a whole [lease], through
 * a long pause or a database fault, may find another has taken the run. The new
 * owner first claims the run's log, so the old one's next write is rejected. The
 * node it is running still runs to its end, though: both may run it, so send side
 * effects its idempotency key.
 *
 * **Failures.** A node that throws is retried as [retry] says, or as [nodeRetry]
 * says for that node, which replaces [retry] there. Otherwise it leaves the run
 * failed until [wake] retries it. Retries are counted in the log
 * and the delay is kept by the queue, so neither is lost with a runner. A
 * concurrency error, or a database that cannot be reached, leaves the run to be
 * claimed again, up to [maxAttempts] claims. An SQL error that would be the same
 * the next time, such as a broken constraint, is a failure like any other.
 *
 * **Destructive nodes.** A node wrapped with [effect] writes its work to the log
 * before and after it, and is retried only as its [Effect] says, never by [retry]. If it
 * is run again and the log cannot say whether it did its work, [Effect.ifOutcomeUnknown]
 * decides: a run that pauses waits for [resolveEffect].
 *
 * **Timers.** [timers] can end a pause at a given time, read from [clock]. The
 * timer is recorded in the log, and a time that passes while no runner is
 * running fires once when one is.
 *
 * **Threads.** Graphs run on a pool this runner reuses. Left alone, LangGraph4j
 * 1.9.10 starts a thread pool for each invocation, whose threads outlive it by a
 * minute: many short runs can then exhaust the process. [configure] may set
 * another `emitterExecutor`; it must not limit how many tasks run at once below
 * what [concurrency] runs and their compiled subgraphs need.
 *
 * **Pauses.** A run that LangGraph4j interrupts is left waiting until [signal] or [wake].
 * LangGraph4j does not repeat an `interruptBefore` or `interruptAfter` pause
 * when it resumes, so the runner checks for them itself and a crash cannot skip
 * one. It does not check the pauses of compiled subgraphs.
 */
public class Runner<S : AgentState> @JvmOverloads constructor(
    private val graph: CompiledGraph<S>,
    private val saver: EventLogCheckpointSaver<S>,
    private val store: HistoryStore,
    private val queue: RunQueue,
    /** Everything else; see [RunnerSettings]. It is read once, here. */
    settings: RunnerSettings<S> = RunnerSettings(),
) : AutoCloseable {

    /** Names this runner on the runs it holds. */
    public val owner: String = settings.owner ?: UUID.randomUUID().toString()
    private val concurrency = settings.concurrency
    private val lease = settings.lease
    private val pollEvery = settings.pollEvery
    private val maxAttempts = settings.maxAttempts
    private val listener = settings.listener
    private val configure = settings.configure
    private val handBackDelay = settings.handBackDelay ?: lease
    private val retry = settings.retry
    private val nodeRetry = settings.nodeRetry.toMap()
    /** The destructive nodes this runner was given, by node id. */
    public val effects: Map<String, Effect> = settings.effects.toMap()
    private val timers = settings.timers
    private val clock = settings.clock
    private val conversations = settings.conversations
    private val telemetry = settings.telemetry
    private val stepLimit = settings.stepLimit
    private val spanRunId = settings.spanRunId
    private val failureText = settings.failureText

    /** [nodeRetry] by the id a checkpoint saves, which for a branch of a parallel group is the group's. */
    private val policies: Map<String, RetryPolicy> = nodeRetry + graph.parallelGroups().mapNotNull { (group, branches) ->
        val named = (branches + group).filter { it in nodeRetry }
        if (named.isEmpty()) return@mapNotNull null
        require(named.map { nodeRetry.getValue(it) }.distinct().size == 1) {
            "the branches of a parallel group are retried together, so they cannot have different policies: $named"
        }
        group to nodeRetry.getValue(named.first())
    }

    private val inFlight = ConcurrentHashMap<String, Lease>()
    private val workers = Executors.newFixedThreadPool(concurrency, daemons("durable-worker"))
    /** Not the workers: each of them waits for its graph to finish on one of these. */
    private val graphThreads = Executors.newCachedThreadPool(daemons("durable-graph", numbered = true))
    private val heartbeats = Executors.newSingleThreadScheduledExecutor(daemons("durable-heartbeat"))
    private val poller = Executors.newSingleThreadScheduledExecutor(daemons("durable-poll"))
    private var started = false
    private var closed = false

    init {
        require(graph.compileConfig.checkpointSaver().orElse(null) === saver) {
            "the graph must be compiled with this runner's saver"
        }
        require(concurrency > 0 && maxAttempts > 0) { "concurrency and maxAttempts must be positive" }
        require(stepLimit > 0) { "stepLimit must be positive" }
        require(lease.toMillis() >= 3) { "the lease is too short to heartbeat" }
        require(!handBackDelay.isNegative) { "handBackDelay cannot be negative" }
        nodeRetry.keys.filterNot { graph.canGoTo(it) }.let { unknown ->
            require(unknown.isEmpty()) { "nodeRetry names nodes this graph does not have: $unknown" }
        }
        effects.keys.filterNot { graph.canGoTo(it) }.let { unknown ->
            require(unknown.isEmpty()) { "effects names nodes this graph does not have: $unknown" }
        }
        effects.keys.intersect(nodeRetry.keys).let { both ->
            require(both.isEmpty()) { "a destructive node is retried as its own declaration says, so nodeRetry must not name it: $both" }
        }
        graph.untracedEffects().let { untraced ->
            require(untraced.isEmpty()) {
                "effect() needs a traced graph, for its idempotency key: call addTracing() before compile(). Not traced: $untraced"
            }
        }
        val beat = lease.toMillis() / 3
        heartbeats.scheduleWithFixedDelay(::heartbeat, beat, beat, TimeUnit.MILLISECONDS)
    }

    /**
     * Hands a run to the runners. False if it was already submitted. Calling
     * again with the same id is safe, and finishes a submission that was cut
     * short; the first [input] stands.
     *
     * Give the [subject] whose data the run holds, which needs a conversation
     * registry. It is recorded before anything is written.
     */
    @JvmOverloads
    public fun submit(runId: String, input: Map<String, Any> = emptyMap(), subject: Subject? = null): Boolean {
        if (subject != null) {
            val registry = checkNotNull(conversations) { "recording a subject needs a conversation registry" }
            val holder = registry.register(runId, subject, clock.instant()).subject
            check(holder == subject) { "run $runId already belongs to another subject" }
        }
        try {
            saver.submit(runId, input)
        } catch (e: LogErasedException) {
            conversations?.remove(runId)
            throw e
        }
        return queue.submit(runId)
    }

    /**
     * Lets a waiting or sleeping run go on, applying [update] to its state, or
     * retries a failed one, which takes no update. Waking a sleeping run sets its
     * timer aside. False if the run is none of these, including when someone else
     * woke it first.
     *
     * For something that may be delivered more than once, such as an approval or a
     * webhook, use [signal].
     */
    @JvmOverloads
    public fun wake(runId: String, update: Map<String, Any> = emptyMap()): Boolean {
        // Read first: a claim made after the status is read moves the log on, and the append fails.
        val position = store.nextSeq(runId)
        return when (queue.get(runId)?.status) {
            RunStatus.WAITING, RunStatus.SLEEPING -> {
                try {
                    saver.recordWake(runId, position, update)
                } catch (e: ConcurrencyException) {
                    return false
                }
                // The wake is in the log, so it counts even if a timer got the run claimed just now.
                queue.wake(runId)
                true
            }
            RunStatus.FAILED -> {
                require(update.isEmpty()) { "run $runId failed: it is retried as it was, without an update" }
                queue.wake(runId)
            }
            else -> false
        }
    }

    /**
     * Lets a waiting or sleeping run go on with [update], once for each
     * [signalId]: delivering the same one again changes nothing, however much
     * later, even if the run has paused again or finished. A pause takes one
     * signal. Take the id from whatever is being delivered, such as a webhook's
     * event id. Safe to call from any process, and again after it throws.
     *
     * With [node], the signal is taken only if the run will go on to that node, so
     * that one meant for an earlier pause cannot answer a later one.
     *
     * Signals are not kept for later: one that arrives before the run has paused
     * is [SignalResult.NOT_WAITING], and its sender should try again, or use [signalOrKeep].
     */
    @JvmOverloads
    public fun signal(
        runId: String,
        signalId: String,
        update: Map<String, Any> = emptyMap(),
        node: String? = null,
    ): SignalResult {
        require(signalId.isNotBlank() && '\n' !in signalId) { "a signal needs an id without newlines" }
        repeat(SIGNAL_ATTEMPTS) {
            // The log first: a claim made after the status is read moves it on, and the append fails.
            val at = saver.signalPoint(runId, signalId)
            val status = queue.get(runId)?.status
            val paused = status == RunStatus.WAITING || status == RunStatus.SLEEPING
            if (at.delivered || at.woken) {
                // Recorded, but the queue was perhaps never told.
                if (paused && at.woken) queue.wake(runId)
                return if (at.delivered) SignalResult.DUPLICATE else SignalResult.NOT_WAITING
            }
            if (!paused || at.nextNode == null || node != null && node != at.nextNode) {
                // The status may be newer than the log: another caller may have just delivered this one.
                val overtaken = store.nextSeq(runId) != at.nextSeq && saver.signalPoint(runId, signalId).delivered
                return if (overtaken) SignalResult.DUPLICATE else SignalResult.NOT_WAITING
            }
            try {
                saver.recordSignal(runId, at, signalId, update)
            } catch (e: LogErasedException) {
                return SignalResult.NOT_WAITING
            } catch (e: ConcurrencyException) {
                // Something else was written, perhaps this signal by another caller: look again.
                return@repeat
            }
            queue.wake(runId)
            return SignalResult.DELIVERED
        }
        throw ConcurrencyException("run $runId: its log kept changing while signalling it")
    }

    /**
     * Like [signal], but if the run is not at its pause before [node] yet, the signal is
     * [kept][SignalResult.KEPT] and answers that pause as soon as the run gets there. Still once
     * for each [signalId], and safe to call again after it throws.
     *
     * Kept signals for one node are taken in order, one to a pause. That includes one that came
     * too late: if the run goes back to [node] in a loop, a late answer to one pass answers the
     * next. Where that would be wrong, use [signal], which refuses it.
     *
     * [SignalResult.NOT_WAITING] if the run was never submitted, is done or was cancelled. A run may
     * still end, or go another way, without taking a signal that was kept.
     */
    @JvmOverloads
    public fun signalOrKeep(
        runId: String,
        signalId: String,
        node: String,
        update: Map<String, Any> = emptyMap(),
    ): SignalResult {
        require(graph.canGoTo(node)) { "this graph has no node $node to keep a signal for" }
        val now = signal(runId, signalId, update, node)
        if (now != SignalResult.NOT_WAITING) return now
        // Asked again once it has ended, as it may have taken this one, kept by another caller, since.
        if (hasEnded(runId)) return signal(runId, signalId, update, node)
        val kept = try {
            saver.keepSignal(runId, signalId, node, update)
        } catch (e: LogErasedException) {
            return SignalResult.NOT_WAITING
        }
        // A worker that has the run may have looked for kept signals just before: then it must look again.
        // Otherwise the run has perhaps paused just now, or whoever claims it next will find the signal.
        val nudged = queue.nudge(runId)
        val ended = !nudged && hasEnded(runId)
        val then = if (nudged) SignalResult.NOT_WAITING else signal(runId, signalId, update, node)
        return when {
            then == SignalResult.DELIVERED -> then
            // Someone else delivered it: a worker that found it, if it was kept just now.
            then == SignalResult.DUPLICATE -> if (kept) SignalResult.DELIVERED else then
            ended -> SignalResult.NOT_WAITING
            else -> if (kept) SignalResult.KEPT else SignalResult.DUPLICATE
        }
    }

    private fun hasEnded(runId: String): Boolean =
        queue.get(runId)?.status.let { it == null || it == RunStatus.DONE || it == RunStatus.CANCELLED }

    /**
     * The destructive work of a run that was started and never recorded as
     * finished or not. A run waiting on one of these has [Effect.ifOutcomeUnknown]
     * set to [UnknownOutcome.PAUSE]; it is the run's error text that says so.
     */
    public fun unresolvedEffects(runId: String): List<UnresolvedEffect> = saver.unresolvedEffects(runId)

    /**
     * Says what happened to work whose outcome was unknown, once a person has
     * found out, and lets the run go on. The run must be waiting. False, changing
     * nothing, if it is not, if [key] is not one of its [unresolvedEffects], or
     * if someone else got there first.
     */
    public fun resolveEffect(runId: String, key: String, resolution: EffectResolution): Boolean {
        val position = store.nextSeq(runId)
        if (queue.get(runId)?.status != RunStatus.WAITING) return false
        val done = (resolution as? EffectResolution.Done)?.update
        try {
            if (!saver.recordEffectResolution(runId, position, key, done)) return false
        } catch (e: ConcurrencyException) {
            return false
        }
        queue.wake(runId)
        return true
    }

    /**
     * Ends a run for good: it becomes [RunStatus.CANCELLED], is never claimed, woken or signalled
     * again, and its log stays. [reason] is kept as the run's error text. True if this call cancelled it.
     * False if there is no such run, it has finished (done or failed runs included: a failed one
     * is closed by this, so only a done one is refused), or it was already cancelled.
     *
     * A run that is paused, sleeping or waiting for a worker stops at once. One that a worker is
     * **running** cannot be interrupted: the node it is in runs to its end, but nothing that node
     * or a later one does is written to the log, as if the worker had lost the run, and the run is
     * not claimed again. Side effects of that node still happen: a node that must not be cut off
     * halfway is an [effect], and one cancelled between its start and its end is left as an
     * unresolved effect in [unresolvedEffects], whose outcome nobody recorded.
     *
     * Safe to call from any process, and again after it throws: the log is written first and the
     * queue second, and a call that finds only the first done does the second.
     */
    @JvmOverloads
    public fun cancel(runId: String, reason: String? = null): Boolean {
        val note = reason?.let(::storable)
        val recorded = try {
            saver.recordCancel(runId, note)
        } catch (e: LogErasedException) {
            return false
        }
        if (recorded == CancelRecord.ENDED) return false
        if (!queue.cancel(runId, note)) return false
        report { count(Metric.RUNS_FINISHED, mapOf("status" to "cancelled")) }
        tell { finished(runId, RunStatus.CANCELLED, null) }
        return true
    }

    public fun status(runId: String): RunInfo? = queue.get(runId)

    /**
     * Up to [limit] runs of this runner's queue in [status], ordered by run id, starting strictly
     * after [after] when given. For inspecting failed, waiting, or active runs.
     */
    @JvmOverloads
    public fun runs(status: RunStatus, limit: Int = 100, after: String? = null): List<RunInfo> =
        queue.list(status, limit, after)

    /** How many runs of this runner's queue are in each status. */
    public fun counts(): Map<RunStatus, Int> = queue.counts()

    /**
     * The next node saved in the run's latest active checkpoint, or null if the run is done, has
     * not saved a checkpoint yet, or was erased. Reads event heads only, without decoding state
     * or disturbing any worker.
     */
    public fun nextNode(runId: String): String? = saver.nextNode(runId)

    /**
     * The state the run was last saved with, whether it is still going, paused, failed, cancelled
     * or done, or null if no checkpoint has been saved for it (including an unknown or erased run).
     * Reads from the log without disturbing any worker.
     */
    public fun state(runId: String): S? = saver.latestState(runId)?.let { graph.stateFactory().apply(it) }

    /**
     * Waits until the run is done, on whichever worker runs it, and returns its final state, as
     * saved. Looks every [pollEvery][RunnerSettings.pollEvery], from any process: this runner
     * need not be started.
     *
     * Throws [RunNotCompleted] if the run failed or was cancelled, and [TimeoutException], saying
     * where the run stands, if it is not done within [timeout]. A run paused for a person is still
     * going on: it is waited for like any other, so give a [timeout] that suits what it waits for.
     */
    @Throws(TimeoutException::class, InterruptedException::class)
    public fun await(runId: String, timeout: Duration): S {
        val began = System.nanoTime()
        val limit = try {
            timeout.toNanos()
        } catch (e: ArithmeticException) {
            Long.MAX_VALUE
        }
        while (true) {
            val run = queue.get(runId) ?: throw NoSuchElementException("there is no run $runId")
            when (run.status) {
                RunStatus.DONE -> {
                    val state = checkNotNull(saver.finalState(runId)) { "run $runId is done, but its log is gone" }
                    return graph.stateFactory().apply(state)
                }
                RunStatus.FAILED, RunStatus.CANCELLED -> throw RunNotCompleted(runId, run.status, run.error)
                else -> Unit
            }
            val left = limit - (System.nanoTime() - began)
            if (left <= 0) {
                val error = run.error?.let { " ($it)" }.orEmpty()
                throw TimeoutException("run $runId is not done after $timeout: it is ${run.status.name.lowercase()}$error")
            }
            TimeUnit.NANOSECONDS.sleep(minOf(left, pollEvery.toNanos()))
        }
    }

    /** Looks for work every [pollEvery] until [close]. */
    @Synchronized
    public fun start() {
        check(!closed) { "the runner is closed" }
        if (started) return
        started = true
        tell { effectNodes(effects) }
        val backlog = PairedBacklog(queue)
        report {
            gauge(Metric.BACKLOG) { backlog.due().toDouble() }
            gauge(Metric.BACKLOG_AGE) { backlog.oldestDueForMillis().toDouble() }
        }
        poller.scheduleWithFixedDelay(
            {
                try {
                    poll()
                } catch (e: Throwable) {
                    tell { pollFailed(e) }
                }
            },
            0,
            pollEvery.toMillis(),
            TimeUnit.MILLISECONDS,
        )
    }

    /** Whether a worker here still has [runId]: a little longer than its queue status says. For tests. */
    internal fun holds(runId: String) = inFlight.containsKey(runId)

    /** Claims as many runs as there are free workers and starts them. Returns how many. */
    @Synchronized
    public fun poll(): Int {
        val free = concurrency - inFlight.size
        if (closed || free <= 0) return 0
        // A run still executing here must not be claimed again: the two would share the saver's position.
        // Copied by iterating: Kotlin's toSet() reads the size first, and workers remove runs meanwhile.
        val running = HashSet(inFlight.keys)
        val leases = queue.claim(owner, lease.toMillis(), free, running)
        leases.forEach { claimed ->
            report {
                count(Metric.CLAIMS)
                record(Metric.CLAIM_DELAY, claimed.dueForMillis.toDouble())
            }
            inFlight[claimed.runId] = claimed
            workers.execute { execute(claimed) }
        }
        return leases.size
    }

    private fun heartbeat() {
        inFlight.values.forEach {
            // A failure here only lets the lease run down; the next beat tries again.
            runCatching { queue.heartbeat(it, lease.toMillis()) }
        }
    }

    private class Outcome(
        val status: RunStatus,
        val cause: Throwable? = null,
        val missingNode: String? = null,
        val delay: Duration = Duration.ZERO,
        /** It paused, and a signal kept for the pause has answered it: it can go on at once. */
        val answered: Boolean = false,
    )

    /** The outcome for a run whose next node this graph lacks, or null if it can go on. */
    private fun cannotContinue(latest: Checkpoint?): Outcome? = latest?.nextNodeId()
        ?.takeUnless { graph.canGoTo(it) }
        ?.let { Outcome(RunStatus.RUNNABLE, missingNode = it) }

    private fun execute(held: Lease) {
        val runId = held.runId
        val span = try {
            val shown = runCatching { spanRunId(runId) }.getOrNull()
            telemetry.startSpan(
                Metric.RUN_SPAN,
                listOfNotNull(shown?.let { "run.id" to it }, "epoch" to held.epoch.toString(), "attempt" to held.attempt.toString()).toMap(),
            )
        } catch (e: Exception) {
            Span.NONE
        }
        var ended: RunStatus? = null
        var failure: Throwable? = null
        try {
            val outcome = try {
                try {
                    run(held)
                } catch (e: Exception) {
                    if (e.isTransient()) throw e
                    failed(runId, e)
                }
            } catch (e: Exception) {
                // Only a database or concurrency error gets here: the lease is left to run out.
                abandon(runId, e, span)
                return
            }
            val error = when {
                outcome.cause != null -> describe(outcome.cause)
                outcome.status == RunStatus.FAILED -> "gave up after $maxAttempts claims that did not finish"
                else -> null
            }
            val missing = outcome.missingNode
            val ours = try {
                if (missing == null) {
                    queue.finish(held, if (outcome.answered) RunStatus.RUNNABLE else outcome.status, error, outcome.delay.toMillis())
                } else {
                    queue.handBack(held, handBackDelay.toMillis(), storable("waiting for a runner whose graph has node $missing"))
                }
            } catch (e: Exception) {
                abandon(runId, e, span)
                return
            }
            when {
                !ours -> abandon(runId, outcome.cause, span)
                missing != null -> {
                    report { count(Metric.HANDED_BACK) }
                    ended = outcome.status
                    tell { handedBack(runId, missing) }
                }
                outcome.status == RunStatus.RUNNABLE -> {
                    report { count(Metric.RETRIES) }
                    ended = outcome.status
                    failure = outcome.cause
                    tellNodeFailed(runId, outcome.cause!!)
                    tell { retrying(runId, outcome.delay, thrown(outcome.cause)) }
                }
                else -> {
                    report {
                        count(Metric.RUNS_FINISHED, mapOf("status" to outcome.status.name.lowercase()))
                        record(Metric.LOG_EVENTS, store.nextSeq(runId).toDouble())
                    }
                    ended = outcome.status
                    failure = outcome.cause
                    outcome.cause?.let { tellNodeFailed(runId, it) }
                    tell { finished(runId, outcome.status, outcome.cause?.let(::thrown)) }
                }
            }
        } finally {
            ended?.let { span.set("status", it.name.lowercase()) }
            failure?.let { runCatching { span.fail(forSpan(it)) } }
            runCatching { span.end() }
            // In this order: the run must not be claimed here again until the saver has let go of it.
            saver.forget(runId)
            inFlight.remove(runId)
        }
    }

    private fun run(held: Lease): Outcome {
        if (held.attempt > maxAttempts) return Outcome(RunStatus.FAILED)
        val resumeStart = System.nanoTime()
        // Before claiming, so that a run this graph cannot go on with leaves its log alone.
        cannotContinue(saver.get(config(held.runId)).orElse(null))?.let { return it }
        saver.forget(held.runId)
        val claimed: ClaimedRun = saver.claim(held.runId, held.epoch, owner)
        report { record(Metric.RESUME_TIME, (System.nanoTime() - resumeStart) / 1e6) }
        // Cancelled in the log, though the queue may not say so yet: finish the cancellation.
        if (claimed.cancelled) return Outcome(RunStatus.CANCELLED)
        val latest = claimed.latest
        // Again: an old owner may have written in between.
        cannotContinue(latest)?.let { return it }
        val timer = claimed.timer
        val input = when {
            claimed.finished -> return Outcome(RunStatus.DONE)
            latest == null -> GraphInput.args(saver.submittedInput(held.runId))
            claimed.wakeUpdate != null -> GraphInput.resume(claimed.wakeUpdate!!)
            timer != null -> {
                if (saver.deliverKeptSignal(held.runId)) return ANSWERED
                if (clock.instant() < timer.at) return sleep(timer)
                saver.recordTimerFired(held.runId, timer)
                GraphInput.resume(timer.update)
            }
            pausesAt(latest) -> return pause(held.runId, latest)
            else -> GraphInput.resume(emptyMap())
        }
        val result = graph.invokeSync(input, config(held.runId))
        if (!result.isInterruptionMetadata) return Outcome(RunStatus.DONE)
        val pausedAt = saver.get(config(held.runId)).orElse(null)
        return if (pausedAt == null) Outcome(RunStatus.WAITING) else pause(held.runId, pausedAt)
    }

    /** What to do with a run that has just paused at [checkpoint]. */
    private fun pause(runId: String, checkpoint: Checkpoint): Outcome {
        if (saver.deliverKeptSignal(runId)) return ANSWERED
        val state = graph.stateGraph.stateFactory().apply(checkpoint.state())
        val timer = timers?.timerFor(checkpoint.nextNodeId(), state) ?: return Outcome(RunStatus.WAITING)
        saver.recordTimer(runId, timer)
        return sleep(timer)
    }

    private fun sleep(timer: Timer): Outcome {
        val now = clock.instant()
        // Capped so that a far off time does not overflow: the run just sleeps again.
        val delay = if (timer.at <= now) Duration.ZERO else minOf(Duration.between(now, timer.at), LONGEST_SLEEP)
        // Rounded up: waking a moment early would only put the run back to sleep.
        return Outcome(RunStatus.SLEEPING, delay = delay.plusNanos(999_999))
    }

    /** What to do with a run after [e], which was not a database or concurrency error. */
    private fun failed(runId: String, e: Exception): Outcome {
        // Not held if the run could not be claimed: then there is nothing to count against.
        val before = saver.failures(runId) ?: return Outcome(RunStatus.FAILED, e)
        val chain = generateSequence<Throwable>(e) { it.cause }.take(20).toList()
        val unknown = chain.filterIsInstance<EffectOutcomeUnknown>().firstOrNull()
        if (unknown != null && unknown.pause) {
            report { count(Metric.EFFECTS_UNKNOWN) }
            tell { effectOutcomeUnknown(runId, unknown.node, unknown.key) }
            return Outcome(RunStatus.WAITING, e)
        }
        val node = saver.get(config(runId)).orElse(null)?.nextNodeId()
        val delay = try {
            policyFor(node, chain, unknown != null).delayAfter(before + 1, node, rootCause(e))
                ?.also { require(!it.isNegative) { "negative retry delay" } }
        } catch (broken: Exception) {
            return Outcome(RunStatus.FAILED, broken)
        }
        if (delay != null || before > 0) saver.recordFailure(runId, delay != null, describe(e))
        return if (delay == null) Outcome(RunStatus.FAILED, e) else Outcome(RunStatus.RUNNABLE, e, delay = delay)
    }

    /**
     * A destructive node that failed is retried as its own declaration says, wherever
     * it ran: the failure names it, so that a parallel group or subgraph around it
     * cannot hand it the global policy. An unknown outcome is not retried.
     */
    private fun policyFor(node: String?, chain: List<Throwable>, outcomeUnknown: Boolean): RetryPolicy {
        if (outcomeUnknown) return RetryPolicy.NONE
        val effect = chain.filterIsInstance<EffectFailure>().firstOrNull()?.effect
        if (effect != null) {
            return when (val choice = effect.retry) {
                EffectRetry.Never -> RetryPolicy.NONE
                is EffectRetry.With -> choice.policy
                EffectRetry.SameAsGlobal -> retry
            }
        }
        return node?.let(policies::get) ?: retry
    }

    private fun config(runId: String) =
        RunnableConfig.builder().recursionLimit(stepLimit).emitterExecutor(graphThreads).also(configure).threadId(runId).build()

    private fun pausesAt(checkpoint: Checkpoint): Boolean = checkpoint.nextNodeId() != END &&
        (checkpoint.nextNodeId() in graph.compileConfig.interruptsBefore() ||
            checkpoint.nodeId() in graph.compileConfig.interruptsAfter())

    /**
     * Whether the run was lost, or a database could not be reached, so that the lease is left to
     * run out. Not what a destructive node threw, whatever it is: its [Effect] decides. Nor an SQL
     * error that would be the same the next time, such as a broken constraint: that is a failure.
     */
    private fun Throwable.isTransient(): Boolean {
        val chain = generateSequence(this) { it.cause }.take(20).toList()
        if (chain.any { it is EffectFailure }) return false
        if (chain.any { it is ConcurrencyException }) return true
        val sql = chain.filterIsInstance<SQLException>()
        return sql.isNotEmpty() && sql.none { it.sqlState?.take(2) in LASTING_SQL_ERRORS }
    }

    private fun rootCause(e: Throwable) = generateSequence(e) { it.cause }.take(20).last()

    /**
     * What the node threw, without the wrappers that LangGraph4j, the trace and
     * [effect] put around it. [e] itself if there is nothing else.
     */
    private fun thrown(e: Throwable): Throwable {
        val chain = generateSequence(e) { it.cause }.take(20).toList()
        val traced = chain.indexOfLast { it is TracedFailure }
        // Below the trace's wrapper only the node's own exception and what carried it there.
        return chain.drop(traced + 1).firstOrNull {
            it !is GraphRunnerException && it !is ExecutionException && it !is CompletionException &&
                it !is TracedFailure && it !is EffectFailure
        } ?: e
    }

    private fun tellNodeFailed(runId: String, e: Throwable) {
        val failure = e.tracedFailure() ?: return
        tell { nodeFailed(runId, failure.step.stage, thrown(e)) }
    }

    /** The innermost cause, made fit to store. */
    private fun describe(e: Throwable): String {
        val custom = failureText ?: return storable(rootCause(e).toString())
        return storable(runCatching { custom(rootCause(e)) }.getOrDefault("failed"))
    }

    /** What a span is given: the exception, unless the text to keep was chosen, and then only that. */
    private fun forSpan(cause: Throwable): Throwable =
        if (failureText == null) cause else FailureText(describe(cause))

    /** Encoding and decoding replaces unpaired surrogates. */
    private fun storable(text: String) = String(text.take(2000).toByteArray()).replace("\u0000", "")

    /** The run was left for its lease to run out, or taken by another. */
    private fun abandon(runId: String, cause: Throwable?, span: Span) {
        // Cancelled meanwhile: its worker is rejected on purpose, which is not a loss to report.
        if (runCatching { queue.get(runId)?.status }.getOrNull() == RunStatus.CANCELLED) {
            runCatching { span.set("status", "cancelled") }
            return
        }
        report { count(Metric.ABANDONED) }
        cause?.let { runCatching { span.fail(forSpan(it)) } }
        tell { abandoned(runId, cause) }
    }

    private fun report(event: Telemetry.() -> Unit) {
        runCatching { telemetry.event() }
    }

    private fun tell(event: RunnerListener.() -> Unit) {
        runCatching { listener.event() }
    }

    /**
     * Stops claiming, then waits up to [wait] for the runs in progress. Any still
     * going are left to finish, without heartbeats: their leases expire and
     * another runner may take them.
     */
    public fun close(wait: Duration) {
        synchronized(this) {
            if (closed) return
            closed = true
        }
        poller.shutdown()
        workers.shutdown()
        // Not while runs are going on: their subgraphs still need threads. Idle ones end by themselves.
        if (workers.awaitTermination(wait.toMillis(), TimeUnit.MILLISECONDS)) graphThreads.shutdown()
        heartbeats.shutdown()
    }

    override fun close(): Unit = close(Duration.ofSeconds(30))

    private companion object {
        val LONGEST_SLEEP: Duration = Duration.ofDays(366)
        val ANSWERED = Outcome(RunStatus.WAITING, answered = true)
    }

    private fun daemons(name: String, numbered: Boolean = false): ThreadFactory {
        val count = AtomicInteger()
        return ThreadFactory { task ->
            val suffix = if (numbered) "-${count.incrementAndGet()}" else ""
            Thread(task, "$name-$owner$suffix").apply { isDaemon = true }
        }
    }
}

/** The text chosen for a failure, handed to a span without the message or stack of what was thrown. */
private class FailureText(text: String) : RuntimeException(text, null, false, false)

/**
 * Serves the pair of backlog gauges ([Metric.BACKLOG] and [Metric.BACKLOG_AGE]) from one
 * [RunQueue.backlog] query per collection cycle, while staying fresh if only one gauge is read.
 */
private class PairedBacklog(private val queue: RunQueue) {
    private var snapshot: Backlog? = null
    private var fetchedAtNanos: Long = 0
    private var dueRead: Boolean = true
    private var ageRead: Boolean = true

    @Synchronized
    fun due(): Int {
        val b = current(forDue = true)
        return b.due
    }

    @Synchronized
    fun oldestDueForMillis(): Long {
        val b = current(forDue = false)
        return b.oldestDueForMillis
    }

    private fun current(forDue: Boolean): Backlog {
        val now = System.nanoTime()
        val cached = snapshot
        val alreadyRead = if (forDue) dueRead else ageRead
        if (cached != null && !alreadyRead && now - fetchedAtNanos < MAX_PAIR_GAP_NANOS) {
            if (forDue) dueRead = true else ageRead = true
            return cached
        }
        val fresh = queue.backlog()
        snapshot = fresh
        fetchedAtNanos = now
        dueRead = forDue
        ageRead = !forDue
        return fresh
    }

    private companion object {
        const val MAX_PAIR_GAP_NANOS = 500_000_000L
    }
}
