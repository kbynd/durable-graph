package durable.runner

import durable.ConcurrencyException
import durable.HistoryStore
import durable.Lease
import durable.RunInfo
import durable.RunQueue
import durable.RunStatus
import durable.saver.ClaimedRun
import durable.saver.EventLogCheckpointSaver
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.canGoTo
import org.bsc.langgraph4j.checkpoint.Checkpoint
import org.bsc.langgraph4j.state.AgentState
import java.sql.SQLException
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.ThreadFactory
import java.util.concurrent.TimeUnit

/** Told what a [Runner] does. Called on its threads; exceptions are ignored. */
interface RunnerListener {
    /** A run was left [status]. [cause] is why it failed. */
    fun finished(runId: String, status: RunStatus, cause: Throwable?) {}

    /**
     * The runner stopped working on a run without finishing it: another worker has
     * it, or the database failed. It is claimed again once its lease expires.
     */
    fun abandoned(runId: String, cause: Throwable?) {}

    /**
     * The run was left for another runner: it goes on at [node], which this
     * runner's graph does not have.
     */
    fun handedBack(runId: String, node: String) {}

    /** Looking for work failed; the runner will look again. */
    fun pollFailed(cause: Throwable) {}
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
 * **Failures.** A node that throws leaves the run failed, until [wake] retries
 * it. A database or concurrency error leaves the run to be claimed again, up to
 * [maxAttempts] claims.
 *
 * **Pauses.** A run that LangGraph4j interrupts is left waiting until [wake].
 * LangGraph4j does not repeat an `interruptBefore` or `interruptAfter` pause
 * when it resumes, so the runner checks for them itself and a crash cannot skip
 * one. It does not check the pauses of compiled subgraphs.
 */
class Runner<S : AgentState>(
    private val graph: CompiledGraph<S>,
    private val saver: EventLogCheckpointSaver<S>,
    private val store: HistoryStore,
    private val queue: RunQueue,
    val owner: String = UUID.randomUUID().toString(),
    private val concurrency: Int = 4,
    private val lease: Duration = Duration.ofSeconds(30),
    private val pollEvery: Duration = Duration.ofMillis(500),
    private val maxAttempts: Int = 5,
    private val listener: RunnerListener = object : RunnerListener {},
    /** Adds to the config each run executes with, such as a parallel node's executor. The thread id is the run id. */
    private val configure: (RunnableConfig.Builder) -> Unit = {},
    /** How long a run this graph cannot go on with is kept from being claimed again. */
    private val handBackDelay: Duration = lease,
) : AutoCloseable {

    private val inFlight = ConcurrentHashMap<String, Lease>()
    private val workers = Executors.newFixedThreadPool(concurrency, daemons("durable-worker"))
    private val heartbeats = Executors.newSingleThreadScheduledExecutor(daemons("durable-heartbeat"))
    private val poller = Executors.newSingleThreadScheduledExecutor(daemons("durable-poll"))
    private var started = false
    private var closed = false

    init {
        require(graph.compileConfig.checkpointSaver().orElse(null) === saver) {
            "the graph must be compiled with this runner's saver"
        }
        require(concurrency > 0 && maxAttempts > 0) { "concurrency and maxAttempts must be positive" }
        require(lease.toMillis() >= 3) { "the lease is too short to heartbeat" }
        require(!handBackDelay.isNegative) { "handBackDelay cannot be negative" }
        val beat = lease.toMillis() / 3
        heartbeats.scheduleWithFixedDelay(::heartbeat, beat, beat, TimeUnit.MILLISECONDS)
    }

    /**
     * Hands a run to the runners. False if it was already submitted. Calling
     * again with the same id is safe, and finishes a submission that was cut
     * short; the first [input] stands.
     */
    fun submit(runId: String, input: Map<String, Any> = emptyMap()): Boolean {
        saver.submit(runId, input)
        return queue.submit(runId)
    }

    /**
     * Lets a waiting run go on, applying [update] to its state, or retries a
     * failed one, which takes no update. False if the run is neither, including
     * when someone else woke it first.
     */
    fun wake(runId: String, update: Map<String, Any> = emptyMap()): Boolean {
        // Read first: a claim made after the status is read moves the log on, and the append fails.
        val position = store.nextSeq(runId)
        return when (queue.get(runId)?.status) {
            RunStatus.WAITING -> {
                try {
                    saver.recordWake(runId, position, update)
                } catch (e: ConcurrencyException) {
                    return false
                }
                queue.wake(runId)
            }
            RunStatus.FAILED -> {
                require(update.isEmpty()) { "run $runId failed: it is retried as it was, without an update" }
                queue.wake(runId)
            }
            else -> false
        }
    }

    fun status(runId: String): RunInfo? = queue.get(runId)

    /** Looks for work every [pollEvery] until [close]. */
    @Synchronized
    fun start() {
        check(!closed) { "the runner is closed" }
        if (started) return
        started = true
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

    /** Claims as many runs as there are free workers and starts them. Returns how many. */
    @Synchronized
    fun poll(): Int {
        val free = concurrency - inFlight.size
        if (closed || free <= 0) return 0
        // A run still executing here must not be claimed again: the two would share the saver's position.
        // Copied by iterating: Kotlin's toSet() reads the size first, and workers remove runs meanwhile.
        val running = HashSet(inFlight.keys)
        val leases = queue.claim(owner, lease.toMillis(), free, running)
        leases.forEach { claimed ->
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

    private class Outcome(val status: RunStatus, val cause: Throwable? = null, val missingNode: String? = null)

    /** The outcome for a run whose next node this graph lacks, or null if it can go on. */
    private fun cannotContinue(latest: Checkpoint?): Outcome? = latest?.nextNodeId()
        ?.takeUnless { graph.canGoTo(it) }
        ?.let { Outcome(RunStatus.RUNNABLE, missingNode = it) }

    private fun execute(held: Lease) {
        val runId = held.runId
        try {
            val outcome = try {
                run(held)
            } catch (e: Exception) {
                if (e.isTransient()) {
                    tell { abandoned(runId, e) }
                    return
                }
                Outcome(RunStatus.FAILED, e)
            }
            val error = when {
                outcome.status != RunStatus.FAILED -> null
                outcome.cause == null -> "gave up after $maxAttempts claims that did not finish"
                else -> describe(outcome.cause)
            }
            val missing = outcome.missingNode
            val ours = try {
                if (missing == null) {
                    queue.finish(held, outcome.status, error)
                } else {
                    queue.handBack(held, handBackDelay.toMillis(), storable("waiting for a runner whose graph has node $missing"))
                }
            } catch (e: Exception) {
                tell { abandoned(runId, e) }
                return
            }
            when {
                !ours -> tell { abandoned(runId, outcome.cause) }
                missing != null -> tell { handedBack(runId, missing) }
                else -> tell { finished(runId, outcome.status, outcome.cause) }
            }
        } finally {
            // In this order: the run must not be claimed here again until the saver has let go of it.
            saver.forget(runId)
            inFlight.remove(runId)
        }
    }

    private fun run(held: Lease): Outcome {
        if (held.attempt > maxAttempts) return Outcome(RunStatus.FAILED)
        // Before claiming, so that a run this graph cannot go on with leaves its log alone.
        cannotContinue(saver.get(config(held.runId)).orElse(null))?.let { return it }
        saver.forget(held.runId)
        val claimed: ClaimedRun = saver.claim(held.runId, held.epoch, owner)
        val latest = claimed.latest
        // Again: an old owner may have written in between.
        cannotContinue(latest)?.let { return it }
        val input = when {
            claimed.finished -> return Outcome(RunStatus.DONE)
            latest == null -> GraphInput.args(saver.submittedInput(held.runId))
            claimed.wakeUpdate == null && pausesAt(latest) -> return Outcome(RunStatus.WAITING)
            else -> GraphInput.resume(claimed.wakeUpdate.orEmpty())
        }
        val result = graph.invokeSync(input, config(held.runId))
        return Outcome(if (result.isInterruptionMetadata) RunStatus.WAITING else RunStatus.DONE)
    }

    private fun config(runId: String) = RunnableConfig.builder().also(configure).threadId(runId).build()

    private fun pausesAt(checkpoint: Checkpoint): Boolean = checkpoint.nextNodeId() != END &&
        (checkpoint.nextNodeId() in graph.compileConfig.interruptsBefore() ||
            checkpoint.nodeId() in graph.compileConfig.interruptsAfter())

    private fun Throwable.isTransient() =
        generateSequence(this) { it.cause }.take(20).any { it is ConcurrencyException || it is SQLException }

    /** The innermost cause, made fit to store. */
    private fun describe(e: Throwable): String {
        val cause = generateSequence(e) { it.cause }.take(20).last()
        return storable(cause.toString())
    }

    /** Encoding and decoding replaces unpaired surrogates. */
    private fun storable(text: String) = String(text.take(2000).toByteArray()).replace("\u0000", "")

    private fun tell(event: RunnerListener.() -> Unit) {
        runCatching { listener.event() }
    }

    /**
     * Stops claiming, then waits up to [wait] for the runs in progress. Any still
     * going are left to finish, without heartbeats: their leases expire and
     * another runner may take them.
     */
    fun close(wait: Duration) {
        synchronized(this) {
            if (closed) return
            closed = true
        }
        poller.shutdown()
        workers.shutdown()
        workers.awaitTermination(wait.toMillis(), TimeUnit.MILLISECONDS)
        heartbeats.shutdown()
    }

    override fun close() = close(Duration.ofSeconds(30))

    private fun daemons(name: String) = ThreadFactory { task ->
        Thread(task, "$name-$owner").apply { isDaemon = true }
    }
}
