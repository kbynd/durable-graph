package durable.runner

import durable.HeadReading
import durable.HistoryStore
import durable.Kind
import durable.Lease
import durable.NewEvent
import durable.RunQueue
import durable.RunStatus
import durable.saver.EventLogCheckpointSaver
import durable.saver.SubgraphStart
import durable.saver.Timer
import durable.trace.langgraph4j.addTracing
import durable.trace.langgraph4j.idempotencyKey
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.state.AgentState
import java.sql.SQLException
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals

/** True one time in [n]. */
fun oneIn(n: Int) = ThreadLocalRandom.current().nextInt(n) == 0

/** Fails some appends, some of them after they were committed. */
class ChaosStore(private val log: HistoryStore, private val failures: AtomicInteger) :
    HistoryStore by log, HeadReading by (log as HeadReading) {

    private fun fail(): Nothing {
        failures.incrementAndGet()
        throw SQLException("chaos")
    }

    override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
        // Submitting is left alone: tests submit once.
        if (events.any { it.kind == Kind.RUN_SUBMITTED }) return log.append(runId, expectedNextSeq, events)
        if (oneIn(25)) fail()
        val next = log.append(runId, expectedNextSeq, events)
        if (oneIn(25)) fail()
        return next
    }
}

/** Loses half the heartbeats, and fails some finishes. */
class ChaosQueue(private val queue: RunQueue, private val failures: AtomicInteger) : RunQueue by queue {
    private fun fail(): Nothing {
        failures.incrementAndGet()
        throw SQLException("chaos")
    }

    override fun heartbeat(lease: Lease, leaseMillis: Long): Boolean =
        if (oneIn(2)) fail() else queue.heartbeat(lease, leaseMillis)

    override fun finish(lease: Lease, status: RunStatus, error: String?, delayMillis: Long): Boolean =
        if (oneIn(15)) fail() else queue.finish(lease, status, error, delayMillis)
}

private const val SUB = "sub"

/** A run whose input says so waits at its pause to be woken; the others have a timer. */
const val MANUAL = "manual"

/**
 * A -> (B, C) -> D -> sub (X -> Y) -> E, pausing before D. With [compiled], the
 * subgraph is compiled and has a log of its own; such a graph cannot be traced,
 * so its nodes have no idempotency keys. Otherwise the graph is traced and B and
 * C reuse their results.
 */
fun chaosGraph(
    saver: EventLogCheckpointSaver<AgentState>,
    compiled: Boolean,
    onCall: (Call) -> Unit,
): CompiledGraph<AgentState> {
    // A subgraph's thread id carries its name: calls are counted against the run.
    fun step(name: String) = AsyncNodeActionWithConfig<AgentState> { _, config ->
        val runId = config.threadId().orElse("").substringBefore("_subgraph_")
        onCall(Call(runId, name, config.idempotencyKey().orElse("")))
        CompletableFuture.completedFuture(mapOf<String, Any>(VISITS to listOf(name)))
    }
    val inner = StateGraph<AgentState>(channels, serializer())
    inner.addNode("X", step("X")).addNode("Y", step("Y"))
    inner.addEdge(START, "X").addEdge("X", "Y").addEdge("Y", END)

    val g = StateGraph<AgentState>(channels, serializer())
    g.addNode("A", step("A"))
    fun branch(name: String) = if (compiled) step(name) else saver.reusing(step(name))
    g.addNode("B", branch("B")).addNode("C", branch("C"))
    g.addNode("D", step("D"))
    if (compiled) {
        g.addNode(SUB, inner.compile(CompileConfig.builder().checkpointSaver(saver).build()))
    } else {
        g.addNode(SUB, inner)
    }
    g.addNode("E", step("E"))
    g.addEdge(START, "A").addEdge("A", "B").addEdge("A", "C")
    g.addEdge("B", "D").addEdge("C", "D")
    g.addEdge("D", SUB).addEdge(SUB, "E").addEdge("E", END)
    if (!compiled) g.addTracing()
    return g.compile(CompileConfig.builder().checkpointSaver(saver).interruptBefore("D").build())
}

val chaosTimers = TimerPolicy<AgentState> { _, state ->
    if (state.value<Boolean>(MANUAL).orElse(false)) null
    else Timer(Instant.now().plusMillis(20), mapOf(VISITS to listOf("timer")))
}

val chaosRetry = RetryPolicy.exponential(10_000, Duration.ofMillis(2), max = Duration.ofMillis(20))

fun chaosWorker(
    store: HistoryStore,
    queue: RunQueue,
    lease: Duration,
    owner: String = java.util.UUID.randomUUID().toString(),
    conversations: durable.ConversationRegistry? = null,
    compiled: Boolean,
    onCall: (Call) -> Unit,
) = worker(
    store, queue, lease = lease, maxAttempts = 10_000, owner = owner, retry = chaosRetry, timers = chaosTimers,
    conversations = conversations, subgraphs = if (compiled) mapOf(SUB to SubgraphStart("X")) else emptyMap(),
) { chaosGraph(it, compiled, onCall) }

/**
 * Signals the runs that wait for it, and now and then any other, as a sender that
 * delivers again would. A failure is tried again the next time round.
 */
fun Runner<AgentState>.signalWaiting(queue: RunQueue, runIds: Collection<String>) {
    val statuses = queue.statuses(runIds)
    runIds.filter { isManual(it) && (statuses[it] == RunStatus.WAITING || oneIn(20)) }.forEach {
        try {
            signal(it, "approve-$it", mapOf(VISITS to listOf("signalled")))
        } catch (e: SQLException) {
            // Chaos: the signal may or may not have been recorded.
        }
    }
}

/** The nodes a run's own log has a new checkpoint for, in order. */
fun HistoryStore.steps(runId: String): List<String?> = read(runId)
    .filter { it.kind == Kind.CHECKPOINT_SAVED && it.payload!!.split("\n")[2].isEmpty() }
    .map { it.node }

/** What a run does when nothing goes wrong. */
class Expected(private val steps: List<String?>, private val visits: List<String>) {
    fun check(store: HistoryStore, runId: String, calls: Collection<Call>) {
        // One checkpoint for each step: none missing, none saved twice.
        assertEquals(steps, store.steps(runId), "$runId steps")
        // The branches of a parallel group may be merged in either order.
        assertEquals(visits, store.lastVisits(runId).sorted(), "$runId visits")
        // However often it was delivered, a signal is recorded once.
        assertEquals(if (isManual(runId)) 1 else 0, store.kinds(runId).count { it == Kind.SIGNAL }, "$runId signals")
        val keys = calls.filter { it.runId == runId }.groupBy({ it.node }, { it.key })
        assertEquals(setOf("A", "B", "C", "D", "X", "Y", "E"), keys.keys, "$runId nodes")
        keys.forEach { (node, used) -> assertEquals(1, used.toSet().size, "$runId $node used one key: ${used.toSet()}") }
        // Claims only move forward in a log: a replaced worker never wrote after its successor.
        val epochs = store.read(runId).filter { it.kind == Kind.RUN_CLAIMED }.map { it.payload!!.split("\n")[1].toLong() }
        assertEquals(epochs.sorted(), epochs, "$runId epochs")
    }
}

fun isManual(runId: String) = runId.removePrefix("r").toInt() % 2 == 0

fun chaosInput(runId: String): Map<String, Any> = mapOf(MANUAL to isManual(runId))

/** Runs one run of each kind with nothing going wrong. Keyed by whether it is woken by hand. */
fun expectedRuns(compiled: Boolean): Map<Boolean, Expected> {
    val b = memoryBackend()
    val calls = java.util.concurrent.ConcurrentLinkedQueue<Call>()
    val w = chaosWorker(b.store, b.queue, Duration.ofSeconds(60), compiled = compiled) { calls.add(it) }
    val ids = listOf("r0", "r1")
    w.runner.use { runner ->
        ids.forEach { runner.submit(it, chaosInput(it)) }
        runner.start()
        await("the reference runs") {
            runner.signalWaiting(b.queue, ids)
            ids.all { b.queue.status(it) == RunStatus.DONE }
        }
    }
    return ids.associate { id ->
        isManual(id) to Expected(b.store.steps(id), b.store.lastVisits(id).sorted())
    }.also {
        check(b.store.lastVisits("r0").count { v -> v == "signalled" } == 1)
        check(b.store.lastVisits("r1").count { v -> v == "timer" } == 1)
    }
}
