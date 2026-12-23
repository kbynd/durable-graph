package durable.runner

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.ConversationRegistry
import durable.HistoryStore
import durable.InMemoryHistoryStore
import durable.InMemoryRunQueue
import durable.Kind
import durable.RunQueue
import durable.RunStatus
import durable.Telemetry
import durable.postgres.PostgresHistoryStore
import durable.postgres.PostgresRunQueue
import durable.saver.EventLogCheckpointSaver
import durable.saver.SubgraphStart
import durable.testkit.TestPostgres
import durable.trace.langgraph4j.TRACE_KEY
import durable.trace.langgraph4j.addTracing
import durable.trace.langgraph4j.idempotencyKey
import durable.trace.langgraph4j.traceChannel
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.serializer.std.ObjectStreamStateSerializer
import org.bsc.langgraph4j.state.AgentState
import org.bsc.langgraph4j.state.Channel
import org.bsc.langgraph4j.state.Channels
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import javax.sql.DataSource

const val VISITS = "visits"

val channels: Map<String, Channel<*>> =
    mapOf(VISITS to Channels.appender<String> { ArrayList() }, TRACE_KEY to traceChannel())

fun serializer() = ObjectStreamStateSerializer { data -> AgentState(data) }

fun config(runId: String): RunnableConfig = RunnableConfig.builder().threadId(runId).build()

fun AgentState.visits(): List<String> = value<List<String>>(VISITS).orElse(emptyList())

/** One node running: what it saw, and the key it would send with a side effect. */
data class Call(val runId: String, val node: String, val key: String)

/** One worker: its saver, graph and runner, on a shared store and queue. */
class Worker(val saver: EventLogCheckpointSaver<AgentState>, val app: CompiledGraph<AgentState>, val runner: Runner<AgentState>)

class Events : RunnerListener {
    val finished = ConcurrentLinkedQueue<Triple<String, RunStatus, Throwable?>>()
    val abandoned = ConcurrentLinkedQueue<Pair<String, Throwable?>>()
    override fun finished(runId: String, status: RunStatus, cause: Throwable?) {
        finished.add(Triple(runId, status, cause))
    }
    override fun abandoned(runId: String, cause: Throwable?) {
        abandoned.add(runId to cause)
    }
    val retrying = ConcurrentLinkedQueue<Pair<String, Duration>>()
    val retryCauses = ConcurrentLinkedQueue<Throwable>()
    override fun retrying(runId: String, delay: Duration, cause: Throwable) {
        retrying.add(runId to delay)
        retryCauses.add(cause)
    }
    val nodeFailures = ConcurrentLinkedQueue<Pair<String, Throwable>>()
    override fun nodeFailed(runId: String, node: String, cause: Throwable) {
        nodeFailures.add(node to cause)
    }
    val handedBack = ConcurrentLinkedQueue<Pair<String, String>>()
    override fun handedBack(runId: String, node: String) {
        handedBack.add(runId to node)
    }
}

/** Holds a node until the test lets it go. */
class Gate {
    val entered = CountDownLatch(1)
    private val open = CountDownLatch(1)
    fun pass() {
        entered.countDown()
        check(open.await(30, TimeUnit.SECONDS)) { "the gate was never opened" }
    }
    fun open() = open.countDown()
}

/** A -> B -> C, each recording its name. [onCall] runs inside the node. */
fun chain(
    saver: EventLogCheckpointSaver<AgentState>,
    onCall: (Call) -> Unit = {},
    configure: CompileConfig.Builder.() -> Unit = {},
): CompiledGraph<AgentState> {
    val g = StateGraph<AgentState>(channels, serializer())
    listOf("A", "B", "C").forEach { name -> g.addNode(name, saver.reusing(node(name, onCall))) }
    g.addEdge(START, "A").addEdge("A", "B").addEdge("B", "C").addEdge("C", END)
    g.addTracing()
    return g.compile(CompileConfig.builder().checkpointSaver(saver).apply(configure).build())
}

fun node(name: String, onCall: (Call) -> Unit = {}) = AsyncNodeActionWithConfig<AgentState> { _, config ->
    val key = config.idempotencyKey().orElse("")
    onCall(Call(config.threadId().orElse(""), name, key))
    CompletableFuture.completedFuture(mapOf<String, Any>(VISITS to listOf(name)))
}

fun worker(
    store: HistoryStore,
    queue: RunQueue,
    events: RunnerListener = Events(),
    lease: Duration = Duration.ofSeconds(60),
    maxAttempts: Int = 5,
    concurrency: Int = 4,
    owner: String = java.util.UUID.randomUUID().toString(),
    subgraphs: Map<String, SubgraphStart> = emptyMap(),
    configure: (RunnableConfig.Builder) -> Unit = {},
    handBackDelay: Duration = Duration.ofMillis(50),
    retry: RetryPolicy = RetryPolicy.NONE,
    nodeRetry: Map<String, RetryPolicy> = emptyMap(),
    effects: Map<String, Effect> = emptyMap(),
    timers: TimerPolicy<AgentState>? = null,
    clock: Clock = Clock.systemUTC(),
    conversations: ConversationRegistry? = null,
    telemetry: Telemetry = Telemetry.NONE,
    stepLimit: Int = DEFAULT_STEP_LIMIT,
    snapshotEvery: Int = System.getProperty("durable.snapshotEvery")?.toInt() ?: 0,
    graph: (EventLogCheckpointSaver<AgentState>) -> CompiledGraph<AgentState>,
): Worker {
    val saver = EventLogCheckpointSaver(store, serializer(), subgraphs, snapshotEvery)
    val app = graph(saver)
    val settings = RunnerSettings<AgentState>()
    settings.owner = owner
    settings.concurrency = concurrency
    settings.lease = lease
    settings.pollEvery = Duration.ofMillis(10)
    settings.maxAttempts = maxAttempts
    settings.listener = events
    settings.configure = configure
    settings.handBackDelay = handBackDelay
    settings.retry = retry
    settings.nodeRetry = nodeRetry
    settings.effects = effects
    settings.timers = timers
    settings.clock = clock
    settings.conversations = conversations
    settings.telemetry = telemetry
    settings.stepLimit = stepLimit
    val runner = Runner(app, saver, store, queue, settings)
    return Worker(saver, app, runner)
}

fun await(what: String, seconds: Long = 30, condition: () -> Boolean) {
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds)
    while (!condition()) {
        check(System.nanoTime() < deadline) { "timed out waiting for $what" }
        Thread.sleep(10)
    }
}

fun RunQueue.status(runId: String) = get(runId)?.status

fun HistoryStore.kinds(runId: String): List<Kind> = read(runId).map { it.kind }

/** The state a finished or paused run was last saved with, released or not. */
fun HistoryStore.lastVisits(runId: String): List<String> {
    val saver = EventLogCheckpointSaver(this, serializer())
    saver.get(config(runId)).orElse(null)?.let { return AgentState(it.state()).visits() }
    return saver.tag(config(runId), null).map { AgentState(it.checkpoints().first().state()).visits() }.orElseThrow()
}

class Backend(val store: HistoryStore, val queue: RunQueue, val pool: DataSource? = null)

fun memoryBackend() = Backend(InMemoryHistoryStore(), InMemoryRunQueue())

/** A clock that moves only when a test moves it. */
class ManualClock(@Volatile private var now: Instant = Instant.parse("2030-01-01T00:00:00Z")) : Clock() {
    override fun instant(): Instant = now
    override fun getZone(): ZoneId = ZoneOffset.UTC
    override fun withZone(zone: ZoneId): Clock = this
    fun advance(by: Duration) {
        now += by
    }
}

fun postgresBackend(url: String = TestPostgres.newDatabaseUrl()): Backend {
    val pool = HikariDataSource(
        HikariConfig().apply {
            dataSource = TestPostgres.dataSource(url)
            maximumPoolSize = 10
            minimumIdle = 0
            idleTimeout = 10_000
        },
    )
    val store = PostgresHistoryStore(pool).apply { migrate() }
    return Backend(store, PostgresRunQueue(pool), pool)
}
