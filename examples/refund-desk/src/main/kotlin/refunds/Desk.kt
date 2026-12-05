package refunds

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.Subject
import durable.postgres.PostgresConversationRegistry
import durable.postgres.PostgresHistoryStore
import durable.postgres.PostgresRunQueue
import durable.runner.EffectResolution
import durable.runner.RetryPolicy
import durable.runner.Runner
import durable.runner.RunnerListener
import durable.runner.SignalResult
import durable.runner.TimerPolicy
import durable.saver.EventLogCheckpointSaver
import durable.saver.Timer
import durable.trace.TraceSteps
import durable.trace.langgraph4j.trace
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.state.AgentState
import java.time.Duration
import java.time.Instant
import java.util.UUID

/**
 * Everything put together: this is the one place that knows how the library is
 * set up. A process makes one, and either works as a runner ([runner]`.start()`)
 * or only submits, answers and looks.
 */
class Desk(
    databaseUrl: String,
    knobs: Shop.Knobs = Shop.Knobs(),
    /** How long a manager has before the case goes to a senior one. */
    private val managerHas: Duration = Duration.ofSeconds(System.getenv("MANAGER_SECONDS")?.toLong() ?: 86_400),
    /** How long a silent worker keeps a case. Short, so that killing one is quick to watch. */
    lease: Duration = Duration.ofSeconds(System.getenv("LEASE_SECONDS")?.toLong() ?: 5),
    listener: RunnerListener = object : RunnerListener {},
) : AutoCloseable {
    private val pool = HikariDataSource(
        HikariConfig().apply {
            jdbcUrl = databaseUrl
            maximumPoolSize = 10
            minimumIdle = 0
        },
    )
    val store = PostgresHistoryStore(pool).apply { migrate() }
    private val queue = PostgresRunQueue(pool)
    private val registry = PostgresConversationRegistry(pool)
    val shop = Shop(pool, knobs).apply { migrate() }
    private val saver = EventLogCheckpointSaver(store, serializer())
    private val graph = refundGraph(shop, saver)

    /** When a manager's pause ends by itself. Kept in the log once set. */
    private val timers = TimerPolicy<AgentState> { node, _ ->
        // No answer: the manager's node runs without one, and escalates.
        if (node == MANAGER) Timer(Instant.now() + managerHas) else null
    }

    val runner = Runner(
        graph, saver, store, queue,
        lease = lease,
        pollEvery = Duration.ofMillis(200),
        listener = listener,
        effects = mapOf("pay" to PAYMENT),
        // The checks run as one parallel group, which is retried as one, under the
        // name of the node it fans out from.
        nodeRetry = mapOf("__PARALLEL__(read_order)" to RetryPolicy.exponential(maxAttempts = 4, first = Duration.ofSeconds(1))),
        timers = timers,
        conversations = registry,
    )

    /** Opens a refund case for an order. Opening it again changes nothing. */
    fun open(orderId: String): Boolean {
        val order = shop.order(orderId)
        return runner.submit(caseOf(orderId), mapOf("orderId" to orderId), Subject.known(order.customer))
    }

    /**
     * An answer to a waiting case, from a manager or, once it is escalated, a senior one.
     * [pause] says which, so that a manager's late answer cannot stand in for a senior's.
     */
    fun answer(orderId: String, approve: Boolean, pause: String = MANAGER, signalId: String = UUID.randomUUID().toString()): SignalResult =
        runner.signal(caseOf(orderId), signalId, mapOf("answer" to if (approve) "approve" else "reject"), node = pause)

    /** What happened to a payment whose outcome the desk could not know. */
    fun resolve(orderId: String, paid: Boolean): Boolean {
        val open = runner.unresolvedEffects(caseOf(orderId)).singleOrNull() ?: return false
        val resolution = if (paid) EffectResolution.Done(mapOf("paid" to true)) else EffectResolution.NotDone
        return runner.resolveEffect(caseOf(orderId), open.key, resolution)
    }

    /** The state a case was last saved with, finished or not. */
    fun state(orderId: String): AgentState? {
        val config = RunnableConfig.builder().threadId(caseOf(orderId)).build()
        val live = saver.get(config).orElse(null)
        if (live != null) return AgentState(live.state)
        return saver.tag(config, null).map { AgentState(it.checkpoints().first().state) }.orElse(null)
    }

    /** One line for a person. */
    fun describe(orderId: String): String {
        val info = runner.status(caseOf(orderId)) ?: return "$orderId: no case"
        val unknown = runner.unresolvedEffects(caseOf(orderId))
        val note = when {
            unknown.isNotEmpty() -> "the payment may or may not have happened: check, then `resolve $orderId paid|not-paid`"
            else -> state(orderId)?.text("outcome") ?: info.error.orEmpty()
        }
        return "$orderId: ${info.status}  $note".trimEnd()
    }

    /** The causal trace of the case: what ran, and what led to it. */
    fun trace(orderId: String): String {
        val steps = state(orderId)?.trace().orEmpty()
        return if (steps.isEmpty()) "nothing has run yet" else TraceSteps.render(steps, steps.last().id)
    }

    override fun close() {
        runner.close(Duration.ofSeconds(10))
        pool.close()
    }

    companion object {
        fun caseOf(orderId: String) = "refund-$orderId"
    }
}
