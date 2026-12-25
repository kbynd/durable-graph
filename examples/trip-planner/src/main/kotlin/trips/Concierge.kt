package trips

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.Cleanup
import durable.Subject
import durable.Telemetry
import durable.postgres.PostgresConversationRegistry
import durable.postgres.PostgresHistoryStore
import durable.postgres.PostgresRunQueue
import durable.runner.EffectResolution
import durable.runner.RetryPolicy
import durable.RunInfo
import durable.runner.Runner
import durable.runner.RunnerListener
import durable.runner.RunnerSettings
import durable.runner.SignalResult
import durable.runner.TimerPolicy
import durable.saver.EventLogCheckpointSaver
import durable.saver.Timer
import durable.adk.LogSessionService
import durable.RunStatus
import durable.trace.TraceSteps
import durable.trace.langgraph4j.trace
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.state.AgentState
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.util.UUID

/**
 * Everything put together: the one place that knows how the library is set up. A process makes
 * one, and either works as a runner ([runner]`.start()`) or only talks to conversations.
 * A conversation is one run, and one customer has one at a time.
 */
class Concierge(
    databaseUrl: String,
    val providers: Providers = Providers(),
    /** How long a price holds. */
    private val quoteFor: Duration = Duration.ofMinutes(30),
    /** How long after the prices were refreshed a silent customer is let go. */
    private val giveUpAfter: Duration = Duration.ofDays(3),
    /** Bookings of more than this wait for a travel agent. */
    approvalAbove: Int = 5_000,
    lease: Duration = Duration.ofSeconds(5),
    listener: RunnerListener = object : RunnerListener {},
    telemetry: Telemetry = Telemetry.NONE,
    model: com.google.adk.models.BaseLlm = ScriptedModel(providers.cities),
    /** Whether the model may look flights, hotels and activities up while it reads. Only a real model can. */
    searchTools: Boolean = false,
    clock: Clock = Clock.systemUTC(),
    snapshotEvery: Int = 10,
) : AutoCloseable {
    private val pool = HikariDataSource(
        HikariConfig().apply {
            jdbcUrl = databaseUrl
            maximumPoolSize = 10
            minimumIdle = 0
        },
    )
    private val store = PostgresHistoryStore(pool, telemetry = telemetry).apply { migrate() }
    private val queue = PostgresRunQueue(pool)
    private val registry = PostgresConversationRegistry(pool)
    private val sessions = LogSessionService(store, registry)

    // The graph keeps `Brief` and `Plan` in state, so the saver is told it may read them back.
    private val saver = EventLogCheckpointSaver(
        store, serializer(), snapshotEvery = snapshotEvery, allowedStateClasses = STATE_CLASSES,
    )
    private val graph = tripGraph(providers, saver, sessions, Interpreter(sessions, model, if (searchTools) SearchTools(providers).tools() else emptyList()), clock, quoteFor, approvalAbove)

    /** When a pause ends by itself: prices expire, and a customer who stays silent is let go. */
    private val timers = TimerPolicy<AgentState> { node, state ->
        val expires = state.value<Long>("expiresAt").orElse(null)
        if (node != LISTEN || expires == null) return@TimerPolicy null
        if (state.value<Int>("reprices").orElse(0) == 0) {
            Timer(Instant.ofEpochMilli(expires), mapOf("event" to "fare-expired"))
        } else {
            Timer(Instant.ofEpochMilli(expires) + giveUpAfter, mapOf("event" to "silence"))
        }
    }

    // The settings are named `s`, not set in a block: inside a block, `timers` would mean the
    // runner's own setting and not this class's property of that name.
    val runner = Runner(
        graph, saver, store, queue,
        RunnerSettings<AgentState>().also { s ->
            s.lease = lease
            s.pollEvery = Duration.ofMillis(100)
            s.listener = listener
            s.effects = mapOf("pay" to PAYMENT)
            // The searches run side by side and are retried together: naming one is enough.
            s.nodeRetry = mapOf("search_hotels" to RetryPolicy.exponential(maxAttempts = 3, first = Duration.ofMillis(200)))
            s.timers = timers
            s.conversations = registry
            s.telemetry = telemetry
            s.clock = clock
        },
    )

    /**
     * Starts the conversation with [customer] about their [trip] (the first, the second...), who
     * has said [message]. Starting again changes nothing.
     */
    fun start(customer: String, message: String, trip: Int = 1): Boolean =
        runner.submit(
            conversationOf(customer, trip),
            mapOf("customer" to customer, "message" to message, "event" to "message"),
            Subject.known(customer),
        )

    /**
     * The customer's next message. [messageId] is what a chat service calls the message's id: the
     * same one again is [SignalResult.DUPLICATE]. A message that arrives while the agent is still
     * working on the last one is tried again for [patience].
     */
    fun say(
        customer: String,
        message: String,
        messageId: String = UUID.randomUUID().toString(),
        patience: Duration = Duration.ofSeconds(10),
        trip: Int = 1,
    ): SignalResult = signal(customer, trip, messageId, mapOf("message" to message, "event" to "message"), LISTEN, patience)

    /** A travel agent's answer to a booking that waits for one. */
    fun approve(customer: String, ok: Boolean, signalId: String = UUID.randomUUID().toString(), trip: Int = 1): SignalResult =
        signal(customer, trip, signalId, mapOf("answer" to if (ok) "approve" else "reject"), APPROVAL, Duration.ofSeconds(10))

    private fun signal(customer: String, trip: Int, id: String, update: Map<String, Any>, node: String, patience: Duration): SignalResult {
        val deadline = System.nanoTime() + patience.toNanos()
        while (true) {
            val result = runner.signal(conversationOf(customer, trip), id, update, node = node)
            // Signals are not kept for later: one that comes before the pause is recorded is refused. The
            // agent may have sent its message a moment before the run says it is waiting, so try again
            // until the run is over or patience runs out.
            val over = runner.status(conversationOf(customer, trip))?.status.let {
                it == null || it == RunStatus.DONE || it == RunStatus.CANCELLED || it == RunStatus.FAILED
            }
            if (result != SignalResult.NOT_WAITING || over || System.nanoTime() > deadline) return result
            Thread.sleep(50)
        }
    }

    /** What happened to a payment whose outcome was unknown, once somebody has found out. */
    fun resolve(customer: String, paid: Boolean, trip: Int = 1): Boolean {
        val open = runner.unresolvedEffects(conversationOf(customer, trip)).singleOrNull() ?: return false
        val resolution = if (paid) EffectResolution.Done(mapOf("paid" to true)) else EffectResolution.NotDone
        return runner.resolveEffect(conversationOf(customer, trip), open.key, resolution)
    }

    fun cancel(customer: String, trip: Int = 1): Boolean = runner.cancel(conversationOf(customer, trip), "the customer withdrew")

    /** Erases everything held about a customer: the conversation, the agent's session and what was remembered. */
    fun forget(customer: String): Int = Cleanup(store, registry, queue).erase(Subject.known(customer))

    /** What is remembered about a customer from earlier trips. */
    fun remembered(customer: String): Map<String, Any> = sessions.userState(APP, customer)

    fun status(customer: String, trip: Int = 1): RunInfo? = runner.status(conversationOf(customer, trip))

    /** The state a conversation was last saved with, finished or not. */
    fun state(customer: String, trip: Int = 1): AgentState? {
        val config = RunnableConfig.builder().threadId(conversationOf(customer, trip)).build()
        val live = saver.get(config).orElse(null)
        if (live != null) return AgentState(live.state)
        return saver.tag(config, null).map { AgentState(it.checkpoints().first().state) }.orElse(null)
    }

    /** One line for a person. */
    fun describe(customer: String, trip: Int = 1): String {
        val info = status(customer, trip) ?: return "$customer: no conversation"
        val unknown = runner.unresolvedEffects(conversationOf(customer, trip))
        val note = when {
            unknown.isNotEmpty() -> "a payment may or may not have happened: check, then `resolve $customer paid|not-paid`"
            else -> state(customer, trip)?.text("outcome") ?: info.error.orEmpty()
        }
        return "$customer: ${info.status}  $note".trimEnd()
    }

    /** The causal trace: what ran, and what led to it. */
    fun trace(customer: String, trip: Int = 1): String {
        val steps = state(customer, trip)?.trace().orEmpty()
        return if (steps.isEmpty()) "nothing has run yet" else TraceSteps.render(steps, steps.last().id)
    }

    override fun close() {
        runner.close(Duration.ofSeconds(10))
        pool.close()
    }

    companion object {
        fun conversationOf(customer: String, trip: Int = 1) = "trip-$customer-$trip"
    }
}
