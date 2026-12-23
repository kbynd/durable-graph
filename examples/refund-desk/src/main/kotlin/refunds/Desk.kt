package refunds

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.Subject
import durable.Retention
import durable.LogErasedException
import durable.ErasureListener
import durable.CleanupReport
import java.nio.file.Path
import java.nio.file.Files
import durable.adk.LogSessionService
import durable.Telemetry
import durable.FileBlobStore
import durable.Cleanup
import durable.BlobOffloadingStore
import durable.ArchivingStore
import durable.Archiver
import durable.ArchiveReport
import durable.ArchivePolicy
import durable.postgres.PostgresConversationRegistry
import durable.postgres.PostgresHistoryStore
import durable.postgres.PostgresRunQueue
import durable.runner.EffectResolution
import durable.runner.RetryPolicy
import durable.runner.Runner
import durable.runner.RunnerSettings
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
    private val telemetry: Telemetry = Telemetry.NONE,
    /** Where receipts and archives are kept, if no process has said yet. Every process must see it. */
    filesIfNew: Path = Path.of(System.getenv("REFUNDS_FILES") ?: "build/refunds-files").toAbsolutePath(),
    /** Checkpoints are stored as changes with a whole one this often; 0 stores every one whole. */
    snapshotEvery: Int = System.getenv("SNAPSHOT_EVERY")?.toInt() ?: 10,
) : AutoCloseable {
    private val pool = HikariDataSource(
        HikariConfig().apply {
            jdbcUrl = databaseUrl
            maximumPoolSize = 10
            minimumIdle = 0
        },
    )
    private val log = PostgresHistoryStore(pool, telemetry = telemetry).apply { migrate() }
    private val queue = PostgresRunQueue(pool)
    private val registry = PostgresConversationRegistry(pool)
    val shop = Shop(pool, knobs).apply { migrate() }
    val files: Path = Path.of(shop.setting("files", filesIfNew.toString()))

    // The threshold is low, so that this small example has something to offload.
    // The order matters: archiving sits on the database, and offloading on top of it, so
    // that an archive holds references to the large payloads and not the payloads.
    private val archive = ArchivingStore(log, FileBlobStore(files.resolve("archive")), telemetry = telemetry)
    val store = BlobOffloadingStore(archive, FileBlobStore(files.resolve("payloads")), threshold = 1_000, telemetry = telemetry)

    // Everything below reads and writes through `store`, never through `log`.
    private val sessions = LogSessionService(store, registry)
    // Checkpoints are stored as changes, with a whole one every tenth: the log grows with what a
    // case adds, not with its size times its steps. Rows are then small, so little is offloaded.
    private val saver = EventLogCheckpointSaver(store, serializer(), snapshotEvery = snapshotEvery)
    val attachments = Attachments(pool, files.resolve("attachments")).apply { migrate() }
    private val graph = refundGraph(shop, saver, sessions, Assessor(sessions), attachments)

    /** Deletes what the desk keeps outside the library about a conversation that is erased. */
    private val alsoErase = ErasureListener { attachments.deleteAll(it.logId) }

    /** When a manager's pause ends by itself. Kept in the log once set. */
    private val timers = TimerPolicy<AgentState> { node, _ ->
        // No answer: the manager's node runs without one, and escalates.
        if (node == MANAGER) Timer(Instant.now() + managerHas) else null
    }

    // The settings are named `s`, not set in a block: inside a block, `timers` would mean the
    // runner's own setting and not this class's property of that name.
    val runner = Runner(
        graph, saver, store, queue,
        RunnerSettings<AgentState>().also { s ->
            s.lease = lease
            s.pollEvery = Duration.ofMillis(200)
            s.listener = listener
            s.effects = mapOf("pay" to PAYMENT)
            // The two checks run side by side and are retried together: naming one is enough.
            s.nodeRetry = mapOf("check_fraud" to RetryPolicy.exponential(maxAttempts = 4, first = Duration.ofSeconds(1)))
            s.timers = timers
            s.conversations = registry
            s.telemetry = telemetry
        },
    )

    /**
     * Opens a refund case for an order, with a scanned [receipt] if there is one. Opening it
     * again changes nothing. Everything about the case is recorded under the customer.
     */
    fun open(orderId: String, receipt: ByteArray? = null): Boolean {
        val order = shop.order(orderId)
        val case = caseOf(orderId)
        val subject = Subject.known(order.customer)
        val input = mutableMapOf<String, Any>("orderId" to orderId)
        if (receipt != null) {
            // Whose it is goes on record before anything is stored, so that erasing finds it
            // even if this process stops here.
            registry.register(case, subject, Instant.now())
            // The same key each time, so that opening again uploads nothing new.
            input["receipt"] = attachments.put(case, "$case/receipt", "receipt.txt", receipt)
        }
        return try {
            runner.submit(case, input, subject)
        } catch (e: LogErasedException) {
            attachments.deleteAll(case)
            throw e
        }
    }

    /** Uploads another version of a case's receipt. The case goes on referring to the one it was opened with. */
    fun attach(orderId: String, receipt: ByteArray): String =
        attachments.put(caseOf(orderId), UUID.randomUUID().toString(), "receipt.txt", receipt)

    /** The receipt a case refers to, in the version it was opened with. */
    fun receipt(orderId: String): ByteArray? = state(orderId)?.text("receipt")?.let(attachments::get)

    /**
     * Moves cases that have been quiet for [quiet] to the archive. They can still be looked
     * at, and nothing more can be done with them. A real desk would run this daily.
     */
    fun archive(quiet: Duration): ArchiveReport = Archiver(
        archive, registry, queue, ArchivePolicy(known = quiet),
        // Nothing is held back, so that running it again at once, as someone trying it will, looks again.
        recheck = Duration.ZERO,
    ).run()

    /**
     * Erases everything the desk holds about a customer: cases, archives, the agent's
     * conversations, what was remembered and the receipts. The shop's own tables are the shop's job.
     */
    fun forget(customer: String): Int =
        Cleanup(store, registry, queue, listener = alsoErase).erase(Subject.known(customer))

    /** Erases cases quiet for [quiet], as a retention job would, receipts included. */
    fun expire(quiet: Duration): CleanupReport = Cleanup(
        store, registry, queue, Retention(known = quiet), recheck = Duration.ZERO, listener = alsoErase,
    ).run()

    /** What the shop remembers about a customer. */
    fun remembered(customer: String): Map<String, Any> = sessions.userState(APP, customer)

    /** Where the data is: the log's rows, and the files beside it. */
    fun storage(): String {
        fun count(directory: String): String {
            val root = files.resolve(directory)
            if (!Files.isDirectory(root)) return "0 files"
            Files.walk(root).use { walk ->
                val sizes = walk.filter { Files.isRegularFile(it) }.mapToLong { Files.size(it) }.toArray()
                return "${sizes.size} files, ${sizes.sum()} bytes"
            }
        }
        return "event log: ${shop.logSize()}\nlarge payloads: ${count("payloads")}\narchives: ${count("archive")}\n" +
            "attachments: ${count("attachments")}\nfiles are in $files"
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
