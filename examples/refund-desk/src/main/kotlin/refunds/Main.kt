package refunds

import durable.LogErasedException
import durable.Telemetry
import durable.runner.RunnerListener
import durable.RunStatus
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres
import java.io.File
import java.time.Duration
import java.util.Random

private const val DEFAULT_URL = "jdbc:postgresql://localhost:54329/postgres?user=postgres"

private val USAGE = """
    refund desk
      db                          run a local Postgres (leave it running)
      worker                      work on cases (leave it running; start as many as you like)
      open <order> [receipt]      open a refund case: A-100, D-400 (small), B-200 (large), C-300 (flaky check),
                                  A-101, A-102 (more of ana's). `receipt` attaches a large scan
      status <order>              where the case is
      approve <order> [senior]    a manager says yes, or a senior one once it is escalated
      reject <order> [senior]     the same, saying no
      resolve <order> paid|not-paid   say what happened to a payment of unknown outcome
      chat <customer> "<text>" [message id]   say something to the desk, as ana, ben, chi or dee
      voucher <customer> given|not-given      say what happened to a voucher of unknown outcome
      trace <order>               what ran, and what led to it
      vouchers <customer>         the orders a customer has a voucher for
      payments | messages         what the shop saw
      remembered <customer>       what the shop remembers about ana, ben, chi or dee
      archive [seconds]           archive cases quiet that long (default: 30 days)
      forget <customer>           erase everything held about a customer
      expire <seconds>            erase cases quiet that long, as a retention job would
      attach <order>              upload another version of a case's receipt
      storage                     where the data is, and how much
""".trimIndent()

fun main(args: Array<String>) {
    val command = args.firstOrNull()
    if (command == "db") return database()
    val url = System.getenv("REFUNDS_DB") ?: DEFAULT_URL
    if (command == "worker") return worker(url)

    val order = args.getOrNull(1)
    fun order() = requireNotNull(order) { "which order?\n$USAGE" }
    Desk(url).use { desk ->
        when (command) {
            "open" -> try {
                println(if (desk.open(order(), args.getOrNull(2)?.let { scan() })) "opened" else "already open")
            } catch (e: LogErasedException) {
                println("${order()} belonged to a customer who was forgotten: its case cannot be opened again")
            }
            "remembered" -> println(desk.remembered(requireNotNull(order) { "which customer?" }))
            "forget" -> println("erased ${desk.forget(requireNotNull(order) { "which customer?" })} conversations")
            "archive" -> {
                val report = desk.archive(order?.let { Duration.ofSeconds(it.toLong()) } ?: Duration.ofDays(30))
                println("archived ${report.archived}, kept ${report.kept}")
                report.failures.forEach { (id, e) -> println("could not archive $id: ${e.message}") }
            }
            "storage" -> println(desk.storage())
            "attach" -> println(desk.attach(order(), scan()))
            "expire" -> {
                val report = desk.expire(Duration.ofSeconds(requireNotNull(order) { "after how many quiet seconds?" }.toLong()))
                println("erased ${report.erased}, kept ${report.kept}")
                report.failures.forEach { (id, e) -> println("could not erase $id: ${e.message}") }
            }
            "status" -> println(desk.describe(order()))
            "approve", "reject" -> println(
                desk.answer(order(), command == "approve", if (args.getOrNull(2) == "senior") SENIOR else MANAGER),
            )
            "resolve" -> {
                val answer = args.getOrNull(2)
                require(answer == "paid" || answer == "not-paid") { "say paid or not-paid" }
                println(if (desk.resolve(order(), answer == "paid")) "resolved" else "there is nothing to resolve")
            }
            "chat" -> chat(desk, requireNotNull(order) { "who says it?" }, requireNotNull(args.getOrNull(2)) { "what do they say?" }, args.getOrNull(3))
            "voucher" -> {
                val answer = args.getOrNull(2)
                require(answer == "given" || answer == "not-given") { "say given or not-given" }
                println(if (desk.resolveVoucher(requireNotNull(order) { "which customer?" }, answer == "given")) "resolved" else "there is nothing to resolve")
            }
            "vouchers" -> println(desk.shop.vouchers(requireNotNull(order) { "which customer?" }))
            "trace" -> println(desk.trace(order()))
            "payments" -> desk.shop.payments().forEach(::println)
            "messages" -> desk.shop.messages().forEach(::println)
            else -> println(USAGE)
        }
    }
}

/** Says it, and waits for a worker's answer. */
private fun chat(desk: Desk, customer: String, text: String, messageId: String?) {
    val run = if (messageId == null) desk.say(customer, text) else desk.say(customer, text, messageId)
    repeat(300) {
        when (desk.chats.status(run)?.status) {
            RunStatus.DONE -> return println(desk.reply(run))
            RunStatus.WAITING -> return println("nobody knows whether the voucher was given: check, then `voucher $customer given|not-given`")
            RunStatus.FAILED -> return println("no answer: ${desk.chats.status(run)?.error}")
            else -> Thread.sleep(200)
        }
    }
    println("no answer yet. Is a worker running?")
}

/** Stands for a scanned receipt: about 200 KB. */
internal fun scan(seed: Long = 1): ByteArray = ByteArray(200_000).also { Random(seed).nextBytes(it) }

private fun database() {
    val directory = File(System.getenv("REFUNDS_DATA") ?: "build/refunds-db").absoluteFile
    EmbeddedPostgres.builder()
        .setPort(54329)
        .setDataDirectory(directory)
        .setCleanDataDirectory(false)
        .start().use {
            println("Postgres on port 54329, data in $directory. Ctrl-C to stop.")
            Thread.currentThread().join()
        }
}

private fun worker(url: String) {
    val name = ProcessHandle.current().pid()
    val listener = object : RunnerListener {
        override fun finished(runId: String, status: RunStatus, cause: Throwable?) =
            println("worker $name: $runId is now $status${cause?.let { " (${it.message})" }.orEmpty()}")
        override fun nodeFailed(runId: String, node: String, cause: Throwable) =
            println("worker $name: $runId: $node failed: ${cause.message}")
        override fun retrying(runId: String, delay: Duration, cause: Throwable) =
            println("worker $name: $runId will be retried in ${delay.toMillis()} ms")
        override fun effectOutcomeUnknown(runId: String, node: String, key: String) =
            println("worker $name: $runId: nobody knows whether `$node` happened (key $key). A person must resolve it.")
        override fun pollFailed(cause: Throwable) = println("worker $name: cannot look for work (${cause.message})")
    }
    val metrics = System.getenv("METRICS_SECONDS")?.toLong()?.let { Metrics(Duration.ofSeconds(it)) { line -> println("worker $name: $line") } }
    val desk = Desk(url, listener = listener, telemetry = metrics?.telemetry ?: Telemetry.NONE)
    Runtime.getRuntime().addShutdownHook(Thread { desk.close(); metrics?.close() })
    desk.start()
    println("worker $name is working. Ctrl-C to stop, kill -9 $name to crash it.")
    Thread.currentThread().join()
}
