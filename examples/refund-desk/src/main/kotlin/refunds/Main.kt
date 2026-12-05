package refunds

import durable.runner.RunnerListener
import durable.RunStatus
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres
import java.io.File
import java.time.Duration

private const val DEFAULT_URL = "jdbc:postgresql://localhost:54329/postgres?user=postgres"

private val USAGE = """
    refund desk
      db                          run a local Postgres (leave it running)
      worker                      work on cases (leave it running; start as many as you like)
      open <order>                open a refund case: A-100, D-400 (small), B-200 (large), C-300 (flaky check)
      status <order>              where the case is
      approve <order> [senior]    a manager says yes, or a senior one once it is escalated
      reject <order> [senior]     the same, saying no
      resolve <order> paid|not-paid   say what happened to a payment of unknown outcome
      trace <order>               what ran, and what led to it
      payments | messages         what the shop saw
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
            "open" -> println(if (desk.open(order())) "opened" else "already open")
            "status" -> println(desk.describe(order()))
            "approve", "reject" -> println(
                desk.answer(order(), command == "approve", if (args.getOrNull(2) == "senior") SENIOR else MANAGER),
            )
            "resolve" -> {
                val answer = args.getOrNull(2)
                require(answer == "paid" || answer == "not-paid") { "say paid or not-paid" }
                println(if (desk.resolve(order(), answer == "paid")) "resolved" else "there is nothing to resolve")
            }
            "trace" -> println(desk.trace(order()))
            "payments" -> desk.shop.payments().forEach(::println)
            "messages" -> desk.shop.messages().forEach(::println)
            else -> println(USAGE)
        }
    }
}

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
    val desk = Desk(url, listener = listener)
    Runtime.getRuntime().addShutdownHook(Thread { desk.close() })
    desk.runner.start()
    println("worker $name is working. Ctrl-C to stop, kill -9 $name to crash it.")
    Thread.currentThread().join()
}
