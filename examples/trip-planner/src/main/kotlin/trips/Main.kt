package trips

import durable.runner.RunnerListener
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres
import java.io.File
import java.time.Duration

private val USAGE = """
    trip planner: you are the customer, and sometimes the travel agent
      say <customer> <message...>      start a conversation, or say the next thing in it
      show <customer>                  what the agent has said so far
      status <customer>                where the conversation is
      approve <customer> | reject <customer>     a travel agent decides on a large booking
      resolve <customer> paid|not-paid           say what happened to a payment nobody could confirm
      cancel <customer>                the customer withdraws
      remembered <customer>            what is kept for their next trip
      forget <customer>                erase everything held about them
      trace <customer>                 what ran, and what led to it
      charges                          what the payment provider took
      help | quit

    Try:  say ana I want a trip to Lisbon from Amsterdam departing 2027-05-10 for 5 nights, 2 travellers, budget 3000, we like beach and food
          say ana book P1
    Knobs (environment): TRIPS_MODEL=ollama|openai, TRIPS_MODEL_NAME, TRIPS_TOOLS=0, QUOTE_SECONDS, GIVE_UP_SECONDS, APPROVAL_ABOVE, TIMEOUT_AFTER_CHARGE=P1, SOLD_OUT="central hotel in Lisbon"
""".trimIndent()

fun main() {
    val directory = File(System.getenv("TRIPS_DATA") ?: "build/trips-db").absoluteFile
    EmbeddedPostgres.builder().setDataDirectory(directory).setCleanDataDirectory(false).start().use { postgres ->
        val providers = Providers()
        val (models, modelName) = modelFromEnvironment(providers)
        System.getenv("TIMEOUT_AFTER_CHARGE")?.let { providers.knobs.timeoutAfterCharge += it.split(',') }
        System.getenv("SOLD_OUT")?.let { providers.knobs.soldOut += it.split(',') }
        val listener = object : RunnerListener {
            override fun effectOutcomeUnknown(runId: String, node: String, key: String) =
                println("  [$runId: nobody knows whether `$node` happened. A person must resolve it.]")
            override fun nodeFailed(runId: String, node: String, cause: Throwable) =
                println("  [$runId: $node failed: ${cause.message}]")
        }
        Concierge(
            postgres.getJdbcUrl("postgres", "postgres"), providers,
            quoteFor = Duration.ofSeconds(System.getenv("QUOTE_SECONDS")?.toLong() ?: 1_800),
            giveUpAfter = Duration.ofSeconds(System.getenv("GIVE_UP_SECONDS")?.toLong() ?: 259_200),
            approvalAbove = System.getenv("APPROVAL_ABOVE")?.toInt() ?: 5_000,
            listener = listener,
            models = models,
            searchTools = modelName.startsWith("scripted").not() && System.getenv("TRIPS_TOOLS") != "0",
        ).use { planner ->
            planner.runner.start()
            println("Data in $directory. Model: $modelName. Type help.\n")
            val shown = mutableMapOf<String, Int>()
            fun show(customer: String) {
                Thread.sleep(600)
                val all = providers.messagesTo(customer)
                all.drop(shown[customer] ?: 0).forEach { println("agent> ${it.replace("\n", "\n       ")}") }
                shown[customer] = all.size
            }
            while (true) {
                print("> ")
                val line = readlnOrNull()?.trim() ?: break
                val words = line.split(Regex("\\s+"), limit = 3)
                val customer = words.getOrNull(1)
                try {
                    when (words[0]) {
                        "" -> {}
                        "quit", "exit" -> break
                        "say" -> {
                            val text = words.getOrNull(2) ?: error("say what?")
                            val c = customer!!
                            if (planner.status(c) == null) println(if (planner.start(c, text)) "(started)" else "(not started)")
                            else println("(${planner.say(c, text)})")
                            show(c)
                        }
                        "show" -> show(customer!!)
                        "status" -> println(planner.describe(customer!!))
                        "approve", "reject" -> println(planner.approve(customer!!, words[0] == "approve")).also { show(customer) }
                        "resolve" -> {
                            val answer = words.getOrNull(2)
                            require(answer == "paid" || answer == "not-paid") { "say paid or not-paid" }
                            println(if (planner.resolve(customer!!, answer == "paid")) "resolved" else "there is nothing to resolve")
                            show(customer)
                        }
                        "cancel" -> println(if (planner.cancel(customer!!)) "cancelled" else "nothing to cancel")
                        "remembered" -> println(planner.remembered(customer!!))
                        "forget" -> println("erased ${planner.forget(customer!!)} conversations")
                        "trace" -> println(planner.trace(customer!!))
                        "charges" -> println(providers.charges())
                        else -> println(USAGE)
                    }
                } catch (e: Exception) {
                    println("${e.message ?: e}")
                }
            }
        }
    }
}
