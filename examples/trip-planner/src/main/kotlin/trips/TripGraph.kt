package trips

import durable.adk.LogSessionService
import durable.context.USER_CONTEXT_KEY
import durable.context.loadUserContext
import durable.runner.Effect
import durable.runner.EffectRetry
import durable.runner.RetryPolicy
import durable.runner.UnknownOutcome
import durable.runner.effect
import durable.saver.EventLogCheckpointSaver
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
import org.bsc.langgraph4j.action.AsyncEdgeAction
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.serializer.std.ObjectStreamStateSerializer
import org.bsc.langgraph4j.state.AgentState
import java.time.Clock
import java.time.Duration
import java.time.LocalDate
import java.util.concurrent.CompletableFuture

/** The pauses: the customer's turn, and a travel agent's approval of a large booking. */
const val LISTEN = "listen"
const val APPROVAL = "agent_approval"

/** What the searches are, so that a change of mind searches only what it touches. */
private val SEARCHES = listOf("flights", "hotels", "activities")

/**
 * Paying must not happen twice. A payment that timed out is tried once more, and then, as the log
 * knows it started and not how it ended, a person finds out before the run goes on.
 */
val PAYMENT = Effect(
    retry = EffectRetry.With(RetryPolicy.exponential(maxAttempts = 2, first = Duration.ofMillis(500))),
    ifOutcomeUnknown = UnknownOutcome.PAUSE,
)

fun AgentState.text(key: String): String? = value<String>(key).orElse(null)

private fun AgentState.strings(key: String): List<String> = value<List<String>>(key).orElse(emptyList())

fun AgentState.brief(): Brief = value<Brief>("brief").orElse(Brief())

fun AgentState.plans(): List<Plan> = value<List<Plan>>("plans").orElse(emptyList())

fun serializer() = ObjectStreamStateSerializer { data -> AgentState(data) }

private fun <T> list(items: Collection<T>): ArrayList<T> = ArrayList(items)

/**
 * ```
 * load_customer -> interpret -> apply --+-> ask -------------------------------+
 *                    ^                  +-> answer --------------------------+ |
 *                    |                  +-> search -> (flights, hotels,      | |
 *                    |                  |             activities) -> compose -> present
 *                    |                  +-> select -> (agent_approval) -> next_booking <-----+
 *                    |                  +-> walk -> END                    |                 |
 *                    |                                                     v                 |
 *                    +------------------ listen <-------(all of the above)  hold -> pay -> settle
 *                                                                          finish -> remember -> END
 * ```
 * Each customer turn is the pause before `listen`, answered by a signal.
 */
fun tripGraph(
    providers: Providers,
    saver: EventLogCheckpointSaver<AgentState>,
    sessions: LogSessionService,
    interpreter: Interpreter,
    clock: Clock,
    /** How long a price holds. */
    quoteFor: Duration,
    /** Bookings of more than this wait for a travel agent. */
    approvalAbove: Int,
): CompiledGraph<AgentState> {
    val g = StateGraph<AgentState>(mapOf(TRACE_KEY to traceChannel()), serializer())

    fun node(body: (AgentState, RunnableConfig) -> Map<String, Any>) =
        AsyncNodeActionWithConfig<AgentState> { state, config ->
            try {
                CompletableFuture.completedFuture(body(state, config))
            } catch (e: Exception) {
                CompletableFuture.failedFuture(e)
            }
        }

    fun AgentState.customer() = text("customer")!!
    fun RunnableConfig.key() = idempotencyKey().orElseThrow()

    // What the shop remembers about this customer, from earlier trips.
    g.addNode("load_customer", loadUserContext<AgentState>(sessions, APP) { state, _ -> state.text("customer") })

    // The model reads the message. A rerun does not ask it again.
    g.addNode("interpret", saver.reusing(node { state, config ->
        if (state.text("event") != "message") return@node emptyMap()
        val brief = state.brief()
        val facts = mapOf(
            TODAY to LocalDate.now(clock).toString(),
            TRIP to brief.describe(),
            MISSING to brief.missing().joinToString().ifEmpty { "nothing" },
            PLANS to state.plans().joinToString(" | ") { it.breakdown(brief) }.ifEmpty { "none yet" },
            LAST_SAID to (state.text("said") ?: "nothing yet"),
        )
        val reading = interpreter.read(state.customer(), config.threadId().orElseThrow(), config.key(), state.text("message").orEmpty(), facts)
        mapOf("reading" to LinkedHashMap(reading))
    }))

    // Rules decide what the reading means. The model never moves the conversation by itself.
    g.addNode("apply", node { state, _ ->
        val context = state.value<Map<String, Any>>(USER_CONTEXT_KEY).orElse(emptyMap())
        val old = state.brief()
        val plans = state.plans()
        when (state.text("event")) {
            "silence" -> return@node mapOf("next" to "walk", "outcome" to "saved")
            "fare-expired" -> return@node if (old.missing().isEmpty()) {
                mapOf(
                    "next" to "search", "stale" to list(SEARCHES), "topic" to "repriced",
                    "reprices" to state.value<Int>("reprices").orElse(0) + 1,
                )
            } else {
                mapOf("next" to "ask")
            }
        }
        val reading = state.value<Map<String, String>>("reading").orElse(emptyMap())
        when (reading["intent"]) {
            "leave" -> return@node mapOf("next" to "walk", "outcome" to "left")
            "pick" -> return@node mapOf("next" to "select", "picks" to reading["picks"].orEmpty())
            "question" -> return@node mapOf("next" to "answer", "topic" to "question")
        }
        val budget = if (reading["cheaper"] != null && plans.isNotEmpty()) plans.minOf { it.price } * 85 / 100
        else reading["budget"]?.toIntOrNull() ?: old.budget
        val new = Brief(
            to = reading["to"] ?: old.to,
            from = reading["from"] ?: old.from ?: context["home"] as? String,
            departs = reading["departs"] ?: old.departs,
            nights = reading["nights"]?.toIntOrNull() ?: old.nights,
            travellers = reading["travellers"]?.toIntOrNull() ?: old.travellers,
            budget = budget,
            wants = reading["wants"]?.split(',')?.let { list(it) } ?: list(old.wants),
        )
        val stale = SEARCHES.filter { kind ->
            val relevant = when (kind) {
                "flights" -> { b: Brief -> listOf(b.to, b.from, b.departs, b.travellers) }
                "hotels" -> { b: Brief -> listOf(b.to, b.nights, b.travellers) }
                else -> { b: Brief -> listOf(b.to, b.wants, b.travellers) }
            }
            plans.isEmpty() || relevant(new) != relevant(old)
        }
        val update = mutableMapOf<String, Any>("brief" to new, "stale" to list(stale), "reprices" to 0)
        update["next"] = when {
            new.missing().isNotEmpty() -> "ask"
            stale.isEmpty() && new == old -> "answer".also { update["topic"] = "unclear" }
            else -> "search"
        }
        update
    })

    g.addNode("ask", node { state, config ->
        val missing = state.brief().missing()
        val text = "To plan this I still need ${missing.joinToString(", ")}."
        providers.send(state.customer(), config.key(), text)
        mapOf("said" to text)
    })

    g.addNode("search", node { _, _ -> emptyMap() })
    // The searches run side by side, and only the ones a change touches. `reusing` keeps the result of
    // the one that succeeded, so a failure of another does not search it again.
    g.addNode("search_flights", saver.reusing(node { state, _ ->
        val b = state.brief()
        if ("flights" !in state.strings("stale")) emptyMap()
        else mapOf("flights" to list(providers.flights(b.from!!, b.to!!)))
    }))
    g.addNode("search_hotels", saver.reusing(node { state, _ ->
        if ("hotels" !in state.strings("stale")) emptyMap()
        else mapOf("hotels" to list(providers.hotels(state.brief().to!!)))
    }))
    g.addNode("search_activities", saver.reusing(node { state, _ ->
        val b = state.brief()
        if ("activities" !in state.strings("stale")) emptyMap()
        else mapOf("activities" to list(providers.activities(b.to!!, b.wants)))
    }))

    // From the offers to up to three plans: the cheapest, one that balances, and the fastest.
    g.addNode("compose", node { state, _ ->
        val b = state.brief()
        val travellers = b.travellers!!
        val flights = state.value<List<Offer>>("flights").orElse(emptyList()).sortedBy { it.price }
        val hotels = state.value<List<Offer>>("hotels").orElse(emptyList()).sortedBy { it.price }
        val activities = state.value<List<Offer>>("activities").orElse(emptyList())
            .map { Offer(it.name, it.price * travellers) }
        val rooms = providers.rooms(travellers)
        val until = clock.millis() + quoteFor.toMillis()
        fun plan(label: String, flight: Offer, hotel: Offer) = Plan(
            "", label, flight, hotel, list(activities),
            flight.price * travellers + hotel.price * b.nights!! * rooms + activities.sumOf { it.price }, until,
        )
        val all = listOf(
            plan("cheapest", flights.first(), hotels.first()),
            plan("balanced", flights.first(), hotels[1]),
            plan("fastest", flights.last(), hotels[1]),
        )
        val within = all.filter { it.price <= b.budget!! }
        val chosen = within.ifEmpty { all.take(1) }
        val numbered = chosen.mapIndexed { i, p -> Plan("P${i + 1}", p.label, p.flight, p.hotel, p.activities, p.price, until) }
        mapOf(
            "plans" to list(numbered), "expiresAt" to until,
            "overBudget" to within.isEmpty(),
        )
    })

    g.addNode("present", node { state, config ->
        val plans = state.plans()
        val head = when {
            state.text("topic") == "repriced" -> "Fares changed while you were away. New prices:"
            state.value<Boolean>("overBudget").orElse(false) -> "Nothing fits your budget; the closest is:"
            else -> "Here ${if (plans.size == 1) "is a plan" else "are ${plans.size} plans"}:"
        }
        val body = plans.joinToString("\n") { it.describe() }
        providers.send(
            state.customer(), config.key(),
            "$head\n$body\nPrices hold for ${quoteFor.toMinutes().coerceAtLeast(1)} min. " +
                "Tell me what to change, or say 'book P1' (or several, like 'book P1 and P3').",
        )
        // The plans themselves are told to the model separately.
        mapOf("topic" to "", "said" to "$head (the plans on offer). Tell me what to change, or say which to book.")
    })

    // The customer's turn. The run pauses before this node, and a signal's update arrives as its state.
    g.addNode(LISTEN, node { _, _ -> emptyMap() })

    g.addNode("answer", node { state, config ->
        val plans = state.plans()
        val text = when (state.text("topic")) {
            "unclear" -> if (plans.isEmpty()) "I did not catch that. Where would you like to go?"
            else "I did not catch that. Say 'book ${plans.first().id}', or tell me what to change."
            "declined" -> "A travel agent could not approve that booking. You can choose another plan or change the trip."
            "question" -> state.value<Map<String, String>>("reading").orElse(emptyMap())["reply"] ?: summary(plans)
            else -> summary(plans)
        }
        providers.send(state.customer(), config.key(), text)
        mapOf("topic" to "", "said" to text)
    })

    g.addNode("select", node { state, _ ->
        val plans = state.plans()
        val picked = state.text("picks").orEmpty().split(',').filter { id -> plans.any { it.id == id } }.distinct()
        if (picked.isEmpty()) return@node mapOf("next" to "answer", "topic" to "unclear")
        val total = picked.sumOf { id -> plans.first { it.id == id }.price }
        mapOf(
            "toBook" to list(picked), "booked" to ArrayList<String>(), "failed" to ArrayList<String>(), "total" to total,
            "next" to if (total > approvalAbove) "approve" else "book",
        )
    })

    g.addNode(APPROVAL, node { state, _ ->
        if (state.text("answer") == "approve") mapOf("next" to "book")
        else mapOf("next" to "answer", "topic" to "declined", "toBook" to ArrayList<String>())
    })

    g.addNode("next_booking", node { state, _ ->
        val rest = state.strings("toBook")
        if (rest.isEmpty()) mapOf("next" to "finish")
        else mapOf("next" to "hold", "current" to rest.first(), "toBook" to list(rest.drop(1)))
    })
    fun AgentState.current() = plans().first { it.id == text("current") }
    g.addNode("hold", node { state, config ->
        val held = providers.hold(config.key(), state.current())
        mapOf("held" to held, "paid" to false, "next" to if (held) "pay" else "settle")
    })
    g.addNode("pay", saver.effect("pay", PAYMENT, node { state, config ->
        providers.charge(config.key(), state.current(), state.customer())
        mapOf("paid" to true)
    }))
    g.addNode("settle", node { state, _ ->
        val id = state.text("current")!!
        val ok = state.value<Boolean>("held").orElse(false) && state.value<Boolean>("paid").orElse(false)
        if (ok) mapOf("booked" to list(state.strings("booked") + id))
        else mapOf("failed" to list(state.strings("failed") + id))
    })

    g.addNode("finish", node { state, config ->
        val plans = state.plans()
        val booked = state.strings("booked").map { id -> plans.first { it.id == id } }
        val lines = booked.map { "Booked ${it.describe()}." } +
            state.strings("failed").map { "Could not book $it: it sold out before we could hold it." }
        providers.send(
            state.customer(), config.key(),
            lines.joinToString("\n") + if (booked.isEmpty()) "\nNothing was charged." else "\nCharged €${booked.sumOf { it.price }} in all.",
        )
        mapOf("outcome" to if (booked.isEmpty()) "none-booked" else "booked")
    })

    g.addNode("walk", node { state, config ->
        providers.send(
            state.customer(), config.key(),
            if (state.text("outcome") == "saved") "I have saved your plans. Write when you want to go on."
            else "No problem. Nothing was booked.",
        )
        emptyMap()
    })

    // Safe to run twice: what is remembered is replaced, not added to.
    g.addNode("remember", node { state, _ ->
        val b = state.brief()
        if (b.from != null) {
            sessions.updateUserState(APP, state.customer()) { current ->
                val likes = (current["likes"] as? List<*>).orEmpty().filterIsInstance<String>()
                mapOf("home" to b.from, "likes" to ArrayList((likes + b.wants).distinct()))
            }
        }
        emptyMap()
    })

    fun route(from: String, vararg to: Pair<String, String>) = g.addConditionalEdges(
        from,
        AsyncEdgeAction<AgentState> { state -> CompletableFuture.completedFuture(state.text("next")!!) },
        mapOf(*to),
    )

    g.addEdge(START, "load_customer").addEdge("load_customer", "interpret").addEdge("interpret", "apply")
    route("apply", "ask" to "ask", "search" to "search", "select" to "select", "answer" to "answer", "walk" to "walk")
    g.addEdge("ask", LISTEN).addEdge("answer", LISTEN).addEdge("present", LISTEN).addEdge(LISTEN, "interpret")
    SEARCHES.forEach { g.addEdge("search", "search_$it").addEdge("search_$it", "compose") }
    g.addEdge("compose", "present")
    route("select", "approve" to APPROVAL, "book" to "next_booking", "answer" to "answer")
    route(APPROVAL, "book" to "next_booking", "answer" to "answer")
    route("next_booking", "hold" to "hold", "finish" to "finish")
    route("hold", "pay" to "pay", "settle" to "settle")
    g.addEdge("pay", "settle").addEdge("settle", "next_booking")
    g.addEdge("finish", "remember").addEdge("remember", END).addEdge("walk", END)

    g.addTracing()
    return g.compile(CompileConfig.builder().checkpointSaver(saver).interruptBefore(LISTEN, APPROVAL).build())
}

/** What the agent says to a question nobody looked up an answer to: where the offer stands. */
private fun summary(plans: List<Plan>) = if (plans.isEmpty()) "I need the trip's details first."
else plans.joinToString("\n") { "${it.describe()}, valid until ${java.time.Instant.ofEpochMilli(it.validUntil)}" } +
    "\nSay 'book P1' to take one."
