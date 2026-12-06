package refunds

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
import java.time.Duration
import java.util.concurrent.CompletableFuture

/** Refunds of more than this need a manager. */
const val MANAGER_ABOVE = 100

/** The nodes that pause for a person, by the id a signal names. */
const val MANAGER = "manager_review"
const val SENIOR = "senior_review"

/** A customer who has had this many refunds needs a manager for the next, however small. */
const val FREQUENT = 2

/** The entry of the customer's long-term context that lists what was refunded. */
const val REFUNDED = "refunded"

/**
 * Paying must not happen twice. It is never retried unless the provider said
 * nothing happened, and if a worker dies while paying, a person finds out what
 * happened before the run goes on.
 */
val PAYMENT = Effect(
    retry = EffectRetry.With(RetryPolicy.exponential(maxAttempts = 3, first = Duration.ofSeconds(1))),
    ifOutcomeUnknown = UnknownOutcome.PAUSE,
)

fun AgentState.text(key: String): String? = value<String>(key).orElse(null)

private fun refundedBefore(state: AgentState): List<String> {
    val context = state.value<Map<String, Any>>(USER_CONTEXT_KEY).orElse(emptyMap())
    return (context[REFUNDED] as? List<*>).orEmpty().filterIsInstance<String>()
}

fun serializer() = ObjectStreamStateSerializer { data -> AgentState(data) }

/**
 * ```
 * read_order -> load_customer -> check_policy -\
 *                             -> check_fraud  --> assess -> decide -> pay -> notify -> remember
 *                                                             |        ^        ^
 *                                                             +-> manager_review --> senior_review
 *                                                                          (if no manager answers)
 * ```
 */
fun refundGraph(
    shop: Shop,
    saver: EventLogCheckpointSaver<AgentState>,
    sessions: LogSessionService,
    assessor: Assessor,
    attachments: Attachments,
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

    fun AgentState.order() = shop.order(text("orderId")!!)

    g.addNode("read_order", node { state, _ ->
        val order = state.order()
        mapOf("customer" to order.customer, "amount" to order.amount, "item" to order.item)
    })
    // What the shop remembers about this customer, from earlier cases.
    g.addNode("load_customer", loadUserContext<AgentState>(sessions, APP) { state, _ -> state.text("customer") })
    // The two checks run side by side. `reusing` keeps the result of the one that
    // succeeded, so a failure of the other does not run it again.
    g.addNode("check_policy", saver.reusing(node { state, _ ->
        mapOf("policyOk" to (state.order().amount <= 2_000))
    }))
    g.addNode("check_fraud", saver.reusing(node { state, _ ->
        mapOf("fraudScore" to shop.fraudScore(state.order()))
    }))
    // An agent writes a note for whoever looks at the case. `runOnce` inside means a
    // rerun does not ask the model again.
    g.addNode("assess", saver.reusing(node { state, config ->
        val order = state.order()
        // State holds only the reference. The agent is told about the file, not given it.
        val receipt = state.text("receipt")?.let { attachments.describe(it) } ?: "no receipt"
        val note = assessor.assess(
            order.customer, Desk.caseOf(order.id), config.idempotencyKey().orElseThrow(),
            "Order ${order.id}: ${order.amount} for a ${order.item}, with $receipt.",
        )
        mapOf("note" to note)
    }))
    g.addNode("decide", node { state, _ ->
        // A rule, not the model: what moves money should be predictable.
        val order = state.order()
        val earlier = refundedBefore(state).count { it != order.id }
        val policyOk = state.value<Boolean>("policyOk").orElse(false)
        val verdict = when {
            !policyOk -> "reject"
            order.amount > MANAGER_ABOVE || earlier >= FREQUENT -> "ask"
            else -> "approve"
        }
        mapOf("verdict" to verdict)
    })
    // These run once a manager has answered, or nobody has in time.
    g.addNode(MANAGER, node { state, _ ->
        mapOf("verdict" to (state.text("answer") ?: "escalate"))
    })
    g.addNode(SENIOR, node { state, _ ->
        mapOf("verdict" to (state.text("answer") ?: "reject"))
    })
    g.addNode("pay", saver.effect("pay", PAYMENT, node { state, config ->
        shop.refund(state.order(), config.idempotencyKey().orElseThrow())
        mapOf("paid" to true)
    }))
    g.addNode("notify", saver.reusing(node { state, config ->
        val order = state.order()
        val paid = state.value<Boolean>("paid").orElse(false)
        val body = if (paid) "we refunded ${order.amount} for your ${order.item}" else "we could not refund your ${order.item}"
        shop.message(order.customer, config.idempotencyKey().orElseThrow(), body)
        mapOf("outcome" to if (paid) "refunded" else "rejected")
    }))

    // Safe to run twice: the order is listed once however often this runs.
    g.addNode("remember", node { state, _ ->
        val order = state.order()
        if (state.value<Boolean>("paid").orElse(false)) {
            sessions.updateUserState(APP, order.customer) { current ->
                mapOf(REFUNDED to ArrayList(((current[REFUNDED] as? List<*>).orEmpty() + order.id).distinct()))
            }
        }
        emptyMap()
    })

    fun route(from: String, vararg to: Pair<String, String>) = g.addConditionalEdges(
        from,
        AsyncEdgeAction<AgentState> { state -> CompletableFuture.completedFuture(state.text("verdict")!!) },
        mapOf(*to),
    )

    g.addEdge(START, "read_order")
    g.addEdge("read_order", "load_customer")
    g.addEdge("load_customer", "check_policy").addEdge("load_customer", "check_fraud")
    g.addEdge("check_policy", "assess").addEdge("check_fraud", "assess").addEdge("assess", "decide")
    route("decide", "approve" to "pay", "reject" to "notify", "ask" to MANAGER)
    route(MANAGER, "approve" to "pay", "reject" to "notify", "escalate" to SENIOR)
    route(SENIOR, "approve" to "pay", "reject" to "notify")
    g.addEdge("pay", "notify").addEdge("notify", "remember").addEdge("remember", END)

    g.addTracing()
    return g.compile(CompileConfig.builder().checkpointSaver(saver).interruptBefore(MANAGER, SENIOR).build())
}
