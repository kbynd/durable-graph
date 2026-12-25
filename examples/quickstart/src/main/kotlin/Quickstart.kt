import durable.runner.Effect
import durable.runner.EffectRetry
import durable.runner.SignalResult
import durable.runner.UnknownOutcome
import durable.runner.effect
import durable.runner.postgres.PostgresRunnerSettings
import durable.runner.postgres.postgresRunner
import durable.saver.EventLogCheckpointSaver
import durable.trace.langgraph4j.idempotencyKey
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig.node_async
import org.bsc.langgraph4j.serializer.std.ObjectStreamStateSerializer
import org.bsc.langgraph4j.state.AgentState
import org.postgresql.ds.PGSimpleDataSource
import java.time.Duration

val STATE = ObjectStreamStateSerializer { AgentState(it) }

// If a worker dies while paying, nobody knows whether the bank got it: ask again, with the same key.
val PAYMENT = Effect(EffectRetry.Never, UnknownOutcome.RETRY_WITH_KEY)

// An ordinary LangGraph4j graph, except that `pay` is declared as an effect.
fun refundGraph(saver: EventLogCheckpointSaver<AgentState>) = StateGraph(STATE)
    .addNode("assess", node_async { state, _ -> mapOf("risk" to if (state.value<Int>("amount").get() > 100) "high" else "low") })
    .addNode("pay", saver.effect("pay", PAYMENT, node_async { _, config -> mapOf("receipt" to bank(config.idempotencyKey().get())) }))
    .addEdge(START, "assess")
    .addEdge("assess", "pay")
    .addEdge("pay", END)

/** Stands in for a bank that is slow to answer, and that pays once for each key. */
fun bank(key: String): String {
    println("paying, key $key")
    Thread.sleep(2000)
    return "receipt for $key"
}

fun main(args: Array<String>) {
    val db = PGSimpleDataSource().apply { setURL(args[0]) }
    val settings = PostgresRunnerSettings<AgentState>()
    settings.interruptBefore = setOf("pay")
    settings.lease = Duration.ofSeconds(3) // how long a dead worker keeps its runs

    postgresRunner(db, STATE, settings) { saver -> refundGraph(saver) }.use { runner ->
        runner.start()
        println("submitted: ${runner.submit("refund-1", mapOf("amount" to 120))}")
        // A person approves. The run may not have paused yet, so try until it takes the answer.
        while (runner.signal("refund-1", "approval-1") == SignalResult.NOT_WAITING) Thread.sleep(100)
        println("done: ${runner.await("refund-1", Duration.ofMinutes(1)).data()["receipt"]}")
    }
}
