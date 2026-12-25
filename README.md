# durable-graph

Causal trace, durable event log and context layers for [LangGraph4j](https://github.com/langgraph4j/langgraph4j) graphs, in Kotlin. A prototype, not yet a library.

## Quickstart

A refund that waits for a person, then pays. Kill the program while it pays and start it again: the run goes on where it was, and the bank is asked again with the same key. Its database starts empty.

```kotlin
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
```

See it happen, on a throwaway Postgres:

```sh
./gradlew -q :examples:quickstart:run
```

```text
--- first process, killed while it pays
submitted: true
paying, key refund-1/pay#0
--- second process
submitted: false
paying, key refund-1/pay#0
done: receipt for refund-1/pay#0
```

`postgresRunner` creates the tables, traces the graph, compiles it and returns a `Runner`. Start the same program on more machines and they share the runs. The parts it puts together can also be [used one by one](docs/user-guide.md#running-with-several-workers).

## What is in it

LangGraph4j drives execution. This project plugs in around it:

- **Trace.** Each node run records a step with the ids of its parents, so a failure shows the path that led to it.
- **Event log.** Append-only per run, with optimistic concurrency on `(run_id, seq)`. It is the source of truth.
- **Durable resume.** A checkpoint saver rebuilds LangGraph4j checkpoints from the log, in memory or Postgres, and can skip finished parallel branches.
- **Runner.** Workers lease runs from a queue, and a new owner writes a claim event so that the old one's writes are rejected. Failed nodes can be retried later, and pauses can end at a set time. Different versions of a graph can share the queue.
- **Deleting data.** Record whose each conversation is, erase one person's, and clean up old ones on your own retention periods.
- **Context.** An ADK session service over the same log, so ADK compaction works from it. What lasts between a user's conversations can be loaded into a graph.

| Module | What it is |
| --- | --- |
| core (root) | Event log interface, in-memory store, trace steps. No dependencies |
| `trace-langgraph4j` | Tracing for existing graphs |
| `store-postgres` | The event log in Postgres, with migrations |
| `checkpoint-saver` | LangGraph4j checkpoint saver over the log |
| `runner` | Shares runs between workers |
| `runner-postgres` | Sets up a runner on Postgres in one call |
| `agent-tools` | Protects the dangerous tools of LangGraph4j's stock agent |
| `adk-session` | ADK session service over the log |
| `graph-context` | Long-term user context in graphs |
| `managed-context` | Compact, exact context for LangGraph4j's stock agent, over an ADK session |
| `testkit` | Contract tests for stores, queues and cleanup, and a throwaway Postgres |
| `spikes/` | Experiments that informed the modules; not for use |

## Tracing a graph

Add the trace channel to the graph's schema, then call `addTracing()` once the graph is built. Nodes and edges stay as they are.

```kotlin
val graph = StateGraph<MyState>(MySchema + (TRACE_KEY to traceChannel())) { MyState(it) }
// ... addNode and addEdge as usual
graph.addTracing()
val app = graph.compile()
```

Each run's state then holds the trace (`state.trace()`), and `TraceSteps.render` shows the path to any step. Flattened subgraphs are traced; compiled and nested subgraphs are rejected.

The [user guide](docs/user-guide.md) covers setup, reading traces, idempotency keys, limitations and resume behaviour.

## Build

Requires JDK 17. Tests download Postgres binaries and run their own server; no Docker or installed database is needed.

```sh
./gradlew build
```

## Status

- Licensed under [Apache-2.0](LICENSE). Nothing is published yet: the build produces signed-ready artifacts (`io.github.kbynd:durable-graph*`, `./gradlew publishAllPublicationsToLocalRepository` to inspect them) and tagging `vX.Y.Z` publishes to GitHub Packages. Maven Central needs a verified namespace first.
- Tested with LangGraph4j 1.9.10, ADK 1.15.0 and Postgres 17. The ADK tests use a scripted model; [opt-in tests](model-tests/README.md) have run against OpenAI and a local model.
- The runner has been tested on one machine, with no load target.
- Every node must be traced for parents to be right.

## Examples

[The quickstart](examples/quickstart/src/main/kotlin/Quickstart.kt), above.

[A refund desk](examples/refund-desk/README.md): a worked example with parallel checks, approvals, timers, a protected payment, workers you can kill, large receipts, an ADK agent, archiving, erasure and metrics.
