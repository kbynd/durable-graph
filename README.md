# durable-graph

Durable execution, crash recovery, human-in-the-loop pauses, safe side effects and causal tracing for [LangGraph4j](https://github.com/langgraph4j/langgraph4j) graphs on Postgres — for Java 17+ and Kotlin, without a separate workflow server.

Keep your existing LangGraph4j graphs and nodes: `durable-graph` plugs in around them as a fenced append-only event log, checkpoint saver, multi-worker runner and optional context layer.

## Quickstart

A refund that waits for a person, then pays. Kill the program while it pays and start it again: the run goes on where it was, and the bank is asked again with the same key. Its database starts empty.

```kotlin
import durable.runner.Effect
import durable.runner.EffectRetry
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
        // A person approves. If the run has not paused yet, the answer is kept for it.
        runner.signalOrKeep("refund-1", "approval-1", node = "pay")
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

`postgresRunner` creates the tables, traces the graph, compiles it and returns a `Runner`. Start the same program on more machines and they share the runs. The parts it puts together can also be [used one by one](docs/user-guide.md#running-with-several-workers) or [called directly from Java](docs/user-guide.md#using-from-java).

## Why not LangGraph4j's built-in PostgresSaver?

LangGraph4j's own Postgres savers handle single-worker crash/resume, but they do not fence stale workers or distinguish a finished run whose release ack was lost from a never-started run. Under our chaos suite ([spikes/postgres-saver](spikes/postgres-saver/README.md), Postgres 17, 40 runs × 3 repeats):

| Scenario | `PostgresSaver` | `PostgresSaverV2` | `durable-graph` |
| --- | --- | --- | --- |
| Stalled worker writes after another finished the run | **Runs B, C, D again** (second life) | **Runs B, C, D again** (second life) | Stale worker rejected (`ConcurrencyException`); log unchanged |
| Injected write failures, overlapping workers | 3–12 runs begun again; 13–15 diverge | 5–8 runs begun again; 9–14 diverge | **0 begun again; 0 diverge** |

On top of fencing, `durable-graph` adds distributed worker leases, durable timers, idempotent webhooks/signals, explicit destructive-effect journaling (`effect` / `effectTools`), delta checkpoints, S3/file blob offloading and archiving, OpenTelemetry metrics/spans, and GDPR erasure.

## What is in it

LangGraph4j drives execution. This library plugs in around it:

- **Causal trace.** Each node run records a step with the ids of its parents, so a failure shows the path that led to it and supplies deterministic idempotency keys.
- **Event log.** Append-only per run, with optimistic concurrency on `(run_id, seq)`. It is the source of truth.
- **Durable resume.** A per-run-locked checkpoint saver rebuilds LangGraph4j checkpoints from the log (with JEP 290 deserialization allow-listing and optional delta checkpoints), in memory or Postgres, and can skip finished parallel branches.
- **Multi-worker runner.** Workers lease runs from a Postgres queue, fence stale owners with a claim event, support retries with optional jitter, durable timers, idempotent signals (`signal` / `signalOrKeep`), destructive-effect protection, cancellation, rolling graph upgrades, and queue inspection (`counts`, `runs`, `nextNode`, `state`).
- **Storage lifecycle & GDPR deletion.** Record whose each conversation is, offload large payloads or archive quiet runs to files or S3, erase one person's data on request, and clean up old runs by retention period.
- **Optional ADK context layers.** A Postgres-backed Google ADK `BaseSessionService` over the same log (also usable standalone), long-term user context nodes, and managed context compaction for LangGraph4j's stock `AgentExecutor`.

### Core durable execution modules

| Module | What it is |
| --- | --- |
| core (root) | Event log SPI, in-memory store/queue, trace steps, offloading, archiving, erasure. Zero third-party dependencies |
| `trace-langgraph4j` | Causal tracing and idempotency keys for existing graphs |
| `store-postgres` | Event log, run queue and conversation registry in Postgres, with migrations |
| `checkpoint-saver` | Fenced LangGraph4j `BaseCheckpointSaver` over the log (lazy hydration, delta checkpoints, JEP 290 filter) |
| `runner` | Multi-worker runner: leases, retries, timers, signals, destructive effects, cancellation, inspection |
| `runner-postgres` | Sets up a runner on Postgres in one call |
| `agent-tools` | Protects the dangerous tools of LangGraph4j's stock `AgentExecutor` |
| `blob-s3` | Amazon S3 (and S3-compatible) `BlobStore` for payload offloading and archiving |
| `otel` | OpenTelemetry metrics and spans adapter |

### Optional Google ADK context & memory modules

| Module | What it is |
| --- | --- |
| `adk-session` | Google ADK `BaseSessionService` over the event log (works with LangGraph4j or standalone with ADK) |
| `graph-context` | Long-term user context load/save nodes over `LogSessionService` |
| `managed-context` | Compact, fact-accurate context for LangGraph4j's stock agent, backed by ADK compaction |

Other modules (not published): `testkit` (store/queue/blob/cleanup contract suites and embedded Postgres helper), `model-tests` (opt-in real-LLM tests), `examples/` and `spikes/`.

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

- Licensed under [Apache-2.0](LICENSE). Pre-`0.1.0` (`0.1.0-SNAPSHOT`): the build produces signed-ready artifacts (`io.github.kbynd:durable-graph*`, `./gradlew publishAllPublicationsToLocalRepository` to inspect them) with checked public API baselines (`api/*.api`). Tagging `vX.Y.Z` publishes to GitHub Packages; Maven Central publishing is planned next.
- Built for **Java 17+** and **Kotlin 2.2+**, tested on JDK 17 and JDK 21 against LangGraph4j 1.9.10, Google ADK 1.15.0 and Postgres 17 (plus a weekly upstream canary CI job). The ADK tests use a scripted model; [opt-in tests](model-tests/README.md) run against OpenAI and Ollama.
- Every node must be traced for causal parents to be right.

## Examples

- [Quickstart](examples/quickstart/src/main/kotlin/Quickstart.kt) — the crash-and-resume refund flow shown above.
- [Refund desk](examples/refund-desk/README.md) — a worked example with parallel checks, approvals, timers, protected payments, killable workers, large receipts, an ADK agent, managed chat, archiving, erasure and OpenTelemetry metrics.
- [Trip planner](examples/trip-planner/README.md) — a multi-turn customer conversation where each turn is a durable pause answered by a signal, with parallel searches, expiring quotes, multi-item booking loops and human resolution of ambiguous payments.
