# durable-graph

Causal trace, durable event log and context layers for [LangGraph4j](https://github.com/langgraph4j/langgraph4j) graphs, in Kotlin. A prototype, not yet a library.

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

## Example

[A refund desk](examples/refund-desk/README.md): a worked example with parallel checks, approvals, timers, a protected payment, workers you can kill, large receipts, an ADK agent, archiving, erasure and metrics.
