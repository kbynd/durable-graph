# durable-graph

Causal trace, durable event log and context layers for [LangGraph4j](https://github.com/langgraph4j/langgraph4j) graphs, in Kotlin. A prototype, not yet a library.

LangGraph4j drives execution. This project plugs in around it:

- **Trace.** Each node run records a step with the ids of its parents, so a failure shows the path that led to it.
- **Event log.** Append-only per run, with optimistic concurrency on `(run_id, seq)`. It is the source of truth.
- **Checkpoint saver (planned).** Rebuilds LangGraph4j checkpoints from the log.
- **Context (planned).** Events carry a `conversational` flag so an ADK `BaseSessionService` adapter can expose only model-relevant events.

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

Requires JDK 17.

```sh
./gradlew build
```

## Status

- `PostgresHistoryStore` is written but untested against a real database.
- `trace-langgraph4j` is tested against LangGraph4j 1.9.10. It is not published. Every node must be traced for parents to be right.
- A checkpoint saver over the event log and an ADK session service exist only as experiments under `spikes/`. There is no runner yet.
