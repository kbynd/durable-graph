# durable-graph

Causal trace, durable event log and context layers for [LangGraph4j](https://github.com/langgraph4j/langgraph4j) graphs, in Kotlin. A prototype, not yet a library.

LangGraph4j drives execution. This project plugs in around it:

- **Trace.** Each node run records a step with the ids of its parents, so a failure shows the path that led to it.
- **Event log.** Append-only per run, with optimistic concurrency on `(run_id, seq)`. It is the source of truth.
- **Checkpoint saver (planned).** Rebuilds LangGraph4j checkpoints from the log.
- **Context (planned).** Events carry a `conversational` flag so an ADK `BaseSessionService` adapter can expose only model-relevant events.

## Build

Requires JDK 17.

```sh
./gradlew build
```

## Status

- `PostgresHistoryStore` is written but untested against a real database.
- `trace-langgraph4j` is tested against LangGraph4j 1.9.10. It is not published. Every node must be traced for parents to be right.
- No checkpoint saver, runner or ADK adapter yet.
