# durable-graph

Cadence-style durable execution for static agent graphs, in Kotlin.

- **Event log is the source of truth.** `WorkflowEvent`s are append-only, per run, with optimistic concurrency on `(run_id, seq)`.
- **Graph is data, so hydration is a fold** (`Hydrator`), not a replay of user code. Snapshots shorten the fold.
- **Trace is free.** Each `NODE_COMPLETED` / `NODE_FAILED` event lists its parents' seqs (adjacency list); `Trace` walks them.
- **Node bodies are activities.** `schedule` -> run with `idempotencyKey` -> `complete` / `fail`.
- **Context layer later.** Events carry a `conversational` flag so an ADK `BaseSessionService` adapter can expose only model-relevant events and let ADK's compaction do summarising.

## Layout
- `Events.kt` event schema, `HistoryStore.kt` SPI, `InMemoryHistoryStore.kt`, `PostgresHistoryStore.kt`
- `Graph.kt` `GraphDef`, `RunState`, `Hydrator`; `DurableRun.kt` driver; `Trace.kt`
- `src/test/kotlin/durable/SelfCheck.kt` dependency-free checks (run `main`)

## Status
- Self-checks pass (compiled with Kotlin 2.0.21).
- `PostgresHistoryStore` is written but untested against a real database.
- Not built with Gradle yet (plugin portal unreachable from the cloud workspace).

## Known gaps
- No conditional routing (a run completes when every node has completed).
- No ADK adapter yet; no timers/retry policy; payloads are plain strings.
