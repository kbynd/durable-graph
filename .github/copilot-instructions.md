# Durable Graph Copilot Instructions

## Build and validation

- Use Gradle from the repository root:
  - `gradle build` - compile main and test sources and run the Gradle test task.
  - `gradle test` - run the configured JUnit Platform test task.
- There is currently no Gradle wrapper (`gradlew`) in the repository.
- The Gradle build requires Kotlin 2.0.21 and Maven Central for dependencies; a reachable plugin portal/repository is required.
- The test source set currently contains dependency-free `main()` checks, not JUnit test classes. `gradle test` may compile them but does not discover them as tests.
- Run a single existing check from the IDE as a Kotlin `main()`:
  - Core lifecycle, concurrency, snapshot, and trace checks: `src/test/kotlin/durable/SelfCheck.kt`
  - LangGraph-style trace-step checks: `src/test/kotlin/durable/trace/TraceCheck.kt`
- The checks can also be compiled and run with `kotlinc`:

  ```bash
  kotlinc $(find src/main/kotlin -name '*.kt') src/test/kotlin/durable/SelfCheck.kt -include-runtime -d /tmp/durable-graph-selfcheck.jar
  java -cp /tmp/durable-graph-selfcheck.jar durable.SelfCheckKt

  kotlinc $(find src/main/kotlin -name '*.kt') src/test/kotlin/durable/trace/TraceCheck.kt -include-runtime -d /tmp/durable-graph-tracecheck.jar
  java -cp /tmp/durable-graph-tracecheck.jar durable.trace.TraceCheckKt
  ```

- No separate lint/format task is configured in `build.gradle.kts`.
- `PostgresHistoryStore` and `integration/langgraph4j/TracedNodes.kt` are not covered by the normal build: the former has no real-database test, and the latter is intentionally outside all Gradle source sets and depends on an unverified LangGraph4j API.

## Architecture

- This is a Kotlin library for durable execution of static agent graphs.
- `WorkflowEvent` and `NewEvent` in `src/main/kotlin/durable/Events.kt` define the append-only event log. `HistoryStore` in `HistoryStore.kt` is the storage SPI; `InMemoryHistoryStore` mirrors its contract for tests and `PostgresHistoryStore` supplies JDBC/Postgres persistence.
- The event log is the source of truth. The `(run_id, seq)` sequence is atomically allocated per run; optimistic concurrency is enforced through `expectedNextSeq` and a unique sequence key.
- `GraphDef` defines static edges and is hashed into the run start event. `Hydrator` rebuilds `RunState` by starting at the latest snapshot and folding later events. State is derived, never independently authoritative.
- `DurableRun` owns transitions: `start` -> `schedule` -> activity execution -> `complete`/`fail`. Node bodies execute outside this class. `idempotencyKey()` uses `runId:node:scheduledSeq` so a restarted worker can keep side effects stable.
- A node becomes ready only after all static predecessors complete and neither the node nor its predecessors leave execution in a failed/scheduled state. The current graph model has no conditional routing or timers/retry policy.
- Completion events record their predecessor sequence numbers. `Trace` follows those `parents` adjacency lists backward to render or inspect causal ancestry.
- `TraceSteps` is a second, LangGraph-oriented trace model for appender-channel state. IDs are `<stage>#<n>`, with the counter per stage and parents derived from the latest predecessor steps, rather than from an array position.
- `TraceStep` failures are carried by `TracedFailure` because a state update may be lost when a framework node throws.

## Repository conventions

- Preserve the split between durable event semantics and execution transport:
  - Node activities belong outside `DurableRun`; the library records scheduling and outcomes.
  - Payload fields are strings. Do not silently introduce structured payload serialization.
  - Treat `HistoryStore` implementations as append-only stores. Keep appends atomic and ordered; assign timestamps/sequence values only in the store.
- Every stored event shape change must update `SCHEMA_VERSION`, event serialization/persistence, and snapshot compatibility. `WorkflowEvent` is immutable once stored.
- When changing graph topology, preserve graph-hash mismatch behavior. A run started with one graph must not hydrate under a different graph hash.
- Snapshot data is a deliberately compact tab-separated `RunState` encoding. Update both `encode()` and `decode()` together and keep snapshot hydration behavior equivalent to a full event fold.
- Keep scheduling and completion parents consistent:
  - `NODE_COMPLETED`/`NODE_FAILED` parents are the predecessor nodes' completion sequence numbers.
  - `TraceStep.parents` are the latest static predecessor step IDs.
- The `conversational` flag distinguishes model-visible events from scheduling/timer noise; do not route unrelated scheduling noise into an ADK-style context adapter.
- Preserve the core library's near-zero dependency approach. The Postgres implementation should use `java.sql`/`javax.sql`; callers supply the JDBC driver/DataSource.
- `DurableRun.complete()` appends `RUN_COMPLETED` only when every graph node is completed. Do not add completion logic elsewhere.
- The LangGraph4j integration is an example/spike, not source-of-truth implementation. If an API is touched, verify it against the pinned LangGraph4j dependency and keep `GraphDef` edges aligned with framework edges.
- Add validation for concurrency, crash recovery, snapshot equivalence, graph mismatch, fan-out/fan-in, and causal traces when changing the core; the existing checks encode these invariants directly.
