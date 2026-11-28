# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Kotlin library: trace, durable event log and context layers for agent graphs (LangGraph4j now, ADK for context).
Design note: https://claude.ai/artifact/BJWZ5nY8QZBQc2otK5Vkz5

## Commands

There is no Gradle wrapper; use the installed `gradle`. Run it on JDK 17: on JDK 26 `compileKotlin` fails with "Inconsistent JVM-target compatibility" (no toolchain is pinned).

```sh
export JAVA_HOME=/usr/local/opt/openjdk@17
gradle assemble testClasses     # compile main and test sources
```

`gradle build` / `gradle test` currently fail at `:test` ("did not discover any tests"): the checks are plain `main()`s, not JUnit tests. Run them directly after compiling (each exits non-zero on failure):

```sh
CP="build/classes/kotlin/main:build/classes/kotlin/test:$(find ~/.gradle/caches -name kotlin-stdlib-2.0.21.jar | head -1)"
$JAVA_HOME/bin/java -cp "$CP" durable.SelfCheckKt          # core, 16 checks
$JAVA_HOME/bin/java -cp "$CP" durable.trace.TraceCheckKt   # trace steps, 10 checks
```

A single check cannot be run on its own. No linter is configured.

## Architecture

Two independent tracing mechanisms share only `GraphDef`:

- **Event log** (`src/main/kotlin/durable/`): `DurableRun` hydrates `RunState`, validates the transition, and appends to a `HistoryStore`. `Trace` walks the `parents` seqs on `RUN_STARTED` / `NODE_COMPLETED` / `NODE_FAILED` events.
- **In-state trace** (`durable/trace/`): `TraceSteps` builds `TraceStep`s kept in a graph-state appender channel, for use without the log. `integration/langgraph4j/TracedNodes.kt` wraps node bodies with it and carries failed steps on `TracedFailure`.

### Invariants that span files

- Every `DurableRun` transition appends at the hydrated `nextSeq`. A concurrent writer causes `ConcurrencyException`; nothing retries it internally, so callers handling parallel nodes must reload and retry.
- Seqs are contiguous from 0 per run. `InMemoryHistoryStore.read` relies on this (`fromSeq` is a list index).
- `RunState` has three representations to keep in step: the fold (`apply`), `encode` and `decode` (snapshot payload). `nextSeq` is deliberately not encoded: `Hydrator` re-reads from the snapshot event's own seq to restore it.
- A new `Kind` needs a branch in `RunState.apply`, and a place in `Trace`'s filter if it is causal.
- The first line of the `RUN_STARTED` payload is `graph:<hash>`. Changing a graph's edges makes existing runs throw `GraphMismatchException`.
- A failed node is excluded from `ready()` but may be passed to `schedule` again (manual retry).
- `complete` appends `RUN_COMPLETED` in the same batch when the last node finishes.
- Node names must not contain tabs or newlines (snapshot encoding).
- Changing the stored event shape means bumping `SCHEMA_VERSION` and updating `PostgresHistoryStore` (schema is inline in `createSchema()`).

## Decisions already made

- Graph is **data** (`GraphDef`), so hydration is a fold over events, not replay of user code.
- Node bodies (LLM/tool calls) are **activities**: schedule -> run with `idempotencyKey` -> complete/fail.
- Store is a small SPI (`HistoryStore`); **Postgres first** (not Cassandra). Concurrency = unique (run_id, seq).
- Core has **no third-party dependencies**: JDBC via `java.sql`; the caller supplies the Postgres driver.
- **Do not build summarisation/trimming.** Google ADK owns context compaction; we only expose events through a `BaseSessionService` adapter (events carry a `conversational` flag).
- LLM via **Bedrock in an EU region** using an `eu.` geographic inference profile, through ADK's LangChain4j adapter (unverified combination: spike it).
- Trace steps are `"<stage>#<n>"` strings with parent ids (not numeric indices): parallel LangGraph4j nodes cannot know a position before the reducer merge.

## Status

- Core and checks compile with Kotlin 2.0.21 under Gradle 9.5.1 / JDK 17, and all checks pass.
- `PostgresHistoryStore` never run against a database.
- `integration/langgraph4j/TracedNodes.kt` is **UNVERIFIED**: not in a source set, written from docs, never compiled.

## Next steps, in order

1. Convert the two self-check mains into kotlin.test/JUnit tests so `gradle build` passes; pin `jvmToolchain(17)`.
2. Move `integration/langgraph4j` into a real module, add `langgraph4j-core`, compile it, fix API drift (check `Channels.appender` / `node_async` signatures for the pinned version).
3. Layer 2: test `PostgresHistoryStore` (Testcontainers), including concurrent appends; add timers table + retry policy; conditional routing in `GraphDef`.
4. Layer 3: Kotlin `BaseSessionService` over the log; confirm ADK compaction events round-trip and that non-conversational events never reach the summariser; replay must reuse recorded summaries.
5. Spike: ADK `LlmAgent` on Bedrock via LangChain4j (tool call + streaming), EU inference profile.

## Known gaps

No conditional routing, timers or retry policy; payloads are plain strings; large payloads should go to S3 with references in the log.
