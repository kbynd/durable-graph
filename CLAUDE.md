# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Kotlin library that adds a causal trace, a durable event log and ADK context to **LangGraph4j** graphs.

- Design note: https://claude.ai/artifact/BJWZ5nY8QZBQc2otK5Vkz5
- Feature list and implementation plan (step numbers below refer to it): https://claude.ai/artifact/CWFX8ivfa3L6RSXAzuSsgG

## Commands

Use the wrapper. The toolchain is pinned to JDK 17, which must be installed (no toolchain download is configured).

```sh
./gradlew build                                                   # compile and test
./gradlew test --tests durable.trace.TraceStepsTest               # one class
./gradlew test --tests 'durable.trace.TraceStepsTest.step ids*'   # one test
./gradlew :spikes:langgraph4j:test                                # spike module only
```

No linter is configured.

## Architecture

- **Event log** (`src/main/kotlin/durable/`): `HistoryStore` is an append-only log per run (in-memory and Postgres). `Trace` walks the `parents` seqs on `RUN_STARTED` / `NODE_COMPLETED` / `NODE_FAILED` events. Nothing in `src/main` writes node events yet.
- **In-state trace** (`durable/trace/`): `TraceSteps` builds the `TraceStep`s kept in a graph-state appender channel. `integration/langgraph4j/TracedNodes.kt` wraps node bodies with it and carries failed steps on `TracedFailure`.
- `GraphDef` holds declared edges only: predecessors for the trace, and a topology hash.

### Checkpoint saver (spike) and runner (not built)

`spikes/langgraph4j` holds `EventLogSaver`, a `BaseCheckpointSaver` over `HistoryStore`: each save appends the whole checkpoint, and a fold over the log hydrates it. Its results and limits are in `spikes/langgraph4j/README.md`; read that before building the real module (step 2.4). A runner (phase 3) will claim a whole run with a lease, append a claim event, and resume the graph.

### Invariants

- Seqs are contiguous from 0 per run. `InMemoryHistoryStore.read` relies on this (`fromSeq` is a list index).
- Trace step ids are never reused: `next` numbers from the highest existing id, so `cap` must keep the latest step of every stage (it may exceed `max`).
- The saver never silently re-reads a run it already loaded: it appends at the seq it last saw.
- LangGraph4j node hooks skip parallel branches. Anything that must see each node wraps the action passed to `addNode`.
- Anything stored in graph state must be `Serializable` (default serialiser).
- Changing the stored event shape means bumping `SCHEMA_VERSION` and updating `PostgresHistoryStore` (schema is inline in `createSchema()`).

## Decisions already made

- **LangGraph4j is the only driver**, to improve adoption. Do not build an executor, scheduler of nodes or routing. Features must fit an existing graph without rewriting its nodes.
- **The event log is the source of truth**, reached through our checkpoint saver. Replacing or releasing a checkpoint appends an event; never update or delete.
- Whole state per checkpoint event first; store differences only if the step 2.6 benchmark requires it.
- Store is a small SPI (`HistoryStore`); **Postgres first** (not Cassandra). Concurrency = unique (run_id, seq).
- Core has **no third-party dependencies**: JDBC via `java.sql`; the caller supplies the Postgres driver. LangGraph4j and ADK code goes in separate modules.
- **Do not build summarisation/trimming.** Google ADK owns context compaction; we only expose events through a `BaseSessionService` adapter (events carry a `conversational` flag).
- LLM via **Bedrock in an EU region** using an `eu.` geographic inference profile, through ADK's LangChain4j adapter (unverified combination: spike it).
- Trace steps are `"<stage>#<n>"` strings with parent ids (not numeric indices): parallel LangGraph4j nodes cannot know a position before the reducer merge.

## Status

- Phase 0 done locally; the CI workflow is `.github/workflows/build.yml`.
- `PostgresHistoryStore` never run against a database.
- `integration/langgraph4j/TracedNodes.kt` is **UNVERIFIED**: not in a source set, written from docs, never compiled.
- Known trace gap (step 1.4): with conditional routes or loops, a join can list a parent from a branch that did not run this time.

Steps 1.1 and 1.2 are done (go). Next in phase 1: make `trace-langgraph4j` a module (1.3), then 1.4.
