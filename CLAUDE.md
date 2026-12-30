# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Kotlin library (with Java 17+ interop) that adds durable execution, causal tracing, a Postgres event log and optional Google ADK context layers to **LangGraph4j** graphs.

Modules: core (root), `trace-langgraph4j`, `store-postgres`, `checkpoint-saver`, `runner`, `runner-postgres`, `agent-tools`, `blob-s3`, `otel`, `adk-session`, `graph-context`, `managed-context`, `testkit`, `examples/`, and `spikes/`.

## Commands

Use the wrapper. The toolchain and the Gradle daemon (`gradle/gradle-daemon-jvm.properties`) are pinned to JDK 17, which must be installed (no download is configured). An `IllegalArgumentException` naming a Java version from `compileKotlin` means an older Kotlin daemon on a newer JDK is being reused (an IDE can start one): stop that process.

```sh
./gradlew build                                                   # compile and test
./gradlew test --tests durable.trace.TraceStepsTest               # one class
./gradlew test --tests 'durable.trace.TraceStepsTest.step ids*'   # one test
./gradlew :trace-langgraph4j:test                                 # one module
./gradlew :spikes:langgraph4j:test
./gradlew :spikes:adk:test
./gradlew :runner:test --rerun                                    # includes chaos and kill tests
./gradlew :checkpoint-saver:benchmark                             # report, no pass/fail
./gradlew apiDump                                                # accept an intended public API change
DURABLE_MODEL=ollama ./gradlew :model-tests:test                  # real model, opt-in: model-tests/README.md
```

No linter is configured.

## Architecture

- **Event log** (`src/main/kotlin/durable/`): `HistoryStore` is an append-only log per run (`InMemoryHistoryStore`; `PostgresHistoryStore` in `store-postgres`). `testkit`'s `HistoryStoreContract` is what every store must pass. `WorkflowEvent.parents` on node events is not written by any module yet; the causal trace is the in-state one below.
- **In-state trace** (`durable/trace/`): `TraceSteps` builds the `TraceStep`s kept in graph state. The `trace-langgraph4j` module holds `addTracing()` (traces a built graph, reading predecessors from its own edges), `traced` (wraps one node body against a hand-written `GraphDef`), `tracedWithKey` (also passes the idempotency key, run id plus step id), `traceChannel` (merges by id and caps) and `tracedFailure()` (finds the failed step in a thrown exception).
- `GraphDef` holds declared edges only: predecessors for the trace, and a topology hash.

### Checkpoint saver and sessions

- `checkpoint-saver`: `EventLogCheckpointSaver` implements `BaseCheckpointSaver` directly (not `AbstractCheckpointSaver`, which holds a global lock across all runs) with per-run-family reentrant locks. It appends each checkpoint whole (or as `cp2` deltas with `snapshotEvery`) and folds to rebuild them, stores `NODE_RESULT` and `EFFECT` events, exposes read-only `latestState`/`nextNode`, and starts or releases compiled subgraphs.
- `blob-s3`: `S3BlobStore` implements `BlobStore` over AWS SDK v2 `S3Client` (with optional key prefix and paginated listing).
- `graph-context`: `loadUserContext` and `saveUserContext` nodes over `LogSessionService.userState`, which is ADK's `user:` state. Searchable memory is not built.
- Deletion (core): `ConversationRegistry` says whose each log is (`PostgresConversationRegistry`), `ErasableStore` erases, `Cleanup` applies `Retention`.
- `adk-session`: `LogSessionService`, one log per session plus `adk/app/...` and `adk/user/...` logs for shared state; `runOnce` for graph nodes.
- `runner`: `Runner(graph, saver, store, queue, settings)`: everything optional is a property of `RunnerSettings`, read once at construction (there is no block constructor: inside a block a name that is also a setting would silently mean the setting; set fields on the named object; add a setting there, never a constructor parameter: that keeps the constructor stable; `owner` and `handBackDelay` are nullable so a shared settings object does not share a random owner). `Runner` leases runs from a `RunQueue` (`InMemoryRunQueue`; `PostgresRunQueue`; contract in `testkit`), claims the log through `saver.claim`, and resumes. The queue is mutable scheduling state; checkpoints stay in the log.
- `runner-postgres`: `postgresRunner(db, serializer, settings) { saver -> graph }` builds the store, queue, saver, traced and compiled graph and `Runner`. Its settings are properties of `PostgresRunnerSettings`, which extends `RunnerSettings`; it only wires, so new behaviour belongs in the modules below it. `withTraceChannel` (trace module, in LangGraph4j's package) copies a graph whose schema lacks the channel, and a test fails if LangGraph4j gives graphs a field it does not know.
- `spikes/` are superseded by these modules; their READMEs record how LangGraph4j and ADK behave. `spikes/postgres-saver` compares LangGraph4j's own Postgres savers with ours: its tests print results and assert nothing about theirs.

### Invariants

- Events are never edited; erasure removes a whole log with its subgraph logs and leaves a hashed mark. Every append checks the mark under a lock on the log's family, so an erasure cannot be overtaken.
- Retention is the deployment's: no period is built in, and `Cleanup` erases by age only what is quiet in the log, not pending in the queue, and unchanged since it looked (`erase(ifNextSeq)`). A log not in the queue is also kept while its subject has pending runs. It removes the log first and the registry record last.
- Record an owner before writing a conversation's first event.
- Seqs are contiguous from 0 per run. `InMemoryHistoryStore.read` relies on this (`fromSeq` is a list index).
- Trace step ids are never reused: `next` numbers from the highest existing id, so `cap` must keep the latest step of every stage (it may exceed `max`).
- A parent is a declared predecessor's latest step that nothing has followed. `cap` records that in `followed` before dropping steps, and merging must keep the mark. An untraced node breaks this.
- The saver never silently re-reads a run it already loaded: it appends at the seq it last saw.
- Nothing may make a saver forget a run it may still be executing, or its next load reads afresh and writes after the new owner: `recordWake` leaves the run held, and a released subgraph of a held parent stays held.
- The trace channel is not an appender: it must trim, and it must ignore ids it already holds, because a compiled subgraph returns its whole state.
- A compiled subgraph used as a parallel branch needs `uncappedTraceChannel()`: LangGraph4j treats a trimmed list as a replacement.
- Idempotency keys depend on step ids never repeating in a run: stage names are unique across subgraphs, and a thread id is not reused after release.
- Compiled subgraphs are a resume hazard in LangGraph4j 1.9.10: read "Compiled subgraphs" in `spikes/langgraph4j/README.md`. The supported setups are flattened, or releasing (default) with our saver and a `SubgraphStart`.
- `addTracing` changes the graph's node set through `StateGraph.reduce` and must not wrap compiled subgraph actions (the engine checks their type). A wrapper must keep `InterruptibleAction`.
- A session has its own log: another writer on a run's log would make the checkpoint saver's position stale. Node results are appended through the saver for the same reason.
- Graph versions are not compared. `Runner` hands back a run whose saved next node its graph lacks, before claiming its log and again after; keep both checks. The lookup (`NodeLookup.kt`) sits in LangGraph4j's package.
- A signal is a `SIGNAL` event appended in one batch with its `RUN_WOKEN`, so ids are deduplicated from the log. A wake with no claim after it means the pause is answered: take no other signal, and tell the queue again.
- A kept signal is in a log of its own, `<run>_subgraph_/signals`, because only the worker may append to a run's log while it has it. It counts as delivered once its id is in the run's log. The sender writes it and then calls `queue.nudge`; the worker looks for it and then calls `queue.finish`, which leaves a nudged run runnable instead of paused. Keep both orders: with either swapped, a signal can be missed for ever.
- `nodeRetry` replaces `retry` for the nodes it names, and its keys are checked against the graph at construction: never fall back silently for a node someone meant to protect.
- Cancelling (`Runner.cancel`) writes `RUN_CANCELLED` to the log first (`saver.recordCancel`, from outside, so a worker still going is rejected like a replaced one), then `queue.cancel`; a call that finds only the first done does the second, and a claim that finds the log cancelled ends the run as `CANCELLED`. `CANCELLED` is final: nothing wakes it. A running node cannot be interrupted, so its side effects still happen; `abandon` stays quiet for a run cancelled meanwhile. A new `RunStatus` must be added to the `isPending` of `Cleanup` and `Archiver`.
- What leaves the process or outlives an erasure is the deployment's choice: the span's `run.id` goes through `spanRunId`, and the text stored for a failure (queue `error`, `RUN_FAILED`, span) through `failureText`; both default to the full value. A new attribute or stored text built from run ids, messages or user input needs the same hook. Erasure marks stay an unsalted SHA-256 on purpose: a secret in them would reopen every erased id if lost, so the guide says to use opaque ids.
- Metrics and spans go through `Telemetry` (default does nothing); names and units are in `Metric`. Claim delay is measured from a run's due time, so deliberate delays are not in it (`Lease.dueForMillis`, set by the queue). Reporting must never throw into the library: stores use `metered(...)`, the runner `report { }`. `otel` adapts it to OpenTelemetry.
- `RunQueue.backlog()`, `list(status, limit, after)` and `counts()` are required methods (contract in `testkit`); `Runner` exposes `counts()`, `runs(...)`, `nextNode(...)` and `state(...)` for read-only inspection without touching the saver's ownership cache.
- Public constructors, companion factories and runner methods carry `@JvmOverloads` / `@JvmStatic` / `@JvmField` for Java 17+ callers (`JavaInteropTest.java` in `runner-postgres`). Keep `PostgresHistoryStore`'s `lock(...)` and `writablePosition(...)` as separate SQL statements so `READ COMMITTED` takes its MVCC snapshot after the advisory lock is acquired.
- Large payloads: `BlobOffloadingStore` wraps an `ErasableStore` that is also a `RunCatalog`. It uploads before it appends, so a crash leaves an orphan blob, never a dangling reference; it removes blobs only after a `ConcurrencyException` (any other failure may have committed). A payload that starts with the reference marker is offloaded too, so none is mistaken for a reference. Blob keys are hashes of the run family and the log, and `erase` must delete them (it lists them before erasing the log, and finishes if called again). Every reader of the log must go through the wrapper.
- Archiving: `ArchivingStore` (over an `ArchivableStore`, whose `collapse` swaps a log for one `ARCHIVED` marker in one transaction, exclusive of appends) moves quiet finished logs to a `BlobStore`; `Archiver` chooses them via `ConversationRegistry.claimToArchive` (own hold column, so it does not interfere with `Cleanup`'s `claimQuiet`). Archived logs read as before (`nextSeq` is the original length; only a log of one event is checked for a marker, so the hot path pays nothing), are read-only for ever (`LogArchivedException`, treated like `LogErasedException` where it must not be retried), and `erase` deletes the archive blob. The archive key is deterministic per log so a retried archive replaces its upload. `ArchivingStore` goes under `BlobOffloadingStore`.
- A destructive node (`saver.effect`, `Effect`) writes `EFFECT` events through the held run: `started` before the call, `done` with the update after. A replaced worker fails the first append, so it never calls. A rerun finds done, nothing, or started-only (unknown outcome, decided by `UnknownOutcome`). `Effect` has no defaults, and its retry choice travels with the failure (`EffectFailure`), so a parallel group or subgraph cannot hand it the global policy. Do not give the saver a way to call an effect node without recording.
- What a destructive node threw (`EffectFailure`) is never taken for a fault of the log's database, whatever it is, and neither is an SQL error of a lasting class (`LASTING_SQL_ERRORS`): `Runner.isTransient`. A failed append inside `effect` is not wrapped in `EffectFailure`, so it still leaves the lease to run out.
- `agent-tools` puts `saver.effect` around single tools of the stock `AgentExecutor`, whose tools run in a conditional edge that `effect`, `reusing` and `addTracing` do not reach. Its key holds the message count and the call's index, not only the model's call id, which some models repeat. A protected tool's error must never reach the model as text: it would ask for the work again.
- `managed-context` lets ADK's compactor do the summarising and only chooses what the stock agent's model is given. Graph state owns messages and facts, the ADK session the summary and memory; what is read from the session never goes back into `messages`. The record of facts goes right before the message to answer, never at the top: models believe the later of two values (measured; `ManagedContextModelTest`). Facts are looked up (`lookUpFacts`) after the compactor, which can take seconds, and a name not listed in `facts` is refused. Messages are compared with their copies by what they say (`said()`), not by ids or attributes, which the default serializer loses. A reply is copied to the session before the checkpoint that holds it, so a rerun must look there before it asks the model. Changed messages mean a new session, named by the old one (`durable.replacedBy`) only once it is complete.
- Timers and retry counts live in the log (`TIMER_SET`, `TIMER_FIRED`, `RUN_FAILED`); the queue only holds when a run is next due. A fired timer is a wake, a new timer drops the earlier wake, and a saved or released checkpoint restarts the retry count.
- The saver's methods for a claimed run (`recordTimer`, `recordFailure`) never reload a run it gave up.
- Pass LangGraph4j a shared `emitterExecutor` (the runner does): without one, 1.9.10 starts a thread pool per invocation and tests with many runs exhaust the process's threads.
- A claim's epoch comes from the queue and only grows; `claim` refuses one older than the log holds, and claims subgraph logs too.
- A runner never claims a run it is still executing, and calls `saver.forget` before removing it from that set.
- Resume skips `interruptBefore`/`interruptAfter` in LangGraph4j 1.9.10, so `Runner` checks the latest checkpoint for a pause before resuming.
- `reusing` records only if the saver still holds the run it held when the node started: a parallel branch can outlive its run.
- Node results count only until the next checkpoint save or release; the fold and the saver's cache must both clear them.
- A subgraph's checkpoints are released *before* the parent's next checkpoint is appended, so a crash between them reruns the subgraph and never resumes a finished pass.
- Checkpoint states are lazy (`LazyState`) and the saver loads event heads (`HeadReading`): nothing on the resume or release path may touch an older checkpoint's state.
- Released Postgres migrations are never edited; add one to `PostgresSchema`. Stores refuse NUL and unpaired surrogates (`requireStorable`).
- `Event.fromJson` reads ADK's removed-state marker back as a string; a session service must turn it into `State.REMOVED`.
- ADK 1.15.0 needs Kotlin 2.2 libraries, so the compiler cannot go below 2.2. Do not add `-Xskip-metadata-version-check`.
- LangGraph4j node hooks skip parallel branches. Anything that must see each node wraps the action passed to `addNode`.
- Anything stored in graph state must be `Serializable` (default serialiser). The saver reads state through a JEP 290 allow-list (`allowedStateClasses` plus a built-in list of plain value types), because the log is trusted input and Java serialization creates whatever it names. Keep the built-in list narrow: no `durable.**` or `org.bsc.langgraph4j.**`. A new kind of value that graph states hold needs a test in `UntrustedStateTest`.
- Changing the stored event shape means bumping `SCHEMA_VERSION` and adding a migration. Payload formats carry their own version (`cp1`, `res1`, `in1`, `claim1`, `wake1`, `timer1`, `fail1`, `sig1`, `cancel1`).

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

- Phase 0 done. CI is `.github/workflows/build.yml`: `build` (JDK 17, `./gradlew build`, so tests, `deltaTest` and `apiCheck`), `jdk21` (`check -PtestJdk=21`: compiled for 17, tests run on 21) and `canary` (weekly and on request: newest LangGraph4j and ADK from Maven Central through `-Planggraph4jVersion`/`-PadkVersion`; it never gates a pull request, a red one means fix before users upgrade).
- Phase 1: steps 1.1 to 1.7 done. Left: Bedrock spike (1.8, needs AWS). Publishing (1.9) is set up but unreleased: LICENSE (Apache-2.0), `maven-publish` and `signing` for core and the modules listed in the root `build.gradle.kts` (not testkit, spikes, examples), `release.yml` on a `v*` tag to GitHub Packages. `explicitApi()` is strict for core and every published module: a new public declaration must say `public` and give its types. Rule: start narrower, since public can be widened later but not taken back. A helper that only sibling modules need is `@InternalDurableApi` (opt-in, no stability promise; our own modules opt in through the root build); something nothing outside its module uses is `internal`. The saver's methods for the runner (`claim`, `record*`, `signalPoint`, `effectState`, ...) are `@InternalDurableApi`; the user-facing saver API is `reusing`, `effect`, `forget` and `SubgraphStart`. Rule for the review: start narrower, since public can be widened later but not taken back. A helper that only sibling modules need is `@InternalDurableApi` (opt-in, no stability promise; our own modules opt in through the root build); something nothing uses is `internal`. The public API is a checked baseline (`api/*.api` in core and each published module, from binary-compatibility-validator): `build` runs `apiCheck` and fails on any difference, so an API change is a deliberate `apiDump` and its diff is reviewed as one. `@InternalDurableApi` declarations are left out of it. Result and settings types are ordinary classes with hand-written `equals`, `hashCode` and `toString`, not `data class`es (a data class exposes `copy` and `componentN`, so a new field breaks callers): to add a field, append it with a default and keep the old constructor; only `NewEvent`, `Subject` and `TraceStep` stay data classes. `Retention` and `ArchivePolicy` change one field with `withX(...)`. A Kotlin-private `const val` in a companion is still a public JVM field and shows up there: keep such constants file-private. Not done: Central, a signing key.
- Phase 2 and steps 4.1, 4.2 done, except that no load target exists for 2.6. Resume reads event heads and decodes only the state it uses; it still grows with the number of events.
- Phase 3 is done, with 3.6 as hand-back rather than refusal. Signals (3.5) are `Runner.signal`; `signal` refuses early ones and `signalOrKeep` keeps them. The chaos test (3.7) is `ChaosTest`, `FullChaosTest`, `RandomKillTest` and `KilledAgentTest` in `runner`; a compiled subgraph cannot be traced, so it runs as its own variant.
- Deleting user data is built (erase and cleanup). Open: whether erased data must leave backups at once, and whether any records must survive a request.
- `examples/quickstart` is the program the README starts with: `QuickstartTest` fails unless the README shows it exactly, and kills it mid-payment.
- `examples/refund-desk` is a worked example whose tests tell the README's story, with a real worker process killed mid-payment. Keep the README and the tests in step.
- `examples/trip-planner` is a second one, for a conversation: each customer turn is a pause answered by a signal, a model reads and rules decide, several chosen plans are booked in a loop, and a payment that timed out is left to a person. Same rule for its README and tests.
- `nodeRetry` keys are resolved to the id a checkpoint saves: a parallel branch to its group (`parallelGroups()` in `NodeLookup.kt`), refusing different policies in one group. Listeners get what the node threw (`Runner.thrown`), not LangGraph4j's or the trace's wrappers; `nodeFailed` names the node. The retry policy is still given the innermost cause.
- `Cleanup` tells an `ErasureListener` after the logs are erased and before the queue row and registry record go, so a failure is retried and nothing external is deleted for a conversation that is kept. Attachments are an application concern (see the refund desk), not a library feature.
- `EventLogCheckpointSaver(snapshotEvery = N)` stores checkpoints as changes (payload format `cp2`: replaced entries, items appended to lists, removed keys) with a whole `cp1` every Nth, and also whole when most entries are replaced. Both formats are always read. `same()` trusts only strings, numbers, booleans, chars, enums, trace steps and lists/maps of those: never widen it to classes whose `equals` is unknown. Depths are tracked per held run. The `deltaTest` task of `checkpoint-saver` and `runner` reruns their tests with `durable.snapshotEvery=3`; tests that assert a resume decodes exactly one state branch on `snapshotEvery`.
