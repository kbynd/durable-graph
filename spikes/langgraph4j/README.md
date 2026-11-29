# Spike results: LangGraph4j 1.9.10 resume (1.1) and event log saver (1.2)

**Go.** A `BaseCheckpointSaver` over `HistoryStore` resumes graphs from the log alone, with a limit on compiled subgraphs. Five findings change later steps.

Run with `./gradlew :spikes:langgraph4j:test`.

## When checkpoints are saved, and what reruns

Graph `A -> (B, C) -> D`. The child JVM is killed with `halt` inside a node, then a new process resumes. Results were the same for LangGraph4j's `FileSystemSaver` and for `EventLogSaver`.

A checkpoint is saved after the entry edge is resolved, then after each node returns. A parallel group counts as one node.

| Killed in | Branch threads | Finished before the kill | Ran again on resume |
| --- | --- | --- | --- |
| A | none | nothing | A, B, C, D |
| C | none | A, B | **B**, C, D |
| B | 2 | A, C | **C**, B, D |
| D | none | A, B, C | D |

Without an executor registered for the fan-out node, branches run one after another.

## Saver behaviour (in-memory store; the kill test also uses a file store)

| Case | Result |
| --- | --- |
| Interrupt, then resume with a new saver instance | Works |
| `id`, state, node, next node and saved-at after hydration | Equal to what was saved |
| `updateState` on an interrupted run | Survives a new instance; replacement is a new event |
| Release | Run no longer resumes; all events remain |
| Flattened subgraph | Resumes inside the subgraph |
| Compiled subgraph with its own saver, stopped inside it | Resumes; its checkpoints go under thread id `<run>_<subgraph id>` |
| Compiled subgraph, other stop points | See [Compiled subgraphs](#compiled-subgraphs) |
| Stale instance after another has written | Rejected, and stays rejected |
| Stale instance after another has only read | **Still accepted** |

## Findings

1. **Hooks do not reach parallel branches.** A global wrap hook sees `__PARALLEL__(A)`, not B or C. A hook registered for B is accepted and never called. The trace (1.4) and branch result reuse (2.5) must wrap the action passed to `addNode`. LangGraph4j's `RetryPolicy` is such a hook, so by the same code path it does not retry a single branch (not tested).
2. **The saver must not re-read the log on each call.** `AbstractCheckpointSaver` loads checkpoints before every get and put. `EventLogSaver` reads a run once and appends at the seq it last saw.
3. **Fencing needs the claim event (3.3).** Until the new owner writes, an old worker can still append.
4. **State must be serialisable.** The default serialiser uses Java serialisation. `TraceStep` failed with `NotSerializableException` and now implements `Serializable`.
5. **Compiled subgraphs can block resume** (found during step 1.5; details below). Our saver can fix the common case.

## Compiled subgraphs

A parent resuming at a compiled subgraph also resumes the subgraph (`SubgraphResumeTest`). Each write of a two-pass loop was lost in turn, which leaves the log as a killed process would. A real process kill was not used.

| Subgraph setup | Result in LangGraph4j 1.9.10 | With `SubgraphStart` in `EventLogSaver` |
| --- | --- | --- |
| Flattened (`addNode` with a `StateGraph`) | Resumes after any lost write | Not needed |
| No saver | **Cannot resume** if stopped before or inside it | Cannot help: no saver is called |
| Saver, releases checkpoints (default) | **Cannot resume** if stopped before it starts, or after it finishes and before the parent saves | Resumes after any lost write |
| Saver, `releaseThread(false)` | On a later loop pass, can **skip the subgraph and roll state back** with no error | Does not fix this |

`SubgraphStart` names the subgraph's first node. When the saver is asked to resume a subgraph that has no checkpoint, it appends the starting one, built from the parent's latest state. It knows this from the `resume_subgraph_<node>` flag in the config, which is LangGraph4j's internal convention, so an upgrade could break it; the tests would show that.

Rules for users: flatten, or give the subgraph the saver, keep `releaseThread` at its default and register its start. A subgraph that already finished runs again, with the same idempotency keys if the parent state is unchanged (reasoned, not tested).

Limits:

- The first node must be fixed: a conditional edge from `START` is not supported.
- Defaults for state that only the subgraph declares must be given in `SubgraphStart`.
- Not tested: nested subgraphs, compiled subgraphs as parallel branches, resume data passed to `GraphInput.resume`.

## Not covered

- An instance caches every run it loads and never evicts; a long-lived worker needs release of that cache with the lease.
- Events from other writers on the same run (trace or branch results) would make the saver's cached seq stale. Step 2.5 must append through the saver's owner.
- Subgraph checkpoint release after a restart.
- JSON serialisers, state size and performance.
