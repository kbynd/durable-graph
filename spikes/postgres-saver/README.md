# Spike: LangGraph4j's Postgres savers under our chaos scenarios

Compares `langgraph4j-postgres-saver` 1.9.10 (`PostgresSaver` and `PostgresSaverV2`) with our `EventLogCheckpointSaver`, on the same graph (`A -> B -> C -> D`), the same embedded Postgres 17, and the same failures.

Run with `./gradlew :spikes:postgres-saver:test`. Results are printed as `RESULT` lines.

**Not the runner.** `Runner` needs our saver, so these are saver-level scenarios with a small driver: workers pick runs, resume them with `GraphInput.resume()` if the saver has checkpoints, and otherwise start them. Our saver is used as the runner uses it, with a claim each time a worker takes a run. LangGraph4j's has nothing to call there.

## Results

| Scenario | `PostgresSaver` | `PostgresSaverV2` | Ours |
| --- | --- | --- | --- |
| Clean run | `__START__, A, B, C, D` | same | same |
| Process killed inside B, another resumes | Resumes at B, once each | same | same |
| Old worker stalled inside B; a new one finishes the run; the old one is let go | **Ran B, C and D again**, a second life of the run: `START A B C D B C D` | same | Old worker rejected (`ConcurrencyException`); log unchanged |
| Failed writes (some committed before the error), one worker per run, 40 runs, 3 repeats | **2, 2 and 3 runs begun again after finishing** | 0, 0, 0 | 0, 0, 0 |
| The same, with workers that may overlap | 12, 3 and 10 runs begun again; 13 to 15 differ from a clean run | 5, 8 and 5 begun again; 9 to 14 differ | 0, 0, 0 |

All 40 runs finished in every case. "Begun again" means the run was released and then started from the first node, giving it a second life. "Differs" means its checkpoints are not exactly `START, A, B, C, D`.

## Why

- **No fence.** Each save inserts a row for the run's thread. Nothing says who may write, so a worker that lost its run saves after the new owner. After the run is released, the stale save opens a new thread of the same name, and the graph carries on from there.
- **Finished looks like never started (`PostgresSaver`).** Release marks the thread released, and its `tag()` always returns empty. If the release is committed but its acknowledgement is lost, the next worker finds no checkpoints and starts the run again. `PostgresSaverV2` keeps release tags, which fixed this in the one-worker-per-run scenario, but only because the driver asks `tag(config, 1)`. A null version finds nothing. Without that call, 2 of 40 runs were begun again.
- **Order by transaction time.** Checkpoints are read newest first by `saved_at`, which defaults to the start of each insert's transaction.
- **State is replaced in place.** `updateState` updates the row: history is not append-only.

## What it does as well as ours

Crash and resume of a single worker behave the same. Whole state per checkpoint is the same design.

## Limits

- One machine, three repeats of 40 runs, random failures: counts vary. One deterministic scenario for the stale worker.
- The overlap scenario has no lease, which nobody would run. It shows what a lease that lapses can do without fencing. A deployment could add leases, but fencing needs the saver's cooperation.
- Failures are injected around commits (before, and after the commit). Reads that fail are injected for connections only.
- We have not read what the module does with subgraphs or parallel branches, and did not test them.
