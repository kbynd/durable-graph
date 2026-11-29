# checkpoint-saver

A LangGraph4j checkpoint saver over the event log. Usage and limits are in the [user guide](../docs/user-guide.md#durable-resume). To share runs between workers, see the [runner](../docs/user-guide.md#running-with-several-workers).

## Measurements (plan step 2.6)

`./gradlew :checkpoint-saver:benchmark`, 2026-11-29: an Intel i7-9750H laptop, Postgres 17 on the same machine, a pool of 16 connections. Network time is not included, and no load target has been agreed, so these are a baseline and not a pass. Resume means a saver that has not seen the run fetches the newest checkpoint and reads its state.

| State (KB) | Checkpoints per run | Runs at once | Saves/s | Save p50 (ms) | Save p99 (ms) | Resume p50 (ms) | Resume p99 (ms) | Log per run (MB) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 20 | 1 | 3214 | 0.3 | 0.6 | 0.8 | 2.1 | 0.04 |
| 1 | 20 | 16 | 13592 | 1.0 | 2.7 | 2.0 | 3.3 | 0.04 |
| 100 | 20 | 1 | 279 | 3.5 | 5.2 | 1.0 | 1.4 | 2.78 |
| 100 | 20 | 16 | 1498 | 9.9 | 17.9 | 3.9 | 6.0 | 2.79 |
| 10 | 100 | 8 | 7908 | 0.9 | 1.6 | 4.4 | 4.8 | 1.47 |
| 10 | 500 | 8 | 7440 | 1.0 | 1.7 | 19.6 | 21.6 | 7.40 |
| 1000 | 20 | 4 | 101 | 37.5 | 56.6 | 10.3 | 12.6 | 27.76 |

Saves go through the saver one after another within a run. The state is random text, which compresses poorly. Figures vary between runs of the benchmark, especially save throughput and p99.

### Decoding and reading on demand

Resume used to read every event of a run and decode every past checkpoint. It now decodes a state only when it is used, and loads only the start of each payload (`HeadReading`). Resume p50 in milliseconds, same benchmark and machine:

| State (KB) | Checkpoints per run | Runs at once | Before | After |
| --- | --- | --- | --- | --- |
| 100 | 20 | 1 | 9.8 | 1.0 |
| 100 | 20 | 16 | 51.2 | 3.9 |
| 10 | 100 | 8 | 23.1 | 4.4 |
| 10 | 500 | 8 | 84.7 | 19.6 |
| 1000 | 20 | 4 | 231.8 | 10.3 |

## What the numbers say

- **Resume still grows with the number of checkpoints**, because the head of every event is read. Reading from the newest checkpoint backwards would remove that, at the cost of a more complex saver.
- **Log size is about state size times checkpoints**, somewhat more than the raw state. Storing differences would address this; it is not built.
- With small states, saves and resumes take a few milliseconds.
- Asking for a run's history (`getStateHistory`) still reads every state, one query each.
