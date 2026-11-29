# checkpoint-saver

A LangGraph4j checkpoint saver over the event log. Usage and limits are in the [user guide](../docs/user-guide.md#durable-resume).

## Measurements (plan step 2.6)

`./gradlew :checkpoint-saver:benchmark`, one run on 2026-11-29: an Intel i7-9750H laptop, Postgres 17 on the same machine, a pool of 16 connections. Network time is not included, and no load target has been agreed, so these are a baseline and not a pass.

| State (KB) | Checkpoints per run | Runs at once | Saves/s | Save p50 (ms) | Save p99 (ms) | Resume p50 (ms) | Resume p99 (ms) | Log per run (MB) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 20 | 1 | 2281 | 0.4 | 1.1 | 1.2 | 2.8 | 0.04 |
| 1 | 20 | 16 | 9715 | 1.2 | 4.6 | 2.0 | 4.4 | 0.04 |
| 100 | 20 | 1 | 118 | 7.0 | 23.7 | 26.6 | 78.0 | 2.78 |
| 100 | 20 | 16 | 486 | 26.6 | 139.2 | 146.6 | 234.6 | 2.79 |
| 10 | 100 | 8 | 3414 | 1.9 | 6.5 | 79.8 | 90.5 | 1.47 |
| 10 | 500 | 8 | 2083 | 2.9 | 14.6 | 173.0 | 202.7 | 7.40 |
| 1000 | 20 | 4 | 53 | 67.0 | 174.2 | 607.3 | 690.7 | 27.77 |

Saves go through the saver one after another within a run. The state is random text, which compresses poorly.

## What the numbers say

- **Resume time grows with history.** The saver reads every event of a run and decodes every past checkpoint, although a resume uses only the newest. Decoding on demand, or reading from the latest checkpoint, is the first thing to improve.
- **Log size is about state size times checkpoints**, somewhat more than the raw state. Storing differences would address this; it is not built.
- With small states, saves and resumes take a few milliseconds.
