# model-tests

Tests against a real model, through ADK's LangChain4j adapter (the one planned for Bedrock). They are skipped unless `DURABLE_MODEL` is set, so a normal build and CI make no model calls. Graph state and sessions are stored in a throwaway Postgres.

```sh
# A local model served by Ollama (default qwen2.5:3b)
DURABLE_MODEL=ollama ./gradlew :model-tests:test

# OpenAI (default gpt-4o-mini). Calls cost money.
DURABLE_MODEL=openai ./gradlew :model-tests:test
```

For OpenAI, copy `.env.example` to `.env` at the project root and add the key after `OPENAI_API_KEY=`. Git ignores `.env`. The key can instead come from the `OPENAI_API_KEY` environment variable, or from a file named by `OPENAI_API_KEY_FILE`; either takes precedence over `.env`.

**On macOS, `Operation not permitted`** means the process may not read that folder (Documents, Desktop and Downloads are protected). A link to the file does not help, and Gradle reuses a background daemon with the permissions of whatever started it. Let your shell read the file, in a terminal that has access:

```sh
OPENAI_API_KEY="$(grep -oE 'sk-[A-Za-z0-9_-]+' ~/path/to/key)" DURABLE_MODEL=openai ./gradlew :model-tests:test
```
 `DURABLE_MODEL_NAME` picks another model. Never commit a key. The prompts are made-up test text; with OpenAI they leave this machine and are not handled in the EU region planned for production.

## What is checked

| Test | Checks |
| --- | --- |
| Tool call | Call and result are stored, reloaded, and accepted by the model in the next turn |
| Streaming | Partial events are not stored; they add up to the stored reply |
| Summary compaction | A summary written by the model replaces older events in the request |
| Token threshold | The adapter's token counts reach ADK and trigger compaction |
| Graph rerun | `runOnce` does not ask the model again after a failure |
| User context (three tests) | A changed value reaches the instruction; with OpenAI, the model answers with it: with a plain instruction, with one saying it replaces earlier turns, and after summarising |
| Managed context | A 40-message conversation over many runs, summarised by the model: exact facts and customer memory are answered right, with OpenAI. What was only said in the chat is printed, not judged |

Assertions are about what is stored and sent, not wording. Whether the model *uses* a fact from a summary is checked only with OpenAI.

## User context after a change

Six made-up facts per setup. The model is asked about one, the stored value is changed, and it is asked again in the same session, where the old answer is still in the history or its summary. The value is named in the agent's instruction. One run of each at temperature 0, so these show behaviour and are not rates.

| Model | Setup | New value | Old value | Neither |
| --- | --- | --- | --- | --- |
| `gpt-4o-mini` | plain: "the user's city is …" | 6 | 0 | 0 |
| `gpt-4o-mini` | "current record, which replaces anything said earlier" | 6 | 0 | 0 |
| `gpt-4o-mini` | the same wording, old turns summarised | 6 | 0 | 0 |
| `qwen2.5:3b` | plain | 3 | 0 | 3 |
| `qwen2.5:3b` | replaces earlier turns | 6 | 0 | 0 |
| `qwen2.5:3b` | the same wording, old turns summarised | 5 | 1 | 0 |

"Neither" was the model saying it did not have the information, although it was in the instruction. All six facts were used correctly before the change.

`qwen2.5:14b` on this CPU was too slow to finish: only the "replaces" setup completed, with the new value 6 of 6 (with a language question in place of the delivery slot one); the other two hit the five-minute request timeout.

## Results with `gpt-4o-mini`

All five of the other tests passed in four runs, including the model using the fact kept in its own summary. The smallest gap between events was 13 ms.

## Results with `qwen2.5:3b` (Ollama 0.40.17, CPU)

- **Empty replies with tools.** For some prompts, with a tool offered, the reply has no text although the model generated tokens. Reproduced against Ollama's own API, so it is not ADK or the adapter; the cause was not determined. `runOnce` treats an empty reply as unanswered.
- **The summary reached the model, which did not use it.** Asked for the code it contained, the model asked the user for it.
- All five passed in two runs of about five minutes. No events shared a millisecond: the smallest gap seen was 34 ms.
