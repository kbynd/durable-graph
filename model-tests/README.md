# model-tests

Tests against a real model, through ADK's LangChain4j adapter (the one planned for Bedrock). They are skipped unless `DURABLE_MODEL` is set, so a normal build and CI make no model calls. Graph state and sessions are stored in a throwaway Postgres.

```sh
# A local model served by Ollama (default qwen2.5:3b)
DURABLE_MODEL=ollama ./gradlew :model-tests:test

# OpenAI (default gpt-4o-mini). Calls cost money.
DURABLE_MODEL=openai OPENAI_API_KEY_FILE=/path/to/key ./gradlew :model-tests:test
```

`OPENAI_API_KEY` can be set instead of the file.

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

Assertions are about what is stored and sent, not wording. Whether the model *uses* a fact from a summary is checked only with OpenAI.

## Results with `gpt-4o-mini`

All five passed in two runs of about half a minute, including the model using the fact kept in its own summary. The smallest gap between events was 13 ms.

## Results with `qwen2.5:3b` (Ollama 0.40.17, CPU)

- **Empty replies with tools.** For some prompts, with a tool offered, the reply has no text although the model generated tokens. Reproduced against Ollama's own API, so it is not ADK or the adapter; the cause was not determined. `runOnce` treats an empty reply as unanswered.
- **The summary reached the model, which did not use it.** Asked for the code it contained, the model asked the user for it.
- All five passed in two runs of about five minutes. No events shared a millisecond: the smallest gap seen was 34 ms.
