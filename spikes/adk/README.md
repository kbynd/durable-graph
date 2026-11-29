# Spike results: ADK 1.15.0 compaction over the event log (1.7)

**Go.** A `BaseSessionService` over `HistoryStore` runs ADK's compaction, with LangGraph4j checkpoints in the same store under other ids. The findings below need handling in the real module.

Run with `./gradlew :spikes:adk:test`. The model is scripted: no network and no real LLM.

## The questions in the plan

| Question | Answer |
| --- | --- |
| Do compaction events round-trip? | Yes. A new service instance rebuilds them from the log, and ADK reuses the summary without summarising again |
| Do non-conversational events reach the summariser? | No. The service hands ADK only events flagged conversational |
| Does token-threshold mode exist in Java? | **Yes**: `tokenThreshold` and `eventRetentionSize` on `EventsCompactionConfig`. It compacts before a model request; sliding window compacts after a run |

Events ADK writes without content (state changes) are conversational too. They add nothing to the summary prompt, but count towards the window and the retained tail.

## Findings

1. **ADK needs a newer Kotlin than 2.0.21**, because ADK 1.15.0 brings Kotlin 2.2 libraries. The project has since moved to 2.2.21, which also raises the minimum Kotlin version for users of its modules.
2. **Removed state comes back as a string.** `Event.toJson` writes `State.REMOVED` as `__ADK_SENTINEL_REMOVED__`; `Event.fromJson` does not turn it back. The service must.
3. **A rerun node repeats its turn.** If a node stops after the ADK turn but before the checkpoint, resume sends the message again, and the conversation holds it twice. Recording a "done" state key after the turn prevents this for a finished turn. A stop between the turn and that record, or inside the turn, still repeats it (not tested).
4. **Equal timestamps can lose an event.** If a retained event has the same millisecond as the last summarised one, ADK drops it from context and it is in no summary. The test forces equal timestamps. It also happens unforced: with a model that answers instantly, ADK's in-memory service differed from `adk-session` in 1,184 of 1,500 five-turn runs, each time with a shared millisecond, sometimes leaving the newest user message out of the request. A real model's delay should make it rarer; that is not measured. This is in ADK, not the service, and `adk-session` avoids it.
5. **The log cannot do all of `BaseSessionService`.** `listSessions` needs a list of runs, and `deleteSession` conflicts with append-only. Both throw. Deleting user data needs a design decision.
6. **Compare events as JSON.** `Part.equals` compares byte arrays such as thought signatures by identity.

## Not covered

- Fencing: appends go wherever the log has got to, so two writers on one session interleave.
- `app:` and `user:` state shared between sessions.
- A real model, streaming, and Postgres.
- Resumable ADK apps and multi-agent branches.
- Log size: every event is read to load a session.
