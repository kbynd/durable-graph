# Trip planner

A customer says what trip they want, works through proposals with a travel agent, and books one or more of them. It is a worked example of durable-graph for a **conversation that lasts**: the customer may answer in a minute or in three days, and the agent may be restarted in between. It is meant to be read and broken, as the [refund desk](../refund-desk) is. Each feature is here because the story needs it, and the tests tell the story.

One conversation is one run. Every turn of the customer is a pause, answered by a signal.

```
load_customer -> interpret -> apply --+-> ask ----------------------------------+
                   ^                  +-> answer -----------------------------+ |
                   |                  +-> search -> flights  --\               | |
                   |                  |             hotels   ---> compose -> present
                   |                  |             activities-/               | |
                   |                  +-> select -> (agent_approval) -> next_booking <-+
                   |                  +-> walk -> END                      |           |
                   |                                                      v           |
                   +----------------- listen <----------------- (ask, answer, present) |
                                                                 hold -> pay -> settle -+
                                                                 finish -> remember -> END
```

`interpret` is an agent that **reads** what the customer wrote and says what it means. `apply`, `select` and the rest are rules that **decide**. A model that misreads a message can ask a needless question; it cannot book a trip. The model here is a scripted stand-in, and the providers are fakes, so the example needs no keys and no Postgres of yours.

## Run it

You are the customer, and sometimes the travel agent. From the repository's root:

```bash
./gradlew :examples:trip-planner:installDist
examples/trip-planner/build/install/trip-planner/bin/trip-planner
```

It starts a local Postgres (data in `build/trips-db`; delete it to start over) and a prompt. The agent's messages appear as `agent>`. `help` lists the commands.

### 1. From a first message to proposals

```
> say ana I want a trip to Lisbon from Amsterdam departing 2027-05-10 for 5 nights, 2 travellers, budget 3000, we like beach and food
agent> Here are 3 plans:
       P1 (cheapest): flight with a stop, budget hotel in Lisbon, beach in Lisbon, food in Lisbon — €755
       P2 (balanced): ...
       P3 (fastest): ...
```

The three searches (flights, hotels, activities) run side by side. If one fails, the worker tries it again, and the ones that worked are not run twice. Try a thinner first message, such as `say ben I'd like to go to Rome`: the agent asks for exactly what is missing and nothing else. Give it the rest except where he starts from, then answer with a bare `say ben Amsterdam`: the model is told what the agent last asked, so this is where he starts and not a new destination.

### 2. Changing your mind

```
> say ana make it 7 nights
> say ana Prague instead, with a budget of 3000
> say ana budget 500
```

Only the searches a change touches ask a provider again: more nights re-searches hotels only, another city searches everything, a budget searches nothing. A budget that nothing fits shows the closest plan and says so. A message delivered twice (the chat service retried) is one message: the second `signal` with the same id is `DUPLICATE`.

### 3. Choosing, one or several

```
> say ana book P1 and P2
```

Each chosen plan is held and paid in turn. If one is sold out when the agent tries to hold it (start with `SOLD_OUT="central hotel in Lisbon"`), the others still go through and the customer is told which one failed.

### 4. A large booking waits for a travel agent

Start with `APPROVAL_ABOVE=1000`, then `say ana book P2 and P3`. The run waits (`status ana` says `WAITING`) until `approve ana` or `reject ana`. A rejection tells the customer and goes back to the conversation.

### 5. A payment nobody can confirm

Start with `TIMEOUT_AFTER_CHARGE=P1`, then `say ana book P1`. The payment provider takes the money and never answers. The agent does not guess, and does not charge again:

```
> status ana     # ana: WAITING  a payment may or may not have happened: check, then `resolve ana paid|not-paid`
> charges        # [755]
> resolve ana paid
```

### 6. Prices expire

Start with `QUOTE_SECONDS=20 GIVE_UP_SECONDS=20`, say your trip and wait. When the prices run out the agent searches again and tells the customer ("Fares changed while you were away"). If the customer is still silent, the conversation ends as `saved` and nothing is kept about them.

### 7. Next time

After a booking, `remembered ana` shows where she lives and what she likes. A second trip (`start` with another trip number in the tests) is not asked where from.

### 8. The rest

`cancel ana` ends a conversation: it is never woken again. `forget ana` erases the conversation, the agent's session and what is remembered. `trace ana` shows what ran and what led to each step.

## What each part shows

| In the story | The library feature |
| --- | --- |
| The customer's turn | An `interruptBefore` pause, answered by `Runner.signal` with the message id: redeliveries are `DUPLICATE` |
| The agent restarted between turns | The run is its log: another process resumes with the same plans |
| The model reads, rules decide | `reusing` around the model call, so a rerun does not ask it again |
| Reading a short answer, or a question about the plans | LangGraph4j's ready-made agent with a **managed context**, inside the `interpret` node. The trip, what is missing, the plans and what the agent last said are told exactly, and a long conversation is summarised |
| Three searches side by side | Parallel branches with `reusing` and `nodeRetry` |
| Prices that expire | A `TimerPolicy`: the pause ends by itself, and the timer is in the log |
| Several chosen plans | A loop of `hold`, `pay`, `settle`; one failure does not stop the others |
| Payment | `saver.effect` with `UnknownOutcome.PAUSE`: never repeated by accident, resolved by a person |
| Large bookings | A second pause for a travel agent |
| Remembering | `loadUserContext` and `LogSessionService.updateUserState` |
| Walking away, withdrawing | `Runner.cancel`; the run ends and nothing wakes it |
| Erasing a customer | `Cleanup.erase`; the conversation is recorded as the customer's when it starts |
| State of your own | `Brief`, `Offer` and `Plan` are kept in state, so the saver is given `allowedStateClasses`: the log is read through an allow-list |

## Things to know

- **Only the customer's words are interpreted.** Prices, holds and payments never come from the model.
- **Holds are not released on a cancel.** A cancelled run runs no more nodes, so a real provider's holds must expire by themselves. Here a plan is held just before it is paid, so little is held for long.
- **One customer, one conversation at a time**, named by a trip number. Starting again with the same number changes nothing.
- **A message that comes while the agent is still working** is tried again for a few seconds by `Concierge.say`, because a signal that arrives before the pause is `NOT_WAITING`.
- **The model is a stand-in unless you choose one.** `ScriptedModel` understands a few phrases (see `ScriptedModelTest`). `TRIPS_MODEL=ollama` reads with a local Ollama (`TRIPS_MODEL_NAME`, default `qwen2.5:3b`), and `TRIPS_MODEL=openai` with OpenAI (default `gpt-4o-mini`; the key in `OPENAI_API_KEY`, or in the file named by `OPENAI_API_KEY_FILE`; this sends the conversation, the trip, the plans on offer, and what is remembered about the customer to OpenAI). What the model must answer is one line of `name=value` pairs, described in `Interpreter.INSTRUCTION`. `gpt-4o-mini` reads free-form messages; `qwen2.5:3b` gets the details right but missed "a week" as 7 nights, so use a larger local model. The tests use only the scripted one.
- **A real model may look things up, and only look.** With `TRIPS_MODEL` set, the interpreter has three tools (`search_flights`, `search_hotels`, `search_activities`, in `SearchTools`; `TRIPS_TOOLS=0` turns them off). A customer's question is answered in the model's `reply`, from what it was told about the trip and the plans, or from a lookup ("what other hotels are there?"). They only read, so they are ordinary tools; `effectTools` is for a tool that must not run twice. The plans, their prices and every booking still come from the graph's own searches and rules, so a model that misquotes a price cannot change what is charged. `SearchToolsTest` shows the path with a fake model that calls a tool; it has not been tried with a small local model, which may return empty text when given tools (see `model-tests`).

- **What the model is told decides what it understands.** When it saw only the plans' labels, `gpt-4o-mini` took "Amsterdam", the answer to "where do you start from?", for a new destination, and made up a price for a plan that did not exist. See `InterpreterTest` for what it is told now.

## Tests

```bash
./gradlew :examples:trip-planner:test
```

`TripPlannerTest` runs each part of the story against a real Postgres. Keep the README and the tests in step.
