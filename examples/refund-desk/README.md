# Refund desk

A shop's refund desk, built on durable-graph. It is meant to be read and broken: each feature is here because the story needs it.

```
read_order -> load_customer -> check_policy -\
                            -> check_fraud  --> assess -> decide -> pay -> notify -> remember
                                                            |        ^        ^
                                                            +-> manager_review --> senior_review
                                                                         (if no manager answers)
```

`assess` is an ADK agent with a scripted model, `decide` is a rule, and the shop and payment provider are fakes, so it needs no API keys, no Docker and no Postgres of yours.

## Run it

From the repository's root:

```bash
./gradlew :examples:refund-desk:installDist
alias desk=$PWD/examples/refund-desk/build/install/refund-desk/bin/refund-desk

desk db        # terminal 1: a local Postgres, data in build/refunds-db
desk worker    # terminal 2: works on cases; start more if you like
```

Then, in a third terminal, follow the story.

### 1. A small refund

```bash
desk open A-100
desk status A-100      # A-100: DONE  refunded
desk trace A-100       # what ran, and what led to it
desk payments
desk messages
```

### 2. A check that fails

The fraud service times out the first time it is asked about `C-300`. The worker tries the two checks again; the one that succeeded is not run a second time.

```bash
desk open C-300
```

### 3. A large refund waits for a manager

```bash
desk open B-200
desk status B-200      # B-200: SLEEPING
desk approve B-200     # or: desk reject B-200
```

If no manager answers within a day, the case goes to a senior one. To watch that, start the worker with `MANAGER_SECONDS=20`, and once the status is `WAITING` answer with `desk approve B-200 senior`. A manager's late click is refused: the answer names the pause it is for.

### 4. A worker dies while paying

Start the worker with a slow payment provider, which moves the money and then takes ten minutes to say so:

```bash
PAYMENT_DELAY_MS=600000 desk worker
```

```bash
desk open D-400
desk payments          # the money has moved
kill -9 <the worker's pid, which it prints>
desk worker            # a new one, without the delay
desk status D-400      # after a few seconds: WAITING  the payment may or may not have happened
desk resolve D-400 paid
desk payments          # still one payment
```

The log recorded that the payment was starting and never that it ended, so the new worker does not pay again on its own: `PAYMENT` in `RefundGraph.kt` says to ask a person.

### 5. A receipt

```bash
desk open B-200 receipt   # uploads about 200 KB to the shop's document store
desk attach B-200         # a newer version; the case still refers to the first
desk storage
```

The receipt is **not in the run's state**. Every checkpoint keeps its own copy of the state, so a file there would be stored again at every step. The state holds a reference that names one version, and the agent is told the file's name and size. `Attachments.kt` stands for your document service: the library has no attachment feature.

`desk storage` also shows `large payloads`: the log's larger rows are kept as files. The threshold here is very low, so that a small example has something to show. The desk stores checkpoints as changes (`snapshotEvery = 10`), so its rows are small and little is offloaded; `SNAPSHOT_EVERY=0 desk worker` stores them whole, and shows offload at work.

### 6. What the shop remembers

After a refund the order is listed in the customer's context, which the agent sees and the rule uses. `ana`'s third refund needs a manager, however small:

```bash
desk open A-100
desk open A-101        # after A-100 has finished
desk remembered ana    # {refunded=[A-100, A-101]}
desk open A-102        # SLEEPING: waiting for a manager
```

### 7. A customer chats with the desk

```bash
desk chat ana "I want a refund for A-100"
desk chat ana "How is it going?"            # knows how the case ended, though nobody said so in the chat
desk chat ana "A voucher for A-100 please"
desk chat ana "A voucher for A-100 please"  # there is only one for each order
desk chat ben "A voucher for A-100 please"  # not his order
desk vouchers ana
```

`Chat.kt` is LangGraph4j's ready-made agent with two additions:

- **A managed context.** Each message is a run of its own. The model gets the latest messages, a summary of the older ones, and a record of the customer's cases and vouchers that the desk reads from the shop for each message.
- **Protected tools.** Opening a case twice does no harm, so `openRefund` is an ordinary tool. A voucher is money: `giveVoucher` is recorded before and after, like the payment.

Which customer is asking comes from the run's state, never from the model.

Kill a worker while it gives a voucher, and a person has to say what happened, as with the payment. The customer can go on chatting meanwhile:

```bash
PAYMENT_DELAY_MS=600000 desk worker
desk chat dee "A voucher for D-400 please"  # no answer; kill -9 the worker once `desk vouchers dee` shows D-400
desk worker
desk chat dee "Are you there?"
desk voucher dee given
```

The chat's model is scripted: it understands `refund <order>` and `voucher <order>`, and answers anything else with the record. For a real one, which sends the chat to OpenAI, start the worker with a key:

```bash
CHAT_MODEL=gpt-4o-mini OPENAI_API_KEY=... desk worker
```

### 8. Archive and forget

```bash
desk archive 0         # archive what has been quiet for 0 seconds; without a number, 30 days
desk storage           # the log shrank, and there are archive files
desk trace A-100       # still readable
desk forget ana        # everything the desk holds about ana, receipts and chat included
desk expire 0          # or erase whatever has been quiet, as a retention job would
```

While `A-102` waits, `ana`'s agent conversations are all kept: a pending run of hers might need them. An archived case can be looked at, and nothing more can be done with it. After `forget`, her cases cannot be opened again. `Cleanup` erases what the library holds and tells the desk, which then deletes the receipts (`ErasureListener` in `Desk.kt`). The shop's own tables (`payments`, `messages`) are the shop's to clear.

### 9. Metrics

```bash
METRICS_SECONDS=15 desk worker
```

The worker prints the library's metrics and a span for each time it holds a case, through the OpenTelemetry SDK. A real desk would give the SDK an OTLP exporter instead (see `Metrics.kt`).

## Where to look

| File | What is in it |
| --- | --- |
| `Desk.kt` | All the setup: the stack of stores, queue, saver, runner, retries, timers, archiving and erasure. Start here |
| `RefundGraph.kt` | The graph, and how the payment is protected |
| `Chat.kt` | The chat: the ready-made agent, its tools, and what it is told |
| `Attachments.kt` | A fake document store, with versions |
| `Assessor.kt` | The ADK agent and its scripted model |
| `Metrics.kt` | The OpenTelemetry setup |
| `Shop.kt` | The fake shop and payment provider, and what can be made to go wrong |
| `Main.kt` | The commands |
| `RefundDeskTest.kt` | This story as tests, with a real worker process killed mid-payment |
| `ChatTest.kt` | The chat as tests, with a worker killed while giving a voucher |

## What the library asks of you

- **A node can run twice.** `notify` sends the idempotency key with its message; `pay` is also a destructive node.
- **Name the pause you answer** (`node =` in `signal`), or a late answer can approve something else.
- **Stack the stores in the right order** (`Desk.kt`): archiving on the database, offloading on top, and everything else reading through the top one.
- **Give each graph its own queue** (`Desk.kt`): a runner takes any new run it finds in its queue.
- **Give a chat its facts with every message** (`Desk.say`), and have a tool that changes one update it (`answer` in `Chat.kt`).
- **The two parallel checks are retried together.** Naming either of them in `nodeRetry` sets the policy for both.

## Not in the example

An S3 blob store, a web page, and a check that whoever chats is the customer they say they are.

## Settings

| Variable | Default | |
| --- | --- | --- |
| `REFUNDS_DB` | the database of `desk db` | JDBC URL of a Postgres |
| `REFUNDS_DATA` | `build/refunds-db` | Where `desk db` keeps its data |
| `LEASE_SECONDS` | 5 | How long before a silent worker's cases are taken over |
| `MANAGER_SECONDS` | 86400 | How long a manager has |
| `PAYMENT_DELAY_MS` | 0 | How long the payment provider takes to answer |
| `REFUNDS_FILES` | `build/refunds-files` | Where receipts, payloads and archives go. The first process to connect decides, and the others follow |
| `CHAT_MODEL`, `OPENAI_API_KEY` | scripted | The worker's chat model |
| `METRICS_SECONDS` | off | How often a worker prints its metrics |
| `SNAPSHOT_EVERY` | 10 | Checkpoints are stored as changes, with a whole one this often; 0 stores each whole |
