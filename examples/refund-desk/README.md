# Refund desk

A shop's refund desk, built on durable-graph. It is meant to be read and broken: each feature is here because the story needs it.

```
read_order -> check_policy -\
           -> check_fraud  --> decide -> pay -> notify
                                 |        ^        ^
                                 +-> manager_review ----> senior_review (if no manager answers)
```

The "agent" in `decide` is a rule, and the shop and payment provider are fakes, so it needs no API keys, no Docker and no Postgres of yours.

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

## Where to look

| File | What is in it |
| --- | --- |
| `Desk.kt` | All the setup: store, queue, saver, runner, retries, timers. Start here |
| `RefundGraph.kt` | The graph, and how the payment is protected |
| `Shop.kt` | The fake shop and payment provider, and what can be made to go wrong |
| `Main.kt` | The commands |
| `RefundDeskTest.kt` | This story as tests, with a real worker process killed mid-payment |

## What the library asks of you

- **A node can run twice.** `notify` sends the idempotency key with its message; `pay` is also a destructive node.
- **Name the pause you answer** (`node =` in `signal`), or a late answer can approve something else.
- **The two parallel checks are retried as one group**, named after the node they fan out from: `__PARALLEL__(read_order)`.

## Not yet in the example

Large attachments kept in a blob store, archiving and erasing old cases, conversation context with ADK, and metrics.

## Settings

| Variable | Default | |
| --- | --- | --- |
| `REFUNDS_DB` | the database of `desk db` | JDBC URL of a Postgres |
| `REFUNDS_DATA` | `build/refunds-db` | Where `desk db` keeps its data |
| `LEASE_SECONDS` | 5 | How long before a silent worker's cases are taken over |
| `MANAGER_SECONDS` | 86400 | How long a manager has |
| `PAYMENT_DELAY_MS` | 0 | How long the payment provider takes to answer |
