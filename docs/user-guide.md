# durable-graph user guide

durable-graph adds four things to LangGraph4j graphs: a [trace](#quickstart), [durable resume](#durable-resume) from Postgres, a [runner](#running-with-several-workers) that shares runs between workers, and an [ADK conversation store](#conversation-context-with-adk). The trace stands alone; the runner needs durable resume.

The tracer records, for every node that runs, which earlier steps led to it. When a run fails, you can see the path to the failure. It works with graphs you already have, without changing their nodes or edges.

**Status:** pre-`0.1.0` (`0.1.0-SNAPSHOT`), public APIs checked against `api/*.api` baselines. Tested on JDK 17 and JDK 21 with LangGraph4j 1.9.10, Google ADK 1.15.0 and Postgres 17.

This project does not execute your graph: LangGraph4j does. The runner only decides which worker resumes which run.

## Add it to your build

Nothing is published to a repository, so include a checkout of this project in your build. In your `settings.gradle.kts`:

```kotlin
includeBuild("../durable-graph") {
    dependencySubstitution {
        substitute(module("durable:trace-langgraph4j")).using(project(":trace-langgraph4j"))
        substitute(module("durable:store-postgres")).using(project(":store-postgres"))
        substitute(module("durable:checkpoint-saver")).using(project(":checkpoint-saver"))
        substitute(module("durable:runner")).using(project(":runner"))
        substitute(module("durable:runner-postgres")).using(project(":runner-postgres"))
        substitute(module("durable:adk-session")).using(project(":adk-session"))
        substitute(module("durable:otel")).using(project(":otel"))
        substitute(module("durable:blob-s3")).using(project(":blob-s3"))
    }
}
```

In your `build.gradle.kts`:

```kotlin
dependencies {
    implementation("durable:trace-langgraph4j")
    // Durable resume. Bring your own Postgres driver.
    implementation("durable:checkpoint-saver")
    implementation("durable:store-postgres")
    implementation("org.postgresql:postgresql:42.7.15")
    // Several workers.
    implementation("durable:runner")
    // The four above, set up in one call.
    implementation("durable:runner-postgres")
    // Conversation context.
    implementation("durable:adk-session")
    // Metrics and spans to OpenTelemetry.
    implementation("durable:otel")
    // Amazon S3 (or S3-compatible) blob store for offloading and archiving.
    implementation("durable:blob-s3")
}
```

Take only the modules you need. Each brings the library it extends. Use Kotlin 2.2 or newer (or Java 17+; constructors, factories and runner methods carry `@JvmOverloads` / `@JvmStatic` / `@JvmField` for Java callers).

### Using from Java

The library can be used directly from Java 17+ without Kotlin:

```java
var state = new ObjectStreamStateSerializer<>(AgentState::new);
var payment = new Effect(EffectRetry.NEVER, UnknownOutcome.RETRY_WITH_KEY);
var settings = new PostgresRunnerSettings<AgentState>();
settings.setInterruptBefore(Set.of("pay"));
settings.setRetry(RetryPolicy.exponential(5, Duration.ofSeconds(10), e -> e instanceof IOException));
settings.configureWith(builder -> builder.putMetadata("caller", "java"));

try (var runner = PostgresRunnerKt.postgresRunner(dataSource, state, settings, saver ->
        new StateGraph<>(state)
                .addNode("assess", node_async((s, c) -> Map.of("risk", "high")))
                .addNode("pay", EffectsKt.effect(saver, "pay", payment, node_async((s, c) ->
                        Map.of("receipt", bank(AddTracingKt.idempotencyKey(c).orElseThrow())))))
                .addEdge(START, "assess")
                .addEdge("assess", "pay")
                .addEdge("pay", END))) {
    runner.start();
    runner.submit("refund-1", Map.of("amount", 120));
    runner.signalOrKeep("refund-1", "approval-1", "pay");
    var done = runner.await("refund-1", Duration.ofMinutes(1));
}
```

## Quickstart

This is the trace on its own. For durable runs on Postgres, start with the [README's quickstart](../README.md#quickstart).

Two changes add a trace to a graph:

1. Add `TRACE_KEY to traceChannel()` to the state schema.
2. Call `addTracing()` after the last node and edge, before `compile`.

This program runs a graph in which two searches run in parallel and the last node fails.

<!-- quickstart -->
```kotlin
import durable.trace.TraceSteps
import durable.trace.langgraph4j.TRACE_KEY
import durable.trace.langgraph4j.addTracing
import durable.trace.langgraph4j.trace
import durable.trace.langgraph4j.traceChannel
import durable.trace.langgraph4j.tracedFailure
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeAction
import org.bsc.langgraph4j.action.NodeAction
import org.bsc.langgraph4j.checkpoint.MemorySaver
import org.bsc.langgraph4j.state.AgentState

fun main() {
    // An ordinary node: it knows nothing about tracing.
    fun node(body: () -> Unit = {}) =
        AsyncNodeAction.node_async(NodeAction<AgentState> { body(); emptyMap() })

    val graph = StateGraph<AgentState>(mapOf(TRACE_KEY to traceChannel())) { AgentState(it) }
    graph.addNode("plan", node())
    graph.addNode("web", node())
    graph.addNode("docs", node())
    graph.addNode("answer", node { error("model timed out") })
    graph.addEdge(START, "plan")
    graph.addEdge("plan", "web").addEdge("plan", "docs")
    graph.addEdge("web", "answer").addEdge("docs", "answer")
    graph.addEdge("answer", END)

    graph.addTracing()

    // A checkpoint saver keeps the state of a failed run, including its trace.
    val app = graph.compile(CompileConfig.builder().checkpointSaver(MemorySaver()).build())
    val config = RunnableConfig.builder().threadId("run-1").build()

    try {
        val result = app.invoke(GraphInput.args(emptyMap()), config)
        result.ifPresent { state -> println(state.trace().map { it.id }) }
    } catch (e: Exception) {
        val failure = e.tracedFailure() ?: throw e
        val steps = app.getState(config).state().trace() + failure.step
        println(TraceSteps.render(steps, failure.step.id))
    }
}
```

It prints (LangGraph4j may also log the exception):

<!-- output -->
```text
plan#0
web#0  <- plan#0
docs#0  <- plan#0
answer#0  <- web#0, docs#0  FAILED: model timed out
```

## Reading a trace

A step id is the stage name and the number of that stage's run, counted from 0: a node's third pass through a loop is `answer#2`.

| You want | Use |
| --- | --- |
| All steps in a state | `state.trace()` |
| One step and everything that led to it | `TraceSteps.ancestors(steps, id)` |
| The same as text | `TraceSteps.render(steps, id)` |
| The failed step behind a thrown exception | `e.tracedFailure()?.step` |

Each step holds `id`, `stage`, `parents`, `ok` and `note` (the failure message).

On failure:

- The node's exception arrives wrapped in `TracedFailure`; the original is its `cause`. Retry or error handling that matches on exception type may need to look at the cause. This has not been tested with LangGraph4j's retry policy.
- The failed step is on the exception, not in the saved state. Add it to the saved trace before rendering, as the quickstart does.
- Without a checkpoint saver, only the failed step and its parent ids are available.

## Side effects: the idempotency key

A node can run more than once: after a failure or a crash, resume runs it again. To avoid doing its work twice, send an idempotency key to the system that performs it.

The key is the run id and step id, such as `run-1/answer#0`. A rerun from the same saved state gets the same key. Each pass through a loop gets a new one.

With `addTracing()`, a node that takes the config can read it:

```kotlin
graph.addNode("charge", AsyncNodeActionWithConfig<AgentState> { state, config ->
    val key = config.idempotencyKey().orElseThrow()
    payments.charge(order(state), key)
    CompletableFuture.completedFuture(emptyMap())
})
```

Rules:

- **The key prevents nothing by itself.** The receiving system must check it.
- **Give every run its own thread id.** LangGraph4j releases a finished run's checkpoints by default, so reusing its id starts counting from 0 and repeats keys.
- **No thread id, no key.** `config.idempotencyKey()` is then empty.

## Subgraphs

| Subgraph | With `addTracing()` |
| --- | --- |
| Flattened: `addNode("sub", stateGraph)` | Traced. Stages are named `sub-<node>` |
| Compiled: `addNode("sub", stateGraph.compile())` | Rejected |
| Nested inside another subgraph | Rejected |

Pass the `StateGraph` itself to trace a subgraph. This is also the setup that [resumes reliably](#compiled-subgraphs). The parent's schema must contain the trace channel.

## Trace size

The trace is part of graph state, so it is saved with every checkpoint. `traceChannel()` keeps 500 steps; `traceChannel(max)` changes that. Older steps are dropped, but the latest step of every stage is always kept, so a graph with more stages than the limit exceeds it.

## Tracing nodes by hand

`addTracing()` is the simpler choice. Use the wrappers below when you cannot use it, and never both in one graph.

You declare the edges yourself and wrap each node:

```kotlin
val edges = GraphDef(mapOf(durable.START to listOf("plan"), "plan" to listOf("send")))

graph.addNode("plan", traced<AgentState>("plan", edges) { state -> emptyMap() })
graph.addNode("send", tracedWithKey<AgentState>("send", edges) { state, key -> emptyMap() })
```

`durable.START` is this project's entry marker, not LangGraph4j's.

- **Wrap every node.** An unwrapped node makes the step before it look unused, and a later step may list it as a parent.
- **Keep the declared edges equal to the graph's.** Nothing checks this.
- **Use each stage name once** in the whole graph, subgraphs included.
- `tracedWithKey` passes the idempotency key to the body, and fails the node if there is no thread id.
- Wrap the action given to `addNode`. LangGraph4j's node hooks do not reach parallel branches.
- If you trace a compiled subgraph by hand and run it as a parallel branch, give it `uncappedTraceChannel()`. Otherwise steps from other branches can be lost.

## Limitations

- When a node in a parallel group fails, the saved trace does not include the group's other steps.
- Failures inside edge conditions are not traced.
- Nodes or edges added after `addTracing()` are not traced until you call it again.
- Streaming nodes have not been tested.
- With the default serialiser, everything in graph state must be `Serializable`, and a class of your own must be listed in the saver's `allowedStateClasses` ([Trusting the log](#trusting-the-log)).
- `addTracing()` replaces the graph's nodes through `StateGraph.reduce`, which is not designed for that. Test again before upgrading LangGraph4j.

## Durable resume

`EventLogCheckpointSaver` is a LangGraph4j checkpoint saver that keeps everything in an append-only log in Postgres. A new process can resume a run from the log alone.

```kotlin
val store = PostgresHistoryStore(dataSource).apply { migrate() }
val serializer = ObjectStreamStateSerializer { data -> AgentState(data) }
val saver = EventLogCheckpointSaver(store, serializer)

val graph = StateGraph<AgentState>(mapOf(TRACE_KEY to traceChannel()), serializer)
graph.addNode("fetch", saver.reusing { state, config ->
    CompletableFuture.completedFuture(emptyMap())
})
graph.addEdge(START, "fetch").addEdge("fetch", END)
graph.addTracing()

val app = graph.compile(CompileConfig.builder().checkpointSaver(saver).build())
val config = RunnableConfig.builder().threadId("order-42").build()
app.invoke(GraphInput.args(emptyMap()), config)
// After a failure or restart, with the same thread id:
// app.invoke(GraphInput.resume(), config)
```

- **The thread id is the run id.** Give each run its own.
- **Use one serializer** for the graph and the saver.
- `migrate()` is safe to call at every start. The database encoding must be UTF8.
- Events are never edited. A finished run's history stays in the database until you [erase it](#deleting-user-data).
- Pass the store a pooled `DataSource`: it opens a connection for each operation.

### Trusting the log

With the default serializer, state is stored as Java serialization and **whoever can append to the log chooses what is created when a run resumes**: a class with a harmful `readObject` anywhere on your classpath is enough. A database credential, a SQL injection in another application on the same database, or a restored backup that was tampered with is then a way to run code in your workers.

The saver therefore reads state through an allow-list and refuses everything else. Plain values need no listing: strings, numbers, booleans, collections, `java.time`, `BigDecimal`, arrays of them, and the library's trace steps. A class of your own in state is listed:

```kotlin
val saver = EventLogCheckpointSaver(
    store, serializer,
    allowedStateClasses = listOf("com.acme.refunds.Receipt", "com.acme.model.*"),   // a class, a package, or "com.acme.**" for everything below it
)
```

- A refused class fails the read with `com.acme.Foo is not an allowed state class`, naming it. Add it only if your graph really puts it in state.
- Prefer exact names and small packages. `"**"` allows everything, which is the same as having no filter.
- The filter only covers LangGraph4j's `ObjectStreamStateSerializer`. A serializer that is not built on it is used as it is, and is yours to make safe.
- This does not protect against someone who can already run code, nor a library whose own allowed classes are gadgets. Keep the log's write access narrow all the same: give workers a role that can insert but not update or delete, and do not share the database with code that builds SQL from user input.
- A state that is too large or too deep is not limited here.

### Skipping work that already finished

When one parallel branch fails, LangGraph4j reruns the whole group. Wrap a costly node in `saver.reusing(...)` and its recorded result is used again, without calling the node.

- It needs `addTracing()` and a thread id.
- Results count only until the next checkpoint. If the state changes, the node runs again.
- Updates that remove or reset state, or stream, are not recorded.
- A node can still run twice if the process stops between its work and the record. Send side effects the [idempotency key](#side-effects-the-idempotency-key).

### Compiled subgraphs

A flattened subgraph needs nothing. For a compiled one, give the parent and the subgraph the **same saver instance**, and list the subgraph by node id with its first node:

```kotlin
val saver = EventLogCheckpointSaver(store, serializer, mapOf("review" to SubgraphStart(entry = "check")))
```

| Compiled subgraph | With this saver |
| --- | --- |
| Listed, with the saver | Resumes wherever the run stopped. It may run again from its first node |
| Not listed | Resume can fail, or silently skip it in a loop |
| No checkpoint saver | Cannot resume if stopped before or inside it |
| Run as a parallel branch, or first node chosen by a condition | Not supported |

Defaults for state that only the subgraph declares go in `SubgraphStart(defaults = ...)`. `addTracing()` rejects compiled subgraphs, so prefer flattened ones.

### Writing from more than one process

The saver reads a run once and then writes only where it left off. If another process has written, it throws `ConcurrencyException`, and keeps throwing until you call `saver.forget(runId)`.

On its own this does not make two processes safe on one run: until the new one writes, the old one still can. Use the [runner](#running-with-several-workers), or make sure only one process works on a run at a time.

### Behaviour of LangGraph4j to design for

- **Threads.** Without an `emitterExecutor` in the `RunnableConfig`, 1.9.10 starts a thread pool for each invocation, and its threads linger for a minute. If you invoke many runs yourself, pass one shared pool: `RunnableConfig.builder().emitterExecutor(pool)`. The runner does this for you.

- If a run stops while one parallel branch is working, every branch runs again unless wrapped in `reusing`.
- Nodes can repeat. Use the idempotency key for side effects.
- It does not pause after the last node of a subgraph, even if asked to.
- With a saver other than this one, compiled subgraphs can fail to resume or be skipped.

### Cost

Each checkpoint stores the whole state, so the log grows with state size times number of steps. A resume reads only the newest state, plus a few hundred bytes for each earlier event, so its time grows slowly with the number of steps. Reading a run's history reads every state. See the [measurements](../checkpoint-saver/README.md). Keep large data outside the state.

**A value that grows costs more than its size.** Measured on Postgres, with the trace on, a list gaining one 1,000 character message per step stored 23 KB in the log after 5 steps, 305 KB after 20, 1.8 MB after 50 and 7.2 MB after 100: the total grows roughly as the square of the steps, and 100 steps of messages that add up to 100 KB cost 72 times that. A large value that never changes is stored again at every step: a 200,000 character value stored 28 MB over 100 steps. In both runs saves took a few milliseconds and a resume 5 to 20 ms, so the cost to plan for is storage, not time. Real text compresses, and Postgres compresses large values, so expect less on disk: the shape stays. The measurement is `CheckpointGrowthTest`, run with `DURABLE_GROWTH=1`.

If runs are long, keep messages and documents outside the state and put only a reference in it, retire old runs with [archiving](#archiving-old-conversations), and store [checkpoints as changes](#smaller-checkpoints).

### Smaller checkpoints

Give the saver a `snapshotEvery` and each checkpoint stores only what changed since the one before it: the entries replaced, the items added to lists, the keys removed. Every `snapshotEvery`th checkpoint is whole, so that a resume decodes at most that many. It is off by default.

```kotlin
val saver = EventLogCheckpointSaver(store, serializer, snapshotEvery = 10)
```

Measured on Postgres at 100 steps, with the trace on, against whole checkpoints:

| | Whole (default) | `snapshotEvery = 10` | `snapshotEvery = 25` |
| --- | --- | --- | --- |
| A list gaining 1,000 characters a step | 7.2 MB | 0.96 MB | 0.55 MB |
| A 200,000 character value that never changes | 28 MB | 3.4 MB | 1.7 MB |

Resume took 7 to 11 ms against 19, and a save about 1 ms against 4.6, because less is read and written. Growth is still faster than the number of steps, since the whole checkpoints add up; a larger number makes them rarer and a resume slower. 10 to 25 suits most graphs. Run `CheckpointGrowthTest` (`DURABLE_GROWTH=1`) for your own sizes.

- **Upgrade every process before turning it on.** Older versions of the library cannot read the changes ("unknown checkpoint format cp2"). Turning it off again is safe: checkpoints are read whichever way they were written, in any mix. The library is still a proof of concept, so this format may change before a first release.
- **Only some values are recognised as unchanged**: strings, numbers, booleans, enums, trace steps, and lists and maps of those. Any other value, such as an object of your own class, is stored whole each time it appears, because its `equals` might call a changed value unchanged and lose it. Prefer these types in state.
- **Do not change a value in place** after a node has returned it; return a new one, as LangGraph4j expects.
- **Replaced values gain nothing.** A list is stored as an addition only if the new list begins with the old one. The trace is capped at 500 steps, and a list that has been cut is stored whole at each step; so is a state of which most entries change.
- A resume decodes up to `snapshotEvery` states, not one. Archiving and blob offload work on top as before.

## Running with several workers

A `Runner` claims the runs that need a worker, resumes each from its checkpoint, and keeps a lease on it while the graph runs. Start as many as you like, in any number of processes, on the same database.

On Postgres, `postgresRunner` (module `runner-postgres`) sets one up:

```kotlin
val runner = postgresRunner(dataSource, serializer) { saver -> refundGraph(saver) }
runner.start()

runner.submit("order-42", mapOf("orderId" to 42))                 // from any process
val state = runner.await("order-42", Duration.ofMinutes(1))       // from any process
```

The block returns the graph **before** `compile`; it is given the saver, for [destructive nodes](#destructive-nodes). `postgresRunner` creates the tables, adds the trace channel to the schema if it is missing, calls `addTracing()` and compiles. A graph with hooks or mappers must have the trace channel in its schema already. Compiled subgraphs need the longer way below.

Its settings are a `PostgresRunnerSettings`: every [runner setting](#settings), and these.

| Setting | Default | Meaning |
| --- | --- | --- |
| `interruptBefore`, `interruptAfter` | none | The nodes a run pauses before or after |
| `queue` | the unnamed one | The graph's queue. Two graphs in one database need a queue each |
| `migrate` | true | Whether to create or upgrade the tables. Turn it off if the database user may not |
| `allowedStateClasses` | none | Classes of your own that the state holds |
| `snapshotEvery` | 0 | How often a checkpoint is stored whole; 0 is always |

### The same, part by part

```kotlin
val store = PostgresHistoryStore(dataSource).apply { migrate() }
val queue = PostgresRunQueue(dataSource)              // one queue for each graph: PostgresRunQueue(dataSource, "chats")
val saver = EventLogCheckpointSaver(store, serializer)
val app = graph.compile(CompileConfig.builder().checkpointSaver(saver).build())

val runner = Runner(app, saver, store, queue)
runner.start()

runner.submit("order-42", mapOf("orderId" to 42))   // from any process
runner.status("order-42")?.status                    // RUNNABLE, RUNNING, WAITING, SLEEPING, DONE or FAILED
```

- **One saver per runner**, and the graph compiled with it. Runners on a queue may run [different versions of a graph](#changing-a-graph).
- **One queue for each graph.** A runner claims any new run in its queue, so two graphs in one database need queues of different names. Run ids, conversations and erasure are shared: one `Cleanup` and one `Archiver`, with either queue, look after all of them. Before you use a second queue, upgrade every process: an older version claims from all of them.
- **Submit through the runner.** It writes the input to the log, then queues the run. Submitting the same id again changes nothing, and completes a submission that was cut short.
- **Wait for a run** with `await(runId, timeout)`, from any process. It returns the final state as saved. It throws `RunNotCompleted`, with the error text, if the run failed or was cancelled, and `TimeoutException` if it is not done in time. A paused run is waited for like any other, and the timeout's message says that it is paused.
- **Inspect a run's state** at any point with `state(runId)`. It returns the last saved state whether the run is running, paused, failed, cancelled or done (or `null` if no checkpoint has been saved), reading from the log without disturbing any worker.
- **A graph with a [destructive node](#destructive-nodes) that is not traced** is refused when the runner is made, not when a run reaches the node.
- **Close it** when the process stops. `close()` claims nothing more and waits up to 30 seconds for the runs in progress.

### Settings

Settings are a `RunnerSettings` object, passed as the fifth argument. Every setting has a default; a runner reads them once, when it is made, so one object can be reused for several runners.

```kotlin
val settings = RunnerSettings<AgentState>()
settings.concurrency = 8
settings.lease = Duration.ofSeconds(60)
val runner = Runner(app, saver, store, queue, settings)
```

Set each one by naming the object (`settings.timers = timers`), not inside `apply { }`: there `timers = timers` would assign the setting to itself and change nothing, with no error.

| Setting | Default | Meaning |
| --- | --- | --- |
| `concurrency` | 4 | Runs executed at once |
| `lease` | 30 seconds | How long a silent worker keeps a run. Heartbeats are sent every third of it |
| `pollEvery` | 500 ms | How often to look for work |
| `maxAttempts` | 5 | Claims without finishing before a run is failed |
| `listener` | none | Told which node threw, when a run finishes, is to be retried, is abandoned or is handed back, and when polling fails. Set it to log errors. The causes it is given are what your node threw; `nodeFailed` also names the node, a parallel branch included, for graphs traced with `addTracing()` |
| `retry` | none | Whether and when to [retry a node that threw](#retries) |
| `timers` | none | Which pauses end [by themselves](#timers), and when |
| `clock` | system UTC | What timers are compared with |
| `handBackDelay` | the lease | How long a run this graph cannot go on with is left before the next claim |
| `spanRunId` | the run id | What `run.id` shows in spans: return a hash, or null to leave it out |
| `failureText` | the cause's class and message | The text stored for a failed run, in the queue, the log and spans |
| `stepLimit` | 25 | Most steps a worker takes on a run before it pauses or finishes; more fails the run ("Maximum number of iterations (25) reached"). A loop that never ends is stopped by it. **Raise it for long chains and loops.** Each claim starts the count again, so a run that pauses is not held to it as a whole |
| `configure` | nothing | Adds to each run's `RunnableConfig`, such as a parallel node's executor. Applied after `stepLimit`, so it can override it for a run |

### When a worker is lost

If a worker dies or stalls for longer than its lease, another claims the run and first writes a **claim event** to its log. From then on the old worker's writes are rejected.

- The node that was running **runs again**, and a stalled worker may still be running it too. Both use the same [idempotency key](#side-effects-the-idempotency-key), so send it with every side effect.
- Only writes to the run's log and its subgraphs' logs are rejected. What a node writes elsewhere is up to the node.
- Give the connection pool room for the workers and the heartbeat. A heartbeat that cannot get a connection loses the lease.

### Failures

| What happened | What the runner does |
| --- | --- |
| A node threw | [Retries](#retries) if the policy says so. Otherwise marks the run `FAILED`, with the cause in `status(runId)?.error`; `wake(runId)` retries from the last checkpoint. The cause is stored with its **message**, which often holds what the user typed: set `failureText` to store something else (see below) |
| A `ConcurrencyException`, or an `SQLException` for a database in trouble (no connection, deadlock, no SQLSTATE), from a node too | Leaves the run to be claimed again when the lease expires |
| An `SQLException` that would be the same next time: SQLSTATE class `0A`, `21`, `22`, `23`, `42` or `44`, such as a broken constraint | The same as any other error a node threw: the first row |
| Anything a [destructive node](#destructive-nodes) threw, a database error included | What its `Effect` says |
| `maxAttempts` claims without finishing | Marks the run `FAILED` |

The text of a failure is kept in the queue (`error`) and in the log (`RUN_FAILED`), and it goes to spans. To keep messages out of all three:

```kotlin
val settings = RunnerSettings<AgentState>()
settings.failureText = { cause -> cause.javaClass.simpleName }   // "IllegalStateException", no message
val runner = Runner(app, saver, store, queue, settings)
```

A listener is still given the exception itself, for your own logs. With `failureText` set, a span is given that text and nothing else, so its stack is gone too.

### Retries

By default a node that throws fails its run. A `RetryPolicy` tries again later:

```kotlin
val settings = RunnerSettings<AgentState>()
settings.retry = RetryPolicy.exponential(maxAttempts = 5, first = Duration.ofSeconds(10)) { cause -> cause is IOException }
val runner = Runner(app, saver, store, queue, settings)
```

- This waits 10, 20, 40 and 80 seconds, to at most an hour (`max`), then fails the run. The last argument picks the errors worth retrying; it is given the innermost cause.
- Between tries the run is `RUNNABLE`, not yet due, with the last error in `status(runId)?.error`. No worker is held, and `wake` cannot hurry it.
- Failures are counted **in the log**, so another runner or a restart continues the count. The count starts again when the run saves a checkpoint, and when it is given up.
- For different rules per node, implement `RetryPolicy`: it is told the node the run was about to run. For a parallel group or a compiled subgraph that is the group or subgraph, which share one count.
- By default there is no random jitter (`jitter = 0.0`), so runs that failed together are retried together. Pass `jitter` between `0.0` and `1.0` (for example `jitter = 0.25`) to reduce each delay by up to that fraction at random.
- If a runner stops after recording a failure and before telling the queue, the run is retried when the lease expires instead, which can be sooner than the delay. The failure is still counted.
- This differs from LangGraph4j's own retry policy, which retries at once in the same process and loses its place if the process stops. The two can be combined.
- A retried node runs again with the same [idempotency key](#side-effects-the-idempotency-key).

**Different policies for different nodes.** Name them in `nodeRetry`. A node named there is retried by its own policy and **never by the global one**:

```kotlin
val settings = RunnerSettings<AgentState>()
settings.retry = RetryPolicy.exponential(maxAttempts = 5, first = Duration.ofSeconds(10))
settings.nodeRetry = mapOf(
    "call-model" to RetryPolicy.exponential(maxAttempts = 8, first = Duration.ofSeconds(2)),
    "charge-card" to RetryPolicy.NONE,   // a failure here is for a person to look at
)
val runner = Runner(app, saver, store, queue, settings)
```

| A node that throws | Is retried by |
| --- | --- |
| Is in `nodeRetry` | Its own policy. `RetryPolicy.NONE` means it is not retried |
| Is not in `nodeRetry` | The global `retry` |

- **Name nodes by their ids.** The branches of a parallel group are retried together, whichever of them failed: naming **one branch gives the whole group that policy**, and the branches cannot name different ones (the runner refuses to start). The group can also be named as it is saved, `__PARALLEL__(A)` after the node it fans out from; that is the only way for a fan-out inside a flattened subgraph. A compiled subgraph is named by its own id.
- **Every key must be a node of the graph.** The runner refuses to start otherwise, so a misspelt name cannot leave a node on the global policy without anyone noticing.
- **Nothing is marked by default.** The library cannot tell which nodes do something that must not be repeated. Declare those as [destructive nodes](#destructive-nodes), which are never retried by the global policy.
- The attempt count is the run's, kept in the log as before; each policy applies its own limit to it.

A lost run or a database in trouble is not put to the policy: it follows the table [above](#failures).

### Destructive nodes

Some nodes do something that must not be done twice: charge a card, send a message, delete a record. The system that does it should be sent the [idempotency key](#side-effects-the-idempotency-key), but a key only helps if that system honours it. **Declare such a node, and the library records its work in the log, so that it is never repeated by accident.** It is for the calls themselves: do the transaction through a tool or MCP server, and use this to keep the run's record of it.

```kotlin
val charge = Effect(
    retry = EffectRetry.Never,                       // required: no default
    ifOutcomeUnknown = UnknownOutcome.PAUSE,         // required: no default
)

graph.addNode(
    "charge",
    saver.effect("charge", charge, AsyncNodeActionWithConfig.node_async(NodeActionWithConfig { state, config ->
        val key = config.idempotencyKey().orElseThrow()
        payments.charge(state.orderId(), key)
        mapOf("charged" to true)
    })),
)
graph.addTracing()                                   // supplies the key

val settings = RunnerSettings<AgentState>()
settings.effects = mapOf("charge" to charge)
val runner = Runner(app, saver, store, queue, settings)
```

**You must choose both, and neither has a default.** A declaration without them does not compile. A destructive node is also **never retried by the global `retry`**, nor by `nodeRetry` (naming one there is refused).

| `retry` | After the node throws |
| --- | --- |
| `EffectRetry.Never` | The run fails |
| `EffectRetry.With(policy)` | It is tried again as `policy` says |
| `EffectRetry.SameAsGlobal` | As the runner's `retry` says. Choose it only if running the node again is as safe as any other |

**What the log says.** The runner records that the node is starting, **before** the call, and its update after it returns. A worker that was replaced cannot record the start, so it never calls. If the node has to run again before the next checkpoint, for example because a parallel sibling failed, the log is in one of three states:

| The log says | Then |
| --- | --- |
| Started and finished | The recorded update is used. The node is not called |
| Nothing | It never started: it is called |
| Started, and nothing more | **The outcome is unknown**: it may or may not have happened. `ifOutcomeUnknown` decides |

An outcome is unknown after a crash between the work and its record, or when the node throws an error that does not say whether the work happened, such as a timeout. If the node knows that nothing happened (the call never left, or the system refused it), throw `EffectNotPerformed`: the node then counts as never started and the `retry` choice applies.

| `ifOutcomeUnknown` | Then |
| --- | --- |
| `RETRY_WITH_KEY` | The node is called again with the same key. Only if the system called treats a repeated key as one request |
| `PAUSE` | The run waits (`WAITING`) for a person. `RunnerListener.effectOutcomeUnknown` is called, and `runner.unresolvedEffects(runId)` lists what is open |
| `FAIL` | The run fails, and is not retried |

**Resolving a pause.** Find out what happened, then say so:

```kotlin
runner.resolveEffect(runId, key, EffectResolution.Done(mapOf("charged" to true)))  // it happened: go on with this update
runner.resolveEffect(runId, key, EffectResolution.NotDone)                         // it did not: run the node again
```

It returns false if the run is not waiting, the key is not open, or someone else answered first. Waking a paused run without answering only pauses it again.

- **The runner lists its destructive nodes** and their choices when it starts, through `RunnerListener.effectNodes`. Pass the same `Effect` to `effects` as to `effect(...)`: it is checked to name nodes of the graph. The retry choice itself travels with the failure, so a destructive node inside a parallel group or subgraph still follows its own declaration.
- The node's update must be serialisable. If it cannot be recorded, the work is done and its outcome stays unknown.
- The log cannot know whether a call that was cut short worked. **The key and the system's own deduplication remain the real protection**; this makes sure the run never repeats the work without a choice you made.
- Sagas (undoing earlier work by compensating nodes) are not included.
- **Upgrade every runner before deploying a graph that uses this.** It adds an event kind that older versions of the library refuse to read.

### Dangerous tools of a stock agent

LangGraph4j's ready-made agent (`AgentExecutor`) calls its tools between two nodes, where `effect` does not reach. If a worker is lost after its tool paid, the next worker calls the tool again. And if a tool throws, the agent hands the model the error as text, and the model may ask for the payment again. The `agent-tools` module protects such tools, without tracing or a change to the graph:

```kotlin
class Payments {
    @Tool("refunds an order")
    fun refund(@P("order") order: String, parameters: InvocationParameters): String {
        val answer = bank.refund(order, parameters.toolIdempotencyKey())   // send the key
        return if (answer.declined) "the bank declined it" else "refunded"  // what the model should hear
    }
}

val agent = AgentExecutor.builder()
    .chatModel(model)
    .toolsFromObject(Searches())                                            // harmless: may run again
    .effectTools(saver, Payments(), mapOf("refund" to Effect(EffectRetry.Never, UnknownOutcome.PAUSE)))
    .build()
    .compile(CompileConfig.builder().checkpointSaver(saver).build())
```

The two choices of an `Effect` mean what they mean for a [destructive node](#destructive-nodes), and so do `unresolvedEffects` and `resolveEffect`. To say that the work happened, give what the tool would have returned: `runner.resolveEffect(runId, key, toolDone("refunded"))`.

- **Every `@Tool` of the object must be named, and nothing else.** Building the agent fails otherwise. Put harmless tools in another object.
- **Return what the model should hear; throw what a person should see.** A protected tool that throws is not reported to the model: it fails the run or is retried, as its `Effect` says. Throw `EffectNotPerformed` when nothing happened. Arguments the tool cannot take count as nothing having happened, and fail the run.
- **For a tool with an executor of its own**, such as an MCP server's, use `effectTool(saver, specification, executor, effect)`. It must throw or set `isError` when it fails: an error returned as ordinary text is taken for success. LangGraph4j's `tool(mcpClient)` returns only the text.
- **The model can ask for the same work twice**, in one message or two, and each is a call of its own with its own key. A rule such as "one refund per order" belongs in the tool.
- Tools of one message are called in turn. If a later one fails, those that finished are not called again, and tools that are not protected are.
- Saved states hold LangChain4j messages. With LangGraph4j's `STD` serializer the saver needs `allowedStateClasses = listOf("dev.langchain4j.**")`; the agent's default, JSON, needs nothing.
- Leave these tools out of `RunnerSettings.effects`, which lists nodes. `AgentExecutorEx` is not supported.

### Changing a graph

Old and new versions of a graph can run side by side, as in a rolling deployment or a rollback. Nothing is versioned or rejected: a run **goes on at the next node saved in its checkpoint**, and a runner can take it if its graph has that node.

| Change | A run part way through |
| --- | --- |
| Add, remove or rewire nodes away from its next node | Goes on, following the edges of the graph that runs it |
| Insert a node just before its next node | Goes on at its next node. **The inserted node is skipped** for this run |
| Remove or rename its next node | Handed back to a graph that has it |
| Reduce the parallel group it is about to run to one branch | Handed back |
| Add a branch to that group | Goes on, running the new graph's branches |

A runner that cannot go on **hands the run back**: it stays `RUNNABLE`, `status(runId)?.error` names the missing node, the log is not touched, no attempt is counted, and an approval already given is kept. The listener's `handedBack` is told each time. A run that no deployed graph can take waits for ever, so watch for it.

To keep changes compatible both ways:

- **Remove or rename in two steps.** First deploy the new node alongside the old one and route new work to it. Remove the old node once no active run is heading there: check with `runner.runs(status)` and `runner.nextNode(runId)`.
- **Keep node names stable.** Idempotency keys are made from them.
- **Change state by adding.** Read a new key with a default, since older runs lack it. Do not remove or retype a key that a deployed version reads, and keep your classes in state serialisation compatible. The runner does not check state: a state it cannot read fails the run.
- **Interrupts follow the graph that runs the node.** While versions differ, a pause added in one does not apply in the other.

Only the graph's own nodes are checked. A run whose next node is missing **inside a compiled subgraph** fails; `wake` it once a graph that has the node is running. Resuming without a runner, LangGraph4j throws `node with id: '…' doesn't exist!`.

### Pauses and approvals

A run that LangGraph4j interrupts is left `WAITING`. Answer it with a **signal** that carries a state update:

```kotlin
val result = runner.signal("order-42", signalId = webhook.eventId, update = mapOf("approved" to true), node = "ship")
```

| Result | Meaning | A webhook handler should |
| --- | --- | --- |
| `DELIVERED` | Recorded. The run goes on with the update | Acknowledge |
| `DUPLICATE` | This id was already recorded. Nothing changed | Acknowledge |
| `NOT_WAITING` | The run cannot take it. Nothing was recorded | Check `status(runId)`: ask for redelivery if the pause may still come, otherwise drop it |

- **One effect per id**, for the life of the run's log, from any process: after the run has paused again or finished too.
- **A pause takes one signal.** A second one, with another id, is `NOT_WAITING`.
- **Name the pause** with `node`, the node the run will go on to. Without it, a signal never delivered to an earlier pause can answer a later one.
- **`signal` stores nothing for later.** One that arrives before the run has paused is `NOT_WAITING`: try again, or use `signalOrKeep` (below). A node that asks for approval should expect a quick answer to come too early.
- If `signal` throws, call it again with the same id.
- The library receives no webhooks itself: call `signal` from your handler.

**Answers that come early.** `signalOrKeep` keeps a signal that arrives before its pause, and the run takes it when it gets there:

```kotlin
val result = runner.signalOrKeep("order-42", signalId = webhook.eventId, node = "ship", update = mapOf("approved" to true))
```

- It returns `KEPT` if the run is not at that pause yet, and otherwise what `signal` returns. A webhook handler can acknowledge `KEPT`: it is stored, and a redelivery is a `DUPLICATE`. `NOT_WAITING` means that the run was never submitted, is done or was cancelled.
- `node` is required, and must be a node of the graph. Kept signals for a node are taken in order, one to a pause.
- **An answer that comes too late is kept as well.** If the run goes back to that node in a loop, it answers the next pass. A timer that moved the run on, a chat's next turn: where a late answer must not count, use `signal`, which refuses it.
- `KEPT` does not promise that the run takes it: the run may end or go another way.
- A run that finds a kept answer at its pause goes on at the next poll, by default within half a second. The listener is still told that it paused.
- Kept signals are erased and archived with the run.
- **Upgrade every worker first.** An older version does not look for kept signals.

`wake` does the same as `signal` without an id, for a person or a script acting once. Use one or the other for a given pause.

```kotlin
runner.wake("order-42", mapOf("approved" to true))
```

- `wake` returns false if the run is not waiting, sleeping or failed, including when someone else woke it first.
- The update is recorded in the log, so a crash after waking does not lose it.
- LangGraph4j skips an `interruptBefore` or `interruptAfter` pause when it resumes. The runner checks for them, so **a crash cannot skip an approval**.
- It does not check pauses set on a **compiled** subgraph. Flatten the subgraph if it needs approval.

### Timers

A timer ends a pause at a given time, such as a reminder or an approval that times out. The graph pauses as usual; the runner asks your `TimerPolicy` what to do:

```kotlin
val settings = RunnerSettings<AgentState>()
settings.timers = TimerPolicy { node, state ->
    if (node == "escalate") Timer(Instant.parse(state.value<String>("deadline").get()), mapOf("approved" to false))
    else null   // wait for a signal
}
val runner = Runner(app, saver, store, queue, settings)
```

- It is given the node the run will go on to, and the state at the pause. Return a `Timer` with the time and an optional state update, or null.
- The run is `SLEEPING` until then. A signal or `wake` before the time goes on at once, with your update, and **the timer's update is not applied**.
- The timer is **recorded in the log** when set and when it fires. It fires once: a time that passes while no runner is running fires when one starts.
- The first timer recorded for a pause stands. Derive the time from state where you can: if a runner stops before recording it, the policy is asked again, and "an hour from now" then means a later hour. A node that interrupts itself again starts a new pause.
- Timers are checked every `pollEvery`, so one fires up to that late, later if every worker is busy.
- Delays are timed by the queue's clock and compared with the runner's `clock`. A runner whose clock is behind puts the run back to sleep until its clock agrees.
- `interruptBefore` and `interruptAfter` pauses, and nodes that interrupt themselves, can all have timers. Pauses inside a compiled subgraph are [not checked](#pauses-and-approvals) after a crash.

### Cancelling a run

```kotlin
runner.cancel("order-42", reason = "the customer withdrew")   // true if this call cancelled it
```

A cancelled run is `CANCELLED`: it is never claimed, woken or signalled again, and `reason` is kept as its error text. Its log stays, so you can still read what it did, and it is erased and archived like a finished one.

- **A run that is not being worked on** (waiting for a worker, paused, sleeping, failed) stops at once. Cancelling a `FAILED` run closes it.
- **A run a worker is in the middle of cannot be interrupted.** LangGraph4j cannot stop a node, so the node it is in runs to its end. But the cancellation is written to the log first, so nothing that node or a later one does is saved, as if the worker had lost the run (the runner does not report that as abandoned). The run is not claimed again.
- **Side effects of that last node still happen.** A node that must not be cut off halfway is an [`effect`](#destructive-nodes). One cancelled between its start and its end is left in `unresolvedEffects(runId)`: nobody recorded what the call did, so look at the provider, as you would after a crash.
- False if there is no such run, it is `DONE`, or it was already cancelled. A `DONE` run is not changed.
- Safe to call from any process and again after it throws. If a process dies between the two writes (the log, then the queue), the next `cancel` finishes it, and so does the next worker to claim the run.
- The listener's `finished` is told `CANCELLED`, and `durable.runs.finished` counts it with `status=cancelled`, from the process that cancelled.
- A custom `RunQueue` needs `cancel`. The queue contract in `testkit` checks it.

### Inspecting runs

For dashboards, alerts, manual triage and rolling upgrades, a `Runner` (and the underlying `RunQueue`) exposes read-only inspection queries scoped to its queue:

```kotlin
val counts = runner.counts()                            // e.g. {WAITING=12, FAILED=2, DONE=410}
val failed = runner.runs(RunStatus.FAILED, limit = 50)  // ordered by run id; pass after = failed.last().runId for the next page
val next = runner.nextNode("order-42")                  // next node in the active checkpoint (heads only, no state decode)
val state = runner.state("order-42")                    // latest saved state, running or finished
```

- `runs` and `counts` use a single indexed query on `(queue, status, run_id)` and do not load event logs.
- `nextNode` reads event heads only and never decodes saved state or touches the saver's ownership cache.
- Combine `runs(RunStatus.WAITING)` with `runner.unresolvedEffects(run.runId)` to find runs waiting on an ambiguous destructive effect, or with `runner.nextNode(run.runId)` to check whether any run still targets a node you plan to remove.

Finished runs stay in the queue until [erased](#deleting-user-data).

### Not built yet

Nothing is listed here now.

## Metrics and spans

The library reports what it does through `Telemetry`, an interface whose methods all do nothing unless you override them. Pass one to the stores and the runner:

```kotlin
val telemetry = OpenTelemetryTelemetry(openTelemetry)       // from the otel module
val store = PostgresHistoryStore(pool, telemetry = telemetry)
val settings = RunnerSettings<AgentState>()
settings.telemetry = telemetry
val runner = Runner(app, saver, store, queue, settings)
```

Calls must be quick, and exceptions from them are ignored, so a broken exporter cannot fail a run. For another system than OpenTelemetry, implement `Telemetry`; the names and units are in `Metric`.

| Name | Kind | Means |
| --- | --- | --- |
| `durable.appends`, `durable.append.conflicts` | counters, by `kind` | Appends tried, and appends rejected because the log had moved on. The kind is that of the first event: `checkpoint_saved`, `run_claimed`, `run_woken`, `effect`... |
| `durable.append.time` | ms | How long an append took. `kind=checkpoint_saved` is a save: take its p99 for save latency |
| `durable.claim.delay` | ms | How long a run was **due** before a worker claimed it. Time held back on purpose, by a retry delay, a timer or a hand-back, is not in it |
| `durable.resume.time` | ms | Rebuilding a run from its log: from reading its latest checkpoint to having claimed it. The graph's own work is not in it |
| `durable.backlog`, `durable.backlog.age` | gauges, ms | Runs due and not claimed, and how long the longest waiting has been due |
| `durable.claims`, `durable.runs.finished` (by `status`) | counters | Runs claimed, and runs a worker was done with |
| `durable.log.events` | distribution | Events in a run's log when it ended: how the log grows |
| `durable.retries`, `durable.abandoned`, `durable.handed_back` | counters | Runs put back for a retry; runs a worker stopped on because another had them or the database failed; runs left for a runner whose graph has the node |
| `durable.effects.unknown` | counter | A [destructive node](#destructive-nodes) whose outcome is unknown is waiting for a person. Worth an alert |

**Spans.** A runner starts a `durable.run` span when it claims a run and ends it when it is done with it, with `run.id`, `epoch`, `attempt` and, at the end, `status`. It is marked failed with the exception, message and stack included, if the run failed or is to be retried. **Run ids and exception messages go to your tracing backend, which erasing cannot reach.** Use opaque run ids, or set `spanRunId` (return a hash, or null to leave `run.id` out) and `failureText` (see [Failures](#failures)). Spans of nodes are not made, and the run's span is not made current on the graph's threads.

**Reading them.**
- Every runner reports the **whole queue's** backlog: take the largest across runners, not the sum. Reading it counts the due runs in the queue's table, so set the exporter's interval to seconds, not milliseconds.
- A rising conflict rate with a steady load usually means workers are losing their leases (a heartbeat that cannot get through), or something else writes to the logs.
- A claim delay that grows with a backlog that grows means more runners or more workers per runner are needed. A claim delay that grows with an empty backlog means polling is too slow: lower `pollEvery`.
- `RunQueue.backlog()` is part of the interface: a queue of your own must implement it.

## Large payloads

Every checkpoint is one row of the log, and holds the whole state. A state of megabytes makes every save and every resume that large. **`BlobOffloadingStore`** wraps your store and keeps each payload of a chosen size or more in a blob store, with a short reference in the log:

```kotlin
val log = PostgresHistoryStore(pool)
val store = BlobOffloadingStore(log, FileBlobStore(Path.of("/mnt/shared/blobs")), threshold = 64_000)
// give `store`, not `log`, to the saver, the runner and Cleanup
```

`threshold` is in characters and has no default: pick it from the sizes of your states and the cost of a blob read. It cannot be below 1,000.

- **Blob stores**: `S3BlobStore` (from `blob-s3`, for Amazon S3, MinIO, Cloudflare R2 or GCS S3-interop), `FileBlobStore` (a shared POSIX disk), `InMemoryBlobStore` (tests), or your own: `BlobStore` has four methods, `put`, `get`, `delete` and `list`.

```kotlin
val store = BlobOffloadingStore(log, S3BlobStore(s3Client, bucket = "my-durable-bucket", prefix = "payloads"), threshold = 64_000)
```
- **A crash between the upload and the append** leaves a blob that nothing refers to, never a reference to nothing. Such blobs cost space only. `store.removeOrphans(runId, olderThan)` removes a run's, and must be given a period longer than any append takes. An append that loses to another writer removes its own blobs.
- **A read** gives the whole payload back, and checks it against the length and hash written with it. A blob that is gone or changed throws `BlobMissingException` or `BlobCorruptException`.
- **Resuming** reads the references, and fetches the blobs of only the events it needs. The checkpoint saver's lazy reading still works: a reference holds the first 300 characters of its payload.
- **Erasing** a conversation erases its blobs too. They are kept under a hash of the run's id, so the blob store's key names do not say whose they are. If the blob store is down, the erasure throws after the log is gone: call it again, and it finishes.
- **Every process that reads the log must read it through the wrapper**, with a blob store that sees the same blobs. A process that reads the log directly sees references where payloads should be. Upgrade every process before turning it on, and **do not turn it off** while references are in the log.
- `durable.blobs.offloaded` counts the payloads kept in blob storage, and `durable.blob.bytes` is their sizes.
- Blob-store backups, and the versions that S3 or a disk keeps, are not reached by erasing. Set their lifetimes where they are kept.

**Files do not belong in state.** Offloading keeps the database's rows small, not the total: every checkpoint holds its own copy of the state. Keep documents and images in a store of your own, put a reference that names **one version** in state, upload with the node's idempotency key, and delete them [when the conversation is erased](#data-kept-elsewhere). The [refund desk](../examples/refund-desk/README.md) shows it.

## Archiving old conversations

A finished conversation costs database space for ever. **Archiving** moves the log of a conversation that has been quiet for a period you choose out of the database, into a blob store, and leaves one small marker row. The conversation can still be read, more slowly. Like erasing, it **happens only if you ask for it**: nothing is archived unless a period is set.

```kotlin
val log = PostgresHistoryStore(pool)
val archive = ArchivingStore(log, FileBlobStore(Path.of("/mnt/shared/archive")))
// give `archive`, not `log`, to the saver, the runner, Cleanup and anything that reads history

val archiver = Archiver(
    archive, registry, queue,
    ArchivePolicy(anonymous = Duration.ofDays(30), known = Duration.ofDays(90)),
)
archiver.run()   // from a scheduled job, as for Cleanup.run()
```

- **What is archived**: conversations in the registry, not shared ones (such as an ADK user's state), whose log has had no event for the period and whose run is over: not runnable, running or sleeping, and not waiting unless `includeWaiting = true`. A log written to meanwhile is kept. The log and its subgraphs' logs go together.
- **An archived log is read-only for ever.** An append throws `LogArchivedException`, and a run that was archived cannot be resumed. So the period must be longer than any run can be paused for, and a run that people may still wake should not be archived: leave `includeWaiting` off.
- **Reading** an archived log gives the same events, `nextSeq` and heads as before. The whole log is loaded and kept in a small cache (`cacheSize`), so a conversation that is read often is slow once and quick after. `durable.archive.loads` counts the loads: a high rate means the period is too short.
- **Crash safety**: the archive is uploaded first and the log swapped for its marker second, in one transaction. A crash between leaves the log as it was and an archive that nothing refers to, which the next attempt replaces. An archive is checked against a hash when it is read.
- **Erasing** an archived conversation, on request or by retention, erases its archive. Archives are named by hashes. Archive before retention ends, not after: retention counts from the last event, which the archive keeps.
- **Under blob offload**: put `ArchivingStore` *under* `BlobOffloadingStore`, as in `BlobOffloadingStore(ArchivingStore(log, archiveBlobs), payloadBlobs, threshold)`, so that archives hold references and stay small.
- **Space comes back after the database vacuums.** Deleting rows leaves the space in the table until `VACUUM`; `VACUUM FULL` gives it back to the disk and locks the table.
- **Every process that reads the log must go through the wrapper.** One that reads the log directly sees a marker where the events were. Upgrade every process before archiving anything: older versions refuse the new `ARCHIVED` kind.
- Backups of the blob store, and the versions it keeps, are not reached by erasing.

## Deleting user data

Events are never edited, but a **whole conversation can be erased**. The library provides the means; **your deployment sets the policy**. Nothing is erased unless you ask for it or set a retention period.

### 1. Say whose each conversation is

```kotlin
val conversations = PostgresConversationRegistry(dataSource).apply { migrate() }

// Graph runs
val settings = RunnerSettings<AgentState>()
settings.conversations = conversations
val runner = Runner(app, saver, store, queue, settings)
runner.submit("chat-42", input, subject = Subject.anonymous("a-7f3c"))

// ADK sessions: a known user with the session's user id, unless you say otherwise
val sessions = LogSessionService(store, conversations) { _, userId ->
    if (userId.startsWith("a-")) Subject.anonymous(userId) else Subject.known(userId)
}

// A visitor signs in
conversations.reassign(from = Subject.anonymous("a-7f3c"), to = Subject.known("user-123"))
```

- **This cannot be filled in reliably later**, so record it from the start. A retention period can be set at any time.
- Give anonymous visitors an id of their own, so that one person's data can be found.
- Without the runner, call `conversations.register(runId, subject, Instant.now())` before the first write.
- Conversations created without a registry are not recorded, and are never erased until you register them.
- `reassign` changes who owns a conversation, not the user id ADK stored it under.

### 2. Erase one subject on request

```kotlin
Cleanup(store, conversations, queue).erase(Subject.known("user-123"))
```

This takes everything recorded for them at once, however recent: logs, compiled subgraph logs, ADK user state and queue rows. A run in progress can write nothing more, but **the node it is running still runs to its end**. If the call fails, call it again. If the person may be chatting at that moment, call it again afterwards: a turn being saved during the erasure can bring back their ADK user state.

### 3. Erase old conversations on a schedule

```kotlin
val cleanup = Cleanup(
    store, conversations, queue,
    Retention(anonymous = Duration.ofDays(30), known = null),   // null keeps for ever
)
do {
    val report = cleanup.run(limit = 1_000)
    report.failures.forEach { (id, error) -> log.warn("could not erase $id", error) }
} while (report.more)
```

Run it as often as you need, with cron, a Kubernetes CronJob or a timer in your application. Runs may overlap, and a run that stops part way is finished by a later one.

A conversation is erased only if:

- **it is quiet**: its log has had no event for the retention period, and
- **no work is pending**: its run is not runnable, running or sleeping. A run waiting for `wake` is kept unless `includeWaiting = true`.
- **for a session, or anything else not in the queue**: no run of the same subject has work pending either, since that run may need it. Other finished runs are erased as usual.

ADK user state is erased after the user's last conversation. Data can outlive its period by up to the time between runs.

- **Always pass the queue** if runs go through one. Without it, paused work looks finished.
- A session is protected by a run only if **both are recorded under the same subject**. Give `submit` the subject that the session service derives. A run submitted just as an old session is being erased does not save it.

### Data kept elsewhere

What your application keeps about a conversation outside the library, such as files, tickets or rows of its own, is yours to delete. Give `Cleanup` a listener, and it is told of each conversation it erases, on request or by retention:

```kotlin
val cleanup = Cleanup(store, conversations, queue, retention, listener = ErasureListener { conversation ->
    documents.deleteAll(conversation.logId)      // for a graph run, the run id
})
```

- It is called **after** the logs are erased, so that nothing is deleted for a conversation that is then kept. The logs cannot be read any more: file your data under the run id, or keep your own index.
- If it throws, the conversation stays recorded and is dealt with again: by the next `run`, or when you call `erase` again. So it **may be called more than once**, and deleting what is already gone must be harmless.
- It is also called for ADK sessions and user state, with their log ids.
- Record whose a conversation is **before** you store anything about it elsewhere, or erasing cannot find it.

### What erasing does not reach

- **ADK app state** belongs to nobody. Keep personal data out of it, and out of anything shared between people, such as an approval given by someone else.
- **Backups** of the blob store, and the old versions its provider keeps, if you use `BlobOffloadingStore` or `ArchivingStore`.
- **Backups** and Postgres's own logs and replicas keep copies until they expire. Deleted rows also stay on disk until Postgres vacuums them.
- **Your logs, the model provider and anything a node sent elsewhere.**

### Things to know

- An erased id **cannot be used again**, except a user's ADK state. Writing to it throws `LogErasedException`.
- To enforce that, the database keeps a SHA-256 hash of each erased id. It does not contain the id, but someone holding the table could test whether a guessable id was erased, such as an email address or a customer number. **Use opaque ids for runs and conversations** (a random UUID, or a case number that means nothing outside your system) and keep who they belong to in the [registry](#1-say-whose-each-conversation-is). The hash is not salted: a secret in it would mean every erased id became writable again if the secret were lost.
- `_subgraph_` in a graph run id is reserved for compiled subgraphs.
- **Upgrade every process before erasing anything.** Older versions do not check for erased logs, and would write them again.
- Each append to Postgres now takes one more round trip. The cost has not been measured.

## Conversation context with ADK

`LogSessionService` is an ADK session service over the same store, so ADK's context compaction works from the log. Summaries are stored like any event and are not made again after a restart. The events they cover stay in the log.

```kotlin
val sessions = LogSessionService(store)
sessions.createSession("shop", "user-1", ConcurrentHashMap<String, Any>(), "chat-1").blockingGet()

val chatBot = App.builder().name("shop").rootAgent(agent)
    .eventsCompactionConfig(EventsCompactionConfig.builder().compactionInterval(5).overlapSize(1).build())
    .build()
val runner = Runner.builder().app(chatBot).sessionService(sessions).build()
```

Inside a graph node, use `runOnce` so that a rerun does not ask the model again:

```kotlin
graph.addNode("chat", AsyncNodeActionWithConfig<AgentState> { state, config ->
    val events = runner.runOnce(
        sessions, "user-1", "chat-1", config.idempotencyKey().orElseThrow(),
        Content.fromParts(Part.fromText("Where is my order?")),
    ).blockingGet()
    CompletableFuture.completedFuture(emptyMap())
})
```

- A turn that was answered is returned from the log. A turn that stopped before its answer, or got an empty or error reply, runs again, and its first message stays in the conversation.
- `runOnce` treats the first final response as the answer, so use it with a single agent.
- One writer per session: appending to a session object that is out of date throws `ConcurrencyException`. Load the session again.
- An event is stamped one millisecond later if it would not be later than the one before it. ADK can otherwise drop it from context.
- `app:` and `user:` state is shared. It is saved just after the event that changed it, not atomically.
- `deleteSession` is not supported: [erase](#deleting-user-data) conversations instead.
- Every load reads the whole session log.
- Tested with a scripted model, `gpt-4o-mini` and a small local model: see the [model tests](../model-tests/README.md).

## Managed context for a stock agent

LangGraph4j's ready-made agent sends the model every message, or the last few. The first grows without limit and repeats values that have changed since; the second forgets. The `managed-context` module gives it a compact context instead, with ADK writing the summaries:

```kotlin
val settings = ManagedContextSettings()
settings.facts = listOf("orderId", "refundAmount")   // what the model must know exactly: state keys, or
settings.lookUpFacts = { state ->                    // values looked up before each call of the model
    mapOf("refundAmount" to shop.refundAmount(state.value<String>("orderId").get()))
}
settings.memory = listOf("language")                 // user state keys to tell it
settings.conversationKey = "conversationId"          // state key: one conversation, many runs

val compactor = TailRetentionEventCompactor(LlmEventSummarizer(summaryModel), 10, 2_000)  // ADK's: keep 10 messages, start at 2,000 tokens
val context = ManagedContext(LogSessionService(store, conversations), compactor, "shop", "customerId", settings)

val agent = AgentExecutor.builder().stateSerializer(messageIdSerializer()).chatModel(model).managedContext(context).build()
    .compile(CompileConfig.builder().checkpointSaver(saver).build())

// One run for each thing the customer says: only the new message, and the facts that are not looked up
runner.submit("chat-42-$messageId", mapOf(
    "messages" to customerMessage("Where is my refund?", messageId),
    "customerId" to "user-1", "conversationId" to "chat-42",
    "orderId" to "A-1",
), Subject.known("user-1"))
```

Before each call the model is given the summary, the messages it does not cover, and then, just before the message to answer, a **record**:

```
Earlier in this conversation (summary):
...
(the latest messages, as they were said)
Current record, read just now. It is newer than everything above: where they differ, the record is right.
- orderId: A-1
- refundAmount: 850
Known about this customer:
- language: de
(the message to answer)
```

The record's place matters. When a case had been decided without a word in the chat, `gpt-4o-mini` gave the outdated answer 40 times of 40 with the record at the top, and the right one 40 times of 40 with it here.

| | Owned by | Also found in |
| --- | --- | --- |
| This run's messages, and the facts | The graph's state, or your own system for facts that are looked up | The ADK session (messages as they were, facts as session state) |
| Earlier runs' messages, and the summary | The ADK session | |
| What is remembered about the customer | The ADK [user state](#long-term-user-context) | |
| The summary and record the model was last given | | The graph's state, as `managedContext` |

- **Put what must be right in `facts`**, a promise or an agreed date included. A summary can lose it: with `gpt-4o-mini`, one of ours lost a promised gift. A fact with no value is not told.
- **Look up what can change outside the run** with `lookUpFacts`. It is asked right before each call of the model, so the record is right after a tool changed something, and when a run goes on that waited for a person. A fact kept in the state is only as new as the state: give each run the current value, and have a tool that changes it update the state.
- A lookup counts more than the state. A fact it leaves out is taken from the state, so do not keep a copy there. It may only return names listed in `facts`.
- **Write a lookup that only reads**, takes the customer from the state and never from a message, and has a timeout. If it throws, the model is not called, and your `retry` policy tries the step again.
- **A changed value needs nothing more**: the record says the new one and that it counts. A customer who corrects themselves just sends another message.
- **A message taken back is another matter.** If one that was already copied is changed or removed in the graph's state, the conversation goes on in a new session with the messages that still stand, because a summary may repeat what was removed. It costs one new summary. The old session is not sent to a model again but stays in the log: this is not [erasing](#deleting-user-data).
- **An answer is recorded as soon as it is there.** If a worker is lost before its next checkpoint, the next one uses it and does not ask the model again.
- **One run at a time for a conversation.** A second one is refused, and tried again when its lease has run out: up to 30 seconds by default. Submit the next message when the run before it is finished.
- Give the runs **the same subject** as the session service derives, so that erasing a customer finds both.
- Each call of the model reads the conversation's whole session log, and the user state's. An error of the summary model fails the step, which your `retry` policy tries again.
- **The agent can also run inside a node of your own graph**, compiled without a saver, with the node's [idempotency key](#side-effects-the-idempotency-key) as its thread id. If the node is run again, the model's earlier replies come from the session. `examples/trip-planner` does this to read what a customer wrote.
- `managedContext` replaces a `conversationContextPolicy`. `AgentExecutorEx` is not supported.

### Message ids

LangGraph4j drops a message equal to one it already has. A customer's second "yes" is then lost, and so is a second identical answer. `customerMessage` gives a message an id, so that a repeat is kept and a redelivery is still dropped:

```kotlin
customerMessage("yes", id = webhook.messageId)
customerMessage("yes", conversation = "chat-42", sentAt = webhook.sentAt)    // for a channel without ids
```

- `sentAt` must be the time **the channel** put on the message. The time you received it is another one at each delivery.
- Replies are given ids too, from the message they answer, and tool calls if the model repeats or omits theirs.
- **Use `messageIdSerializer()`** (the agent's JSON format, and it reads what that wrote) or `Serializers.STD`. The agent's default loses a customer message's id at the first checkpoint, and a message delivered again is then taken for a new one.
- With a run per message, make the run id from the message id, as above: `submit` then refuses the second delivery.

## Long-term user context

What should outlast one conversation, such as a name or a preference, goes in the **user state**: ADK's `user:` entries, shared by all of a user's sessions. You can use it without a session:

```kotlin
sessions.updateUserState("shop", "user-1", mapOf("name" to "Ann", "language" to "en"))
sessions.userState("shop", "user-1")                                  // {name=Ann, language=en}
sessions.updateUserState("shop", "user-1", mapOf("language" to null)) // removes it

// A value that builds on the old one: nothing written in between is lost
sessions.updateUserState("shop", "user-1") { current ->
    mapOf("orders" to (current["orders"] as? Int ?: 0) + 1)
}
```

Give keys **without** the `user:` prefix. Values are stored as JSON.

### In a graph

The `graph-context` module has a node that loads it into graph state, and one that writes back:

```kotlin
val userOf = { state: AgentState, _: RunnableConfig -> state.value<String>("userId").orElse(null) }

graph.addNode("load", loadUserContext(sessions, "shop", userId = userOf))
graph.addNode("save", saveUserContext(sessions, "shop", userOf) { state ->
    mapOf("lastTopic" to state.value<String>("topic").orElse(null))
})

// In a later node
val context = state.value<Map<String, Any>>(USER_CONTEXT_KEY).orElse(emptyMap())
```

- Put the user id in the run's input. A null id loads an empty map and saves nothing.
- The loaded context is **a copy, saved in the run's checkpoints**. A resumed run sees it as it was; load again to see later changes.
- A save node can run again after a failure. Setting values twice is harmless, but overwrites a change made in between. Make counters safe to repeat yourself.

### In an ADK agent

An agent's session already includes the user state. Name an entry in the instruction as `{user:name}`, or `{user:language?}` if it may be missing.

**Say that the value is current.** After a value changes, the old one is still in the conversation. Wording such as this helps the model choose:

```
Current record, which replaces anything said earlier in the conversation: the user's delivery city is {user:city}.
```

In [our tests](../model-tests/README.md), `gpt-4o-mini` followed the new value with or without it. A small local model followed it 6 times in 6 with this wording and 3 in 6 without, and once in 6 gave the old value after the earlier turns were summarised. Test with the model you will use.

### When the context changes

| Who is reading | What it sees |
| --- | --- |
| An ADK agent, through `{user:name}` | The value as it is when the turn starts: the session is loaded for each turn |
| A graph node, from the loaded copy | The value as it was when the load node ran, also after a resume |

So **one run can hold both**: a graph node may see an old value while an agent in the same run sees the new one.

- To keep the same data throughout a run, load once.
- Where the latest value matters, such as before a payment or after a long wait for approval, add another load node just before that step.

**Do not copy every change into the session.** The user state says what is true now; session events say what happened. Changes added as messages leave old values in earlier turns and summaries, use up context, and can be blurred by compaction. Add one only when the change is **part of the conversation**, such as an address changed halfway through an order. A user who says so in chat has already recorded it; for a change made elsewhere, have your application append a short message.

### Things to know

- **Nothing is learned automatically**, and there is no search over past conversations. The context holds what your code or agents write.
- Changes to the same entry overwrite each other: the last one wins.
- Reading it reads the user's whole history of changes, which only grows. Write when something changes, not on every turn.
- It is [erased](#deleting-user-data) with its subject. Record graph runs under **the same subject**, or the copies in their checkpoints are missed.
- For [cleanup](#3-erase-old-conversations-on-a-schedule), reading does not count as activity: once a subject has no other conversations, context unchanged for their retention period is erased.

## Troubleshooting

| Message or symptom | Cause and fix |
| --- | --- |
| `The graph's schema needs TRACE_KEY to traceChannel()` | Add the channel to the schema passed to `StateGraph` |
| `Compiled subgraph '…' cannot be traced` | Pass the `StateGraph` instead of compiling it |
| `Nested subgraph '…' cannot be traced` | Flatten it into one level |
| `An idempotency key needs a thread id` | Set `RunnableConfig.threadId` |
| A node is missing from the trace | It was added after `addTracing()`, or not wrapped |
| `log … was erased` | The conversation was [erased](#deleting-user-data). Use a new id |
| `Resume request without a configured checkpoint saver!` or `… without a valid checkpoint!` | A compiled subgraph that is not [listed or has no saver](#compiled-subgraphs), or a run that never saved: start it with `GraphInput.args` |
| `ConcurrencyException` from the saver | Another process wrote to the run. Check it has stopped, then call `saver.forget(runId)`. A runner handles this itself |
| `the graph must be compiled with this runner's saver` | Pass the runner the same saver instance as `CompileConfig` |
| A run stays `SLEEPING` past its time | No runner is started, every worker is busy, or the runners' `clock` is behind |
| A run stays `RUNNABLE` | No runner is started on this queue, or none has [its next node](#changing-a-graph): see `status(runId)?.error` |
| `reusing() needs the idempotency key` | Call `addTracing()` and set a thread id |
