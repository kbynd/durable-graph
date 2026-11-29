# Tracing LangGraph4j graphs: user guide

The tracer records, for every node that runs, which earlier steps led to it. When a run fails, you can see the path to the failure. It works with graphs you already have, without changing their nodes or edges.

**Status:** a prototype. Nothing is published, and APIs may change. Tested with LangGraph4j 1.9.10 on JDK 17.

This project does not run your graph: LangGraph4j does. It does not yet provide durable resume either (see [Resuming runs](#resuming-runs)).

## Add it to your build

Nothing is published to a repository, so include a checkout of this project in your build. In your `settings.gradle.kts`:

```kotlin
includeBuild("../durable-graph") {
    dependencySubstitution {
        substitute(module("durable:trace-langgraph4j")).using(project(":trace-langgraph4j"))
    }
}
```

In your `build.gradle.kts`:

```kotlin
dependencies {
    implementation("durable:trace-langgraph4j")
}
```

The module brings LangGraph4j with it. Use a Kotlin version at least as new as the one in this project's `build.gradle.kts`.

## Quickstart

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

Pass the `StateGraph` itself to trace a subgraph. This is also the setup that [resumes reliably](#resuming-runs). The parent's schema must contain the trace channel.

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
- With the default serialiser, everything in graph state must be `Serializable`.
- `addTracing()` replaces the graph's nodes through `StateGraph.reduce`, which is not designed for that. Test again before upgrading LangGraph4j.

## Resuming runs

Resume is LangGraph4j's, using whichever checkpoint saver you configure. `MemorySaver` does not survive a restart. A saver over this project's event log exists only as experimental code under `spikes/` and is not for use.

Behaviour of LangGraph4j 1.9.10 to design for:

- **Parallel groups rerun whole.** If a run stops while one branch is working, every branch in the group runs again, including finished ones.
- **Nodes can repeat.** Use the idempotency key for anything with side effects.
- **Compiled subgraphs can block or corrupt resume:**

| Compiled subgraph | Resume |
| --- | --- |
| No checkpoint saver | Fails if the run stopped before or inside it |
| Saver, releasing checkpoints (default) | Fails if the run stopped just before it started, or after it finished and before the parent saved |
| Saver, `releaseThread(false)` | In a loop, can skip the subgraph and roll state back, with no error |

Prefer flattened subgraphs.

## Troubleshooting

| Message or symptom | Cause and fix |
| --- | --- |
| `The graph's schema needs TRACE_KEY to traceChannel()` | Add the channel to the schema passed to `StateGraph` |
| `Compiled subgraph '…' cannot be traced` | Pass the `StateGraph` instead of compiling it |
| `Nested subgraph '…' cannot be traced` | Flatten it into one level |
| `An idempotency key needs a thread id` | Set `RunnableConfig.threadId` |
| A node is missing from the trace | It was added after `addTracing()`, or not wrapped |
| `Resume request without a configured checkpoint saver!` or `… without a valid checkpoint!` | A compiled subgraph, if the graph has one (see above) |
