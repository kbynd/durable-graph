package durable.runner

import durable.ConversationRegistry
import durable.Telemetry
import java.time.Clock
import java.time.Duration
import java.util.function.Consumer
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.state.AgentState

/**
 * What a [Runner] is set up with besides the graph, the saver, the store and the queue. Every
 * setting has a default, so set only what you need:
 *
 * ```kotlin
 * val settings = RunnerSettings<AgentState>()
 * settings.concurrency = 8
 * settings.retry = RetryPolicy.exponential(maxAttempts = 5, first = Duration.ofSeconds(10))
 * val runner = Runner(app, saver, store, queue, settings)
 * ```
 *
 * A [Runner] reads the settings once, when it is made: changing this object afterwards does not
 * change a runner that exists, and one object may be used for several runners.
 */
public open class RunnerSettings<S : AgentState> {
    /** Names this runner on the runs it holds ([durable.RunInfo.owner]). Null, the default, picks a random one. */
    public var owner: String? = null

    /** How many runs are executed at once. */
    public var concurrency: Int = 4

    /** How long a silent worker keeps a run. Heartbeats are sent every third of it. */
    public var lease: Duration = Duration.ofSeconds(30)

    /** How often to look for work. */
    public var pollEvery: Duration = Duration.ofMillis(500)

    /** Claims of a run without it finishing, before it is failed. */
    public var maxAttempts: Int = 5

    /** Told what happens to runs: see [RunnerListener]. */
    public var listener: RunnerListener = object : RunnerListener {}

    /** Adds to the config each run executes with, such as a parallel node's executor. The thread id is the run id. */
    public var configure: (RunnableConfig.Builder) -> Unit = {}

    /** Java-friendly setter for [configure], accepting a [Consumer] without returning `Unit`. */
    public fun configureWith(configure: Consumer<RunnableConfig.Builder>) {
        this.configure = { configure.accept(it) }
    }

    /** How long a run this graph cannot go on with is kept from being claimed again. Null, the default, is the [lease]. */
    public var handBackDelay: Duration? = null

    /** Whether and when to retry a node that threw. Never, by default. */
    public var retry: RetryPolicy = RetryPolicy.NONE

    /**
     * Policies for single nodes, by node id. A node named here is retried by its policy and
     * never by [retry], so [RetryPolicy.NONE] means it is never retried. The branches of a
     * parallel group are retried together, whichever of them failed: naming one of them, or
     * the group itself, gives the whole group that policy, and they may not name different
     * ones. A compiled subgraph is named by its own id, as are the branches of a fan-out
     * inside a flattened subgraph by their group's. Every key must be a node of the graph,
     * so that a misspelt name cannot leave a node on the default.
     */
    public var nodeRetry: Map<String, RetryPolicy> = emptyMap()

    /**
     * The destructive nodes of the graph, by node id: the same [Effect] each was
     * wrapped with by [effect]. They are listed to [RunnerListener.effectNodes]
     * when the runner starts, and checked to be nodes of the graph and not also in
     * [nodeRetry]: a destructive node is retried only as its own declaration says,
     * never by [retry].
     */
    public var effects: Map<String, Effect> = emptyMap()

    /** Which pauses end by themselves, and when. None, by default. */
    public var timers: TimerPolicy<S>? = null

    /** What timers are compared with. The queue times delays by its own clock. */
    public var clock: Clock = Clock.systemUTC()

    /** Where [Runner.submit] records whose each run is, so that it can be erased. */
    public var conversations: ConversationRegistry? = null

    /** Where claim delay, resume time, the backlog and the rest of [durable.Metric] are reported. */
    public var telemetry: Telemetry = Telemetry.NONE

    /**
     * Most steps a worker takes on a run before it must pause or finish. A run that takes more
     * fails ("Maximum number of iterations"): it guards against a loop that never ends. A pause or
     * a new claim starts the count again. LangGraph4j's own limit is 25; [configure] may still
     * override this for a run.
     */
    public var stepLimit: Int = DEFAULT_STEP_LIMIT

    /**
     * What a run is called in the `run.id` attribute of its span: the run id itself, by default.
     * A run id often holds something about a person, and spans go to a tracing backend that
     * [durable.Cleanup] cannot reach. Return a hash or a case number to keep them apart, or null to
     * leave the attribute out. If it throws, the attribute is left out.
     */
    public var spanRunId: (String) -> String? = { it }

    /**
     * The text stored for a failed run, in the queue's `error` and in the log's `RUN_FAILED`, given
     * what the node threw (the innermost cause). Null, the default, stores its class and message,
     * and an exception's message often holds what the user typed. Return something you are happy to
     * keep, such as the class name. It is cut to 2000 characters, and if it throws, `"failed"` is
     * stored. When this is set, a span gets this text too, and not the exception with its message
     * and stack. Listeners are still given the exception itself.
     */
    public var failureText: ((Throwable) -> String)? = null
}
