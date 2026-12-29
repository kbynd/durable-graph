package durable.runner

import durable.ConcurrencyException
import durable.saver.EffectState
import durable.saver.EventLogCheckpointSaver
import durable.trace.langgraph4j.idempotencyKey
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.action.InterruptibleAction
import org.bsc.langgraph4j.action.InterruptionMetadata
import org.bsc.langgraph4j.state.AgentState
import java.util.Optional
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException

/**
 * What a node that does something that must not be done twice, such as charging
 * a card or sending a message, may be tried again after it throws. Chosen for
 * each such node: there is no default, and none is inherited from the runner.
 */
public sealed interface EffectRetry {
    /** The node is never tried again after it throws. The run fails. */
    public object Never : EffectRetry

    /** The node is tried again as [policy] says, and by no other policy. */
    public class With(public val policy: RetryPolicy) : EffectRetry

    /**
     * The node is tried again as the runner's own [Runner]`.retry` says. Choose it
     * only when running the node again is as safe as running any other.
     */
    public object SameAsGlobal : EffectRetry

    public companion object {
        /** Java-friendly alias for [Never]. */
        @JvmField public val NEVER: EffectRetry = Never

        /** Java-friendly alias for [SameAsGlobal]. */
        @JvmField public val SAME_AS_GLOBAL: EffectRetry = SameAsGlobal

        /** Java-friendly factory for [With]. */
        @JvmStatic public fun with(policy: RetryPolicy): EffectRetry = With(policy)
    }
}

/** What to do with a node that was started and never recorded as finished or not. */
public enum class UnknownOutcome {
    /**
     * Call it again with the same idempotency key. Only if the system called
     * treats a repeated key as the same request.
     */
    RETRY_WITH_KEY,

    /** Leave the run waiting until a person says what happened: [Runner.resolveEffect]. */
    PAUSE,

    /** Fail the run, without trying again. */
    FAIL,
}

/**
 * How a destructive node is protected. Both choices are required, so that
 * neither is made by leaving it out.
 *
 * [retry] says whether the node is tried again after it throws, and so decides
 * for a run that is known to have failed. [ifOutcomeUnknown] says what happens
 * when the node is about to run and its log says it was started and not recorded as
 * finished: the process died, or the node threw an error that does not say whether
 * the work happened.
 */
public class Effect(
    public val retry: EffectRetry,
    public val ifOutcomeUnknown: UnknownOutcome,
) {
    override fun toString(): String = "retry=${
        when (retry) {
            EffectRetry.Never -> "never"
            is EffectRetry.With -> "its own policy"
            EffectRetry.SameAsGlobal -> "the runner's policy"
        }
    }, if the outcome is unknown: ${ifOutcomeUnknown.name.lowercase().replace('_', ' ')}"
}

/**
 * Thrown by an effect node's body when it knows that nothing happened: the call
 * never left, or the system answered that it did nothing. The node is then
 * counted as never started and [Effect.retry] applies. Any other exception leaves
 * the outcome unknown.
 */
public class EffectNotPerformed @JvmOverloads constructor(message: String, cause: Throwable? = null) : RuntimeException(message, cause)

/** What an effect node threw, with the [effect] that says whether the run is tried again. */
public class EffectFailure(public val node: String, public val effect: Effect, cause: Throwable) :
    RuntimeException("destructive node $node failed: ${cause.message}", cause)

/** An effect node was about to run again, and its log does not say whether it did its work the last time. */
public class EffectOutcomeUnknown(public val node: String, public val key: String, public val pause: Boolean) : RuntimeException(
    "the outcome of destructive node $node is unknown (key $key): it was started and never recorded as finished",
)

/** What a person found out about work whose outcome was unknown. See [Runner.resolveEffect]. */
public sealed interface EffectResolution {
    /** It did not happen: the node runs again, with the same key. */
    public object NotDone : EffectResolution

    /** It happened. The run goes on as if the node returned [update], without calling it. */
    public class Done(public val update: Map<String, Any>) : EffectResolution

    public companion object {
        /** Java-friendly alias for [NotDone]. */
        @JvmField public val NOT_DONE: EffectResolution = NotDone

        /** Java-friendly factory for [Done]. */
        @JvmStatic public fun done(update: Map<String, Any>): EffectResolution = Done(update)
    }
}

/** What [effect] returns. Tracing wraps it, so a compiled node that is still one is not traced. */
internal interface EffectAction

/**
 * Wraps the body of a node that does something that must not be done twice, so
 * that its work is written to the run's log before and after the call.
 *
 * Before the call it records that the work is starting, which a worker that has
 * been replaced cannot do, so that it never calls. After it returns it records
 * the node's update. A rerun of the node, before the next checkpoint, then finds
 * one of three things:
 *
 * - the update: the work is done, and it is returned without calling [action];
 * - nothing: the work never started, and [action] is called;
 * - that it started and nothing more: the outcome is unknown, and [Effect.ifOutcomeUnknown] decides.
 *
 * Unlike [EventLogCheckpointSaver.reusing] this never calls [action] after the saver
 * has lost the run. The log cannot say whether a call that was cut short worked,
 * so [action] should still send its idempotency key, and may throw
 * [EffectNotPerformed] when it knows that nothing happened. Any other exception
 * leaves the outcome unknown.
 *
 * Declare the same [effect] to the [Runner] under [name], the node's id, so that
 * it is listed and checked. The graph must be traced with `addTracing()`, which
 * the [Runner] checks when it is made, the run
 * needs a thread id, and the node's update must be serialisable: if it cannot
 * be recorded, the work is done and its outcome stays unknown. Not for work
 * that is to be undone by another node: that is a saga, which this is not.
 */
public fun <S : AgentState> EventLogCheckpointSaver<S>.effect(
    name: String,
    effect: Effect,
    action: AsyncNodeActionWithConfig<S>,
): AsyncNodeActionWithConfig<S> {
    val saver = this
    val guarded = AsyncNodeActionWithConfig<S> { state, config ->
        val key = config.idempotencyKey().orElseThrow {
            IllegalStateException("effect() needs the idempotency key: call addTracing() and set a thread id")
        }
        val runId = config.threadId().orElseThrow { IllegalStateException("effect() needs a thread id") }
        try {
            when (val seen = saver.effectState(runId, key)) {
                is EffectState.Done -> CompletableFuture.completedFuture(seen.update)
                EffectState.NotStarted -> saver.perform(runId, key, name, effect, action, state, config)
                EffectState.Unknown -> when (effect.ifOutcomeUnknown) {
                    UnknownOutcome.RETRY_WITH_KEY -> saver.perform(runId, key, name, effect, action, state, config)
                    UnknownOutcome.PAUSE -> CompletableFuture.failedFuture(EffectOutcomeUnknown(name, key, pause = true))
                    UnknownOutcome.FAIL -> CompletableFuture.failedFuture(EffectOutcomeUnknown(name, key, pause = false))
                }
            }
        } catch (e: ConcurrencyException) {
            CompletableFuture.failedFuture(e)
        }
    }
    // LangGraph4j asks the action itself whether to interrupt, so that must survive wrapping.
    @Suppress("UNCHECKED_CAST")
    val interruptible = action as? InterruptibleAction<S>
        ?: return object : AsyncNodeActionWithConfig<S> by guarded, EffectAction {}
    return object : AsyncNodeActionWithConfig<S> by guarded, InterruptibleAction<S>, EffectAction {
        override fun interrupt(nodeId: String, state: S, config: RunnableConfig): Optional<InterruptionMetadata<S>> =
            interruptible.interrupt(nodeId, state, config)
    }
}

private fun <S : AgentState> EventLogCheckpointSaver<S>.perform(
    runId: String,
    key: String,
    name: String,
    effect: Effect,
    action: AsyncNodeActionWithConfig<S>,
    state: S,
    config: RunnableConfig,
): CompletableFuture<Map<String, Any>> {
    // Before the call, and rejected for a worker that was replaced: then nothing is called.
    recordEffectStarted(runId, key, name)
    val result = try {
        action.apply(state, config)
    } catch (e: Exception) {
        CompletableFuture.failedFuture(e)
    }
    return result.handle { update, error -> update to error }.thenCompose { (update, error) ->
        try {
            if (error == null) {
                recordEffectDone(runId, key, name, update!!)
                CompletableFuture.completedFuture(update)
            } else {
                val cause = if (error is CompletionException) error.cause ?: error else error
                if (cause is EffectNotPerformed) recordEffectNotDone(runId, key, name)
                CompletableFuture.failedFuture(if (cause is Exception) EffectFailure(name, effect, cause) else cause)
            }
        } catch (e: Exception) {
            // The record failed: the outcome stays unknown, and the database error is what the runner sees.
            CompletableFuture.failedFuture(e)
        }
    }
}
