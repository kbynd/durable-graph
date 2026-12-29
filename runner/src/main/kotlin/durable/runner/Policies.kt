package durable.runner

import durable.saver.Timer
import org.bsc.langgraph4j.state.AgentState
import java.time.Duration
import java.util.concurrent.ThreadLocalRandom
import java.util.function.Predicate

/** Whether, and after how long, a run whose node threw is tried again. */
public fun interface RetryPolicy {
    /**
     * The delay before the next try, or null to leave the run failed. [failure]
     * counts the tries that have failed since the run last got further, from 1.
     * [node] is the one the run was about to run, if known: for a parallel group
     * or a compiled subgraph, that is the group or subgraph. [cause] is the
     * innermost exception.
     */
    public fun delayAfter(failure: Int, node: String?, cause: Throwable): Duration?

    public companion object {
        /** A node that throws fails its run. */
        @JvmField public val NONE: RetryPolicy = RetryPolicy { _, _, _ -> null }

        /**
         * Up to [maxAttempts] tries in all. The first retry is [first] after the
         * failure, and each later one [factor] times as long, to at most [max].
         * With [jitter] (from 0 to 1), each delay is reduced by up to that fraction
         * at random, so runs that failed together do not all retry at once; 0, the
         * default, keeps delays exact. [retryOn] picks the errors worth another try.
         */
        @JvmStatic
        @JvmOverloads
        public fun exponential(
            maxAttempts: Int,
            first: Duration,
            factor: Double = 2.0,
            max: Duration = Duration.ofHours(1),
            jitter: Double = 0.0,
            retryOn: (Throwable) -> Boolean = { true },
        ): RetryPolicy {
            require(maxAttempts > 0 && !first.isNegative && factor >= 1.0 && max >= first) {
                "maxAttempts must be positive, factor at least 1, and first from zero to max"
            }
            require(!jitter.isNaN() && jitter in 0.0..1.0) { "jitter must be from 0 to 1" }
            return RetryPolicy { failure, _, cause ->
                if (failure >= maxAttempts || !retryOn(cause)) return@RetryPolicy null
                // In floating point, so that a late retry cannot overflow before it is capped.
                val base = if (first.isZero) 0.0 else first.toMillis() * Math.pow(factor, (failure - 1).toDouble())
                val capped = if (base >= max.toMillis()) max.toMillis().toDouble() else base
                val scaled = if (jitter == 0.0) capped else capped * (1.0 - jitter * ThreadLocalRandom.current().nextDouble())
                Duration.ofMillis(scaled.toLong())
            }
        }

        /** For Java callers picking which errors to retry with default [factor], [max] and [jitter]. */
        @JvmStatic
        public fun exponential(maxAttempts: Int, first: Duration, retryOn: Predicate<Throwable>): RetryPolicy =
            exponential(maxAttempts, first) { retryOn.test(it) }
    }
}

/** Gives pauses a time to end by themselves. */
public fun interface TimerPolicy<S : AgentState> {
    /**
     * Called when a run pauses before going on to [node]. Return when it should
     * go on by itself, or null to wait for [Runner.wake]. The first timer
     * recorded for a pause stands. Best derived from [state]: a runner that stops
     * before recording the timer asks again.
     */
    public fun timerFor(node: String, state: S): Timer?
}
