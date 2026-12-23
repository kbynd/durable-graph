package durable.runner

import durable.saver.Timer
import org.bsc.langgraph4j.state.AgentState
import java.time.Duration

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
        public val NONE: RetryPolicy = RetryPolicy { _, _, _ -> null }

        /**
         * Up to [maxAttempts] tries in all. The first retry is [first] after the
         * failure, and each later one [factor] times as long, to at most [max].
         * [retryOn] picks the errors worth another try.
         */
        public fun exponential(
            maxAttempts: Int,
            first: Duration,
            factor: Double = 2.0,
            max: Duration = Duration.ofHours(1),
            retryOn: (Throwable) -> Boolean = { true },
        ): RetryPolicy {
            require(maxAttempts > 0 && !first.isNegative && factor >= 1.0 && max >= first) {
                "maxAttempts must be positive, factor at least 1, and first from zero to max"
            }
            return RetryPolicy { failure, _, cause ->
                if (failure >= maxAttempts || !retryOn(cause)) return@RetryPolicy null
                // In floating point, so that a late retry cannot overflow before it is capped.
                val millis = first.toMillis() * Math.pow(factor, (failure - 1).toDouble())
                if (millis >= max.toMillis()) max else Duration.ofMillis(millis.toLong())
            }
        }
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
