package durable.runner

import durable.RunStatus

/**
 * Thrown by [Runner.await] for a run that ended without completing. [status] is
 * [RunStatus.FAILED], which [Runner.wake] can retry, or [RunStatus.CANCELLED]. [error] is the
 * text stored for it: what the node threw may have been thrown in another process, so the
 * exception itself is not here.
 */
public class RunNotCompleted(public val runId: String, public val status: RunStatus, public val error: String?) :
    RuntimeException("run $runId ${status.name.lowercase()}" + error?.let { ": $it" }.orEmpty())
