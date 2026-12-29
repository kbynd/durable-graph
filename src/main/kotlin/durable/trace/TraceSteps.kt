package durable.trace

import java.io.Serializable

/**
 * One hop in a run, as it lives inside graph state (an appender channel).
 *
 * Ids are "<stage>#<n>" where n numbers the runs of that stage from 0, so loops get
 * distinct ids and parallel branches can be computed independently from the same
 * state snapshot without agreeing on a shared counter.
 */
public data class TraceStep @JvmOverloads constructor(
    val id: String,
    val stage: String,
    /** Ids of the steps that led to this one. */
    val parents: List<String>,
    val ok: Boolean = true,
    val note: String? = null,
    /** Set by [TraceSteps.cap]: a later step followed this one, even if cap has since dropped it. */
    val followed: Boolean = false,
) : Serializable // graph state is checkpointed, by default with Java serialization

/** Thrown by a traced node on failure: the state update is lost, so carry the step with the exception. */
public class TracedFailure(public val step: TraceStep, cause: Throwable) : RuntimeException(step.note, cause)

public object TraceSteps {
    /**
     * The step a node should append, given [preds] from the static graph and the
     * steps already in state. Pure, so parallel branches read the same snapshot
     * and the reducer merges their appends.
     *
     * A parent is the latest step of a predecessor that nothing has followed yet.
     * That leaves out branches taken on an earlier pass through a conditional
     * route or loop. It relies on every node being traced: an untraced node
     * leaves the step before it looking unfollowed.
     */
    @JvmStatic
    @JvmOverloads
    public fun next(
        stage: String,
        preds: List<String>,
        existing: List<TraceStep>,
        ok: Boolean = true,
        note: String? = null,
    ): TraceStep {
        // Highest number so far, not a count: cap() may have dropped earlier runs.
        val n = existing.filter { it.stage == stage }.maxOfOrNull { it.id.substringAfterLast('#').toInt() + 1 } ?: 0
        val used = followedIds(existing)
        val parents = preds.mapNotNull { p ->
            existing.lastOrNull { it.stage == p }?.takeIf { !it.followed && it.id !in used }?.id
        }
        return TraceStep("$stage#$n", stage, parents, ok, note)
    }

    /**
     * A key for a node's side effects, to send to the system that performs them.
     * It is the same each time the step reruns from the same state, and differs
     * between steps of a run. [runId] must not be reused for another run.
     *
     * Slashes in [stepId] are escaped, so the last slash always separates the two.
     */
    @JvmStatic
    public fun idempotencyKey(runId: String, stepId: String): String =
        "$runId/${stepId.replace("%", "%25").replace("/", "%2F")}"

    /** [id] and everything that led to it, oldest first. Parents that were trimmed are skipped. */
    @JvmStatic
    public fun ancestors(steps: List<TraceStep>, id: String): List<TraceStep> {
        val byId = steps.associateBy { it.id }
        val seen = linkedSetOf<String>()
        val stack = ArrayDeque(listOf(id))
        while (stack.isNotEmpty()) {
            val cur = stack.removeLast()
            val step = byId[cur] ?: continue
            if (seen.add(cur)) stack.addAll(step.parents)
        }
        val order = steps.withIndex().associate { it.value.id to it.index }
        return seen.mapNotNull { byId[it] }.sortedBy { order.getValue(it.id) }
    }

    @JvmStatic
    public fun render(steps: List<TraceStep>, id: String): String = ancestors(steps, id).joinToString("\n") { s ->
        val from = if (s.parents.isEmpty()) "" else "  <- " + s.parents.joinToString(", ")
        val status = if (s.ok) "" else "  FAILED${s.note?.let { ": $it" }.orEmpty()}"
        "${s.id}$from$status"
    }

    /**
     * Trims to [max] steps, oldest first, so state (and checkpoints) cannot grow
     * without bound. The latest step of every stage is always kept, because step
     * numbering and parent lookup depend on it; the result can therefore exceed
     * [max] when there are more than [max] stages. Remaining room goes to the
     * newest other steps. When it trims, it first marks the steps that have been
     * [TraceStep.followed], so dropping their followers does not lose that fact.
     */
    @JvmStatic
    public fun cap(steps: List<TraceStep>, max: Int): List<TraceStep> {
        if (steps.size <= max) return steps
        val latest = steps.indices.groupBy { steps[it].stage }.values.map { it.last() }.toSet()
        val room = (max - latest.size).coerceAtLeast(0)
        val others = steps.indices.filter { it !in latest }.takeLast(room)
        val used = followedIds(steps)
        return (latest + others).sorted().map { i ->
            val step = steps[i]
            if (step.id in used) step.copy(followed = true) else step
        }
    }

    private fun followedIds(steps: List<TraceStep>): Set<String> = steps.flatMapTo(HashSet()) { it.parents }
}
