package durable.trace

/**
 * One hop in a run, as it lives inside graph state (an appender channel).
 *
 * Ids are "<stage>#<n>" where n counts earlier runs of that stage, so loops get
 * distinct ids and parallel branches can be computed independently from the same
 * state snapshot without agreeing on a shared counter.
 */
data class TraceStep(
    val id: String,
    val stage: String,
    /** Ids of the latest step of each static predecessor at the time this step ran. */
    val parents: List<String>,
    val ok: Boolean = true,
    val note: String? = null,
)

/** Thrown by a traced node on failure: the state update is lost, so carry the step with the exception. */
class TracedFailure(val step: TraceStep, cause: Throwable) : RuntimeException(step.note, cause)

object TraceSteps {
    /**
     * The step a node should append, given [preds] from the static graph and the
     * steps already in state. Pure, so parallel branches read the same snapshot
     * and the reducer merges their appends.
     */
    fun next(
        stage: String,
        preds: List<String>,
        existing: List<TraceStep>,
        ok: Boolean = true,
        note: String? = null,
    ): TraceStep {
        val n = existing.count { it.stage == stage }
        val parents = preds.mapNotNull { p -> existing.lastOrNull { it.stage == p }?.id }
        return TraceStep("$stage#$n", stage, parents, ok, note)
    }

    /** [id] and everything that led to it, oldest first. Parents that were trimmed are skipped. */
    fun ancestors(steps: List<TraceStep>, id: String): List<TraceStep> {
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

    fun render(steps: List<TraceStep>, id: String): String = ancestors(steps, id).joinToString("\n") { s ->
        val from = if (s.parents.isEmpty()) "" else "  <- " + s.parents.joinToString(", ")
        val status = if (s.ok) "" else "  FAILED${s.note?.let { ": $it" }.orEmpty()}"
        "${s.id}$from$status"
    }

    /** Keeps the newest [max] steps so state (and checkpoints) cannot grow without bound. */
    fun cap(steps: List<TraceStep>, max: Int): List<TraceStep> =
        if (steps.size <= max) steps else steps.takeLast(max)
}
