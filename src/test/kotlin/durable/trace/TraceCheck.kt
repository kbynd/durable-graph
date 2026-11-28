package durable.trace

private var failures = 0

private fun check(cond: Boolean, msg: String) {
    if (cond) println("ok    $msg") else { println("FAIL  $msg"); failures++ }
}

fun main() {
    // Diamond: A -> (B, C) -> D. B and C each compute from the SAME snapshot (parallel branches).
    val afterA = listOf(TraceSteps.next("A", emptyList(), emptyList()))
    check(afterA[0].id == "A#0" && afterA[0].parents.isEmpty(), "entry node has an id and no parents")

    val b = TraceSteps.next("B", listOf("A"), afterA)
    val c = TraceSteps.next("C", listOf("A"), afterA)
    check(b.parents == listOf("A#0") && c.parents == listOf("A#0"), "parallel branches both point at A without coordinating")

    val merged = afterA + b + c   // what the appender reducer produces
    val d = TraceSteps.next("D", listOf("B", "C"), merged)
    check(d.parents == listOf("B#0", "C#0"), "fan-in lists every predecessor (adjacency list)")

    val all = merged + d
    check(TraceSteps.ancestors(all, d.id).map { it.id } == listOf("A#0", "B#0", "C#0", "D#0"), "ancestors reach the whole DAG, in run order")

    // Loop: A -> B -> A again. Distinct ids per iteration.
    val loop1 = TraceSteps.next("A", listOf("B"), all)
    check(loop1.id == "A#1" && loop1.parents == listOf("B#0"), "second visit of a stage gets #1 and the latest predecessor")

    // Failure step
    val failed = TraceSteps.next("D", listOf("B", "C"), all, ok = false, note = "boom")
    check(!failed.ok && failed.id == "D#1", "failed step is recorded as not ok")
    val rendered = TraceSteps.render(all + failed, failed.id)
    println(rendered)
    check(rendered.contains("FAILED: boom"), "render marks the failure")

    // Cap: old parents trimmed, trace still readable
    val capped = TraceSteps.cap(all + failed, 3)
    check(capped.size == 3, "cap keeps only the newest steps")
    check(TraceSteps.ancestors(capped, failed.id).isNotEmpty(), "ancestors tolerate trimmed parents")

    // Exception carries the step
    val ex = TracedFailure(failed, IllegalStateException("x"))
    check(ex.step === failed && ex.cause is IllegalStateException, "TracedFailure carries the step and cause")

    println(if (failures == 0) "\nALL TRACE CHECKS PASSED" else "\n$failures TRACE CHECK(S) FAILED")
    if (failures > 0) kotlin.system.exitProcess(1)
}
