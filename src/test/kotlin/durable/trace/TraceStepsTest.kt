package durable.trace

import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertSame
import kotlin.test.assertTrue

class TraceStepsTest {
    // Diamond: A -> (B, C) -> D. B and C each compute from the SAME snapshot (parallel branches).
    private val afterA = listOf(TraceSteps.next("A", emptyList(), emptyList()))
    private val b = TraceSteps.next("B", listOf("A"), afterA)
    private val c = TraceSteps.next("C", listOf("A"), afterA)
    private val merged = afterA + b + c // what the appender reducer produces
    private val d = TraceSteps.next("D", listOf("B", "C"), merged)
    private val all = merged + d
    private val failed = TraceSteps.next("D", listOf("B", "C"), all, ok = false, note = "boom")

    @Test
    fun `entry node has an id and no parents`() {
        assertEquals("A#0", afterA[0].id)
        assertEquals(emptyList(), afterA[0].parents)
    }

    @Test
    fun `parallel branches both point at A without coordinating`() {
        assertEquals(listOf("A#0"), b.parents)
        assertEquals(listOf("A#0"), c.parents)
    }

    @Test
    fun `fan-in lists every predecessor`() {
        assertEquals(listOf("B#0", "C#0"), d.parents)
    }

    @Test
    fun `ancestors reach the whole DAG in run order`() {
        assertEquals(listOf("A#0", "B#0", "C#0", "D#0"), TraceSteps.ancestors(all, d.id).map { it.id })
    }

    @Test
    fun `second visit of a stage gets the next number and the latest predecessor`() {
        val again = TraceSteps.next("A", listOf("B"), all)
        assertEquals("A#1", again.id)
        assertEquals(listOf("B#0"), again.parents)
    }

    @Test
    fun `failed step is recorded and rendered as failed`() {
        assertFalse(failed.ok)
        assertEquals("D#1", failed.id)
        assertContains(TraceSteps.render(all + failed, failed.id), "FAILED: boom")
    }

    @Test
    fun `cap drops older repeats but keeps the latest step of every stage`() {
        val capped = TraceSteps.cap(all + failed, 3)
        assertEquals(listOf("A#0", "B#0", "C#0", "D#1"), capped.map { it.id })
        assertTrue(TraceSteps.ancestors(capped, failed.id).isNotEmpty())
    }

    @Test
    fun `cap fills the remaining room with the newest steps`() {
        val capped = TraceSteps.cap(all + failed, 5)
        assertEquals((all + failed).map { it.id }, capped.map { it.id })
        assertEquals(listOf("A#0", "B#0", "C#0", "D#1"), TraceSteps.cap(all + failed, 4).map { it.id })
    }

    @Test
    fun `ancestors tolerate trimmed parents`() {
        assertEquals(listOf(failed), TraceSteps.ancestors(listOf(failed), failed.id))
    }

    @Test
    fun `step ids are never reused after cap`() {
        var steps = emptyList<TraceStep>()
        val issued = mutableListOf<String>()
        for (stage in listOf("A", "A", "B", "C", "A", "B", "A")) {
            val step = TraceSteps.next(stage, emptyList(), steps)
            issued += step.id
            steps = TraceSteps.cap(steps + step, 1)
        }
        assertEquals(issued.distinct(), issued)
    }

    @Test
    fun `TracedFailure carries the step and cause`() {
        val cause = IllegalStateException("x")
        val ex = TracedFailure(failed, cause)
        assertSame(failed, ex.step)
        assertSame(cause, ex.cause)
    }
}
