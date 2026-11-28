package durable

import kotlin.test.Test
import kotlin.test.assertEquals

class TraceTest {
    // A -> (B, C) -> D, with C finishing before B and D failing.
    private val store = InMemoryHistoryStore().apply {
        append(
            "run-1",
            0,
            listOf(
                NewEvent(Kind.RUN_STARTED),                             // 0
                NewEvent(Kind.NODE_COMPLETED, "A", listOf(0)),          // 1
                NewEvent(Kind.NODE_SCHEDULED, "B"),                     // 2
                NewEvent(Kind.NODE_COMPLETED, "C", listOf(1)),          // 3
                NewEvent(Kind.NODE_COMPLETED, "B", listOf(1)),          // 4
                NewEvent(Kind.NODE_FAILED, "D", listOf(4, 3), "boom"),  // 5
            ),
        )
    }
    private val trace = Trace.of(store, "run-1")

    @Test
    fun `failure points at both of its parents`() {
        val failure = trace.lastFailure()!!
        assertEquals(5L, failure.seq)
        assertEquals(listOf(4L, 3L), failure.parents)
    }

    @Test
    fun `trace of the failure reaches the whole DAG and skips non-causal events`() {
        assertEquals(listOf(0L, 1L, 3L, 4L, 5L), trace.ancestors(5).map { it.seq })
    }

    @Test
    fun `render lists each step with its parents`() {
        assertEquals(
            "#0 run_started start\n#1 node_completed A  <- #0\n#3 node_completed C  <- #1",
            trace.render(3),
        )
    }
}
