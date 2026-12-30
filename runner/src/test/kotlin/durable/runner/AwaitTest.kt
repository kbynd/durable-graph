package durable.runner

import durable.RunStatus
import durable.saver.EventLogCheckpointSaver
import durable.trace.langgraph4j.TRACE_KEY
import durable.trace.langgraph4j.addTracing
import durable.trace.langgraph4j.traceChannel
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig.node_async
import org.bsc.langgraph4j.state.AgentState
import java.time.Duration
import java.util.concurrent.TimeoutException
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

private val SOON = Duration.ofMillis(200)
private val LONG = Duration.ofSeconds(30)

class AwaitTest {
    private val backend = memoryBackend()
    private val made = mutableListOf<Worker>()
    @Volatile private var broken = false

    @AfterTest
    fun stop() = made.forEach { it.runner.close(Duration.ofSeconds(5)) }

    /** a, then b, which it pauses before if asked to. */
    private fun graph(saver: EventLogCheckpointSaver<AgentState>, pause: Boolean): CompiledGraph<AgentState> =
        StateGraph(mapOf(TRACE_KEY to traceChannel()), serializer())
            .addNode("a", node_async { _, _ -> if (broken) error("no luck") else mapOf("a" to 1) })
            .addNode("b", node_async { state, _ -> mapOf("b" to state.value<Int>("a").get() + 1) })
            .addEdge(START, "a").addEdge("a", "b").addEdge("b", END)
            .apply { addTracing() }
            .compile(CompileConfig.builder().checkpointSaver(saver).interruptsBefore(if (pause) setOf("b") else emptySet()).build())

    private fun runner(pause: Boolean = false) =
        worker(backend.store, backend.queue) { graph(it, pause) }.also { made += it }.runner

    @Test
    fun `a finished run's state is what its last node left`() {
        val runner = runner()
        runner.submit("r")
        runner.start()
        val state = runner.await("r", LONG)
        assertEquals(listOf(1, 2), listOf(state.data()["a"], state.data()["b"]))
        assertEquals(state.data()["b"], runner.await("r", Duration.ZERO).data()["b"], "a second time, at once")
    }

    @Test
    fun `another runner that runs nothing can wait for the run`() {
        val (works, waits) = runner() to runner()
        waits.submit("r")
        works.start()
        assertEquals(2, waits.await("r", LONG).data()["b"])
    }

    @Test
    fun `a failed run throws its error, and can be waited for again once woken`() {
        val runner = runner()
        broken = true
        runner.submit("r")
        runner.start()
        val failure = assertFailsWith<RunNotCompleted> { runner.await("r", LONG) }
        assertEquals(RunStatus.FAILED, failure.status)
        assertContains(failure.message!!, "no luck")
        broken = false
        runner.wake("r")
        assertEquals(2, runner.await("r", LONG).data()["b"])
    }

    @Test
    fun `a cancelled run throws its reason`() {
        val runner = runner()
        runner.submit("r")
        runner.cancel("r", "changed their mind")
        val failure = assertFailsWith<RunNotCompleted> { runner.await("r", LONG) }
        assertEquals(RunStatus.CANCELLED, failure.status)
        assertEquals("changed their mind", failure.error)
    }

    @Test
    fun `a paused run is waited for, and a timeout says that it is paused`() {
        val runner = runner(pause = true)
        runner.submit("r")
        runner.start()
        await("the pause") { runner.status("r")?.status == RunStatus.WAITING }
        assertContains(assertFailsWith<TimeoutException> { runner.await("r", SOON) }.message!!, "waiting")
        runner.wake("r")
        assertEquals(2, runner.await("r", Duration.ofSeconds(Long.MAX_VALUE)).data()["b"], "a timeout too long for nanoseconds")
    }

    @Test
    fun `a run nobody submitted is an error, not a wait`() {
        assertFailsWith<NoSuchElementException> { runner().await("nobody", LONG) }
    }

    @Test
    fun `state reads the latest saved state while paused and after completion without caching`() {
        val r = runner(pause = true)
        assertNull(r.state("nobody"))
        r.submit("r")
        assertNull(r.state("r"), "nothing saved before a worker starts")

        r.start()
        await("the pause") { r.status("r")?.status == RunStatus.WAITING }
        assertEquals("b", r.nextNode("r"))
        assertEquals(mapOf(RunStatus.WAITING to 1), r.counts())
        assertEquals(listOf("r"), r.runs(RunStatus.WAITING).map { it.runId })
        val paused = r.state("r")!!
        assertEquals(1, paused.data()["a"])
        assertNull(paused.data()["b"])

        r.wake("r")
        assertEquals(2, r.await("r", LONG).data()["b"])
        assertNull(r.nextNode("r"))
        assertEquals(mapOf(RunStatus.DONE to 1), r.counts())
        // Calling state() while paused did not freeze a stale snapshot in the saver.
        val done = r.state("r")!!
        assertEquals(1, done.data()["a"])
        assertEquals(2, done.data()["b"])
    }

    @Test
    fun `an effect in a graph that is not traced is refused when the runner is made`() {
        fun make(trace: Boolean) = worker(backend.store, backend.queue) { saver ->
            val pay = saver.effect("pay", Effect(EffectRetry.Never, UnknownOutcome.FAIL), node_async { _, _ -> emptyMap() })
            StateGraph(mapOf(TRACE_KEY to traceChannel()), serializer())
                .addNode("pay", pay).addEdge(START, "pay").addEdge("pay", END)
                .apply { if (trace) addTracing() }
                .compile(CompileConfig.builder().checkpointSaver(saver).build())
        }.also { made += it }
        make(trace = true)
        val refused = assertFailsWith<IllegalArgumentException> { make(trace = false) }
        assertContains(refused.message!!, "addTracing()")
        assertContains(refused.message!!, "[pay]")
    }
}
