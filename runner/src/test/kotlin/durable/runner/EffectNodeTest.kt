package durable.runner

import durable.HistoryStore
import durable.InMemoryHistoryStore
import durable.InMemoryRunQueue
import durable.Kind
import durable.RunStatus
import durable.ConcurrencyException
import durable.saver.EventLogCheckpointSaver
import durable.saver.UnresolvedEffect
import durable.trace.langgraph4j.addTracing
import durable.trace.langgraph4j.idempotencyKey
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.state.AgentState
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.ExecutionException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertTrue

private val SECOND: Duration = Duration.ofSeconds(1)

/** Fails the append of a record that a destructive node finished, once, as a crash would. */
private class DropsDone(private val inner: HistoryStore) : HistoryStore by inner {
    val armed = AtomicBoolean(false)

    override fun append(runId: String, expectedNextSeq: Long, events: List<durable.NewEvent>): Long {
        val finishes = events.any { it.kind == Kind.EFFECT && it.payload!!.contains("\ndone\n") }
        if (finishes && armed.compareAndSet(true, false)) throw SQLException("connection lost")
        return inner.append(runId, expectedNextSeq, events)
    }
}

/** A -> B -> C where B does something that must not be done twice. */
class EffectNodeTest {
    private enum class Mode {
        /** The work is done, and the node returns. */
        DONE,

        /** The work is done, and the node then throws an error that does not say so. */
        DONE_THEN_TIMEOUT,

        /** The call times out, and nobody knows whether the work was done. */
        TIMEOUT,

        /** The call was refused: nothing happened, and the node says so. */
        REFUSED,
    }

    private val clock = ManualClock()
    private val dropping = DropsDone(InMemoryHistoryStore())
    private val queue = InMemoryRunQueue { clock.millis() }
    private val events = object : RunnerListener {
        val finished = ConcurrentLinkedQueue<RunStatus>()
        val unknown = ConcurrentLinkedQueue<Pair<String, String>>()
        val listed = ConcurrentLinkedQueue<Map<String, Effect>>()
        val abandoned = ConcurrentLinkedQueue<String>()
        val causes = ConcurrentLinkedQueue<String?>()
        val nodeFailures = ConcurrentLinkedQueue<Pair<String, String?>>()
        override fun finished(runId: String, status: RunStatus, cause: Throwable?) {
            finished.add(status)
            causes.add(cause?.message)
        }
        override fun nodeFailed(runId: String, node: String, cause: Throwable) {
            nodeFailures.add(node to cause.message)
        }
        override fun effectOutcomeUnknown(runId: String, node: String, key: String) {
            unknown.add(node to key)
        }
        override fun effectNodes(effects: Map<String, Effect>) {
            listed.add(effects)
        }
        override fun abandoned(runId: String, cause: Throwable?) {
            abandoned.add(runId)
        }
    }
    private val workers = mutableListOf<Worker>()

    @AfterTest
    fun stop() = workers.forEach { it.runner.close(Duration.ofSeconds(5)) }

    /** The keys the destructive work was done with, one per time it was done. */
    private val performed = ConcurrentLinkedQueue<String>()
    private val tries = AtomicInteger()
    private var mode: (Int) -> Mode = { Mode.DONE }
    private val otherNodes = ConcurrentLinkedQueue<Call>()
    private var groupFailures = AtomicInteger()

    private fun body(config: RunnableConfig): CompletableFuture<Map<String, Any>> {
        val key = config.idempotencyKey().get()
        return when (mode(tries.incrementAndGet())) {
            Mode.DONE -> {
                performed.add(key)
                CompletableFuture.completedFuture(mapOf(VISITS to listOf("B")))
            }
            Mode.DONE_THEN_TIMEOUT -> {
                performed.add(key)
                CompletableFuture.failedFuture(IllegalStateException("timed out"))
            }
            Mode.TIMEOUT -> CompletableFuture.failedFuture(IllegalStateException("timed out"))
            Mode.REFUSED -> CompletableFuture.failedFuture(EffectNotPerformed("refused"))
        }
    }

    private fun chainOf(effect: Effect): (EventLogCheckpointSaver<AgentState>) -> CompiledGraph<AgentState> = { saver ->
        val g = StateGraph<AgentState>(channels, serializer())
        g.addNode("A", saver.reusing(node("A", otherNodes::add)))
        g.addNode("B", saver.effect("B", effect, AsyncNodeActionWithConfig { _, config -> body(config) }))
        g.addNode("C", saver.reusing(node("C", otherNodes::add)))
        g.addEdge(START, "A").addEdge("A", "B").addEdge("B", "C").addEdge("C", END)
        g.addTracing()
        g.compile(CompileConfig.builder().checkpointSaver(saver).build())
    }

    /** A -> (B, C) -> D, where C fails while [groupFailures] says so. */
    private fun diamondOf(effect: Effect): (EventLogCheckpointSaver<AgentState>) -> CompiledGraph<AgentState> = { saver ->
        val g = StateGraph<AgentState>(channels, serializer())
        g.addNode("A", saver.reusing(node("A", otherNodes::add)))
        g.addNode("B", saver.effect("B", effect, AsyncNodeActionWithConfig { _, config -> body(config) }))
        g.addNode("C", saver.reusing(node("C") { if (groupFailures.getAndDecrement() > 0) error("C failed") }))
        g.addNode("D", saver.reusing(node("D", otherNodes::add)))
        g.addEdge(START, "A").addEdge("A", "B").addEdge("A", "C").addEdge("B", "D").addEdge("C", "D").addEdge("D", END)
        g.addTracing()
        g.compile(CompileConfig.builder().checkpointSaver(saver).build())
    }

    private fun runner(
        effect: Effect,
        retry: RetryPolicy = RetryPolicy.NONE,
        graph: (EventLogCheckpointSaver<AgentState>) -> CompiledGraph<AgentState> = chainOf(effect),
        nodeRetry: Map<String, RetryPolicy> = emptyMap(),
        effects: Map<String, Effect> = mapOf("B" to effect),
    ) = worker(dropping, queue, events, retry = retry, nodeRetry = nodeRetry, effects = effects, clock = clock, graph = graph)
        .also { workers.add(it) }

    private fun Worker.step(): Int {
        val claimed = runner.poll()
        await("the run to be put down") { runner.status("r")!!.status != RunStatus.RUNNING && !runner.holds("r") }
        return claimed
    }

    private fun Worker.status() = runner.status("r")!!.status

    private fun effectRecords() = dropping.read("r").filter { it.kind == Kind.EFFECT }.map { it.payload!!.lines()[2] }

    private fun backoff(attempts: Int) = RetryPolicy.exponential(attempts, Duration.ofSeconds(10))

    private val retriesAsGlobal = Effect(EffectRetry.SameAsGlobal, UnknownOutcome.FAIL)

    @Test
    fun `work is recorded before and after the call, and a finished node is not called again`() {
        val effect = Effect(EffectRetry.SameAsGlobal, UnknownOutcome.FAIL)
        groupFailures.set(1)
        val w = runner(effect, backoff(3), diamondOf(effect))
        w.runner.submit("r")
        w.step()
        assertEquals(RunStatus.RUNNABLE, w.status(), "C failed, so the whole group is to run again")
        clock.advance(Duration.ofSeconds(10))
        w.step()
        assertEquals(RunStatus.DONE, w.status())
        assertEquals(1, performed.size, "the work was done once, though the group ran twice")
        assertEquals(1, tries.get(), "the node was not even called again")
        assertEquals(listOf("started", "done"), effectRecords())
    }

    @Test
    fun `an outcome that is not known is retried with the key when that was chosen`() {
        mode = { if (it == 1) Mode.DONE_THEN_TIMEOUT else Mode.DONE }
        val w = runner(Effect(EffectRetry.With(backoff(3)), UnknownOutcome.RETRY_WITH_KEY))
        w.runner.submit("r")
        w.step()
        assertEquals(RunStatus.RUNNABLE, w.status())
        clock.advance(Duration.ofSeconds(10))
        w.step()
        assertEquals(RunStatus.DONE, w.status())
        assertEquals(2, tries.get())
        assertEquals(2, performed.size)
        assertEquals(1, performed.toSet().size, "both tries carried one key")
        assertEquals(listOf("started", "started", "done"), effectRecords())
    }

    @Test
    fun `an outcome that is not known fails the run when that was chosen, without calling again`() {
        mode = { Mode.DONE_THEN_TIMEOUT }
        val w = runner(Effect(EffectRetry.With(backoff(5)), UnknownOutcome.FAIL), retry = backoff(5))
        w.runner.submit("r")
        w.step()
        clock.advance(Duration.ofSeconds(10))
        w.step()
        assertEquals(RunStatus.FAILED, w.status())
        assertContains(w.runner.status("r")!!.error!!, "unknown")
        assertEquals(1, tries.get(), "it was tried once, and its second try was refused")
        assertEquals(1, performed.size)
        assertEquals(listOf(UnresolvedEffect("B", performed.single())), w.runner.unresolvedEffects("r"))
    }

    private fun paused(): Worker {
        mode = { if (it == 1) Mode.TIMEOUT else Mode.DONE }
        val w = runner(Effect(EffectRetry.With(backoff(3)), UnknownOutcome.PAUSE))
        w.runner.submit("r")
        w.step()
        clock.advance(Duration.ofSeconds(10))
        w.step()
        return w
    }

    @Test
    fun `an outcome that is not known pauses the run for a person when that was chosen`() {
        val w = paused()
        assertEquals(RunStatus.WAITING, w.status())
        assertEquals(1, tries.get())
        assertContains(w.runner.status("r")!!.error!!, "unknown")
        val key = w.runner.unresolvedEffects("r").single().key
        assertEquals(listOf("B" to key), events.unknown.toList())
        assertFalse(w.runner.resolveEffect("r", "another key", EffectResolution.NotDone))

        // Waking it without an answer only pauses it again.
        assertTrue(w.runner.wake("r"))
        w.step()
        assertEquals(RunStatus.WAITING, w.status())
        assertEquals(1, tries.get())
    }

    @Test
    fun `a person who finds the work was done lets the run go on without calling the node`() {
        val w = paused()
        val key = w.runner.unresolvedEffects("r").single().key
        assertTrue(w.runner.resolveEffect("r", key, EffectResolution.Done(mapOf(VISITS to listOf("B by hand")))))
        assertFalse(w.runner.resolveEffect("r", key, EffectResolution.NotDone), "it is settled")
        w.step()
        assertEquals(RunStatus.DONE, w.status())
        assertEquals(1, tries.get(), "the node was never called again")
        assertEquals(listOf("A", "B by hand", "C"), dropping.lastVisits("r"))
        assertEquals(emptyList(), w.runner.unresolvedEffects("r"))
    }

    @Test
    fun `a person who finds the work was not done lets the node run again`() {
        val w = paused()
        val key = w.runner.unresolvedEffects("r").single().key
        assertTrue(w.runner.resolveEffect("r", key, EffectResolution.NotDone))
        w.step()
        assertEquals(RunStatus.DONE, w.status())
        assertEquals(2, tries.get())
        assertEquals(listOf(key), performed.toList(), "with the same key")
    }

    @Test
    fun `a node that says nothing happened is tried again by its policy, whatever happens to an unknown outcome`() {
        mode = { if (it == 1) Mode.REFUSED else Mode.DONE }
        val w = runner(Effect(EffectRetry.With(backoff(3)), UnknownOutcome.FAIL))
        w.runner.submit("r")
        w.step()
        assertEquals(RunStatus.RUNNABLE, w.status())
        clock.advance(Duration.ofSeconds(10))
        w.step()
        assertEquals(RunStatus.DONE, w.status())
        assertEquals(2, tries.get())
        assertEquals(listOf("started", "notdone", "started", "done"), effectRecords())
    }

    @Test
    fun `a node never retried is not retried by the global policy`() {
        mode = { Mode.REFUSED }
        val w = runner(Effect(EffectRetry.Never, UnknownOutcome.FAIL), retry = backoff(5))
        w.runner.submit("r")
        w.step()
        assertEquals(RunStatus.FAILED, w.status())
        clock.advance(Duration.ofDays(1))
        assertEquals(0, w.step())
        assertEquals(1, tries.get())
    }

    @Test
    fun `a node with its own policy ignores the global one, inside a parallel group too`() {
        mode = { Mode.REFUSED }
        val effect = Effect(EffectRetry.With(RetryPolicy.exponential(2, Duration.ofSeconds(3))), UnknownOutcome.FAIL)
        val w = runner(effect, retry = backoff(5), graph = diamondOf(effect))
        w.runner.submit("r")
        w.step()
        clock.advance(Duration.ofSeconds(3))
        w.step()
        assertEquals(RunStatus.FAILED, w.status(), "its own limit of two tries, not the global five")
        assertEquals(2, tries.get())
    }

    @Test
    fun `a destructive node's failure reaches the listener as what it threw`() {
        mode = { Mode.TIMEOUT }
        val w = runner(Effect(EffectRetry.Never, UnknownOutcome.FAIL))
        w.runner.submit("r")
        w.step()
        assertEquals(listOf<String?>("timed out"), events.causes.toList())
        assertEquals(listOf<Pair<String, String?>>("B" to "timed out"), events.nodeFailures.toList())
    }

    @Test
    fun `a node that chose the global policy follows it`() {
        mode = { if (it < 3) Mode.REFUSED else Mode.DONE }
        val w = runner(retriesAsGlobal, retry = backoff(5))
        w.runner.submit("r")
        w.step()
        clock.advance(Duration.ofSeconds(10))
        w.step()
        clock.advance(Duration.ofSeconds(20))
        w.step()
        assertEquals(RunStatus.DONE, w.status())
        assertEquals(3, tries.get())
    }

    @Test
    fun `a crash between the work and its record leaves the outcome unknown, and the choice is applied`() {
        mode = { Mode.DONE }
        val w = runner(Effect(EffectRetry.SameAsGlobal, UnknownOutcome.RETRY_WITH_KEY), retry = backoff(3))
        dropping.armed.set(true)
        w.runner.submit("r")
        w.runner.poll()
        await("the runner to give the run up") { events.abandoned.isNotEmpty() }
        assertEquals(1, performed.size, "the work was done; its record was lost")
        assertEquals(listOf("started"), effectRecords())

        clock.advance(Duration.ofSeconds(61))
        await("the run to be claimed again") { w.runner.poll() == 1 }
        await("the run to finish") { w.status() == RunStatus.DONE }
        assertEquals(2, performed.size)
        assertEquals(1, performed.toSet().size)
    }

    @Test
    fun `a worker that was replaced cannot start the work`() {
        val effect = Effect(EffectRetry.Never, UnknownOutcome.FAIL)
        val old = EventLogCheckpointSaver(dropping, serializer())
        val new = EventLogCheckpointSaver(dropping, serializer())
        old.submit("r", emptyMap())
        old.claim("r", 1, "old")
        new.claim("r", 2, "new")
        val config = RunnableConfig.builder().threadId("r").putMetadata("durable.idempotencyKey", "r-B-1").build()
        val called = AtomicInteger()
        val action = old.effect("B", effect, AsyncNodeActionWithConfig { _, _ -> called.incrementAndGet(); CompletableFuture.completedFuture(emptyMap()) })
        val failure = assertFailsWith<ExecutionException> { action.apply(AgentState(emptyMap()), config).get() }
        assertIs<ConcurrencyException>(failure.cause)
        assertEquals(0, called.get(), "nothing was called")
        assertEquals(emptyList(), new.unresolvedEffects("r"))
    }

    @Test
    fun `a destructive node the graph does not have, or one also given a retry policy, is refused`() {
        val effect = Effect(EffectRetry.Never, UnknownOutcome.FAIL)
        val missing = assertFailsWith<IllegalArgumentException> { runner(effect, effects = mapOf("charge" to effect)) }
        assertContains(missing.message!!, "charge")
        val both = assertFailsWith<IllegalArgumentException> { runner(effect, nodeRetry = mapOf("B" to RetryPolicy.NONE)) }
        assertContains(both.message!!, "nodeRetry")
    }

    @Test
    fun `the runner lists its destructive nodes and their choices when it starts`() {
        val effect = Effect(EffectRetry.Never, UnknownOutcome.PAUSE)
        val w = runner(effect)
        w.runner.start()
        await("the listing") { events.listed.isNotEmpty() }
        assertEquals(mapOf("B" to effect), events.listed.single())
        assertEquals("retry=never, if the outcome is unknown: pause", effect.toString())
    }

    private fun throwing(effect: Effect?, thrown: () -> Exception): (EventLogCheckpointSaver<AgentState>) -> CompiledGraph<AgentState> = { saver ->
        val body = AsyncNodeActionWithConfig<AgentState> { _, _ -> tries.incrementAndGet(); CompletableFuture.failedFuture(thrown()) }
        val g = StateGraph<AgentState>(channels, serializer())
        g.addNode("B", if (effect == null) body else saver.effect("B", effect, body))
        g.addEdge(START, "B").addEdge("B", END)
        g.addTracing()
        g.compile(CompileConfig.builder().checkpointSaver(saver).build())
    }

    private val taken = { SQLException("duplicate key: invoice 7", "23505") }

    @Test
    fun `a destructive node's own database error is not a fault of the log, so its declaration decides`() {
        val never = Effect(EffectRetry.Never, UnknownOutcome.RETRY_WITH_KEY)
        listOf(taken, { SQLException("connection lost", "08006") }, { EffectNotPerformed("refused", taken()) }, { ConcurrencyException("its own log") })
            .forEachIndexed { i, thrown ->
                tries.set(0)
                val w = runner(never, retry = backoff(5), graph = throwing(never, thrown))
                w.runner.submit("r$i")
                w.runner.poll()
                await("run $i to fail") { w.runner.status("r$i")!!.status == RunStatus.FAILED }
                clock.advance(Duration.ofDays(1))
                assertEquals(0, w.runner.poll())
                assertEquals(1, tries.get(), "error $i: called once")
            }
        assertContains(queue.get("r0")!!.error!!, "invoice 7")
        assertEquals(emptyList(), events.abandoned.toList())
    }

    @Test
    fun `a plain node's lasting SQL error goes to the retry policy and keeps its message`() {
        val w = worker(dropping, queue, events, retry = backoff(2), clock = clock, graph = throwing(null, taken)).also { workers.add(it) }
        w.runner.submit("r")
        w.step()
        assertEquals(RunStatus.RUNNABLE, w.status())
        clock.advance(Duration.ofSeconds(10))
        w.step()
        assertEquals(RunStatus.FAILED, w.status())
        assertContains(w.runner.status("r")!!.error!!, "invoice 7")
        assertEquals(2, tries.get())
    }

    @Test
    fun `a plain node that cannot reach its database leaves the run to be claimed again`() {
        val w = worker(dropping, queue, events, clock = clock, graph = throwing(null) { SQLException("connection lost", "08006") }).also { workers.add(it) }
        w.runner.submit("r")
        w.runner.poll()
        await("the run to be left") { events.abandoned.isNotEmpty() }
        assertEquals(RunStatus.RUNNING, w.status())
    }
}
