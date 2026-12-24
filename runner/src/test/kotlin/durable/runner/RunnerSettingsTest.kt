package durable.runner

import durable.InMemoryHistoryStore
import durable.InMemoryRunQueue
import durable.RunStatus
import durable.saver.EventLogCheckpointSaver
import org.bsc.langgraph4j.state.AgentState
import java.time.Duration
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotEquals

class RunnerSettingsTest {
    private val store = InMemoryHistoryStore()
    private val queue = InMemoryRunQueue()
    private val made = mutableListOf<Runner<AgentState>>()

    @AfterTest
    fun stop() = made.forEach { it.close(Duration.ofSeconds(5)) }

    /** A runner of its own saver and graph, as each runner needs. */
    private fun runner(settings: RunnerSettings<AgentState>): Runner<AgentState> {
        val saver = EventLogCheckpointSaver(store, serializer())
        return Runner(chain(saver), saver, store, queue, settings).also { made += it }
    }

    private fun Runner<AgentState>.finish(id: String): RunStatus {
        submit(id)
        start()
        await("the run to be put down") {
            status(id)?.status.let { it == RunStatus.DONE || it == RunStatus.FAILED }
        }
        return status(id)!!.status
    }

    /**
     * Finishes a run and stops the runner. Runners made in one test share the queue, so one left
     * running could take a later test's run, with its own telemetry and settings.
     */
    private fun Runner<AgentState>.finishAndStop(id: String): RunStatus = finish(id).also { close(Duration.ofSeconds(5)) }

    @Test
    fun `the defaults are the ones the guide gives`() {
        val s = RunnerSettings<AgentState>()
        assertEquals(4, s.concurrency)
        assertEquals(Duration.ofSeconds(30), s.lease)
        assertEquals(Duration.ofMillis(500), s.pollEvery)
        assertEquals(5, s.maxAttempts)
        assertEquals(DEFAULT_STEP_LIMIT, s.stepLimit)
        assertEquals(null, s.handBackDelay)
        assertEquals(null, s.owner)
    }

    @Test
    fun `runners made from one settings object are not given the same owner`() {
        val settings = RunnerSettings<AgentState>()
        assertNotEquals(runner(settings).owner, runner(settings).owner)
    }

    @Test
    fun `an owner that is set is used`() {
        assertEquals("me", runner(RunnerSettings<AgentState>().apply { owner = "me" }).owner)
    }

    @Test
    fun `a runner reads its settings once, so changing them later does not change it`() {
        val settings = RunnerSettings<AgentState>().apply { stepLimit = 2; pollEvery = Duration.ofMillis(10) }
        val r = runner(settings)
        settings.stepLimit = 100
        assertEquals(RunStatus.FAILED, r.finish("r"))
        assertContains(r.status("r")!!.error!!, "Maximum number of iterations (2)")
    }

    @Test
    fun `a settings object given to the constructor is used`() {
        val saver = EventLogCheckpointSaver(store, serializer())
        val r = Runner(
            chain(saver), saver, store, queue,
            RunnerSettings<AgentState>().also { it.owner = "blocky"; it.pollEvery = Duration.ofMillis(10) },
        ).also { made += it }
        assertEquals("blocky", r.owner)
        assertEquals(RunStatus.DONE, r.finish("r"))
    }

    @Test
    fun `settings that cannot work are refused when the runner is made`() {
        assertFailsWith<IllegalArgumentException> { runner(RunnerSettings<AgentState>().apply { concurrency = 0 }) }
        assertFailsWith<IllegalArgumentException> { runner(RunnerSettings<AgentState>().apply { stepLimit = 0 }) }
        assertFailsWith<IllegalArgumentException> { runner(RunnerSettings<AgentState>().apply { lease = Duration.ofMillis(1) }) }
        assertFailsWith<IllegalArgumentException> {
            runner(RunnerSettings<AgentState>().apply { handBackDelay = Duration.ofMillis(-1) })
        }
        assertFailsWith<IllegalArgumentException> {
            runner(RunnerSettings<AgentState>().apply { nodeRetry = mapOf("nope" to RetryPolicy.NONE) })
        }
    }

    /** Keeps the attributes and failures its spans are given. */
    private class Spans : durable.Telemetry {
        val started = java.util.concurrent.CopyOnWriteArrayList<Map<String, String>>()
        val failures = java.util.concurrent.CopyOnWriteArrayList<Throwable>()

        override fun startSpan(name: String, attributes: Map<String, String>): durable.Span {
            started += attributes
            return object : durable.Span {
                override fun fail(cause: Throwable) {
                    failures += cause
                }
            }
        }
    }

    private fun failing(saver: EventLogCheckpointSaver<AgentState>) = chain(saver, { if (it.node == "B") error("card 4111 1111 declined for ann@example.com") })

    private fun failingRunner(settings: RunnerSettings<AgentState>): Runner<AgentState> {
        val saver = EventLogCheckpointSaver(store, serializer())
        return Runner(failing(saver), saver, store, queue, settings).also { made += it }
    }

    @Test
    fun `a span names the run by its id unless spanRunId says otherwise`() {
        val spans = Spans()
        runner(RunnerSettings<AgentState>().apply { telemetry = spans; pollEvery = Duration.ofMillis(10) }).finishAndStop("ann@example.com")
        assertEquals("ann@example.com", spans.started.first()["run.id"])

        val hidden = Spans()
        runner(RunnerSettings<AgentState>().apply { telemetry = hidden; pollEvery = Duration.ofMillis(10); spanRunId = { "run-" + it.length } })
            .finishAndStop("bob@example.com")
        assertEquals("run-15", hidden.started.first()["run.id"])

        val left = Spans()
        runner(RunnerSettings<AgentState>().apply { telemetry = left; pollEvery = Duration.ofMillis(10); spanRunId = { null } }).finishAndStop("cy")
        assertEquals(setOf("epoch", "attempt"), left.started.first().keys)

        val broken = Spans()
        runner(RunnerSettings<AgentState>().apply { telemetry = broken; pollEvery = Duration.ofMillis(10); spanRunId = { error("no") } }).finishAndStop("di")
        assertEquals(setOf("epoch", "attempt"), broken.started.first().keys)
    }

    @Test
    fun `a failure is stored with its message unless failureText says otherwise`() {
        val spans = Spans()
        val r = failingRunner(RunnerSettings<AgentState>().apply { telemetry = spans; pollEvery = Duration.ofMillis(10) })
        assertEquals(RunStatus.FAILED, r.finish("f1"))
        await("the span to be told") { spans.failures.isNotEmpty() }
        assertContains(r.status("f1")!!.error!!, "ann@example.com")
        assertContains(spans.failures.joinToString { it.message.orEmpty() }, "ann@example.com")
    }

    @Test
    fun `failureText keeps the message out of the queue, the log and the spans`() {
        val spans = Spans()
        val r = failingRunner(
            RunnerSettings<AgentState>().apply {
                telemetry = spans
                pollEvery = Duration.ofMillis(10)
                failureText = { it.javaClass.simpleName }
            },
        )
        assertEquals(RunStatus.FAILED, r.finish("f2"))
        await("the span to be told") { spans.failures.isNotEmpty() }

        assertEquals("IllegalStateException", r.status("f2")!!.error)
        val logged = store.read("f2").mapNotNull { it.payload }.joinToString("\n")
        assertEquals(false, "ann@example.com" in logged, "the log holds no message")
        assertEquals(false, spans.failures.any { "ann@example.com" in it.message.orEmpty() || it.stackTrace.isNotEmpty() })
        assertEquals("IllegalStateException", spans.failures.first().message)
    }

    @Test
    fun `a failureText that throws stores a plain word`() {
        val r = failingRunner(RunnerSettings<AgentState>().apply { pollEvery = Duration.ofMillis(10); failureText = { error("no") } })
        assertEquals(RunStatus.FAILED, r.finish("f3"))
        assertEquals("failed", r.status("f3")!!.error)
    }
}
