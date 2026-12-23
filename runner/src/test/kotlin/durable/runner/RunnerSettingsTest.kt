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
}
