package durable.runner

import durable.InMemoryHistoryStore
import durable.InMemoryRunQueue
import durable.RunStatus
import org.bsc.langgraph4j.state.AgentState
import java.time.Duration
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class StepLimitTest {
    private val backend = Backend(InMemoryHistoryStore(), InMemoryRunQueue())
    private val workers = mutableListOf<Worker>()

    @AfterTest
    fun stop() = workers.forEach { it.runner.close(Duration.ofSeconds(5)) }

    private val names = Array(40) { "n$it" }

    private fun runner(
        stepLimit: Int = DEFAULT_STEP_LIMIT,
        pauseBefore: String? = null,
        configure: (org.bsc.langgraph4j.RunnableConfig.Builder) -> Unit = {},
    ) = worker(backend.store, backend.queue, stepLimit = stepLimit, configure = configure) {
        line(it, *names, pauseBefore = pauseBefore) {}
    }.also { workers += it }

    private fun Worker.finish(): RunStatus {
        runner.submit("r")
        runner.start()
        await("the run to be put down") {
            runner.status("r")?.status.let { it == RunStatus.DONE || it == RunStatus.FAILED || it == RunStatus.WAITING }
        }
        return runner.status("r")!!.status
    }

    @Test
    fun `a run of more steps than the limit fails, as before`() {
        val w = runner()
        assertEquals(RunStatus.FAILED, w.finish())
        assertContains(w.runner.status("r")!!.error!!, "Maximum number of iterations (25)")
    }

    @Test
    fun `a higher limit lets it finish`() {
        assertEquals(RunStatus.DONE, runner(stepLimit = 50).finish())
    }

    @Test
    fun `a lower one stops it sooner`() {
        val w = runner(stepLimit = 10)
        assertEquals(RunStatus.FAILED, w.finish())
        assertContains(w.runner.status("r")!!.error!!, "(10)")
    }

    @Test
    fun `the count starts again after a pause, so a long run in stretches is not held to it`() {
        val w = runner(pauseBefore = "n20")
        assertEquals(RunStatus.WAITING, w.finish())
        w.runner.wake("r")
        await("the run to finish") { w.runner.status("r")?.status == RunStatus.DONE }
    }

    @Test
    fun `the configure setting is applied after, and wins for a run`() {
        assertEquals(RunStatus.DONE, runner(stepLimit = 5, configure = { it.recursionLimit(60) }).finish())
    }

    @Test
    fun `a limit of nothing is refused`() {
        assertFailsWith<IllegalArgumentException> { runner(stepLimit = 0) }
    }
}
