package durable.runner

import durable.Kind
import durable.RunStatus
import durable.testkit.TestPostgres
import java.io.File
import java.time.Duration
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit
import kotlin.system.exitProcess
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

private const val HALTED = 42

/** Child process: `<jdbc url> <calls file>`. Runs the queued run and halts the JVM inside B. */
fun main(args: Array<String>) {
    val (url, calls) = args
    val b = postgresBackend(url)
    val worker = worker(b.store, b.queue, lease = Duration.ofSeconds(2), owner = "doomed") { saver ->
        chain(saver, {
            File(calls).appendText("${it.node} ${it.key}\n")
            if (it.node == "B") Runtime.getRuntime().halt(HALTED)
        })
    }
    worker.runner.start()
    Thread.sleep(60_000)
    exitProcess(1)
}

class KilledRunnerTest {
    @Test
    fun `another runner resumes a killed runner's run once its lease expires`() {
        val url = TestPostgres.newDatabaseUrl()
        val b = postgresBackend(url)
        val calls = ConcurrentLinkedQueue<Call>()
        val survivor = worker(b.store, b.queue, owner = "survivor") { chain(it, calls::add) }
        survivor.runner.submit("r")

        val childCalls = File.createTempFile("calls", ".txt").apply { deleteOnExit() }
        val output = File.createTempFile("child", ".log").apply { deleteOnExit() }
        val java = File(System.getProperty("java.home"), "bin/java").path
        val child = ProcessBuilder(
            java, "-cp", System.getProperty("java.class.path"), "durable.runner.KilledRunnerTestKt", url, childCalls.path,
        ).redirectErrorStream(true).redirectOutput(output).start()
        assertTrue(child.waitFor(90, TimeUnit.SECONDS), "child did not finish")
        assertEquals(HALTED, child.exitValue(), output.readText())
        assertEquals("doomed", b.queue.get("r")!!.owner)

        survivor.runner.use {
            it.start()
            await("the run to be resumed") { b.queue.status("r") == RunStatus.DONE }
        }

        val before = childCalls.readLines().map { it.substringBefore(' ') to it.substringAfter(' ') }
        assertEquals(listOf("A", "B"), before.map { it.first })
        assertEquals(listOf("B", "C"), calls.map { it.node })
        assertEquals(before.last().second, calls.first().key, "B is retried with the same idempotency key")
        assertEquals(listOf("A", "B", "C"), b.store.lastVisits("r"))
        assertEquals(2, b.store.kinds("r").count { it == Kind.RUN_CLAIMED })
    }
}
