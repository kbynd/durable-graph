package durable.saver

import durable.testkit.TestPostgres
import org.bsc.langgraph4j.GraphInput
import java.io.File
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** Plan steps 2.4 and 2.5: a real process dies, and another resumes from Postgres. */
class KillAndResumeTest {
    private class Killed(val url: String, val calledBefore: List<String>, val checkpoint: String)

    private fun killIn(node: String): Killed {
        val url = TestPostgres.newDatabaseUrl()
        val calls = File.createTempFile("calls", ".txt").apply { deleteOnExit() }
        val checkpoint = File.createTempFile("checkpoint", ".txt").apply { deleteOnExit() }
        val output = File.createTempFile("child", ".log").apply { deleteOnExit() }
        val java = File(System.getProperty("java.home"), "bin/java").path
        val child = ProcessBuilder(
            java, "-cp", System.getProperty("java.class.path"), "durable.saver.CrashAppKt",
            url, node, calls.path, checkpoint.path,
        ).redirectErrorStream(true).redirectOutput(output).start()

        assertTrue(child.waitFor(90, TimeUnit.SECONDS), "child did not finish")
        assertEquals(HALTED, child.exitValue(), output.readText())
        return Killed(url, calls.readLines(), checkpoint.readText())
    }

    private fun check(killIn: String, calledBefore: List<String>, calledAfter: List<String>) {
        val killed = killIn(killIn)
        assertEquals(calledBefore, killed.calledBefore)

        val store = postgresStore(killed.url)
        val saver = saver(store)
        assertEquals(killed.checkpoint, describe(saver.get(config("r")).get()), "hydrated checkpoint")
        val log = store.read("r")
        val ran = mutableListOf<String>()

        val result = crashGraph(saver) { ran += it }.invoke(GraphInput.resume(), config("r")).get()

        assertEquals(calledAfter, ran)
        assertEquals(listOf("A", "B", "C", "D"), result.visits())
        assertEquals(log, store.read("r").take(log.size), "no event may change")
    }

    @Test
    fun `killed in the first node`() = check("A", listOf("A"), listOf("A", "B", "C", "D"))

    @Test
    fun `killed after one branch recorded its result, only the other is called again`() =
        check("C", listOf("A", "B", "C"), listOf("C", "D"))

    @Test
    fun `killed after the branches`() = check("D", listOf("A", "B", "C", "D"), listOf("D"))
}
