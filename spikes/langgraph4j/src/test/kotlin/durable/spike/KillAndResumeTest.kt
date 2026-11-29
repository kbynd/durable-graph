package durable.spike

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals

/** Plan step 1.1: kill the process mid-run, resume in a new one, record what reruns. */
class KillAndResumeTest {
    private class Outcome(
        val beforeKill: List<String>,
        val onResume: List<String>,
        val savedAtKill: List<String>,
        val result: String,
    )

    private fun child(dir: Path, vararg args: String): Int {
        val java = Path.of(System.getProperty("java.home"), "bin", "java").toString()
        val cmd = listOf(java, "-cp", System.getProperty("java.class.path"), "durable.spike.CrashAppKt", dir.toString()) + args
        val p = ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(dir.resolve("child.log").toFile()).start()
        check(p.waitFor(60, TimeUnit.SECONDS)) { "child timed out" }
        return p.exitValue()
    }

    private fun scenario(saver: String, threads: Int, dieIn: String): Outcome {
        val dir = Files.createTempDirectory("kill")
        assertEquals(KILLED, child(dir, saver, "start", "$threads", dieIn), Files.readString(dir.resolve("child.log")))
        val saved = saverFor(saver, dir).list(config(RUN_ID)).reversed().map { "${it.nodeId()}>${it.nextNodeId()}" }
        assertEquals(0, child(dir, saver, "resume", "$threads", "-"), Files.readString(dir.resolve("child.log")))
        val trail = Files.readAllLines(dir.resolve("executed.txt"))
        fun phase(mode: String) = trail.filter { it.startsWith("$mode ") }.map { it.substringAfter(' ') }
        val outcome = Outcome(phase("start"), phase("resume"), saved, Files.readString(dir.resolve("result.txt")))
        println(
            "$saver threads=$threads killed in $dieIn: finished before kill=${outcome.beforeKill} " +
                "saved=${outcome.savedAtKill} ran on resume=${outcome.onResume} result=${outcome.result}",
        )
        return outcome
    }

    private val savers = listOf("library-file", "event-log")
    private val afterA = listOf("__START__>A", "A>__PARALLEL__(A)")

    private fun List<String>.upper() = map { it.replace("__start__", "__START__") }

    @Test
    fun `a kill in a sequential node reruns only that node and what follows`() {
        for (saver in savers) {
            val o = scenario(saver, threads = 0, dieIn = "D")
            assertEquals(listOf("D"), o.onResume)
            assertEquals(listOf("A", "B", "C", "D"), o.result.split(","))
        }
    }

    @Test
    fun `a kill in a later branch reruns the branches that had finished`() {
        for (saver in savers) {
            val o = scenario(saver, threads = 0, dieIn = "C")
            assertEquals(listOf("A", "B"), o.beforeKill)
            assertEquals(listOf("B", "C", "D"), o.onResume)
            assertEquals(afterA, o.savedAtKill.upper())
            assertEquals(listOf("A", "B", "C", "D"), o.result.split(","))
        }
    }

    @Test
    fun `the same happens when branches run on an executor`() {
        for (saver in savers) {
            val o = scenario(saver, threads = 2, dieIn = "B")
            assertEquals(listOf("A", "C"), o.beforeKill)
            assertEquals(listOf("B", "C", "D"), o.onResume.sorted())
            assertEquals(afterA, o.savedAtKill.upper())
        }
    }

    @Test
    fun `a kill in the first node resumes from the start checkpoint`() {
        for (saver in savers) {
            val o = scenario(saver, threads = 0, dieIn = "A")
            assertEquals(listOf("A", "B", "C", "D"), o.onResume)
            assertEquals(listOf("__START__>A"), o.savedAtKill.upper())
        }
    }
}
