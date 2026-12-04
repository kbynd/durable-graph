package durable.spike.pgsaver

import durable.testkit.TestPostgres
import java.io.File
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class ScenarioTest {
    private val kitNames = listOf("v1", "v2", "ours")

    @Test
    fun `a clean run, as the reference`() {
        Setup(chaos = false).kits().forEach { println("RESULT clean run, ${it.name}: ${reference(it)}") }
    }

    @Test
    fun `a process killed inside a node, and another that resumes`() {
        for (name in kitNames) {
            val url = TestPostgres.newDatabaseUrl()
            val calls = File.createTempFile("calls", ".txt").apply { deleteOnExit() }
            val log = File.createTempFile("child", ".log").apply { deleteOnExit() }
            val child = ProcessBuilder(
                File(System.getProperty("java.home"), "bin/java").path, "-cp", System.getProperty("java.class.path"),
                "durable.spike.pgsaver.ScenariosKt", name, url, calls.path,
            ).redirectErrorStream(true).redirectOutput(log).start()
            assertTrue(child.waitFor(120, TimeUnit.SECONDS))
            assertEquals(KILLED, child.exitValue(), log.readText().takeLast(2000))

            val kit = kitNamed(name, url)
            val after = mutableListOf<String>()
            work(kit, "r", 2) { after.add(it) }

            println("RESULT kill, ${kit.name}: nodes run before the kill ${calls.readLines()}, after ${after}, checkpoints ${kit.checkpoints("r")}, lives ${kit.generations("r")}")
        }
    }

    @Test
    fun `a worker that stalled writes after the run was finished by another`() {
        Setup(chaos = false).kits().forEach {
            val r = staleWriterAfterFinish(it)
            println(
                "RESULT stale writer, ${it.name}: the old worker ${r.outcome}; checkpoints ${r.checkpoints}; " +
                    "lives ${r.generations}; nodes run ${r.calls}",
            )
        }
    }

    @Test
    fun `failed writes, with one worker for each run`() {
        val setup = Setup(chaos = true)
        repeat(3) { setup.kits().forEach { println(chaos(it, setup, runs = 40, threads = 8, exclusive = true)) } }
    }

    @Test
    fun `failed writes, with workers that overlap`() {
        val setup = Setup(chaos = true)
        repeat(3) { setup.kits().forEach { println(chaos(it, setup, runs = 40, threads = 8, exclusive = false)) } }
    }
}
