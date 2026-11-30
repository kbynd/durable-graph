package durable.runner

import durable.RunStatus
import durable.testkit.TestPostgres
import java.io.File
import java.time.Duration
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.TimeUnit
import kotlin.system.exitProcess
import kotlin.test.Test
import kotlin.test.assertTrue

private const val READY = "ready"

/**
 * Child process: `<jdbc url> <calls file> <name> <runners> <compiled>`. Runs
 * queued runs until it is killed.
 */
object KillableRunners {
    @JvmStatic
    fun main(args: Array<String>) {
        val (url, callsFile, name, runners, compiled) = args
        val b = postgresBackend(url)
        val calls = File(callsFile)
        val workers = (1..runners.toInt()).map {
            chaosWorker(b.store, b.queue, Duration.ofMillis(500), owner = "$name-$it", compiled = compiled.toBoolean()) { c ->
                synchronized(calls) { calls.appendText("${c.runId} ${c.node} ${c.key}\n") }
                // Long enough for most kills to land in the middle of a node.
                Thread.sleep(ThreadLocalRandom.current().nextLong(10, 60))
                if (oneIn(20)) error("chaos in ${c.node}")
            }
        }
        workers.forEach { it.runner.start() }
        println(READY)
        // A parent that dies must not leave this behind.
        Thread.sleep(180_000)
        exitProcess(1)
    }
}

/** Processes of runners killed at random times, and replaced, until every run is done. */
class RandomKillTest {
    private fun survive(processes: Int, runnersEach: Int, runCount: Int, compiled: Boolean) {
        val expected = expectedRuns(compiled)
        val url = TestPostgres.newDatabaseUrl()
        val b = postgresBackend(url)
        val calls = File.createTempFile("calls", ".txt").apply { deleteOnExit() }
        // Submits and signals only: it is never started.
        val client = chaosWorker(b.store, b.queue, Duration.ofSeconds(60), compiled = compiled) {}
        val runs = (0 until runCount).map { "r$it" }
        var started = 0
        fun spawn(): Pair<String, Child> {
            val name = "p${started++}"
            return name to Child(
                KillableRunners::class.java.name,
                listOf(url, calls.path, name, "$runnersEach", "$compiled"),
                listOf("-Xmx256m"),
            )
        }
        val live = mutableListOf<Pair<String, Child>>()
        var kills = 0
        var killedAtWork = 0
        try {
            runs.forEach { client.runner.submit(it, chaosInput(it)) }
            repeat(processes) { live.add(spawn()) }
            // When each ready child is to be killed: a while after it started work.
            val doomedAt = HashMap<String, Long>()
            await("every run to be done", 150) {
                live.forEach { (name, child) ->
                    check(child.process.isAlive) { "$name stopped by itself: ${child.output.readText().takeLast(4000)}" }
                }
                client.runner.signalWaiting(b.queue, runs)
                live.filter { it.first !in doomedAt && READY in it.second.output.readText() }.forEach { (name, _) ->
                    val after = ThreadLocalRandom.current().nextLong(100, 600)
                    doomedAt[name] = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(after)
                }
                val victim = live.firstOrNull { System.nanoTime() >= (doomedAt[it.first] ?: Long.MAX_VALUE) }
                if (victim != null && kills < KILLS) {
                    val atWork = runs.any { id ->
                        b.queue.get(id)!!.let { it.status == RunStatus.RUNNING && it.owner!!.startsWith("${victim.first}-") }
                    }
                    victim.second.process.destroyForcibly().waitFor(10, TimeUnit.SECONDS)
                    live.remove(victim)
                    live.add(spawn())
                    kills++
                    if (atWork) killedAtWork++
                }
                runs.all { b.queue.status(it) == RunStatus.DONE }
            }
        } finally {
            live.forEach { it.second.process.destroyForcibly() }
            client.runner.close()
        }
        val made = calls.readLines().map { it.split(" ", limit = 3) }.map { Call(it[0], it[1], it[2]) }
        runs.forEach { expected.getValue(isManual(it)).check(b.store, it, made) }
        println("$processes x $runnersEach runners, compiled=$compiled: $kills kills, $killedAtWork while at work")
        assertTrue(killedAtWork >= KILLS / 4, "only $killedAtWork of $kills kills hit a process at work")
    }

    @Test
    fun `1 runner, killed again and again`() = survive(processes = 1, runnersEach = 1, runCount = 40, compiled = false)

    @Test
    fun `4 runners in 2 processes, killed at random`() = survive(processes = 2, runnersEach = 2, runCount = 80, compiled = true)

    @Test
    fun `16 runners in 4 processes, killed at random`() = survive(processes = 4, runnersEach = 4, runCount = 200, compiled = false)

    private companion object {
        const val KILLS = 12
    }
}
