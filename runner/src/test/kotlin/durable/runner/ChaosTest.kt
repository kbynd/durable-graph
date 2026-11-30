package durable.runner

import durable.Kind
import durable.RunStatus
import java.time.Duration
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** Database errors before and after writes, and lost heartbeats, over many runs. */
class ChaosTest {
    private val failures = AtomicInteger()

    private fun survive(b: Backend, runners: Int, runCount: Int) {
        val calls = ConcurrentLinkedQueue<Call>()
        val pool = (1..runners).map {
            worker(ChaosStore(b.store, failures), ChaosQueue(b.queue, failures), lease = Duration.ofMillis(150), maxAttempts = 1_000) { s ->
                // Some nodes outlast the lease, so runs change hands while a node is running.
                chain(s, { call -> calls.add(call); if (oneIn(20)) Thread.sleep(250) })
            }
        }
        val runs = (0 until runCount).map { "r$it" }
        try {
            runs.forEach { pool.first().runner.submit(it) }
            pool.forEach { it.runner.start() }
            await("every run to be done", 120) { runs.all { b.queue.status(it) == RunStatus.DONE } }
        } finally {
            pool.forEach { it.runner.close(Duration.ofSeconds(5)) }
        }
        runs.forEach { id ->
            assertEquals(listOf("A", "B", "C"), b.store.lastVisits(id), id)
            val keys = calls.filter { it.runId == id }.groupBy({ it.node }, { it.key })
            assertEquals(setOf("A", "B", "C"), keys.keys, id)
            keys.forEach { (node, used) -> assertEquals(1, used.toSet().size, "$id $node used one key") }
            // Claims only move forward in a log: a replaced worker never wrote after its successor.
            val epochs = b.store.read(id).filter { it.kind == Kind.RUN_CLAIMED }.map { it.payload!!.split("\n")[1].toLong() }
            assertEquals(epochs.sorted(), epochs, id)
        }
        assertTrue(failures.get() > 0, "no chaos happened")
    }

    @Test
    fun `in memory with 4 runners`() = repeat(3) { survive(memoryBackend(), 4, 60) }

    @Test
    fun `on postgres with 1, 4 and 16 runners`() = listOf(1, 4, 16).forEach { survive(postgresBackend(), it, 40) }
}
