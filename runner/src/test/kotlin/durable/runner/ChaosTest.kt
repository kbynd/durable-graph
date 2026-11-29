package durable.runner

import durable.HistoryStore
import durable.Kind
import durable.NewEvent
import durable.RunQueue
import durable.RunStatus
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** Database errors before and after writes, and lost heartbeats, over many runs. */
class ChaosTest {
    private val failures = AtomicInteger()

    private fun chance(oneIn: Int) = ThreadLocalRandom.current().nextInt(oneIn) == 0

    private fun fail(): Nothing {
        failures.incrementAndGet()
        throw SQLException("chaos")
    }

    /** Fails some appends, some of them after they were committed. */
    private inner class ChaosStore(private val log: HistoryStore) : HistoryStore by log {
        override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
            if (events.none { it.kind == Kind.RUN_SUBMITTED }) {
                if (chance(25)) fail()
                val next = log.append(runId, expectedNextSeq, events)
                if (chance(25)) fail()
                return next
            }
            return log.append(runId, expectedNextSeq, events)
        }
    }

    private inner class ChaosQueue(private val queue: RunQueue) : RunQueue by queue {
        override fun heartbeat(lease: durable.Lease, leaseMillis: Long): Boolean =
            if (chance(2)) fail() else queue.heartbeat(lease, leaseMillis)

        override fun finish(lease: durable.Lease, status: RunStatus, error: String?, delayMillis: Long): Boolean =
            if (chance(15)) fail() else queue.finish(lease, status, error, delayMillis)
    }

    private fun survive(b: Backend, runners: Int, runCount: Int) {
        val calls = ConcurrentLinkedQueue<Call>()
        val pool = (1..runners).map {
            worker(ChaosStore(b.store), ChaosQueue(b.queue), lease = Duration.ofMillis(150), maxAttempts = 1_000) { s ->
                // Some nodes outlast the lease, so runs change hands while a node is running.
                chain(s, { call -> calls.add(call); if (chance(20)) Thread.sleep(250) })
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
