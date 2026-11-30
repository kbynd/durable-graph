package durable.runner

import durable.Cleanup
import durable.ConversationRegistry
import durable.ErasableStore
import durable.InMemoryConversationRegistry
import durable.Kind
import durable.RunStatus
import durable.Subject
import durable.postgres.PostgresConversationRegistry
import java.time.Duration
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Database errors and lost heartbeats, as in [ChaosTest], while nodes throw and
 * are retried, runs sleep on timers or wait for a signal, and some are erased.
 */
class FullChaosTest {
    private val failures = AtomicInteger()

    private fun survive(b: Backend, registry: ConversationRegistry, runners: Int, runCount: Int, compiled: Boolean) {
        val expected = expectedRuns(compiled)
        val calls = ConcurrentLinkedQueue<Call>()
        val thrown = AtomicInteger()
        val pool = (1..runners).map {
            chaosWorker(
                ChaosStore(b.store, failures), ChaosQueue(b.queue, failures), Duration.ofMillis(150),
                conversations = registry, compiled = compiled,
            ) { call ->
                calls.add(call)
                // Some nodes outlast the lease, so runs change hands while a node is running.
                if (oneIn(40)) Thread.sleep(250)
                if (oneIn(10)) {
                    thrown.incrementAndGet()
                    error("chaos in ${call.node}")
                }
            }
        }
        val store = b.store as ErasableStore
        // Not through the chaos: erasing is not what is being broken.
        val cleanup = Cleanup(store, registry, b.queue)
        val runs = (0 until runCount).map { "r$it" }
        // Two in every five, so that both kinds of pause are among them.
        val doomed = runs.filterIndexed { i, _ -> i % 5 < 2 }.toMutableList()
        val erased = mutableListOf<String>()
        var unfinished = 0
        fun subject(id: String) = Subject.known("${System.identityHashCode(b)}-$runners-$id")
        try {
            runs.forEach { pool.first().runner.submit(it, chaosInput(it), subject(it)) }
            pool.forEach { it.runner.start() }
            await("every run to be done", 120) {
                // From any of them, as signals arrive at any process.
                pool.random().runner.signalWaiting(b.queue, runs - erased.toSet())
                // Erased once under way, at whatever point they have reached.
                val started = doomed.firstOrNull { b.store.nextSeq(it) > 1 }
                if (started != null && oneIn(3)) {
                    if (b.queue.status(started) != RunStatus.DONE) unfinished++
                    assertEquals(1, cleanup.erase(subject(started)))
                    doomed.remove(started)
                    erased.add(started)
                }
                doomed.isEmpty() && (runs - erased.toSet()).all { b.queue.status(it) == RunStatus.DONE }
            }
        } finally {
            pool.forEach { it.runner.close(Duration.ofSeconds(5)) }
        }
        (runs - erased.toSet()).forEach { expected.getValue(isManual(it)).check(b.store, it, calls) }
        // Checked after the runners have stopped: nothing they were doing brought a run back.
        erased.forEach {
            assertEquals(emptyList(), b.store.read(it), it)
            assertEquals(emptyList(), b.store.read("${it}_subgraph_sub"), it)
            assertNull(b.queue.get(it), it)
            assertNull(registry.get(it), it)
        }
        assertTrue(unfinished > 0, "nothing was erased while unfinished")
        assertTrue(failures.get() > 0, "no database chaos happened")
        assertTrue(thrown.get() > 0, "no node threw")
        val kinds = (runs - erased.toSet()).flatMap { b.store.kinds(it) }.toSet()
        assertTrue(kinds.containsAll(listOf(Kind.RUN_FAILED, Kind.TIMER_SET, Kind.TIMER_FIRED, Kind.SIGNAL, Kind.RUN_WOKEN)), "$kinds")
    }

    private fun inMemory(compiled: Boolean) = listOf(1, 4, 16).forEach {
        survive(memoryBackend(), InMemoryConversationRegistry(), it, 60, compiled)
    }

    private fun onPostgres(compiled: Boolean) = listOf(1, 4, 16).forEach {
        val b = postgresBackend()
        survive(b, PostgresConversationRegistry(b.pool!!), it, 40, compiled)
    }

    @Test
    fun `a traced graph in memory with 1, 4 and 16 runners`() = inMemory(compiled = false)

    @Test
    fun `a compiled subgraph in memory with 1, 4 and 16 runners`() = inMemory(compiled = true)

    @Test
    fun `a traced graph on postgres with 1, 4 and 16 runners`() = onPostgres(compiled = false)

    @Test
    fun `a compiled subgraph on postgres with 1, 4 and 16 runners`() = onPostgres(compiled = true)
}
