package durable.saver

import durable.HistoryStore
import durable.InMemoryHistoryStore
import durable.NewEvent
import org.bsc.langgraph4j.checkpoint.Checkpoint
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

class SaverConcurrencyTest {
    @Test
    fun `a blocked append on one run does not block another run on the same saver`() {
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val backing = InMemoryHistoryStore()
        val store = object : HistoryStore by backing {
            override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
                if (runId == "slow") {
                    entered.countDown()
                    assertTrue(release.await(5, TimeUnit.SECONDS), "slow append was never released")
                }
                return backing.append(runId, expectedNextSeq, events)
            }
        }
        val saver = saver(store)
        val pool = Executors.newSingleThreadExecutor()
        try {
            val slow = pool.submit {
                saver.put(
                    config("slow"),
                    Checkpoint.builder().nodeId("a").nextNodeId("b").state(mapOf<String, Any>("v" to 1)).build(),
                )
            }
            assertTrue(entered.await(5, TimeUnit.SECONDS), "slow run did not reach store.append")

            // While "slow" is blocked inside store.append, "fast" claims, saves and reads without waiting.
            saver.claim("fast", epoch = 1, owner = "w1")
            saver.put(
                config("fast"),
                Checkpoint.builder().nodeId("a").nextNodeId("b").state(mapOf<String, Any>("v" to 2)).build(),
            )
            assertEquals(2, saver.get(config("fast")).get().state()["v"])

            release.countDown()
            slow.get(5, TimeUnit.SECONDS)
            assertEquals(1, saver.get(config("slow")).get().state()["v"])
        } finally {
            release.countDown()
            pool.shutdownNow()
        }
    }

    @Test
    fun `latestState reads without caching the run in the saver`() {
        val backing = InMemoryHistoryStore()
        val reader = saver(backing)
        val writer = saver(backing)

        assertNull(reader.latestState("r"))

        writer.put(
            config("r"),
            Checkpoint.builder().nodeId("a").nextNodeId("b").state(mapOf<String, Any>("step" to 1)).build(),
        )
        assertEquals(1, reader.latestState("r")?.get("step"))

        // A second write by another saver is seen right away: reader did not cache "r".
        writer.put(
            config("r"),
            Checkpoint.builder().nodeId("b").nextNodeId("c").state(mapOf<String, Any>("step" to 2)).build(),
        )
        assertEquals(2, reader.latestState("r")?.get("step"))

        writer.release(config("r"))
        assertEquals(2, reader.latestState("r")?.get("step"))
    }
}
