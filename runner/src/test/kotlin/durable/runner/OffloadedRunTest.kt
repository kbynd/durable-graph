package durable.runner

import durable.ArchivingStore
import durable.BlobOffloadingStore
import durable.BlobStore
import durable.HistoryStore
import durable.ErasableStore
import durable.InMemoryBlobStore
import durable.InMemoryHistoryStore
import durable.InMemoryRunQueue
import durable.RunCatalog
import durable.RunQueue
import durable.RunStatus
import durable.saver.EventLogCheckpointSaver
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.state.AgentState
import durable.trace.langgraph4j.addTracing
import org.bsc.langgraph4j.CompileConfig
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** Runs whose state is large: the log's rows stay small, and a run is read back whole, after a crash too. */
abstract class OffloadedRunContract {
    /** The wrapped store, the log under it, and a queue. */
    class Parts(val store: ErasableStore, val log: HistoryStore, val queue: RunQueue)

    protected abstract fun newParts(blobs: BlobStore): Parts

    /** Above 1, checkpoints are stored as changes. */
    protected open val snapshotEvery: Int = 0

    private val blobs = InMemoryBlobStore()
    private val big = { name: String -> name + "é".repeat(20_000) }
    private val workers = mutableListOf<Worker>()

    @AfterTest
    fun stop() = workers.forEach { it.runner.close(Duration.ofSeconds(5)) }

    private fun graph(saver: EventLogCheckpointSaver<AgentState>, calls: AtomicInteger, die: () -> Boolean) =
        StateGraph<AgentState>(channels, serializer()).also { g ->
            listOf("A", "B", "C").forEach { name ->
                g.addNode(name, saver.reusing(AsyncNodeActionWithConfig<AgentState> { _, _ ->
                    calls.incrementAndGet()
                    if (name == "C" && die()) error("C fails")
                    CompletableFuture.completedFuture(mapOf<String, Any>(VISITS to listOf(big(name))))
                }))
            }
            g.addEdge(START, "A").addEdge("A", "B").addEdge("B", "C").addEdge("C", END)
            g.addTracing()
        }.compile(CompileConfig.builder().checkpointSaver(saver).build())

    @Test
    fun `a run with large state finishes, resumes after a failure, and is erased with its blobs`() {
        val (store, log, queue) = newParts(blobs).let { Triple(it.store, it.log, it.queue) }
        val calls = AtomicInteger()
        val failC = AtomicInteger(1)
        val w = worker(store, queue, retry = RetryPolicy.exponential(3, Duration.ofMillis(10)), snapshotEvery = snapshotEvery) { saver -> graph(saver, calls) { failC.getAndDecrement() > 0 } }
        workers += w
        w.runner.start()
        w.runner.submit("r")
        await("the run to finish") { w.runner.status("r")?.status == RunStatus.DONE }

        assertEquals(listOf(big("A"), big("B"), big("C")), store.lastVisits("r"))
        assertEquals(4, calls.get(), "C ran again; A and B were not rerun")
        assertTrue(blobs.list("").size >= 3, "the checkpoints are in the blob store")
        assertTrue(log.read("r").all { (it.payload?.length ?: 0) < 1_000 }, "no row of the log is large")

        assertTrue(store.erase("r"))
        assertEquals(0, blobs.list("").size)
    }
}

class InMemoryOffloadedRunTest : OffloadedRunContract() {
    override fun newParts(blobs: BlobStore): Parts {
        val log = InMemoryHistoryStore()
        return Parts(BlobOffloadingStore(log, blobs, threshold = 1_000), log, InMemoryRunQueue())
    }
}

class PostgresOffloadedRunTest : OffloadedRunContract() {
    override fun newParts(blobs: BlobStore): Parts {
        val backend = postgresBackend()
        val log = backend.store as durable.postgres.PostgresHistoryStore
        return Parts(BlobOffloadingStore(log, blobs, threshold = 1_000), log, backend.queue)
    }
}

/** The same, with checkpoints stored as changes, under archiving and offload. */
class InMemoryOffloadedDeltaRunTest : OffloadedRunContract() {
    override val snapshotEvery = 3
    override fun newParts(blobs: BlobStore): Parts {
        val log = InMemoryHistoryStore()
        return Parts(BlobOffloadingStore(ArchivingStore(log, InMemoryBlobStore()), blobs, threshold = 1_000), log, InMemoryRunQueue())
    }
}

class PostgresOffloadedDeltaRunTest : OffloadedRunContract() {
    override val snapshotEvery = 3
    override fun newParts(blobs: BlobStore): Parts {
        val backend = postgresBackend()
        val log = backend.store as durable.postgres.PostgresHistoryStore
        return Parts(BlobOffloadingStore(ArchivingStore(log, InMemoryBlobStore()), blobs, threshold = 1_000), log, backend.queue)
    }
}
