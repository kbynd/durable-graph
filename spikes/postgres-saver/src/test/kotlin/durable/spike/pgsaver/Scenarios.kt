package durable.spike.pgsaver

import durable.testkit.TestPostgres
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.checkpoint.BaseCheckpointSaver
import java.io.File
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.ReentrantLock
import javax.sql.DataSource

/** The kits, each on a database of its own. [chaos] makes the workers' writes fail at random. */
class Setup(val chaos: Boolean) {
    val failures = AtomicInteger()

    /** Off while the reference is taken. */
    @Volatile
    var on = false

    fun kits(): List<Kit> = listOf(1, 2).map { version ->
        val plain: DataSource = TestPostgres.dataSource()
        LangGraph4jKit(version, plain, if (chaos) ChaosDataSource(plain, failures) { on } else plain)
    } + TestPostgres.dataSource().let { plain ->
        OurKit(plain) { store -> if (chaos) ChaosStore(store, failures) { on } else store }
    }
}

/** What the run's checkpoints are when nothing goes wrong. */
fun reference(kit: Kit): List<String> {
    val saver = kit.saver()
    kit.take(saver, "reference", 1)
    graph(saver) {}.invoke(GraphInput.args(emptyMap()), config("reference")).get()
    return kit.checkpoints("reference")
}

/** A worker that resumes or starts [runId]. True once it has finished. */
fun work(kit: Kit, runId: String, epoch: Long, onCall: (String) -> Unit): Boolean {
    val saver: BaseCheckpointSaver = kit.saver()
    if (kit.take(saver, runId, epoch)) return true
    val resume = saver.get(config(runId)).isPresent
    graph(saver, onCall).invoke(if (resume) GraphInput.resume() else GraphInput.args(emptyMap()), config(runId)).get()
    return true
}

class Report(
    val kit: String,
    val runs: Int,
    val finished: Int,
    /** Runs whose checkpoints are not exactly the reference's. */
    val diverged: Int,
    /** Runs begun again after they had finished, or split in two lives. */
    val restarted: Int,
    val nodeCalls: Int,
    val failures: Int,
) {
    override fun toString() =
        "RESULT %-28s finished %d/%d, diverged from the reference %d, begun again %d, node calls %d (clean: %d), injected failures %d"
            .format(kit, finished, runs, diverged, restarted, nodeCalls, runs * NODES.size, failures)
}

/** Many runs and workers, with failed writes. With [exclusive], no two workers hold one run at once. */
fun chaos(kit: Kit, setup: Setup, runs: Int, threads: Int, exclusive: Boolean): Report {
    setup.on = false
    val expected = reference(kit)
    val failuresBefore = setup.failures.get()
    setup.on = true
    val ids = (0 until runs).map { "r$it" }
    val finished = ConcurrentHashMap.newKeySet<String>()
    val locks = ids.associateWith { ReentrantLock() }
    val epochs = ids.associateWith { AtomicLong() }
    val calls = AtomicInteger()
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90)
    val workers = (1..threads).map {
        Thread {
            while (finished.size < runs && System.nanoTime() < deadline) {
                val id = ids.filter { it !in finished }.randomOrNull() ?: break
                val lock = locks.getValue(id)
                if (exclusive && !lock.tryLock()) continue
                try {
                    val epoch = epochs.getValue(id).incrementAndGet()
                    if (work(kit, id, epoch) { calls.incrementAndGet(); Thread.sleep((2L..15L).random()) }) finished.add(id)
                } catch (e: Throwable) {
                    // A failed write or a rejected worker: another try.
                } finally {
                    if (exclusive) lock.unlock()
                }
            }
        }.apply { isDaemon = true; start() }
    }
    workers.forEach { it.join(TimeUnit.SECONDS.toMillis(100)) }
    setup.on = false
    ids.filter { kit.checkpoints(it) != expected }.take(4).forEach {
        println("DETAIL ${kit.name} $it: ${kit.checkpoints(it)}, lives ${kit.generations(it)}")
    }
    return Report(
        kit.name, runs, finished.size,
        diverged = ids.count { kit.checkpoints(it) != expected },
        restarted = ids.count { kit.generations(it) > 1 },
        nodeCalls = calls.get(),
        failures = setup.failures.get() - failuresBefore,
    )
}

/** A worker that stopped inside B and is let go after another finished the run. */
class StaleWriter(val outcome: String, val checkpoints: List<String>, val generations: Int, val calls: List<String>)

fun staleWriterAfterFinish(kit: Kit): StaleWriter {
    val entered = CountDownLatch(1)
    val open = CountDownLatch(1)
    val first = AtomicBoolean(true)
    val calls = java.util.Collections.synchronizedList(mutableListOf<String>())
    val onCall: (String) -> Unit = { node ->
        calls.add(node)
        if (node == "B" && first.getAndSet(false)) {
            entered.countDown()
            check(open.await(30, TimeUnit.SECONDS)) { "gate" }
        }
    }
    var outcome = "returned normally"
    val old = Thread {
        try {
            work(kit, "r", 1, onCall)
        } catch (e: Throwable) {
            outcome = "failed: " + generateSequence(e) { it.cause }.last().let { it.javaClass.simpleName + ": " + it.message?.take(80) }
        }
    }.apply { start() }
    check(entered.await(30, TimeUnit.SECONDS))
    // The old worker has not been heard from, so a new one takes the run and finishes it.
    work(kit, "r", 2, onCall)
    val before = kit.checkpoints("r")
    open.countDown()
    old.join(30_000)
    return StaleWriter(outcome, kit.checkpoints("r"), kit.generations("r"), calls.toList()).also {
        println("RESULT stale writer, $kit: checkpoints when the new worker finished $before")
    }
}

const val KILLED = 42

/** Child process for the kill scenario: `<kit> <jdbc url> <calls file>`. Halts inside B. */
fun main(args: Array<String>) {
    val (kitName, url, callsFile) = args
    val kit = kitNamed(kitName, url)
    work(kit, "r", 1) { node ->
        File(callsFile).appendText("$node\n")
        if (node == "B") Runtime.getRuntime().halt(KILLED)
    }
}

fun kitNamed(name: String, url: String): Kit {
    val ds = TestPostgres.dataSource(url)
    return when (name) {
        "v1" -> LangGraph4jKit(1, ds, ds)
        "v2" -> LangGraph4jKit(2, ds, ds)
        else -> OurKit(ds) { it }
    }
}
