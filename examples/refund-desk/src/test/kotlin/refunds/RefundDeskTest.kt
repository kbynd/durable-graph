package refunds

import durable.RunStatus
import java.util.concurrent.ConcurrentLinkedQueue
import java.nio.file.Files
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.OpenTelemetrySdk
import durable.otel.OpenTelemetryTelemetry
import durable.Telemetry
import durable.Metric
import durable.runner.SignalResult
import durable.testkit.TestPostgres
import java.io.File
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** The story of the README, run. */
class RefundDeskTest {
    private val url = TestPostgres.newDatabaseUrl()
    private val desks = mutableListOf<Desk>()
    private val processes = mutableListOf<Process>()
    private val files = Files.createTempDirectory("refunds")

    @AfterTest
    fun stop() {
        processes.forEach { it.destroyForcibly().waitFor(10, TimeUnit.SECONDS) }
        desks.forEach { it.close() }
    }

    private fun desk(
        managerHas: Duration = Duration.ofHours(1),
        lease: Duration = Duration.ofSeconds(2),
        telemetry: Telemetry = Telemetry.NONE,
        snapshotEvery: Int = 10,
    ) = Desk(url, Shop.Knobs(paymentDelayMillis = 0), managerHas, lease, telemetry = telemetry, filesIfNew = files, snapshotEvery = snapshotEvery).also {
            desks += it
            it.runner.start()
        }

    private fun Desk.status(order: String) = runner.status(Desk.caseOf(order))?.status

    private fun await(what: String, seconds: Long = 60, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds)
        while (!condition()) {
            check(System.nanoTime() < deadline) { "timed out waiting for $what" }
            Thread.sleep(50)
        }
    }

    @Test
    fun `a small refund is paid and the customer told, once`() {
        val desk = desk()
        assertTrue(desk.open("A-100"))
        await("the case to finish") { desk.status("A-100") == RunStatus.DONE }

        assertEquals("refunded", desk.state("A-100")?.text("outcome"))
        assertEquals(1, desk.shop.payments().size)
        assertEquals(listOf("ana: we refunded 25 for your phone case"), desk.shop.messages())
        assertContains(desk.trace("A-100"), "assess#0  <- check_")
        assertEquals(false, desk.open("A-100"), "opening again changes nothing")
    }

    @Test
    fun `a check that fails is tried again`() {
        val desk = desk()
        desk.open("C-300")
        await("the case to finish") { desk.status("C-300") == RunStatus.DONE }
        assertEquals("refunded", desk.state("C-300")?.text("outcome"))
    }

    @Test
    fun `a large refund waits for a manager`() {
        val desk = desk()
        desk.open("B-200")
        await("the case to wait") { desk.status("B-200") == RunStatus.SLEEPING }
        assertEquals(emptyList(), desk.shop.payments())

        assertEquals(SignalResult.NOT_WAITING, desk.answer("B-200", true, SENIOR), "it is not at the senior's pause")
        assertEquals(SignalResult.DELIVERED, desk.answer("B-200", true, signalId = "click-1"))
        assertEquals(SignalResult.DUPLICATE, desk.answer("B-200", true, signalId = "click-1"))
        await("the case to finish") { desk.status("B-200") == RunStatus.DONE }
        assertEquals(1, desk.shop.payments().size)
    }

    @Test
    fun `a case no manager answers goes to a senior one`() {
        val desk = desk(managerHas = Duration.ofSeconds(1))
        desk.open("B-200")
        await("the case to be escalated") { desk.status("B-200") == RunStatus.WAITING }

        assertEquals(SignalResult.NOT_WAITING, desk.answer("B-200", true, MANAGER), "too late for the manager")
        assertEquals(SignalResult.DELIVERED, desk.answer("B-200", false, SENIOR))
        await("the case to finish") { desk.status("B-200") == RunStatus.DONE }
        assertEquals("rejected", desk.state("B-200")?.text("outcome"))
        assertEquals(emptyList(), desk.shop.payments())
    }

    private fun Desk.finish(order: String, receipt: ByteArray? = null) {
        open(order, receipt)
        await("$order to finish") { status(order) == RunStatus.DONE }
    }

    private fun bytesIn(directory: String): Long {
        val root = files.resolve(directory)
        if (!Files.isDirectory(root)) return 0
        return Files.walk(root).use { walk -> walk.filter { Files.isRegularFile(it) }.mapToLong { Files.size(it) }.sum() }
    }

    private fun filesIn(directory: String): Int {
        val root = files.resolve(directory)
        if (!Files.isDirectory(root)) return 0
        return Files.walk(root).use { walk -> walk.filter { Files.isRegularFile(it) }.count().toInt() }
    }

    @Test
    fun `a receipt is kept outside the state, which holds a reference to one version of it`() {
        val desk = desk()
        val receipt = scan()
        desk.open("B-200", receipt)
        await("the case to wait") { desk.status("B-200") == RunStatus.SLEEPING }
        assertEquals("refund-B-200@2", desk.attach("B-200", scan(seed = 2)), "a newer version, uploaded while it waits")
        desk.open("B-200", scan(seed = 3))
        desk.answer("B-200", true)
        await("the case to finish") { desk.status("B-200") == RunStatus.DONE }

        assertEquals("refund-B-200@1", desk.state("B-200")?.text("receipt"))
        assertContentEquals(receipt, desk.receipt("B-200"), "the file the case was opened with")
        assertContains(desk.state("B-200")?.text("note").orEmpty(), "receipt.txt (200000 bytes, version 1)")
        assertEquals(2, filesIn("attachments"), "opening again uploaded nothing")
    }

    @Test
    fun `large payloads of the log are kept beside it, when checkpoints are whole`() {
        val desk = desk(snapshotEvery = 0)
        desk.finish("A-100")
        assertTrue(filesIn("payloads") > 0)
        val longest = desk.shop.logSize().substringAfter("longest ").toInt()
        assertTrue(longest < 1_000, "no row of the log is large: $longest")
    }

    @Test
    fun `stored as changes, a case takes less room than stored whole, and is read back the same`() {
        // Whole checkpoints that are large are kept as files beside the log, so what a case
        // takes is the rows plus those files.
        fun stored(desk: Desk) =
            desk.shop.logSize().substringAfter("rows, ").substringBefore(" characters").toLong() + bytesIn("payloads")

        val whole = desk(snapshotEvery = 0)
        whole.finish("A-100")
        val traceWhole = whole.trace("A-100")
        val wholeCase = stored(whole)
        // Desks share one database and queue: a running desk could take the next case.
        desks.remove(whole)
        whole.close()

        val changes = desk(snapshotEvery = 10)
        changes.finish("D-400")
        assertEquals(traceWhole.replace("A-100", "D-400"), changes.trace("D-400"))
        assertEquals("refunded", changes.state("D-400")?.text("outcome"))
        val changesCase = stored(changes) - wholeCase
        assertTrue(changesCase * 3 < wholeCase * 2, "the second case, stored as changes, took less than two thirds: $wholeCase, then $changesCase")
    }

    @Test
    fun `a retention job erases old cases and their receipts`() {
        val desk = desk()
        desk.finish("A-100", scan())
        desk.open("B-200", scan())
        await("the large case to wait") { desk.status("B-200") == RunStatus.SLEEPING }

        val report = desk.expire(Duration.ZERO)

        assertEquals(emptyMap(), report.failures)
        assertEquals("A-100: no case", desk.describe("A-100"))
        assertEquals(1, filesIn("attachments"), "the waiting case keeps its receipt")
    }

    @Test
    fun `what the shop remembers reaches the agent, and a frequent customer needs a manager`() {
        val desk = desk()
        desk.finish("A-100")
        assertContains(desk.state("A-100")?.text("note").orEmpty(), "Refunded before: nothing.")
        desk.finish("A-101")
        assertContains(desk.state("A-101")?.text("note").orEmpty(), "A-100")
        assertEquals(listOf("A-100", "A-101"), desk.remembered("ana")["refunded"])

        desk.open("A-102")
        await("the third to wait for a manager") { desk.status("A-102") == RunStatus.SLEEPING }
        assertEquals(2, desk.shop.payments().size)
    }

    @Test
    fun `finished cases are archived and can still be looked at, and waiting ones stay`() {
        val desk = desk()
        desk.finish("A-100")
        desk.open("B-200")
        await("the large case to wait") { desk.status("B-200") == RunStatus.SLEEPING }
        val trace = desk.trace("A-100")

        val report = desk.archive(Duration.ZERO)

        assertEquals(emptyMap(), report.failures)
        assertEquals(2, report.archived, "ana's case and the agent's conversation about it")
        assertTrue(filesIn("archive") >= 2)
        assertEquals("A-100".let { "$it: DONE  refunded" }, desk.describe("A-100"))
        assertEquals(trace, desk.trace("A-100"))
        assertEquals(SignalResult.DELIVERED, desk.answer("B-200", true), "the waiting case was left alone")
        await("it to finish") { desk.status("B-200") == RunStatus.DONE }
    }

    @Test
    fun `forgetting a customer erases cases, receipts, archives and what was remembered, and nobody else's`() {
        val desk = desk()
        desk.finish("A-100", scan())
        desk.finish("C-300", scan())
        desk.archive(Duration.ZERO)
        desk.finish("A-101", scan())
        val chiBefore = desk.trace("C-300")

        assertTrue(desk.forget("ana") > 0)

        assertEquals("A-100: no case", desk.describe("A-100"))
        assertEquals("A-101: no case", desk.describe("A-101"))
        assertEquals(emptyMap(), desk.remembered("ana"))
        assertEquals(1, filesIn("attachments"), "only chi's receipt is left")
        assertEquals("C-300: DONE  refunded", desk.describe("C-300"))
        assertEquals(chiBefore, desk.trace("C-300"))
        assertEquals(2, filesIn("archive"), "chi's two")
    }

    @Test
    fun `the library's metrics reach OpenTelemetry`() {
        val reader = InMemoryMetricReader.create()
        val sdk = OpenTelemetrySdk.builder().setMeterProvider(SdkMeterProvider.builder().registerMetricReader(reader).build()).build()
        val desk = desk(telemetry = OpenTelemetryTelemetry(sdk), snapshotEvery = 0)
        desk.finish("A-100", scan())

        val metrics = reader.collectAllMetrics()
        val names = metrics.map { it.name }.toSet()
        for (expected in listOf(Metric.APPENDS, Metric.CLAIMS, Metric.RUNS_FINISHED, Metric.BLOBS_OFFLOADED, Metric.BACKLOG)) {
            assertContains(names, expected)
        }
        assertContains(metrics.flatMap(::line).joinToString("\n"), "durable.runs.finished{status=\"done\"} 1")
        sdk.close()
    }

    @Test
    fun `a worker prints its metrics and spans`() {
        val printed = ConcurrentLinkedQueue<String>()
        Metrics(Duration.ofMillis(200)) { printed.add(it) }.use { metrics ->
            desk(telemetry = metrics.telemetry).finish("A-100")
            await("the metrics to be printed: $printed") { printed.any { "durable.runs.finished" in it } }
            await("the run's span: $printed") { printed.any { it.startsWith("span durable.run") } }
        }
    }

    /**
     * A real worker process, killed after the money moved and before it could say so.
     * The next worker must not pay again on its own.
     */
    @Test
    fun `a worker killed while paying leaves a question for a person, and nothing is paid twice`() {
        val looker = Desk(url, lease = Duration.ofSeconds(2), filesIfNew = files).also { desks += it }
        looker.open("A-100")
        val log = File.createTempFile("worker", ".log")
        val worker = ProcessBuilder(
            File(System.getProperty("java.home"), "bin/java").path,
            "-cp", System.getProperty("java.class.path"),
            "refunds.MainKt", "worker",
        ).apply {
            environment()["REFUNDS_DB"] = url
            environment()["PAYMENT_DELAY_MS"] = "600000"
            environment()["LEASE_SECONDS"] = "2"
            redirectErrorStream(true)
            redirectOutput(log)
        }.start().also { processes += it }

        await("the money to move: ${log.readText()}") { looker.shop.payments().size == 1 }
        worker.destroyForcibly().waitFor(10, TimeUnit.SECONDS)

        val second = desk()
        await("the case to wait for a person") { second.status("A-100") == RunStatus.WAITING }
        assertContains(second.describe("A-100"), "may or may not have happened")
        assertEquals(1, second.shop.payments().size)

        assertTrue(second.resolve("A-100", paid = true))
        await("the case to finish") { second.status("A-100") == RunStatus.DONE }
        assertEquals("refunded", second.state("A-100")?.text("outcome"))
        assertEquals(1, second.shop.payments().size, "paid once")
        assertEquals(1, second.shop.messages().size)
    }
}
