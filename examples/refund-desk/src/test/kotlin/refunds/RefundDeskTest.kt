package refunds

import durable.RunStatus
import durable.runner.SignalResult
import durable.testkit.TestPostgres
import java.io.File
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** The story of the README, run. */
class RefundDeskTest {
    private val url = TestPostgres.newDatabaseUrl()
    private val desks = mutableListOf<Desk>()
    private val processes = mutableListOf<Process>()

    @AfterTest
    fun stop() {
        processes.forEach { it.destroyForcibly().waitFor(10, TimeUnit.SECONDS) }
        desks.forEach { it.close() }
    }

    private fun desk(managerHas: Duration = Duration.ofHours(1), lease: Duration = Duration.ofSeconds(2)) =
        Desk(url, Shop.Knobs(paymentDelayMillis = 0), managerHas, lease).also {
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
        assertContains(desk.trace("A-100"), "decide#0  <- check_")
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

    /**
     * A real worker process, killed after the money moved and before it could say so.
     * The next worker must not pay again on its own.
     */
    @Test
    fun `a worker killed while paying leaves a question for a person, and nothing is paid twice`() {
        val looker = Desk(url, lease = Duration.ofSeconds(2)).also { desks += it }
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
