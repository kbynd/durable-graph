package refunds

import durable.RunStatus
import durable.managed.MANAGED_CONTEXT_KEY
import durable.testkit.TestPostgres
import java.io.File
import java.nio.file.Files
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** The README's chat, run. */
class ChatTest {
    private val url = TestPostgres.newDatabaseUrl()
    private val files = Files.createTempDirectory("refunds")
    private val desks = mutableListOf<Desk>()
    private val processes = mutableListOf<Process>()

    @AfterTest
    fun stop() {
        processes.forEach { it.destroyForcibly().waitFor(10, TimeUnit.SECONDS) }
        desks.forEach { it.close() }
    }

    private fun desk(works: Boolean = true) = Desk(
        url, Shop.Knobs(paymentDelayMillis = 0), Duration.ofHours(1), Duration.ofSeconds(2), filesIfNew = files,
        chatModels = ChatModels(ScriptedChat(), ScriptedSummaries()),
    ).also {
        desks += it
        if (works) it.start()
    }

    private fun await(what: String, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60)
        while (!condition()) {
            check(System.nanoTime() < deadline) { "timed out waiting for $what" }
            Thread.sleep(20)
        }
    }

    private fun Desk.ask(customer: String, text: String): String {
        val run = say(customer, text)
        await("an answer to \"$text\": ${chats.status(run)}") { chats.status(run)!!.status in setOf(RunStatus.DONE, RunStatus.FAILED) }
        return checkNotNull(reply(run)) { "${chats.status(run)}" }
    }

    private fun Desk.finished(order: String) = await("$order to be decided") { runner.status(Desk.caseOf(order))?.status == RunStatus.DONE }

    @Test
    fun `a customer opens a case in a chat, and the chat knows how it ended`() {
        val desk = desk()
        assertContains(desk.ask("ana", "I want a refund for A-100"), "a refund case for A-100 is open")
        desk.finished("A-100")
        // Nobody said so in the chat: the record did.
        val answer = desk.ask("ana", "How is it going?")
        assertContains(answer, "refundCases: A-100 refunded")
        assertContains(answer, "vouchersGiven: none")
        assertContains(answer, "refunded: [A-100]", message = "what the shop remembers")
        assertEquals(1, desk.shop.payments().size)
    }

    @Test
    fun `a message delivered twice is answered once, and the same words in a new message are answered again`() {
        val desk = desk()
        val first = desk.say("ana", "hello", "m-1")
        await("the answer") { desk.reply(first) != null }
        assertEquals(first, desk.say("ana", "hello", "m-1"))
        assertEquals(1L, desk.chats.status(first)!!.epoch)
        val second = desk.say("ana", "hello", "m-2")
        await("the second answer") { desk.reply(second) != null }
    }

    @Test
    fun `a voucher is given once for an order, however often the customer asks`() {
        val desk = desk()
        assertContains(desk.ask("ana", "voucher for A-100 please"), "was given")
        assertContains(desk.ask("ana", "voucher for A-100 please"), "already")
        assertEquals(listOf("A-100"), desk.shop.vouchers("ana"))
        assertContains(desk.ask("ana", "so?"), "vouchersGiven: 10 euros for A-100")
    }

    @Test
    fun `nobody gets at another customer's order by naming it`() {
        val desk = desk()
        assertContains(desk.ask("ben", "refund A-100"), "no such order")
        assertContains(desk.ask("ben", "voucher A-100"), "no such order")
        assertEquals("A-100: no case", desk.describe("A-100"))
        assertEquals(emptyList(), desk.shop.vouchers("ana"))
    }

    @Test
    fun `a long chat is summarised, and what must be exact stays exact`() {
        val desk = desk()
        desk.ask("ana", "refund A-100")
        desk.finished("A-100")
        repeat(8) { desk.ask("ana", "and another thing, number $it: " + "are you open on Sundays? ".repeat(6)) }
        val run = desk.say("ana", "what was it all about?")
        await("the answer") { desk.reply(run) != null }
        assertContains(desk.reply(run)!!, "They talked about A-100")
        assertContains(desk.reply(run)!!, "refundCases: A-100 refunded")
        assertEquals(2, desk.chatState(run)!!.messages().size, "the run holds this message and its answer, and no more")
        assertContains(desk.chatState(run)!!.value<String>(MANAGED_CONTEXT_KEY).get(), "They talked about A-100", message = "what the model was told can be looked up")
    }

    @Test
    fun `after a chat is archived or forgotten the next message starts another`() {
        val desk = desk()
        desk.ask("ana", "voucher for A-100 please")
        desk.ask("ana", "refund A-100")
        desk.finished("A-100")
        assertEquals(emptyMap(), desk.archive(Duration.ZERO).failures)
        assertContains(desk.ask("ana", "hello again"), "vouchersGiven: 10 euros for A-100")

        assertTrue(desk.forget("ana") > 0)
        assertFalse("refunded" in desk.ask("ana", "do you know me?"))
        assertContains(desk.ask("ana", "refund A-100"), "cannot be opened again")
    }

    @Test
    fun `a worker killed while giving a voucher leaves a question for a person, and the chat goes on`() {
        val looker = desk(works = false)
        val asked = looker.say("ana", "voucher for A-100 please")
        val log = File.createTempFile("worker", ".log")
        val worker = ProcessBuilder(
            File(System.getProperty("java.home"), "bin/java").path, "-cp", System.getProperty("java.class.path"), "refunds.MainKt", "worker",
        ).apply {
            environment()["REFUNDS_DB"] = url
            environment()["PAYMENT_DELAY_MS"] = "600000"
            environment()["LEASE_SECONDS"] = "2"
            environment().remove("CHAT_MODEL")
            redirectErrorStream(true)
            redirectOutput(log)
        }.start().also { processes += it }
        await("the voucher to be given: ${log.readText()}") { looker.shop.vouchers("ana").isNotEmpty() }
        worker.destroyForcibly().waitFor(10, TimeUnit.SECONDS)

        val second = desk()
        await("the chat to wait for a person") { second.chats.status(asked)!!.status == RunStatus.WAITING }
        assertContains(second.ask("ana", "are you still there?"), "What I know")

        assertTrue(second.resolveVoucher("ana", given = true))
        await("the answer") { second.reply(asked) != null }
        assertEquals("Done: the voucher of 10 euros was given.", second.reply(asked))
        val told = second.chatState(asked)!!.value<String>(MANAGED_CONTEXT_KEY).get()
        assertContains(told, "vouchersGiven: 10 euros for A-100", message = "as things were when it went on, not when it was asked")
        assertEquals(listOf("A-100"), second.shop.vouchers("ana"))
    }
}
