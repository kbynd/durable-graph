package trips

import dev.langchain4j.data.message.ChatMessage
import dev.langchain4j.data.message.UserMessage
import dev.langchain4j.model.chat.ChatModel
import dev.langchain4j.model.chat.request.ChatRequest
import dev.langchain4j.model.chat.response.ChatResponse
import durable.InMemoryHistoryStore
import durable.adk.LogSessionService
import durable.testkit.TestPostgres
import java.time.Duration
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** What the model that reads a message is told, which decides whether it can understand it. */
class InterpreterTest {
    private val providers = Providers()
    private val sent = CopyOnWriteArrayList<List<ChatMessage>>()
    private val scripted = ScriptedModel(providers.cities)
    private val models = ReaderModels(
        object : ChatModel {
            override fun doChat(request: ChatRequest): ChatResponse = scripted.doChat(request).also { sent += request.messages() }
        },
        ScriptedSummaries(providers.cities),
    )
    private val planners = mutableListOf<Concierge>()

    @AfterTest
    fun stop() = planners.forEach { it.close() }

    private fun planner() = Concierge(TestPostgres.newDatabaseUrl(), providers, lease = Duration.ofSeconds(2), models = models)
        .also { planners += it; it.runner.start() }

    private fun Concierge.turn(message: String): String {
        val before = providers.messagesTo("ana").size
        if (status("ana") == null) start("ana", message) else say("ana", message)
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
        while (providers.messagesTo("ana").size == before) {
            check(System.nanoTime() < deadline) { "no answer to '$message'" }
            Thread.sleep(20)
        }
        return providers.messagesTo("ana").last()
    }

    private fun told() = sent.last().filterIsInstance<UserMessage>().map { it.singleText() }
    private fun record() = told().last { it.startsWith("Current record") }

    @Test
    fun `a bare answer is read as the answer to what was asked`() {
        val planner = planner()
        planner.turn("I'd like to go to Rome departing 2027-05-10 for 5 nights, 2 travellers, budget 3000")
        assertContains(planner.turn("Amsterdam"), "Here are 3 plans")
        assertEquals("Rome", planner.state("ana")?.brief()?.to, "the start, and not a new destination")
        assertEquals("Amsterdam", planner.state("ana")?.brief()?.from)
    }

    @Test
    fun `the model is told there are no plans, and later what is in each and what it is made of`() {
        val planner = planner()
        planner.turn("I'd like to go to Lisbon from Amsterdam departing 2027-05-10, 2 travellers, budget 3000, we like beach and food")
        planner.turn("what does P2 cost?")
        assertContains(record(), "- plansOnOffer: none yet\n")
        assertContains(record(), "- stillMissing: how many nights\n")

        planner.turn("5 nights")
        planner.turn("what does P2 cost?")
        val p2 = planner.state("ana")!!.plans()[1]
        assertContains(record(), "P2 (balanced): price €${p2.price} in all, €${p2.price / 2} for each traveller; flight: flight with a stop, €300 in all; ")
        assertContains(record(), "hotel: central hotel in Lisbon, €475 for the stay; activities: beach in Lisbon, food in Lisbon, €180 in all")
        assertEquals(p2.price, 300 + 475 + 180)
        assertContains(record(), "- stillMissing: nothing\n")
    }

    @Test
    fun `a long conversation is summarised, and the trip stays exact`() {
        val planner = planner()
        planner.turn("I'd like to go to Lisbon from Amsterdam departing 2027-05-10 for 5 nights, 2 travellers, budget 3000")
        repeat(10) { planner.turn("what about question $it? " + "We have been wondering about this for a while. ".repeat(8)) }
        planner.turn("7 nights")
        planner.turn("what is on offer?")
        assertContains(told().first(), "Earlier in this conversation (summary):\nThey talked about")
        assertContains(record(), "- trip: to Lisbon, from Amsterdam, departs 2027-05-10, 7 nights, 2 travellers, budget €3000\n")
        assertTrue(sent.last().size < 20, "of 28 messages, ${sent.last().size} were sent")
    }

    @Test
    fun `a message read again with the same key gets the same reading, and the model is not asked`() {
        val interpreter = Interpreter(LogSessionService(InMemoryHistoryStore()), models)
        fun read(key: String) = interpreter.read("ana", "c", key, "Rome", mapOf(LAST_SAID to "To plan this I still need where you want to go."))
        assertEquals(mapOf("intent" to "info", "to" to "Rome"), read("k1"))
        assertEquals(read("k1"), read("k1"))
        assertEquals(1, sent.size)
        read("k2")
        assertEquals(2, sent.size, "the same word in another message is another message")
    }
}
