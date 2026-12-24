package trips

import durable.RunStatus
import durable.runner.SignalResult
import durable.testkit.TestPostgres
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** The story of the README, run. */
class TripPlannerTest {
    private val url = TestPostgres.newDatabaseUrl()
    private val providers = Providers()
    private val planners = mutableListOf<Concierge>()

    @AfterTest
    fun stop() = planners.forEach { it.close() }

    private fun planner(
        quoteFor: Duration = Duration.ofMinutes(30),
        giveUpAfter: Duration = Duration.ofDays(3),
        approvalAbove: Int = 5_000,
    ) = Concierge(
        url, providers, quoteFor, giveUpAfter, approvalAbove, lease = Duration.ofSeconds(2),
    ).also {
        planners += it
        it.runner.start()
    }

    private fun await(what: String, seconds: Long = 60, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds)
        while (!condition()) {
            check(System.nanoTime() < deadline) { "timed out waiting for $what" }
            Thread.sleep(50)
        }
    }

    private fun Concierge.phase(customer: String, trip: Int = 1) = status(customer, trip)?.status

    private fun messages(customer: String) = providers.messagesTo(customer)

    /** Waits until the customer has been sent [count] messages: the agent has answered and is now waiting. */
    private fun awaitMessages(customer: String, count: Int): List<String> {
        await("$count messages to $customer") { messages(customer).size >= count }
        return messages(customer)
    }

    private fun Concierge.awaitDone(customer: String, trip: Int = 1) =
        await("$customer to finish") { phase(customer, trip) == RunStatus.DONE }

    private val full = "I want a trip to Lisbon from Amsterdam departing 2027-05-10 for 5 nights, " +
        "2 travellers, budget 3000, we like beach and food"

    @Test
    fun `a complete first message gets three proposals, found by one search of each kind`() {
        val planner = planner()
        assertTrue(planner.start("ana", full))
        val sent = awaitMessages("ana", 1)

        assertContains(sent[0], "P1 (cheapest): flight with a stop, budget hotel in Lisbon, beach in Lisbon, food in Lisbon — €755")
        assertContains(sent[0], "P2 (balanced)")
        assertContains(sent[0], "P3 (fastest): direct flight, central hotel in Lisbon, beach in Lisbon, food in Lisbon — €1135")
        assertEquals(mapOf("flights" to 1, "hotels" to 1, "activities" to 1), providers.searches.mapValues { it.value.get() })
        assertEquals(3, planner.state("ana")?.plans()?.size)
        assertFalse(planner.start("ana", full), "starting again changes nothing")
    }

    @Test
    fun `an incomplete message is asked about exactly what is missing`() {
        val planner = planner()
        planner.start("ben", "I'd like to go to Rome")
        val asked = awaitMessages("ben", 1)[0]
        assertContains(asked, "where you start from, your departure date")
        assertContains(asked, "how many nights, how many travellers, your budget in euros")
        assertFalse("where you want to go" in asked, "it was said")

        assertEquals(SignalResult.DELIVERED, planner.say("ben", "from London on 2027-06-01, 3 nights, just me, budget 900"))
        val proposals = awaitMessages("ben", 2)[1]
        assertContains(proposals, "P1 (cheapest)")
    }

    @Test
    fun `a change of mind searches only what it touches`() {
        val planner = planner()
        planner.start("ana", full)
        awaitMessages("ana", 1)

        planner.say("ana", "make it 7 nights")
        val revised = awaitMessages("ana", 2)[1]
        // 7 nights of a budget hotel for two, with the same flights and activities.
        assertContains(revised, "P1 (cheapest): flight with a stop, budget hotel in Lisbon, beach in Lisbon, food in Lisbon — €865")
        assertEquals(mapOf("flights" to 1, "hotels" to 2, "activities" to 1), providers.searches.mapValues { it.value.get() })

        planner.say("ana", "Prague instead, with a budget of 3000")
        val elsewhere = awaitMessages("ana", 3)[2]
        assertContains(elsewhere, "hotel in Prague")
        assertEquals(mapOf("flights" to 2, "hotels" to 3, "activities" to 2), providers.searches.mapValues { it.value.get() })

        planner.say("ana", "budget 500")
        val tight = awaitMessages("ana", 4)[3]
        assertContains(tight, "Nothing fits your budget; the closest is:")
        assertEquals(2, providers.searches.getValue("flights").get(), "a budget needs no search")
    }

    @Test
    fun `a hotel search that fails is tried again, and the searches that worked are not repeated`() {
        providers.knobs.hotelSearchFailures.set(1)
        val planner = planner()
        planner.start("ana", full)
        awaitMessages("ana", 1)
        assertEquals(2, providers.searches.getValue("hotels").get())
        assertEquals(1, providers.searches.getValue("flights").get())
        assertEquals(1, providers.searches.getValue("activities").get())
    }

    @Test
    fun `a message delivered twice is one message`() {
        val planner = planner()
        planner.start("ana", full)
        awaitMessages("ana", 1)

        assertEquals(SignalResult.DELIVERED, planner.say("ana", "make it 7 nights", messageId = "chat-17"))
        assertEquals(SignalResult.DUPLICATE, planner.say("ana", "make it 7 nights", messageId = "chat-17"))
        awaitMessages("ana", 2)
        Thread.sleep(500)
        assertEquals(2, messages("ana").size)
        assertEquals(2, providers.searches.getValue("hotels").get())
    }

    @Test
    fun `a conversation survives the agent that held it`() {
        val first = planner()
        first.start("ana", full)
        awaitMessages("ana", 1)
        first.close()
        planners.remove(first)

        // Another process picks it up from the log: same plans, nothing searched again.
        val second = planner()
        assertEquals(3, second.state("ana")?.plans()?.size)
        assertEquals(SignalResult.DELIVERED, second.say("ana", "book P1"))
        second.awaitDone("ana")
        assertEquals(listOf(755), providers.charges().toList())
        assertEquals(1, providers.searches.getValue("flights").get())
    }

    @Test
    fun `prices expire, are refreshed once, and a customer who stays silent is let go`() {
        val planner = planner(quoteFor = Duration.ofSeconds(1), giveUpAfter = Duration.ofSeconds(1))
        planner.start("ana", full)
        awaitMessages("ana", 1)

        val refreshed = awaitMessages("ana", 2)[1]
        assertContains(refreshed, "Fares changed while you were away")
        planner.awaitDone("ana")
        assertEquals("saved", planner.state("ana")?.text("outcome"))
        assertContains(messages("ana").last(), "I have saved your plans")
        assertEquals(emptyList<Int>(), providers.charges().toList())
        assertEquals(emptyMap<String, Any>(), planner.remembered("ana"), "nothing is remembered about a customer who booked nothing")
    }

    @Test
    fun `two plans chosen and one sold out, the other is booked and the customer is told which`() {
        providers.knobs.soldOut += "central hotel in Lisbon"
        val planner = planner()
        planner.start("ana", full)
        awaitMessages("ana", 1)

        planner.say("ana", "We'll take P1 and P2")
        planner.awaitDone("ana")
        assertEquals(listOf(755), providers.charges().toList())
        val last = messages("ana").last()
        assertContains(last, "Booked P1 (cheapest)")
        assertContains(last, "Could not book P2: it sold out")
        assertContains(last, "Charged €755 in all.")
        assertEquals("booked", planner.state("ana")?.text("outcome"))
        assertEquals(mapOf("home" to "Amsterdam", "likes" to listOf("beach", "food")), planner.remembered("ana"))
    }

    @Test
    fun `a large booking waits for a travel agent, who may say no`() {
        val planner = planner(approvalAbove = 1_000)
        planner.start("ana", full)
        awaitMessages("ana", 1)

        planner.say("ana", "book P2 and P3")
        await("the booking to wait for an agent") { planner.phase("ana") == RunStatus.WAITING && planner.state("ana")?.text("next") == "approve" }
        assertEquals(emptyList<Int>(), providers.charges().toList())
        assertEquals(SignalResult.NOT_WAITING, planner.say("ana", "book P1", patience = Duration.ofMillis(200)), "the customer's turn is not now")

        assertEquals(SignalResult.DELIVERED, planner.approve("ana", ok = false))
        assertContains(awaitMessages("ana", 2)[1], "A travel agent could not approve")
        planner.say("ana", "book P1")
        planner.awaitDone("ana")
        assertEquals(listOf(755), providers.charges().toList())
    }

    @Test
    fun `a large booking goes ahead when an agent approves`() {
        val planner = planner(approvalAbove = 1_000)
        planner.start("ana", full)
        awaitMessages("ana", 1)
        planner.say("ana", "book P2 and P3")
        await("the booking to wait for an agent") { planner.state("ana")?.text("next") == "approve" && planner.phase("ana") == RunStatus.WAITING }

        assertEquals(SignalResult.DELIVERED, planner.approve("ana", ok = true, signalId = "agent-1"))
        assertEquals(SignalResult.DUPLICATE, planner.approve("ana", ok = true, signalId = "agent-1"))
        planner.awaitDone("ana")
        assertEquals(listOf(955, 1135), providers.charges().sorted())
    }

    @Test
    fun `a payment that timed out after taking the money is neither repeated nor guessed`() {
        providers.knobs.timeoutAfterCharge += "P1"
        val planner = planner()
        planner.start("ana", full)
        awaitMessages("ana", 1)

        planner.say("ana", "book P1")
        await("a question for a person") { planner.runner.unresolvedEffects(Concierge.conversationOf("ana")).isNotEmpty() }
        await("the run to wait") { planner.phase("ana") == RunStatus.WAITING }
        assertEquals(listOf(755), providers.charges().toList(), "the money moved once")
        assertContains(planner.describe("ana"), "a payment may or may not have happened")

        // Somebody looks at the payment provider's records and says that it was paid.
        assertTrue(planner.resolve("ana", paid = true))
        planner.awaitDone("ana")
        assertEquals(listOf(755), providers.charges().toList(), "and still only once")
        assertContains(messages("ana").last(), "Booked P1 (cheapest)")
    }

    @Test
    fun `a returning customer is not asked where they start from`() {
        val planner = planner()
        planner.start("ana", full)
        awaitMessages("ana", 1)
        planner.say("ana", "book P1")
        planner.awaitDone("ana")
        assertEquals("Amsterdam", planner.remembered("ana")["home"])

        planner.start("ana", "a trip to Rome departing 2027-09-01 for 3 nights, 1 traveller, budget 1500", trip = 2)
        val sent = awaitMessages("ana", 3)
        assertContains(sent[2], "P1 (cheapest)")
        assertFalse(sent.any { "still need" in it }, "nobody asked anything")
        assertEquals("Amsterdam", planner.state("ana", trip = 2)?.brief()?.from)
    }

    @Test
    fun `a customer who walks away books nothing and nothing is remembered`() {
        val planner = planner()
        planner.start("ana", full)
        awaitMessages("ana", 1)
        planner.say("ana", "no thanks")
        planner.awaitDone("ana")
        assertEquals("left", planner.state("ana")?.text("outcome"))
        assertEquals(emptyList<Int>(), providers.charges().toList())
        assertEquals(emptyMap<String, Any>(), planner.remembered("ana"))
    }

    @Test
    fun `a question is answered from the plans, and a pick of a plan that is not there is asked again`() {
        val planner = planner()
        planner.start("ana", full)
        awaitMessages("ana", 1)

        planner.say("ana", "what is in the cheapest?")
        assertContains(awaitMessages("ana", 2)[1], "P1 (cheapest)")
        assertEquals(1, providers.searches.getValue("flights").get(), "no search for a question")
        planner.say("ana", "book P9")
        assertContains(awaitMessages("ana", 3)[2], "Say 'book P1'")
        assertEquals(emptyList<Int>(), providers.charges().toList())
    }

    @Test
    fun `a customer who withdraws cancels the conversation`() {
        val planner = planner()
        planner.start("ana", full)
        awaitMessages("ana", 1)
        assertTrue(planner.cancel("ana"))
        assertEquals(RunStatus.CANCELLED, planner.phase("ana"))
        assertEquals(SignalResult.NOT_WAITING, planner.say("ana", "book P1", patience = Duration.ofMillis(200)))
        assertEquals(emptyList<Int>(), providers.charges().toList())
    }

    @Test
    fun `forgetting a customer erases the conversation and what was remembered`() {
        val planner = planner()
        planner.start("ana", full)
        awaitMessages("ana", 1)
        planner.say("ana", "book P1")
        planner.awaitDone("ana")
        assertEquals("Amsterdam", planner.remembered("ana")["home"])

        planner.start("ben", "I'd like to go to Rome")
        awaitMessages("ben", 1)

        assertTrue(planner.forget("ana") >= 1)
        assertEquals(emptyMap<String, Any>(), planner.remembered("ana"))
        assertNull(planner.state("ana"))
        assertEquals(RunStatus.WAITING, planner.phase("ben"), "somebody else's conversation stays")
    }

    @Test
    fun `the trace says what led to the proposals`() {
        val planner = planner()
        planner.start("ana", full)
        awaitMessages("ana", 1)
        val trace = planner.trace("ana")
        assertContains(trace, "compose#0  <- search_")
        assertContains(trace, "present#0  <- compose#0")
    }
}
