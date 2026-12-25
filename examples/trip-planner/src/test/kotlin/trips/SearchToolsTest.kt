package trips

import com.google.adk.models.BaseLlm
import com.google.adk.models.BaseLlmConnection
import com.google.adk.models.LlmRequest
import com.google.adk.models.LlmResponse
import com.google.genai.types.Content
import com.google.genai.types.Part
import durable.testkit.TestPostgres
import io.reactivex.rxjava3.core.Flowable
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * A model that, asked a question, calls a lookup and then answers from what came back,
 * as a real model with tools does. Anything else it reads like the scripted one.
 */
private class LookupModel(cities: Set<String>) : BaseLlm("lookup") {
    private val reader = ScriptedModel(cities)

    override fun generateContent(llmRequest: LlmRequest, stream: Boolean): Flowable<LlmResponse> {
        val last = llmRequest.contents().last()
        val result = last.parts().orElse(emptyList()).firstNotNullOfOrNull { it.functionResponse().orElse(null) }
        val part = when {
            result != null -> Part.fromText("intent=question; reply=Rooms: ${result.response().orElse(emptyMap())}")
            "pool" in last.text().orEmpty() -> Part.fromFunctionCall("search_hotels", mapOf("city" to "Lisbon"))
            else -> {
                val text = last.text().orEmpty()
                val offered = text.substringAfter("Offered:", "").trim()
                Part.fromText(reader.reading(text.substringAfter("Message:").substringBefore("\nOffered:").trim(), offered))
            }
        }
        return Flowable.just(LlmResponse.builder().content(Content.builder().role("model").parts(listOf(part)).build()).build())
    }

    override fun connect(llmRequest: LlmRequest): BaseLlmConnection = error("not used")
}

class SearchToolsTest {
    private val providers = Providers()
    private val planners = mutableListOf<Concierge>()

    @AfterTest
    fun stop() = planners.forEach { it.close() }

    private fun await(what: String, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60)
        while (!condition()) {
            check(System.nanoTime() < deadline) { "timed out waiting for $what" }
            Thread.sleep(50)
        }
    }

    @Test
    fun `lookups say what they found, and refuse a city nobody serves`() {
        val tools = SearchTools(providers)
        val hotels = tools.searchHotels("lisbon")
        assertEquals(3, (hotels["options"] as List<*>).size)
        assertContains(tools.searchFlights("Lisbon", "Atlantis").toString(), "Atlantis")
        assertContains(tools.searchActivities("Rome", "Food").toString(), "food in Rome")
        assertEquals(listOf("search_flights", "search_hotels", "search_activities"), tools.tools().map { it.name() })
    }

    @Test
    fun `a model that looks something up answers a question from it, and the plans and charges do not change`() {
        val planner = Concierge(
            TestPostgres.newDatabaseUrl(), providers, lease = Duration.ofSeconds(2),
            model = LookupModel(providers.cities), searchTools = true,
        ).also { planners += it; it.runner.start() }
        planner.start("ana", "I want a trip to Lisbon from Amsterdam departing 2027-05-10 for 5 nights, 2 travellers, budget 3000, we like beach and food")
        await("the proposals") { providers.messagesTo("ana").size >= 1 }
        val plans = planner.state("ana")?.plans()

        planner.say("ana", "does the hotel have a pool?")
        await("the answer") { providers.messagesTo("ana").size >= 2 }

        assertContains(providers.messagesTo("ana")[1], "budget hotel in Lisbon")
        assertEquals(2, providers.searches.getValue("hotels").get(), "one search for the plans, one lookup")
        assertEquals(plans, planner.state("ana")?.plans(), "a lookup does not change the offer")
        assertTrue(providers.charges().isEmpty())
    }

    @Test
    fun `a reply may hold semicolons and equals signs, and comes last`() {
        val line = "intent=question; reply=Yes; the pool is open 9-5, price=free"
        assertEquals(mapOf("intent" to "question", "reply" to "Yes; the pool is open 9-5, price=free"), Interpreter.parse(line))
        assertEquals(mapOf("intent" to "info"), Interpreter.parse("intent=info; reply="))
    }
}
