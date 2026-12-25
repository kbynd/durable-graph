package trips

import dev.langchain4j.agent.tool.ToolExecutionRequest
import dev.langchain4j.data.message.AiMessage
import dev.langchain4j.data.message.ToolExecutionResultMessage
import dev.langchain4j.data.message.UserMessage
import dev.langchain4j.model.chat.ChatModel
import dev.langchain4j.model.chat.request.ChatRequest
import dev.langchain4j.model.chat.response.ChatResponse
import durable.testkit.TestPostgres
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
private class LookupModel(cities: Set<String>) : ChatModel {
    private val reader = ScriptedModel(cities)

    override fun doChat(request: ChatRequest): ChatResponse {
        val last = request.messages().last()
        return when {
            last is ToolExecutionResultMessage -> answer(AiMessage.from("intent=question; reply=Rooms: ${last.text()}"))
            "pool" in (last as UserMessage).singleText() ->
                answer(AiMessage.from(ToolExecutionRequest.builder().id("1").name("search_hotels").arguments("{\"city\": \"Lisbon\"}").build()))
            else -> reader.doChat(request)
        }
    }

    private fun answer(message: AiMessage) = ChatResponse.builder().aiMessage(message).build()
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
        assertEquals("budget hotel in Lisbon: €55 for one night in one room", tools.searchHotels("lisbon").substringBefore(";"))
        assertContains(tools.searchFlights("Lisbon", "Atlantis"), "Atlantis")
        assertContains(tools.searchActivities("Rome", "Food"), "food in Rome")
    }

    @Test
    fun `a model that looks something up answers a question from it, and the plans and charges do not change`() {
        val planner = Concierge(
            TestPostgres.newDatabaseUrl(), providers, lease = Duration.ofSeconds(2),
            models = ReaderModels(LookupModel(providers.cities), ScriptedSummaries(providers.cities)), searchTools = true,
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
