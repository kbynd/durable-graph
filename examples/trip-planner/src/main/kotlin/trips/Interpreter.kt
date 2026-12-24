package trips

import com.google.adk.agents.LlmAgent
import com.google.adk.apps.App
import com.google.adk.models.BaseLlm
import com.google.adk.models.BaseLlmConnection
import com.google.adk.models.LlmRequest
import com.google.adk.models.LlmResponse
import com.google.genai.types.Content
import com.google.genai.types.Part
import durable.adk.LogSessionService
import durable.adk.runOnce
import io.reactivex.rxjava3.core.Flowable
import java.util.concurrent.ConcurrentHashMap

/** The ADK app name under which sessions and customers' context are kept. */
const val APP = "trips"

/**
 * An ADK agent that reads what a customer wrote and says what it means, as one line of
 * `name=value` pairs: `intent=pick; picks=P1,P3`. It decides nothing. What to do with the
 * reading is the graph's rules, so that the model's mistakes cannot book a trip.
 * The conversation is a session of the customer's, in the same log as the run.
 */
class Interpreter(private val sessions: LogSessionService, model: BaseLlm) {
    private val agent = LlmAgent.builder()
        .name("interpreter")
        .model(model)
        .instruction(
            "You read a customer's message to a travel agent. Answer with one line of name=value pairs separated by '; '. " +
                "Names: intent (info, pick, question or leave), to, from, departs, nights, travellers, budget, wants, picks, cheaper.",
        )
        .build()
    private val agents = com.google.adk.runner.Runner.builder()
        .app(App.builder().name(APP).rootAgent(agent).build())
        .sessionService(sessions)
        .build()

    /**
     * What [message] means, given the proposals on offer (`P1=cheapest`...). With the same
     * [key] again, the reading it gave the first time, so a rerun does not ask the model again.
     */
    fun read(customer: String, conversation: String, key: String, message: String, offered: String): Map<String, String> {
        if (sessions.getSession(APP, customer, conversation, java.util.Optional.empty()).blockingGet() == null) {
            sessions.createSession(APP, customer, ConcurrentHashMap<String, Any>(), conversation).blockingGet()
        }
        val content = Content.builder().role("user")
            .parts(listOf(Part.fromText("Message: $message\nOffered: $offered"))).build()
        val events = agents.runOnce(sessions, customer, conversation, key, content).blockingGet()
        return parse(events.last().content().orElseThrow().text().orEmpty())
    }

    companion object {
        /** `a=1; b=x,y` as a map. A model that wanders off the format gives an empty reading, not an error. */
        fun parse(line: String): Map<String, String> = line.split(';')
            .mapNotNull { part -> part.split('=', limit = 2).takeIf { it.size == 2 }?.let { it[0].trim() to it[1].trim() } }
            .filter { it.first.isNotEmpty() && it.second.isNotEmpty() }
            .toMap()
    }
}

/**
 * Stands in for a model, so that the example needs no keys: it reads a few phrases with
 * patterns. A real ADK model reads anything, and the graph does not change.
 */
class ScriptedModel(private val cities: Set<String>) : BaseLlm("scripted") {
    private val numbers = mapOf("one" to 1, "two" to 2, "three" to 3, "four" to 4, "five" to 5, "six" to 6)
    private val interests = listOf("beach", "museums", "food", "hiking", "nightlife")

    override fun generateContent(llmRequest: LlmRequest, stream: Boolean): Flowable<LlmResponse> {
        val text = llmRequest.contents().last().text().orEmpty()
        val message = text.substringAfter("Message:").substringBefore("\nOffered:").trim()
        val offered = text.substringAfter("Offered:", "").trim()
        return Flowable.just(
            LlmResponse.builder()
                .content(Content.builder().role("model").parts(listOf(Part.fromText(reading(message, offered)))).build())
                .build(),
        )
    }

    internal fun reading(message: String, offered: String): String {
        val lower = message.lowercase()
        val found = linkedMapOf<String, String>()
        fun city(pattern: String) = Regex("$pattern\\s+(${cities.joinToString("|")})", RegexOption.IGNORE_CASE)
            .find(message)?.groupValues?.get(2)?.replaceFirstChar { it.uppercase() }
        val instead = Regex("(${cities.joinToString("|")})\\s+instead", RegexOption.IGNORE_CASE).find(message)?.groupValues?.get(1)
        (instead ?: city("\\b(to|in|visit)"))?.let { found["to"] = it.replaceFirstChar { c -> c.uppercase() } }
        city("\\b(from)")?.let { found["from"] = it }
        Regex("\\d{4}-\\d{2}-\\d{2}").find(message)?.let { found["departs"] = it.value }
        Regex("(\\d+)\\s*nights?").find(lower)?.let { found["nights"] = it.groupValues[1] }
        (Regex("(\\d+)\\s*(travell?ers?|people|adults|of us)").find(lower)?.groupValues?.get(1)
            ?: Regex("\\b(${numbers.keys.joinToString("|")})\\s+of us").find(lower)?.groupValues?.get(1)?.let { numbers.getValue(it).toString() }
            ?: "1".takeIf { "just me" in lower || "solo" in lower })
            ?.let { found["travellers"] = it }
        (Regex("(?:budget(?: of)?|under|up to|max)\\s*€?\\s*(\\d+)").find(lower)?.groupValues?.get(1)
            ?: Regex("(\\d+)\\s*(?:eur|euros?|€)").find(lower)?.groupValues?.get(1))
            ?.let { found["budget"] = it }
        interests.filter { it in lower }.takeIf { it.isNotEmpty() }?.let { found["wants"] = it.joinToString(",") }
        if ("cheaper" in lower) found["cheaper"] = "1"

        val labels = offered.split(',').mapNotNull { pair -> pair.split('=').takeIf { it.size == 2 }?.let { it[0].trim() to it[1].trim() } }
        val picks = (
            Regex("\\bP\\d+\\b", RegexOption.IGNORE_CASE).findAll(message).map { it.value.uppercase() } +
                labels.filter { (_, label) -> label in lower }.map { it.first }
            ).distinct().toList()
        val intent = when {
            listOf("never mind", "no thanks", "forget it", "not interested", "cancel").any { it in lower } -> "leave"
            picks.isNotEmpty() && Regex("\\b(book|take|choose|go with|i'll have|we'll take)\\b").containsMatchIn(lower) -> "pick"
            found.isEmpty() && ('?' in message || lower.startsWith("what") || lower.startsWith("does")) -> "question"
            else -> "info"
        }
        val line = linkedMapOf("intent" to intent)
        line.putAll(found)
        if (intent == "pick") line["picks"] = picks.joinToString(",")
        return line.entries.joinToString("; ") { "${it.key}=${it.value}" }
    }

    override fun connect(llmRequest: LlmRequest): BaseLlmConnection = error("not used")
}
