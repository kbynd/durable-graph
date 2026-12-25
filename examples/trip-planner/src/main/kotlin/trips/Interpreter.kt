package trips

import com.google.adk.models.BaseLlm
import com.google.adk.models.BaseLlmConnection
import com.google.adk.models.LlmRequest
import com.google.adk.models.LlmResponse
import com.google.adk.summarizer.LlmEventSummarizer
import com.google.adk.summarizer.TailRetentionEventCompactor
import com.google.genai.types.Content
import com.google.genai.types.Part
import dev.langchain4j.data.message.AiMessage
import dev.langchain4j.data.message.SystemMessage
import dev.langchain4j.data.message.UserMessage
import dev.langchain4j.model.chat.ChatModel
import dev.langchain4j.model.chat.request.ChatRequest
import dev.langchain4j.model.chat.response.ChatResponse
import durable.adk.LogSessionService
import durable.managed.ManagedContext
import durable.managed.ManagedContextSettings
import durable.managed.customerMessage
import durable.managed.managedContext
import durable.managed.messageIdSerializer
import io.reactivex.rxjava3.core.Flowable
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.agentexecutor.AgentExecutor

/** The app name under which ADK keeps sessions and customers' context. */
const val APP = "trips"

/** What the interpreter is told with each message: exact values from the trip's state, never from the chat. */
const val TODAY = "today"
const val TRIP = "trip"
const val MISSING = "stillMissing"
const val PLANS = "plansOnOffer"
const val LAST_SAID = "agentLastSaid"

private const val CUSTOMER = "customer"
private const val CONVERSATION = "conversation"

/**
 * Reads what a customer wrote and says what it means, as one line of `name=value` pairs:
 * `intent=pick; picks=P1,P3`. It decides nothing. What to do with the reading is the graph's
 * rules, so that the model's mistakes cannot book a trip.
 *
 * It is LangGraph4j's ready-made agent with a managed context, and runs inside one node of the
 * trip's graph. The conversation is an ADK session of the customer's, in the same log as the
 * run, whose older part is summarised. "Amsterdam" means little by itself, so with each message the
 * model is told what the agent has just asked, what is known of the trip, and the plans.
 */
class Interpreter(
    sessions: LogSessionService,
    models: ReaderModels,
    /** Lookups the model may make while it reads. None for the scripted model, which cannot call them. */
    lookups: SearchTools? = null,
) {
    private val agent = run {
        val settings = ManagedContextSettings()
        settings.facts = listOf(TODAY, TRIP, MISSING, PLANS, LAST_SAID)
        settings.memory = listOf("home", "likes")
        settings.conversationKey = CONVERSATION
        // The numbers are low, so that this small example has something to summarise.
        val compactor = TailRetentionEventCompactor(LlmEventSummarizer(models.summaries), 6, 600)
        AgentExecutor.builder()
            .stateSerializer(messageIdSerializer())
            .chatModel(models.chat)
            .systemMessage(SystemMessage.from(if (lookups == null) INSTRUCTION else INSTRUCTION + TOOLS_INSTRUCTION))
            .also { if (lookups != null) it.toolsFromObject(lookups) }
            .managedContext(ManagedContext(sessions, compactor, APP, CUSTOMER, settings))
            .build()
            // No saver: the node around it is what the log records.
            .compile()
    }

    /**
     * What [message] means, given the [facts] of this moment. With the same [key] again, the
     * reading it gave the first time, so a rerun does not ask the model again.
     */
    fun read(customer: String, conversation: String, key: String, message: String, facts: Map<String, Any>): Map<String, String> {
        val input = facts + mapOf("messages" to customerMessage(message, key), CUSTOMER to customer, CONVERSATION to conversation)
        val config = RunnableConfig.builder().threadId(key).build()
        return parse(agent.invoke(GraphInput.args(input), config).orElseThrow().finalResponse().orElse(""))
    }

    companion object {
        /** What a real model is told. The scripted one ignores it. */
        const val INSTRUCTION = """You read a customer's message to a travel agent and say what it means.
Answer with ONE line of name=value pairs separated by "; ". Nothing else: no sentences, no quotes, no lists.
Names (leave out any the message does not say):
  intent    info (the customer says what they want), pick (chooses offered plans), question, or leave (gives up)
  to, from  cities
  departs   a date as YYYY-MM-DD
  nights    a number: a week is 7, a weekend 2, a fortnight 14
  travellers  a number: my partner and I is 2, just me is 1
  budget    a number of euros
  wants     interests separated by commas: beach, museums, food, hiking, nightlife
  picks     the labels of chosen plans, separated by commas, such as P1,P3
  cheaper   1 if the customer asks for something cheaper
  reply     only with intent=question, and always last: one or two sentences that answer the customer
Before the message is a record with the trip so far, what is still missing, the plans on offer, and what the agent
last said. A short message is usually the answer to that: "Amsterdam", when asked where they start from, is from=Amsterdam.
Answer a question only from the record. It names
each plan's flight, hotel and activities. If it does not say, or there are no plans yet, reply that you do not know yet.
Never say that a trip is booked or held.
Examples:
  Message: A week in Rome from Paris, leaving 2027-06-01, two of us, 2000 euros
  intent=info; to=Rome; from=Paris; departs=2027-06-01; nights=7; travellers=2; budget=2000
  Message: we'll take the first and the fastest
  intent=pick; picks=P1,P3
  Message: that is too expensive, anything cheaper?
  intent=info; cheaper=1
  Message: forget it
  intent=leave"""

        /** Added when the model has lookups. */
        const val TOOLS_INSTRUCTION = """

You can look up flights, hotels and activities with your tools. Use them only when the customer asks a question
that the record does not answer and a lookup does (for example whether something exists, or what else there is). Then
answer with intent=question and a reply from what the tools returned. For every other message do not use the tools."""

        /** `a=1; b=x,y` as a map. A model that wanders off the format gives an empty reading, not an error. */
        fun parse(line: String): Map<String, String> {
            // A reply is free text, and may hold ';' and '='. It is last and takes the rest.
            val at = Regex("(^|[;\\n])\\s*reply\\s*=").find(line) ?: return parseFields(line)
            val reply = line.substring(at.range.last + 1).trim()
            return parseFields(line.substring(0, at.range.first)) + if (reply.isEmpty()) emptyMap() else mapOf("reply" to reply)
        }

        private fun parseFields(line: String): Map<String, String> = line.split(';', '\n')
            .mapNotNull { part -> part.split('=', limit = 2).takeIf { it.size == 2 }?.let { it[0].trim() to it[1].trim() } }
            .filter { it.first.isNotEmpty() && it.second.isNotEmpty() }
            .toMap()
    }
}

/** The model that reads, and the one that writes summaries of long conversations. */
class ReaderModels(val chat: ChatModel, val summaries: BaseLlm)

fun scriptedModels(providers: Providers) = ReaderModels(ScriptedModel(providers.cities), ScriptedSummaries(providers.cities))

/**
 * Stands in for a model, so that the example needs no keys: it reads a few phrases with
 * patterns. A real model reads anything, and the graph does not change.
 */
class ScriptedModel(private val cities: Set<String>) : ChatModel {
    private val numbers = mapOf("one" to 1, "two" to 2, "three" to 3, "four" to 4, "five" to 5, "six" to 6)
    private val interests = listOf("beach", "museums", "food", "hiking", "nightlife")

    override fun doChat(request: ChatRequest): ChatResponse {
        val said = request.messages().filterIsInstance<UserMessage>().map { it.singleText() }
        val record = said.last { it.startsWith("Current record") }.lines()
        fun fact(name: String) = record.firstOrNull { it.startsWith("- $name: ") }?.substringAfter(": ").orEmpty()
        val offered = Regex("(P\\d+) \\((\\w+)\\)").findAll(fact(PLANS)).joinToString(",") { "${it.groupValues[1]}=${it.groupValues[2]}" }
        return ChatResponse.builder().aiMessage(AiMessage.from(reading(said.last(), offered, fact(LAST_SAID)))).build()
    }

    internal fun reading(message: String, offered: String, lastSaid: String = ""): String {
        val lower = message.lowercase()
        val found = linkedMapOf<String, String>()
        fun city(pattern: String) = Regex("$pattern\\s+(${cities.joinToString("|")})", RegexOption.IGNORE_CASE)
            .find(message)?.groupValues?.get(2)?.replaceFirstChar { it.uppercase() }
        val instead = Regex("(${cities.joinToString("|")})\\s+instead", RegexOption.IGNORE_CASE).find(message)?.groupValues?.get(1)
        (instead ?: city("\\b(to|in|visit)"))?.let { found["to"] = it.replaceFirstChar { c -> c.uppercase() } }
        city("\\b(from)")?.let { found["from"] = it }
        // Just a city answers what was asked.
        cities.firstOrNull { it.equals(message.trim().trimEnd('.', '!'), ignoreCase = true) }?.let {
            found[if ("where you start from" in lastSaid && "where you want to go" !in lastSaid) "from" else "to"] = it
        }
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
}

/** Notes the places that came up, and nothing else: what must be exact is not left to a summary. */
class ScriptedSummaries(private val cities: Set<String>) : BaseLlm("scripted") {
    override fun generateContent(llmRequest: LlmRequest, stream: Boolean): Flowable<LlmResponse> {
        val text = llmRequest.contents().joinToString { it.text().orEmpty() }
        val summary = "They talked about ${cities.filter { it in text }.joinToString().ifEmpty { "nothing much" }}."
        return Flowable.just(LlmResponse.builder().content(Content.builder().role("model").parts(listOf(Part.fromText(summary))).build()).build())
    }

    override fun connect(llmRequest: LlmRequest): BaseLlmConnection = error("not used")
}
