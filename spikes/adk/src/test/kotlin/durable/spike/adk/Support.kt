package durable.spike.adk

import com.google.adk.agents.LlmAgent
import com.google.adk.apps.App
import com.google.adk.events.Event
import com.google.adk.models.BaseLlm
import com.google.adk.models.BaseLlmConnection
import com.google.adk.models.LlmRequest
import com.google.adk.models.LlmResponse
import com.google.adk.runner.Runner
import com.google.adk.sessions.BaseSessionService
import com.google.adk.summarizer.BaseEventSummarizer
import com.google.adk.summarizer.EventsCompactionConfig
import com.google.adk.summarizer.LlmEventSummarizer
import com.google.genai.types.Content
import com.google.genai.types.GenerateContentResponseUsageMetadata
import com.google.genai.types.Part
import io.reactivex.rxjava3.core.Flowable
import io.reactivex.rxjava3.core.Maybe

const val APP = "app"
const val USER = "user"

fun content(role: String, text: String): Content =
    Content.builder().role(role).parts(listOf(Part.fromText(text))).build()

fun Content.text(): String = parts().orElse(emptyList()).joinToString("") { it.text().orElse("") }

/** A model that answers from a script, and remembers what it was asked. No network. */
class ScriptedLlm(
    private val promptTokens: Int? = null,
    private val reply: (turn: Int) -> String = { "reply-$it" },
) : BaseLlm("scripted") {
    /** The text of each content in each request. */
    val requests = mutableListOf<List<String>>()

    override fun generateContent(llmRequest: LlmRequest, stream: Boolean): Flowable<LlmResponse> {
        requests += llmRequest.contents().map { it.text() }
        val response = LlmResponse.builder().content(content("model", reply(requests.size)))
        promptTokens?.let {
            response.usageMetadata(GenerateContentResponseUsageMetadata.builder().promptTokenCount(it).build())
        }
        return Flowable.just(response.build())
    }

    override fun connect(llmRequest: LlmRequest): BaseLlmConnection = error("not used")
}

/** ADK's own summariser over a scripted model, recording what it is given. */
class RecordingSummarizer : BaseEventSummarizer {
    val model = ScriptedLlm { "SUMMARY-$it" }
    val inputs = mutableListOf<List<Event>>()
    private val delegate = LlmEventSummarizer(model)

    override fun summarizeEvents(events: List<Event>): Maybe<Event> {
        inputs += events.toList()
        return delegate.summarizeEvents(events)
    }

    /** The prompts sent to the summarising model. */
    fun prompts() = model.requests.map { it.single() }
}

fun slidingWindow(summarizer: BaseEventSummarizer, interval: Int = 2, overlap: Int = 0) =
    EventsCompactionConfig.builder().compactionInterval(interval).overlapSize(overlap).summarizer(summarizer).build()

fun tailRetention(summarizer: BaseEventSummarizer, threshold: Int, retain: Int) =
    EventsCompactionConfig.builder().tokenThreshold(threshold).eventRetentionSize(retain).summarizer(summarizer).build()

fun runner(service: BaseSessionService, model: BaseLlm, compaction: EventsCompactionConfig?): Runner {
    val agent = LlmAgent.builder().name("assistant").model(model).instruction("Answer briefly.").build()
    val app = App.builder().name(APP).rootAgent(agent).eventsCompactionConfig(compaction).build()
    return Runner.builder().app(app).sessionService(service).build()
}

/** Runs one turn to completion, including any compaction after it. */
fun Runner.say(sessionId: String, text: String, stateDelta: Map<String, Any>? = null): List<Event> =
    runAsync(USER, sessionId, content("user", text), com.google.adk.agents.RunConfig.builder().build(), stateDelta)
        .toList().blockingGet()
