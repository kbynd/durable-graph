package refunds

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
const val APP = "refunds"

/**
 * An ADK agent that writes a short note on a case. Each case is a session of the
 * customer's, so the conversation is in the same log as the run, and what the shop
 * remembers about the customer reaches the instruction as `{user:refunded?}`.
 */
class Assessor(private val sessions: LogSessionService, model: BaseLlm = ScriptedModel()) {
    private val agent = LlmAgent.builder()
        .name("assessor")
        .model(model)
        .instruction("Write one sentence about this refund request. Orders refunded before: {user:refunded?}.")
        .build()
    private val agents = com.google.adk.runner.Runner.builder()
        .app(App.builder().name(APP).rootAgent(agent).build())
        .sessionService(sessions)
        .build()

    /** The agent's note on [request]. With the same [key] again, the note it gave the first time. */
    fun assess(customer: String, caseId: String, key: String, request: String): String {
        if (sessions.getSession(APP, customer, caseId, java.util.Optional.empty()).blockingGet() == null) {
            sessions.createSession(APP, customer, ConcurrentHashMap<String, Any>(), caseId).blockingGet()
        }
        val message = Content.builder().role("user").parts(listOf(Part.fromText(request))).build()
        val events = agents.runOnce(sessions, customer, caseId, key, message).blockingGet()
        return events.last().content().orElseThrow().text().orEmpty()
    }
}

/**
 * Stands in for a model, so that the example needs no keys: it repeats what it was
 * told. Give [Assessor] a real ADK model to have a real note.
 */
class ScriptedModel : BaseLlm("scripted") {
    override fun generateContent(llmRequest: LlmRequest, stream: Boolean): Flowable<LlmResponse> {
        val request = llmRequest.contents().last().text().orEmpty()
        val before = llmRequest.systemInstructions.joinToString(" ")
            .substringAfter("Orders refunded before:", "").substringBefore('\n').trim().trimEnd('.')
        val note = "$request Refunded before: ${before.ifEmpty { "nothing" }}."
        return Flowable.just(
            LlmResponse.builder().content(Content.builder().role("model").parts(listOf(Part.fromText(note))).build()).build(),
        )
    }

    override fun connect(llmRequest: LlmRequest): BaseLlmConnection = error("not used")
}
