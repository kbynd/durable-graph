package refunds

import com.google.adk.models.BaseLlm
import com.google.adk.models.BaseLlmConnection
import com.google.adk.models.LlmRequest
import com.google.adk.models.LlmResponse
import com.google.adk.models.langchain4j.LangChain4j
import com.google.adk.summarizer.LlmEventSummarizer
import com.google.adk.summarizer.TailRetentionEventCompactor
import com.google.genai.types.Content
import com.google.genai.types.Part
import dev.langchain4j.agent.tool.P
import dev.langchain4j.agent.tool.Tool
import dev.langchain4j.agent.tool.ToolExecutionRequest
import dev.langchain4j.data.message.AiMessage
import dev.langchain4j.data.message.SystemMessage
import dev.langchain4j.data.message.ToolExecutionResultMessage
import dev.langchain4j.data.message.UserMessage
import dev.langchain4j.invocation.InvocationParameters
import dev.langchain4j.model.chat.ChatModel
import dev.langchain4j.model.chat.request.ChatRequest
import dev.langchain4j.model.chat.response.ChatResponse
import dev.langchain4j.model.openai.OpenAiChatModel
import durable.adk.LogSessionService
import durable.managed.ManagedContext
import durable.managed.ManagedContextSettings
import durable.managed.managedContext
import durable.managed.messageIdSerializer
import durable.runner.Effect
import durable.runner.EffectRetry
import durable.runner.UnknownOutcome
import durable.saver.EventLogCheckpointSaver
import durable.tools.effectTools
import durable.tools.toolIdempotencyKey
import io.reactivex.rxjava3.core.Flowable
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.agentexecutor.AgentExecutor
import org.bsc.langgraph4j.langchain4j.tool.LC4jToolResponseBuilder

/** Keys of a chat's state. */
const val CUSTOMER = "customer"
const val CONVERSATION = "conversation"

/** What the model must know exactly: read from the shop for each message, never from the chat. */
const val CASES = "refundCases"
const val VOUCHERS = "vouchersGiven"

/** A voucher is money. If a worker dies while giving one, a person finds out whether it was given. */
val VOUCHER = Effect(retry = EffectRetry.Never, ifOutcomeUnknown = UnknownOutcome.PAUSE)

/**
 * LangGraph4j's ready-made agent, talking to a customer. Each message is a run of its own, in a
 * conversation whose earlier messages, summary and memory of the customer are in an ADK session.
 */
fun chatAgent(
    saver: EventLogCheckpointSaver<AgentExecutor.State>,
    sessions: LogSessionService,
    cases: CaseTools,
    vouchers: VoucherTools,
    models: ChatModels,
): CompiledGraph<AgentExecutor.State> {
    val settings = ManagedContextSettings()
    settings.facts = listOf(CASES, VOUCHERS)
    settings.memory = listOf(REFUNDED)
    settings.conversationKey = CONVERSATION
    // The numbers are low, so that this small example has something to summarise.
    val compactor = TailRetentionEventCompactor(LlmEventSummarizer(models.summaries), 6, 300)

    return AgentExecutor.builder()
        .stateSerializer(messageIdSerializer())
        .chatModel(models.chat)
        .systemMessage(
            SystemMessage.from(
                "You are the refund desk of a shop. Answer in one or two short sentences, only from what you were given. " +
                    "Open a refund case when the customer asks for a refund and names the order. " +
                    "Give a voucher only when the customer complains about an order and asks for one. " +
                    "You cannot promise that a refund will be paid: a case decides that.",
            ),
        )
        .toolsFromObject(cases)
        .effectTools(saver, vouchers, mapOf("giveVoucher" to VOUCHER))
        .managedContext(ManagedContext(sessions, compactor, APP, CUSTOMER, settings))
        .build()
        .compile(CompileConfig.builder().checkpointSaver(saver).build())
}

/** What the shop knows about a customer's cases and vouchers now, as a chat is told it. */
typealias Facts = (customer: String) -> Map<String, Any>

/** Whose chat this is comes from the run's state, never from the model, which a customer can talk into anything. */
private fun Shop.orderOf(parameters: InvocationParameters, order: String): Shop.Order? =
    orders(parameters.get<String>(CUSTOMER)).firstOrNull { it.id == order }

/** Tells the model [text], and has the record it is given next show what the tool changed. */
private fun InvocationParameters.answer(facts: Facts, text: String): String =
    LC4jToolResponseBuilder.of(this).update(facts(get(CUSTOMER))).buildAndReturn(text)

private const val NOT_YOURS = "this customer has no such order"

/** Harmless: opening a case again changes nothing, so this may run twice and needs no protection. */
class CaseTools(private val shop: Shop, private val facts: Facts, private val open: (String) -> Boolean) {
    @Tool("Opens a refund case for one of the customer's orders")
    fun openRefund(@P(name = "order", value = "the order's number, such as A-100") order: String, parameters: InvocationParameters): String {
        shop.orderOf(parameters, order) ?: return NOT_YOURS
        if (!open(order)) return "there was a case for $order, which was erased, and it cannot be opened again"
        return parameters.answer(facts, "a refund case for $order is open; the customer gets a message when it is decided")
    }
}

/** Moves value, so each call is recorded in the log before and after. "One for each order" is the shop's rule, not the log's. */
class VoucherTools(private val shop: Shop, private val facts: Facts) {
    @Tool("Gives the customer a voucher of 10 euros to make up for trouble with an order")
    fun giveVoucher(@P(name = "order", value = "the order's number, such as A-100") order: String, parameters: InvocationParameters): String {
        shop.orderOf(parameters, order) ?: return NOT_YOURS
        val given = shop.giveVoucher(order, parameters.toolIdempotencyKey())
        return parameters.answer(facts, if (given) "a voucher of 10 euros for $order was given" else "there was a voucher for $order already; there is only one for each order")
    }
}

/** The model that talks, and the one that writes summaries. */
class ChatModels(val chat: ChatModel, val summaries: BaseLlm) {
    companion object {
        /** Scripted, so that the example needs no keys, unless `CHAT_MODEL` names a model of OpenAI's. */
        fun fromEnvironment(): ChatModels {
            val name = System.getenv("CHAT_MODEL") ?: return ChatModels(ScriptedChat(), ScriptedSummaries())
            val key = requireNotNull(System.getenv("OPENAI_API_KEY")) { "CHAT_MODEL needs OPENAI_API_KEY" }
            val model = OpenAiChatModel.builder().apiKey(key).modelName(name).temperature(0.0).build()
            return ChatModels(model, LangChain4j.builder().chatModel(model).modelName(name).build())
        }
    }
}

/** Understands "refund A-100" and "voucher A-100". To anything else it answers with the record it was given. */
class ScriptedChat : ChatModel {
    override fun doChat(request: ChatRequest): ChatResponse {
        val answer = when (val last = request.messages().last()) {
            is ToolExecutionResultMessage -> AiMessage.from("Done: ${last.text()}.")
            is UserMessage -> {
                val said = last.singleText().lowercase()
                val order = Regex("[a-d]-\\d{3}").find(said)?.value?.uppercase()
                when {
                    order != null && "voucher" in said -> call("giveVoucher", order)
                    order != null && "refund" in said -> call("openRefund", order)
                    else -> AiMessage.from("What I know. " + record(request).joinToString("; "))
                }
            }
            else -> AiMessage.from("How can I help?")
        }
        return ChatResponse.builder().aiMessage(answer).build()
    }

    private fun call(tool: String, order: String) =
        AiMessage.from(ToolExecutionRequest.builder().name(tool).arguments("{\"order\": \"$order\"}").build())

    private fun record(request: ChatRequest) = request.messages().filterIsInstance<UserMessage>().map { it.singleText() }
        .filter { it.startsWith("Current record") || it.startsWith("Earlier in this conversation") }.flatMap { it.lines() }.filter { it.startsWith("- ") || it.startsWith("They ") }.map { it.removePrefix("- ") }
}

/** Notes which orders came up, and nothing else: what must be exact is not left to a summary. */
class ScriptedSummaries : BaseLlm("scripted") {
    override fun generateContent(llmRequest: LlmRequest, stream: Boolean): Flowable<LlmResponse> {
        val orders = Regex("[A-D]-\\d{3}").findAll(llmRequest.contents().joinToString { it.text().orEmpty() }).map { it.value }.distinct()
        val summary = "They talked about ${orders.joinToString().ifEmpty { "nothing much" }}."
        return Flowable.just(LlmResponse.builder().content(Content.builder().role("model").parts(listOf(Part.fromText(summary))).build()).build())
    }

    override fun connect(llmRequest: LlmRequest): BaseLlmConnection = error("not used")
}
