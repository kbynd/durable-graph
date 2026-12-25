package durable.modeltests

import com.google.adk.summarizer.LlmEventSummarizer
import com.google.adk.summarizer.TailRetentionEventCompactor
import dev.langchain4j.data.message.AiMessage
import dev.langchain4j.data.message.SystemMessage
import dev.langchain4j.data.message.UserMessage
import dev.langchain4j.model.chat.ChatModel
import dev.langchain4j.model.chat.request.ChatRequest
import dev.langchain4j.model.chat.response.ChatResponse
import durable.InMemoryHistoryStore
import durable.adk.LogSessionService
import durable.managed.ManagedContext
import durable.managed.ManagedContextSettings
import durable.managed.customerMessage
import durable.managed.managedContext
import durable.managed.messageIdSerializer
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.agentexecutor.AgentExecutor
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertTrue

/** A made-up refund conversation, a run for each message. Earlier replies are written; the model answers the questions. */
@EnabledIfEnvironmentVariable(named = "DURABLE_MODEL", matches = ".+")
class ManagedContextModelTest {
    private val written = buildMap<String, String> {
        put("I want to return order A-1047, an espresso machine. I paid 900 euros.", "I have found order A-1047. The refund would be 900 euros.")
        put("The steam wand leaks.", "I am sorry about that. I have noted that the steam wand leaks.")
        put("This has been a real nuisance.", "To make up for it, I promise you a free descaling kit.")
        put("When can you collect it?", "We can collect it on Tuesday.")
        put("Tuesday does not work after all, can we do Thursday?", "Yes, the collection is moved to Thursday.")
        for (n in 1..15) {
            put(
                "Question $n: does the store in town, the loyalty card or the newsletter matter for my return? A friend mentioned them.",
                "On question $n: none of these affects your return. You can read about them on our website under customer service.",
            )
        }
    }.toMutableMap()

    @Test
    fun `facts and memory are answered right after the conversation was summarised`() {
        val sessions = LogSessionService(InMemoryHistoryStore())
        sessions.updateUserState("shop", "ana", mapOf("preferredContact" to "email"))
        val summaries = Models.create()
        val real = Models.chat()
        val sizes = ArrayList<Int>()
        val model = object : ChatModel {
            override fun doChat(request: ChatRequest): ChatResponse {
                written[(request.messages().last() as UserMessage).singleText()]?.let { return ChatResponse.builder().aiMessage(AiMessage.from(it)).build() }
                return real.chat(request).also { sizes.add(it.tokenUsage().inputTokenCount()) }
            }
        }
        val settings = ManagedContextSettings()
        settings.facts = listOf("orderId", "refundAmountEuros", "refundStatus")
        settings.memory = listOf("preferredContact")
        settings.conversationKey = "conversation"
        val context = ManagedContext(sessions, TailRetentionEventCompactor(LlmEventSummarizer(summaries), 6, 600), "shop", "customer", settings)
        val app = AgentExecutor.builder().stateSerializer(messageIdSerializer()).chatModel(model).managedContext(context)
            .systemMessage(SystemMessage.from("You are a shop's refund agent. Answer the customer's question in one short sentence, only from what you were given. If you were not given it, answer UNKNOWN."))
            .build().compile()
        var run = 0
        fun say(text: String, amount: Int, status: String = "being looked at"): String {
            val id = "m${++run}"
            val input = mapOf("messages" to customerMessage(text, id), "customer" to "ana", "conversation" to "c", "orderId" to "A-1047", "refundAmountEuros" to amount, "refundStatus" to status)
            return app.invoke(GraphInput.args(input), RunnableConfig.builder().threadId(id).build()).get().finalResponse().get()
        }
        written.keys.forEach { say(it, 900) }
        assertTrue(summaries.calls > 0, "the conversation was summarised")

        val amount = say("How many euros will I be refunded as things stand now?", 850)
        val order = say("What is my order number?", 850)
        val contact = say("How do I prefer to be contacted?", 850)
        println("managed context with ${Models.name}: $amount | $order | $contact")
        for (question in listOf("What did I say was wrong with it?", "What did you promise me to make up for the trouble?", "On which day will it be collected?")) {
            println("  only in the chat: $question -> ${say(question, 850)}")
        }
        // It changed without a word in the chat, whose latest messages still say the opposite.
        written["Is my refund still being looked at?"] = "Yes, your refund is still being looked at. You get a message once it is decided."
        say("Is my refund still being looked at?", 850)
        val status = say("Any news on my refund?", 850, "paid out")
        println("  changed silently: $status")
        println("  ${summaries.calls} summaries; input tokens of the answers: $sizes")
        if (Models.judgeAnswers) {
            assertContains(amount, "850")
            assertContains(order, "A-1047")
            assertContains(contact.lowercase(), "email")
            assertContains(status.lowercase(), "paid")
        }
    }
}
