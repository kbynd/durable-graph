package durable.managed

import com.fasterxml.jackson.core.JsonGenerator
import com.fasterxml.jackson.core.JsonParser
import com.fasterxml.jackson.databind.DeserializationContext
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.SerializerProvider
import com.fasterxml.jackson.databind.deser.std.StdDeserializer
import com.fasterxml.jackson.databind.module.SimpleModule
import com.fasterxml.jackson.databind.ser.std.StdSerializer
import dev.langchain4j.agent.tool.ToolExecutionRequest
import dev.langchain4j.data.message.AiMessage
import dev.langchain4j.data.message.ChatMessage
import dev.langchain4j.data.message.TextContent
import dev.langchain4j.data.message.ToolExecutionResultMessage
import dev.langchain4j.data.message.UserMessage
import org.bsc.langgraph4j.agentexecutor.AgentExecutor
import org.bsc.langgraph4j.langchain4j.serializer.jackson.LC4jJacksonStateSerializer
import org.bsc.langgraph4j.langchain4j.serializer.jackson.UserMessageHandler
import org.bsc.langgraph4j.serializer.StateSerializer
import java.time.Instant

private const val ID = "messageId"

/**
 * What a customer said, with the [id] its channel gave it. LangGraph4j drops a message equal to
 * one it has, so without an id a second "yes" is lost. With one, it is kept, and the same message
 * delivered again, which has the same id, is dropped. The id is not sent to the model.
 *
 * It outlives a checkpoint only with a serializer that keeps it: [messageIdSerializer], or
 * LangGraph4j's `Serializers.STD`. The agent's default does not.
 */
public fun customerMessage(text: String, id: String): UserMessage {
    require(id.isNotBlank()) { "a message id cannot be blank" }
    return UserMessage.builder().addContent(TextContent.from(text)).attributes(mapOf<String, Any>(ID to id)).build()
}

/**
 * As above, for a channel that gives no ids: the id is made of the [conversation] and the time
 * the message was sent. [sentAt] must be **the channel's own time stamp**, not the time you
 * received it: a message delivered again arrives later, and would be taken for another. Use
 * [sequence] to tell apart messages stamped with the same millisecond.
 */
@JvmOverloads
public fun customerMessage(text: String, conversation: String, sentAt: Instant, sequence: Int = 0): UserMessage =
    customerMessage(text, "$conversation@${sentAt.toEpochMilli()}" + if (sequence == 0) "" else ".$sequence")

/** The id given by [customerMessage], or by the managed context to a reply. A tool's result has its call's. */
public fun ChatMessage.messageId(): String? = when (this) {
    is UserMessage -> attributes()[ID] as? String
    is AiMessage -> attributes()[ID] as? String
    is ToolExecutionResultMessage -> id()
    else -> null
}

/**
 * The agent's default serializer (JSON), except that it keeps the attributes of a customer's
 * message, and so its id. It reads what the default one wrote.
 */
public fun messageIdSerializer(): StateSerializer<AgentExecutor.State> = MessageIdSerializer()

/**
 * The model's reply, named after the message it answers: the same when the step is run again,
 * and another's when the same words are said later. Its tool calls get ids of their own if they have
 * none or one that was used before, as some models do: a result with an old id and the same text is
 * dropped as a repeat, and leaves its call without an answer.
 */
internal fun AiMessage.named(run: String, before: List<ChatMessage>): AiMessage {
    val used = before.filterIsInstance<AiMessage>().flatMap { it.toolExecutionRequests().orEmpty() }.mapNotNull { it.id() }.toMutableSet()
    val calls = toolExecutionRequests().orEmpty().mapIndexed { i, call ->
        if (!call.id().isNullOrBlank() && used.add(call.id())) {
            call
        } else {
            ToolExecutionRequest.builder().id("call-${before.size}-$i").name(call.name()).arguments(call.arguments()).build()
        }
    }
    val id = "reply-to:" + (before.last().messageId() ?: "$run#${before.size}")
    return toBuilder().attributes(attributes().orEmpty() + (ID to id)).toolExecutionRequests(calls).build()
}

/** What makes two messages the same to a reader. Not ids or attributes, which a serializer may lose. */
internal fun ChatMessage.said(): List<Any?> = when (this) {
    is UserMessage -> listOf("user", contents())
    is AiMessage -> listOf("agent", text().orEmpty()) + toolExecutionRequests().orEmpty().map { listOf(it.name(), it.arguments()) }
    is ToolExecutionResultMessage -> listOf("tool", toolName(), text())
    else -> listOf(type(), toString())
}

/** The message in words, for whoever writes the summary. */
internal fun ChatMessage.words(): String = when (this) {
    is UserMessage -> contents().joinToString("\n") { (it as? TextContent)?.text() ?: "[${it.type().name.lowercase()}]" }
    is AiMessage -> (listOfNotNull(text()) + toolExecutionRequests().orEmpty().map { "[calls ${it.name()} ${it.arguments()}]" }).joinToString("\n")
    is ToolExecutionResultMessage -> "[${toolName()} returned: ${text()}]"
    else -> toString()
}

private class MessageIdSerializer : LC4jJacksonStateSerializer<AgentExecutor.State>({ AgentExecutor.State(it) }) {
    init {
        // Registered after LangGraph4j's own handlers, so these are asked first.
        objectMapper.registerModule(
            SimpleModule("durable-message-ids")
                .addSerializer(UserMessage::class.java, Writer())
                .addDeserializer(UserMessage::class.java, Reader()),
        )
    }

    private class Writer : StdSerializer<UserMessage>(UserMessage::class.java) {
        override fun serialize(message: UserMessage, out: JsonGenerator, provider: SerializerProvider) {
            out.writeStartObject()
            out.writeStringField("@type", message.type().name)
            if (message.hasSingleText()) out.writeStringField("text", message.singleText()) else out.writeObjectField("contents", message.contents())
            if (message.attributes().isNotEmpty()) out.writeObjectField("attributes", message.attributes())
            out.writeEndObject()
        }
    }

    private class Reader : StdDeserializer<UserMessage>(UserMessage::class.java) {
        private val default = UserMessageHandler.Deserializer()

        override fun deserialize(parser: JsonParser, context: DeserializationContext): UserMessage {
            val mapper = parser.codec as ObjectMapper
            val node = mapper.readTree<JsonNode>(parser)
            val message = default.deserialize(node.traverse(mapper).also { it.nextToken() }, context)
            val attributes = node.get("attributes") ?: return message
            @Suppress("UNCHECKED_CAST")
            return message.toBuilder().attributes(mapper.convertValue(attributes, Map::class.java) as Map<String, Any>).build()
        }
    }
}
