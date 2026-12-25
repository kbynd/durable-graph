package durable.modeltests

import com.google.adk.models.BaseLlm
import com.google.adk.models.BaseLlmConnection
import com.google.adk.models.LlmRequest
import com.google.adk.models.LlmResponse
import com.google.adk.models.langchain4j.LangChain4j
import dev.langchain4j.model.chat.ChatModel
import dev.langchain4j.model.chat.StreamingChatModel
import dev.langchain4j.model.ollama.OllamaChatModel
import dev.langchain4j.model.ollama.OllamaStreamingChatModel
import dev.langchain4j.model.openai.OpenAiChatModel
import dev.langchain4j.model.openai.OpenAiStreamingChatModel
import io.reactivex.rxjava3.core.Flowable
import java.io.File
import java.io.IOException
import java.time.Duration

/**
 * The model chosen by the environment, reached through ADK's LangChain4j adapter,
 * the same adapter planned for Bedrock.
 *
 * - `DURABLE_MODEL`: `openai` or `ollama`
 * - `DURABLE_MODEL_NAME`: optional
 * - for OpenAI, `OPENAI_API_KEY`, or `OPENAI_API_KEY_FILE` naming a file that holds
 *   it, or an `OPENAI_API_KEY=` line in `.env` at the root of the project
 * - for Ollama, optionally `OLLAMA_BASE_URL`
 */
object Models {
    private val provider = System.getenv("DURABLE_MODEL")

    /** Small local models are not expected to pass every check of what they answer. */
    val judgeAnswers: Boolean = provider == "openai"

    val name: String = System.getenv("DURABLE_MODEL_NAME")
        ?: if (provider == "openai") "gpt-4o-mini" else "qwen2.5:3b"

    private val timeout = Duration.ofMinutes(5)

    fun create(): CountingLlm {
        val (chat, streaming) = models()
        return CountingLlm(LangChain4j.builder().chatModel(chat).streamingChatModel(streaming).modelName(name).build())
    }

    /** The same model as LangChain4j gives it, for LangGraph4j's agent. */
    fun chat(): ChatModel = models().first

    private fun models(): Pair<ChatModel, StreamingChatModel> =
        when (provider) {
            "openai" -> {
                val key = openAiKey()
                OpenAiChatModel.builder().apiKey(key).modelName(name).temperature(0.0).timeout(timeout).build() to
                    OpenAiStreamingChatModel.builder().apiKey(key).modelName(name).temperature(0.0).timeout(timeout)
                        .build()
            }
            "ollama" -> {
                val url = System.getenv("OLLAMA_BASE_URL") ?: "http://localhost:11434"
                OllamaChatModel.builder().baseUrl(url).modelName(name).temperature(0.0).timeout(timeout).build() to
                    OllamaStreamingChatModel.builder().baseUrl(url).modelName(name).temperature(0.0).timeout(timeout)
                        .build()
            }
            else -> error("DURABLE_MODEL must be openai or ollama, not '$provider'")
        }

    /** Never log or put in a message what this returns, or the lines of the file it reads. */
    private fun openAiKey(): String {
        System.getenv("OPENAI_API_KEY")?.trim()?.takeIf { it.isNotEmpty() }?.let { return it }
        val path = System.getenv("OPENAI_API_KEY_FILE") ?: return keyFromEnvFile()
        val file = File(path.replaceFirst(Regex("^~(?=/)"), System.getProperty("user.home")))
        val text = try {
            file.readText()
        } catch (e: IOException) {
            throw IllegalStateException(
                "Cannot read the file named by OPENAI_API_KEY_FILE (${e.message}). On macOS, Gradle may lack " +
                    "access to that folder, also when a running Gradle daemon was started by another app. " +
                    "Set OPENAI_API_KEY instead: see model-tests/README.md.",
                e,
            )
        }
        // The file may hold only the key, or a line such as OPENAI_API_KEY=...
        return checkNotNull(Regex("sk-[A-Za-z0-9_-]+").find(text)?.value) {
            "No OpenAI key found in the file named by OPENAI_API_KEY_FILE"
        }
    }

    /** Tests run in the module's folder, so the project's `.env` is one level up. */
    private fun keyFromEnvFile(): String {
        val file = File("../.env")
        val line = if (file.isFile) {
            file.readLines().firstOrNull { it.trim().removePrefix("export ").startsWith("OPENAI_API_KEY=") }
        } else {
            null
        }
        val key = line?.substringAfter('=')?.trim()?.trim('"', '\'')
        check(!key.isNullOrEmpty()) {
            "Set OPENAI_API_KEY in the environment or in .env at the project root, " +
                "or OPENAI_API_KEY_FILE to a file holding the key"
        }
        return key
    }
}

/** Counts the requests that reach the model, and keeps the text of the newest. */
class CountingLlm(private val delegate: BaseLlm) : BaseLlm(delegate.model()) {
    @Volatile
    var calls = 0
        private set

    @Volatile
    var lastRequestText = ""
        private set

    /** The system instruction of the newest request that named the user, which a summariser's does not. */
    @Volatile
    var lastAgentInstruction = ""
        private set

    override fun generateContent(llmRequest: LlmRequest, stream: Boolean): Flowable<LlmResponse> {
        calls++
        llmRequest.getSystemInstructions().joinToString("\n").takeIf { "user's" in it }?.let { lastAgentInstruction = it }
        lastRequestText = llmRequest.contents().joinToString("\n") { it.text().orEmpty() }
        return delegate.generateContent(llmRequest, stream)
    }

    override fun connect(llmRequest: LlmRequest): BaseLlmConnection = delegate.connect(llmRequest)
}
