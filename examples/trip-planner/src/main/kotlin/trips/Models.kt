package trips

import com.google.adk.models.BaseLlm
import com.google.adk.models.langchain4j.LangChain4j
import dev.langchain4j.model.ollama.OllamaChatModel
import dev.langchain4j.model.ollama.OllamaStreamingChatModel
import dev.langchain4j.model.openai.OpenAiChatModel
import dev.langchain4j.model.openai.OpenAiStreamingChatModel
import java.io.File
import java.time.Duration

/**
 * The model the prompt reads with, chosen by the environment. Without `TRIPS_MODEL` it is
 * the scripted stand-in, so the example needs nothing.
 *
 * - `TRIPS_MODEL=ollama` reads with a local Ollama (`ollama serve`, and `ollama pull <name>`)
 * - `TRIPS_MODEL_NAME` the model, default `qwen2.5:3b`
 * - `OLLAMA_BASE_URL` default `http://localhost:11434`
 *
 * `TRIPS_MODEL=openai` sends each customer message, and the plans on offer, to OpenAI.
 * The key is `OPENAI_API_KEY`, or the file named by `OPENAI_API_KEY_FILE`; the default
 * model is `gpt-4o-mini`.
 */
fun modelFromEnvironment(providers: Providers): Pair<BaseLlm, String> = when (val choice = System.getenv("TRIPS_MODEL")) {
    null, "", "scripted" -> ScriptedModel(providers.cities) to "scripted (a few phrases; TRIPS_MODEL=ollama or openai for a real one)"
    "ollama" -> {
        val name = System.getenv("TRIPS_MODEL_NAME") ?: "qwen2.5:3b"
        val url = System.getenv("OLLAMA_BASE_URL") ?: "http://localhost:11434"
        val timeout = Duration.ofMinutes(2)
        val chat = OllamaChatModel.builder().baseUrl(url).modelName(name).temperature(0.0).timeout(timeout).build()
        val streaming = OllamaStreamingChatModel.builder().baseUrl(url).modelName(name).temperature(0.0).timeout(timeout).build()
        LangChain4j.builder().chatModel(chat).streamingChatModel(streaming).modelName(name).build() to "ollama $name at $url"
    }
    "openai" -> {
        val name = System.getenv("TRIPS_MODEL_NAME") ?: "gpt-4o-mini"
        val key = openAiKey()
        val timeout = Duration.ofMinutes(2)
        val chat = OpenAiChatModel.builder().apiKey(key).modelName(name).temperature(0.0).timeout(timeout).build()
        val streaming = OpenAiStreamingChatModel.builder().apiKey(key).modelName(name).temperature(0.0).timeout(timeout).build()
        LangChain4j.builder().chatModel(chat).streamingChatModel(streaming).modelName(name).build() to "openai $name"
    }
    else -> error("TRIPS_MODEL must be scripted, ollama or openai, not '$choice'")
}

/** Never print what this returns, or the lines of the file it reads. */
private fun openAiKey(): String {
    System.getenv("OPENAI_API_KEY")?.trim()?.takeIf { it.isNotEmpty() }?.let { return it }
    val path = System.getenv("OPENAI_API_KEY_FILE") ?: error("Set OPENAI_API_KEY, or OPENAI_API_KEY_FILE to a file that holds it")
    val text = File(path.replaceFirst(Regex("^~(?=/)"), System.getProperty("user.home"))).readText()
    return checkNotNull(Regex("sk-[A-Za-z0-9_-]+").find(text)?.value) { "No OpenAI key found in the file named by OPENAI_API_KEY_FILE" }
}
