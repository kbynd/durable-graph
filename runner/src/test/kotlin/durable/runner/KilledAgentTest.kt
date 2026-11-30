package durable.runner

import com.google.adk.agents.LlmAgent
import com.google.adk.apps.App
import com.google.adk.models.BaseLlm
import com.google.adk.models.BaseLlmConnection
import com.google.adk.models.LlmRequest
import com.google.adk.models.LlmResponse
import com.google.adk.summarizer.EventsCompactionConfig
import com.google.adk.summarizer.LlmEventSummarizer
import com.google.genai.types.Content
import com.google.genai.types.Part
import durable.Kind
import durable.RunStatus
import durable.adk.LogSessionService
import durable.adk.runOnce
import durable.saver.EventLogCheckpointSaver
import durable.testkit.TestPostgres
import durable.trace.langgraph4j.addTracing
import durable.trace.langgraph4j.idempotencyKey
import io.reactivex.rxjava3.core.Flowable
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.state.AgentState
import java.io.File
import java.time.Duration
import java.util.Optional
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import kotlin.system.exitProcess
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue

private const val APP = "example"
private const val USER = "user"
private const val HALTED = 42

/** Where the process stops: while the model is answering turn two, or just after it has. */
private enum class StopAt { NOWHERE, DURING_MODEL, AFTER_ANSWER }

private fun content(role: String, text: String): Content =
    Content.builder().role(role).parts(listOf(Part.fromText(text))).build()

/** A model that answers by script and writes down each request in [record]. No network. */
private class RecordedLlm(
    private val record: File,
    private val name: String,
    private val answer: (asked: String) -> String,
    private val onCall: (asked: String) -> Unit = {},
) : BaseLlm("scripted") {
    override fun generateContent(llmRequest: LlmRequest, stream: Boolean): Flowable<LlmResponse> {
        val asked = llmRequest.contents().last().text().orEmpty()
        record.appendText("$name ${asked.lineSequence().last()}\n")
        onCall(asked)
        return Flowable.just(LlmResponse.builder().content(content("model", answer(asked))).build())
    }

    override fun connect(llmRequest: LlmRequest): BaseLlmConnection = error("not used")
}

/**
 * START -> one -> two -> END. Each node asks an ADK agent, whose conversation is
 * summarised after every turn and kept in the same store as the run.
 */
private fun agentGraph(
    saver: EventLogCheckpointSaver<AgentState>,
    sessions: LogSessionService,
    record: File,
    stopAt: StopAt,
): CompiledGraph<AgentState> {
    fun halt() = Runtime.getRuntime().halt(HALTED)
    val model = RecordedLlm(record, "agent", { "answer to $it" }) {
        if (stopAt == StopAt.DURING_MODEL && it == "two") halt()
    }
    val summarizer = LlmEventSummarizer(RecordedLlm(record, "summary", { "SUMMARY" }))
    val agent = LlmAgent.builder().name("assistant").model(model).instruction("Answer briefly.").build()
    val compaction = EventsCompactionConfig.builder().compactionInterval(1).overlapSize(0).summarizer(summarizer).build()
    val app = App.builder().name(APP).rootAgent(agent).eventsCompactionConfig(compaction).build()
    val agents = com.google.adk.runner.Runner.builder().app(app).sessionService(sessions).build()

    fun ask(name: String) = AsyncNodeActionWithConfig<AgentState> { _, config ->
        val answer = agents.runOnce(
            sessions, USER, config.threadId().get(), config.idempotencyKey().get(), content("user", name),
        ).blockingGet()
        if (stopAt == StopAt.AFTER_ANSWER && name == "two") halt()
        val text = answer.last().content().get().text()!!
        CompletableFuture.completedFuture(mapOf<String, Any>(VISITS to listOf(text)))
    }
    val g = StateGraph<AgentState>(channels, serializer())
    g.addNode("one", ask("one")).addNode("two", ask("two"))
    g.addEdge(START, "one").addEdge("one", "two").addEdge("two", END)
    g.addTracing()
    return g.compile(CompileConfig.builder().checkpointSaver(saver).build())
}

/** Child process: `<jdbc url> <record file> <where to stop>`. Runs the queued run and halts the JVM. */
object DoomedAgent {
    @JvmStatic
    fun main(args: Array<String>) {
        val (url, record, stopAt) = args
        val b = postgresBackend(url)
        val sessions = LogSessionService(b.store)
        worker(b.store, b.queue, lease = Duration.ofSeconds(2), owner = "doomed") {
            agentGraph(it, sessions, File(record), StopAt.valueOf(stopAt))
        }.runner.start()
        Thread.sleep(60_000)
        exitProcess(1)
    }
}

/** An example agent, killed in the middle of a run and resumed by another process. */
class KilledAgentTest {
    private class Resumed(
        /** Model requests of the killed process, then of the one that took over. */
        val before: List<String>,
        val after: List<String>,
        /** What the user said in the conversation, as stored. */
        val said: List<String>,
        val replies: List<String>,
        val summaries: Int,
    )

    private fun killAndResume(stopAt: StopAt): Resumed {
        val url = TestPostgres.newDatabaseUrl()
        val b = postgresBackend(url)
        val sessions = LogSessionService(b.store)
        val before = File.createTempFile("before", ".txt").apply { deleteOnExit() }
        val after = File.createTempFile("after", ".txt").apply { deleteOnExit() }
        val survivor = worker(b.store, b.queue, owner = "survivor") { agentGraph(it, sessions, after, StopAt.NOWHERE) }
        sessions.createSession(APP, USER, ConcurrentHashMap<String, Any>(), "r").blockingGet()
        survivor.runner.submit("r")

        val child = Child(DoomedAgent::class.java.name, listOf(url, before.path, stopAt.name))
        assertTrue(child.process.waitFor(90, TimeUnit.SECONDS), "child did not finish")
        assertEquals(HALTED, child.process.exitValue(), child.output.readText())

        survivor.runner.use {
            it.start()
            await("the run to be resumed") { b.queue.status("r") == RunStatus.DONE }
        }
        assertEquals(2, b.store.kinds("r").count { it == Kind.RUN_CLAIMED })

        val events = sessions.getSession(APP, USER, "r", Optional.empty()).blockingGet()!!.immutableEvents()
        val said = events.filter { it.author() == "user" && !it.actions().compaction().isPresent }
            .mapNotNull { it.content().orElse(null)?.text() }
        return Resumed(
            before.readLines(), after.readLines(), said, b.store.lastVisits("r"),
            events.count { it.actions().compaction().isPresent },
        )
    }

    private fun List<String>.toAgent() = filter { it.startsWith("agent ") }

    @Test
    fun `an agent killed after its answer is not asked again`() {
        val run = killAndResume(StopAt.AFTER_ANSWER)

        assertEquals(listOf("agent one", "agent two"), run.before.toAgent())
        // Neither the answer nor a summary is asked for a second time.
        assertEquals(emptyList(), run.after)
        assertEquals(listOf("one", "two"), run.said)
        assertEquals(listOf("answer to one", "answer to two"), run.replies)
        assertEquals(2, run.summaries)
    }

    @Test
    fun `an agent killed while the model is answering asks that turn again`() {
        val run = killAndResume(StopAt.DURING_MODEL)

        assertEquals(listOf("agent one", "agent two"), run.before.toAgent())
        assertEquals(listOf("agent two"), run.after.toAgent())
        // The message with no answer stays: the log only grows.
        assertEquals(listOf("one", "two", "two"), run.said)
        assertEquals(listOf("answer to one", "answer to two"), run.replies)
        assertContains(run.before.map { it.substringBefore(' ') }, "summary")
    }
}
