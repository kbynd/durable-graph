package durable.context

import com.google.adk.agents.LlmAgent
import com.google.adk.apps.App
import com.google.adk.models.BaseLlm
import com.google.adk.models.BaseLlmConnection
import com.google.adk.models.LlmRequest
import com.google.adk.models.LlmResponse
import com.google.adk.runner.Runner
import com.google.genai.types.Content
import com.google.genai.types.Part
import durable.Cleanup
import durable.ErasableStore
import durable.InMemoryConversationRegistry
import durable.Subject
import durable.adk.LogSessionService
import durable.saver.EventLogCheckpointSaver
import durable.trace.langgraph4j.TRACE_KEY
import durable.trace.langgraph4j.addTracing
import durable.trace.langgraph4j.traceChannel
import io.reactivex.rxjava3.core.Flowable
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.serializer.std.ObjectStreamStateSerializer
import org.bsc.langgraph4j.state.AgentState
import java.util.concurrent.Callable
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

private const val APP = "shop"

/** A user's context outlasts a conversation, and graphs and agents both see it. */
abstract class UserContextContract {
    protected abstract fun newStore(): ErasableStore

    private val store by lazy { newStore() }
    private val registry = InMemoryConversationRegistry()
    private val sessions by lazy { LogSessionService(store, registry) }

    private fun session(id: String, user: String = "ann", state: Map<String, Any> = emptyMap()) =
        sessions.createSession(APP, user, ConcurrentHashMap(state), id).blockingGet()

    private fun reload(id: String, user: String = "ann") =
        sessions.getSession(APP, user, id, java.util.Optional.empty()).blockingGet()!!

    @Test
    fun `user state is read and written without a session`() {
        assertEquals(emptyMap(), sessions.userState(APP, "ann"))
        val written = mapOf("name" to "Ann", "visits" to 3, "tags" to listOf("a"), "address" to mapOf("city" to "Pune"))
        assertEquals(written, sessions.updateUserState(APP, "ann", written))
        assertEquals(written, sessions.userState(APP, "ann"))

        assertEquals(
            mapOf("name" to "Anne", "visits" to 3, "address" to mapOf("city" to "Pune")),
            sessions.updateUserState(APP, "ann", mapOf("name" to "Anne", "tags" to null, "never" to null)),
        )
        assertEquals(emptyMap(), sessions.userState(APP, "bob"))
        assertEquals(emptyMap(), sessions.userState("other", "ann"))
    }

    @Test
    fun `sessions and the user context are the same entries`() {
        session("one", state = mapOf("user:name" to "Ann", "own" to 1, "app:motd" to "hi"))
        assertEquals(mapOf<String, Any>("name" to "Ann"), sessions.userState(APP, "ann"))

        sessions.updateUserState(APP, "ann", mapOf("language" to "en"))
        val later = session("two")
        assertEquals(
            mapOf<String, Any>("user:name" to "Ann", "user:language" to "en", "app:motd" to "hi"),
            HashMap(later.state()),
        )
        sessions.updateUserState(APP, "ann", mapOf("language" to null))
        assertEquals(null, reload("two").state()["user:language"])
    }

    @Test
    fun `prefixed or blank keys are refused, and nothing is written`() {
        for (key in listOf("user:name", "app:x", "temp:y", " ")) {
            assertFailsWith<IllegalArgumentException>(key) { sessions.updateUserState(APP, "ann", mapOf("ok" to 1, key to 2)) }
        }
        assertEquals(emptyMap(), sessions.userState(APP, "ann"))
        assertEquals(emptyList(), registry.of(Subject.known("ann")))
    }

    @Test
    fun `an update that changes nothing writes nothing`() {
        assertEquals(emptyMap(), sessions.updateUserState(APP, "ann") { emptyMap() })
        assertEquals(emptyList(), store.read("adk/user/$APP/ann"))
    }

    @Test
    fun `updates that build on the old value are not lost when made at once`() {
        val pool = Executors.newFixedThreadPool(8)
        try {
            pool.invokeAll(
                List(80) {
                    Callable { sessions.updateUserState(APP, "ann") { s -> mapOf("count" to (s["count"] as? Int ?: 0) + 1) } }
                },
            ).forEach { it.get() }
        } finally {
            pool.shutdownNow()
        }
        assertEquals(mapOf<String, Any>("count" to 80), sessions.userState(APP, "ann"))
    }

    @Test
    fun `user context is recorded as the user's and erased with them`() {
        sessions.updateUserState(APP, "ann", mapOf("name" to "Ann"))
        assertEquals(listOf("adk/user/$APP/ann"), registry.of(Subject.known("ann")).map { it.logId })

        Cleanup(store, registry).erase(Subject.known("ann"))

        assertEquals(emptyMap(), sessions.userState(APP, "ann"))
        assertEquals(mapOf<String, Any>("name" to "back"), sessions.updateUserState(APP, "ann", mapOf("name" to "back")))
    }

    private fun serializer() = ObjectStreamStateSerializer { data -> AgentState(data) }

    private fun AgentState.context() = value<Map<String, Any>>(USER_CONTEXT_KEY).orElse(null)

    private val userOf: (AgentState, RunnableConfig) -> String? = { state, _ -> state.value<String>("user").orElse(null) }

    /** load -> greet -> save, with greet failing while [broken]. */
    private fun graph(saver: EventLogCheckpointSaver<AgentState>, seen: MutableList<Map<String, Any>?>, broken: () -> Boolean = { false }) =
        StateGraph<AgentState>(mapOf(TRACE_KEY to traceChannel()), serializer()).apply {
            addNode("load", loadUserContext(sessions, APP, userId = userOf))
            addNode(
                "greet",
                AsyncNodeActionWithConfig<AgentState> { state, _ ->
                    seen.add(state.context())
                    check(!broken()) { "greet failed" }
                    CompletableFuture.completedFuture(mapOf<String, Any>("greeted" to true))
                },
            )
            addNode("save", saveUserContext(sessions, APP, userOf) { mapOf("greeted" to it.value<Boolean>("greeted").get()) })
            addEdge(START, "load").addEdge("load", "greet").addEdge("greet", "save").addEdge("save", END)
            addTracing()
        }.compile(CompileConfig.builder().checkpointSaver(saver).build())

    private fun config(id: String) = RunnableConfig.builder().threadId(id).build()

    @Test
    fun `a graph loads the context, uses it and saves what it learned`() {
        sessions.updateUserState(APP, "ann", mapOf("name" to "Ann", "address" to mapOf("lines" to listOf("1"))))
        val seen = mutableListOf<Map<String, Any>?>()
        val app = graph(EventLogCheckpointSaver(store, serializer()), seen)

        app.invoke(GraphInput.args(mapOf("user" to "ann")), config("r"))

        assertEquals(mapOf("name" to "Ann", "address" to mapOf("lines" to listOf("1"))), seen.single())
        assertEquals(true, sessions.userState(APP, "ann")["greeted"])
        // The next conversation starts with it.
        app.invoke(GraphInput.args(mapOf("user" to "ann")), config("next"))
        assertEquals(true, seen.last()!!["greeted"])
    }

    @Test
    fun `a resumed run keeps the context it loaded`() {
        sessions.updateUserState(APP, "ann", mapOf("name" to "Ann"))
        val seen = mutableListOf<Map<String, Any>?>()
        var broken = true
        fun app() = graph(EventLogCheckpointSaver(store, serializer()), seen) { broken }
        assertFailsWith<Exception> { app().invoke(GraphInput.args(mapOf("user" to "ann")), config("r")) }

        sessions.updateUserState(APP, "ann", mapOf("name" to "changed"))
        broken = false
        app().invoke(GraphInput.resume(), config("r"))

        assertEquals(listOf<Any?>("Ann", "Ann"), seen.map { it!!["name"] })
    }

    @Test
    fun `without a user nothing is loaded or saved`() {
        val seen = mutableListOf<Map<String, Any>?>()
        graph(EventLogCheckpointSaver(store, serializer()), seen).invoke(GraphInput.args(emptyMap()), config("r"))
        assertEquals(emptyMap(), seen.single())
        assertEquals(emptyList(), registry.of(Subject.known("ann")))
    }

    private class Recording : BaseLlm("scripted") {
        val instructions = mutableListOf<String>()
        override fun generateContent(llmRequest: LlmRequest, stream: Boolean): Flowable<LlmResponse> {
            instructions.add(llmRequest.getSystemInstructions().joinToString("\n"))
            return Flowable.just(
                LlmResponse.builder()
                    .content(Content.builder().role("model").parts(listOf(Part.fromText("ok"))).build())
                    .build(),
            )
        }

        override fun connect(llmRequest: LlmRequest): BaseLlmConnection = error("not used")
    }

    @Test
    fun `an agent's instruction can name entries of the user context`() {
        sessions.updateUserState(APP, "ann", mapOf("name" to "Ann"))
        session("chat")
        val model = Recording()
        val agent = LlmAgent.builder().name("assistant").model(model)
            .instruction("You help {user:name}. Language: {user:language?}.").build()
        val runner = Runner.builder().app(App.builder().name(APP).rootAgent(agent).build()).sessionService(sessions).build()

        runner.runAsync("ann", "chat", Content.fromParts(Part.fromText("hi"))).toList().blockingGet()

        assertContains(model.instructions.single(), "You help Ann. Language: .")

        // A change made between turns reaches the next one, in a session that already exists.
        sessions.updateUserState(APP, "ann", mapOf("name" to "Anne", "language" to "en"))
        runner.runAsync("ann", "chat", Content.fromParts(Part.fromText("again"))).toList().blockingGet()
        assertContains(model.instructions.last(), "You help Anne. Language: en.")
    }
}
