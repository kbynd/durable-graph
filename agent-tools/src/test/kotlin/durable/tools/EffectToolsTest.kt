package durable.tools

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import dev.langchain4j.agent.tool.P
import dev.langchain4j.agent.tool.Tool
import dev.langchain4j.agent.tool.ToolExecutionRequest
import dev.langchain4j.agent.tool.ToolSpecification
import dev.langchain4j.data.message.AiMessage
import dev.langchain4j.data.message.ToolExecutionResultMessage
import dev.langchain4j.data.message.UserMessage
import dev.langchain4j.invocation.InvocationContext
import dev.langchain4j.invocation.InvocationParameters
import dev.langchain4j.model.chat.ChatModel
import dev.langchain4j.model.chat.request.ChatRequest
import dev.langchain4j.model.chat.response.ChatResponse
import dev.langchain4j.service.tool.ToolExecutionResult
import dev.langchain4j.service.tool.ToolExecutor
import durable.HistoryStore
import durable.InMemoryHistoryStore
import durable.InMemoryRunQueue
import durable.NewEvent
import durable.RunQueue
import durable.RunStatus
import durable.postgres.PostgresHistoryStore
import durable.postgres.PostgresRunQueue
import durable.runner.Effect
import durable.runner.EffectNotPerformed
import durable.runner.EffectResolution
import durable.runner.EffectRetry
import durable.runner.RetryPolicy
import durable.runner.Runner
import durable.runner.RunnerSettings
import durable.runner.UnknownOutcome
import durable.saver.EventLogCheckpointSaver
import durable.testkit.TestPostgres
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.agentexecutor.AgentExecutor
import org.bsc.langgraph4j.langchain4j.tool.LC4jToolResponseBuilder
import org.bsc.langgraph4j.serializer.StateSerializer
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

private val asks = Effect(EffectRetry.Never, UnknownOutcome.PAUSE)

/** LangGraph4j's stock agent, its tools protected, on a worker that can be lost. */
open class EffectToolsTest {
    protected open val store: HistoryStore = InMemoryHistoryStore()
    protected open val queue: RunQueue = InMemoryRunQueue()
    protected open val serializer: StateSerializer<AgentExecutor.State> = AgentExecutor.Serializers.JSON.`object`()

    private val runners = ConcurrentLinkedQueue<Runner<*>>()
    private val hang = CountDownLatch(1)

    @AfterTest
    fun stop() {
        hang.countDown()
        runners.forEach { it.close(Duration.ofSeconds(5)) }
    }

    /** Says its lines in turn, by how many messages of its own it is shown, and then what the last tool returned. */
    private class Scripted(vararg val lines: AiMessage) : ChatModel {
        val heard = ConcurrentLinkedQueue<String>()
        override fun doChat(request: ChatRequest): ChatResponse {
            val results = request.messages().filterIsInstance<ToolExecutionResultMessage>()
            results.lastOrNull()?.let { heard.add(it.text()) }
            val line = lines.getOrNull(request.messages().count { it is AiMessage }) ?: AiMessage.from("so: " + results.joinToString { it.text() })
            return ChatResponse.builder().aiMessage(line).build()
        }
    }

    private fun call(id: String?, name: String, arguments: String = "{\"amount\": 100}"): ToolExecutionRequest =
        ToolExecutionRequest.builder().id(id).name(name).arguments(arguments).build()

    /** The keys of the payments made. */
    private val paid = ConcurrentLinkedQueue<String>()
    private val searches = AtomicInteger()

    inner class Payments(val after: () -> Unit = {}, val before: () -> Unit = {}) {
        @Tool("pays")
        fun pay(@P(name = "amount", value = "euros") amount: Int, parameters: InvocationParameters): String {
            before()
            paid.add(parameters.toolIdempotencyKey())
            after()
            return "paid $amount"
        }
    }

    inner class Searches {
        @Tool("looks something up")
        fun search(@P(name = "amount", value = "any") amount: Int): String = "found ${searches.incrementAndGet()}"
    }

    private fun runner(model: ChatModel, store: HistoryStore = this.store, retry: RetryPolicy = RetryPolicy.NONE, tools: AgentExecutor.Builder.(EventLogCheckpointSaver<AgentExecutor.State>) -> Unit): Runner<AgentExecutor.State> {
        val saver = EventLogCheckpointSaver(store, serializer, allowedStateClasses = listOf("dev.langchain4j.**"))
        val app = AgentExecutor.builder().stateSerializer(serializer).chatModel(model).also { it.tools(saver) }.build()
            .compile(CompileConfig.builder().checkpointSaver(saver).releaseThread(false).build())
        val settings = RunnerSettings<AgentExecutor.State>()
        settings.lease = Duration.ofMillis(900)
        settings.pollEvery = Duration.ofMillis(20)
        settings.retry = retry
        return Runner(app, saver, store, queue, settings).also { runners.add(it) }
    }

    private fun await(what: String, condition: () -> Boolean) {
        val end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20)
        while (!condition()) {
            check(System.nanoTime() < end) { "timed out waiting for $what: ${queue.get("r")}" }
            Thread.sleep(10)
        }
    }

    private fun status() = queue.get("r")!!.status
    private fun Runner<*>.go() {
        submit("r", mapOf("messages" to UserMessage.from("refund me")))
        start()
    }
    private fun settled(status: RunStatus) {
        await("the run to settle") { status() in setOf(RunStatus.DONE, RunStatus.FAILED, RunStatus.WAITING) }
        assertEquals(status, status(), "${queue.get("r")!!.error}")
    }

    @Test
    fun `a tool is called once and the model is told its result`() {
        val model = Scripted(AiMessage.from(call("t1", "pay")))
        runner(model) { effectTools(it, Payments(), mapOf("pay" to asks)) }.go()
        settled(RunStatus.DONE)
        assertEquals(1, paid.size)
        assertEquals(listOf("paid 100"), model.heard.toList())
    }

    /** The worker pays and is never heard of again; another takes the run over. */
    private fun lostAfterPaying(model: Scripted, effect: Effect): Runner<AgentExecutor.State> {
        val first = runner(model) { effectTools(it, Payments(after = { hang.await(30, TimeUnit.SECONDS) }), mapOf("pay" to effect)) }
        first.go()
        await("the payment") { paid.size == 1 }
        first.close(Duration.ZERO)
        return runner(model) { effectTools(it, Payments(), mapOf("pay" to effect)) }.also { it.start() }
    }

    @Test
    fun `a worker lost after its tool paid does not make another pay, and a person says what happened`() {
        val model = Scripted(AiMessage.from(call("t1", "pay")))
        val second = lostAfterPaying(model, asks)
        settled(RunStatus.WAITING)
        val open = second.unresolvedEffects("r").single()
        assertEquals("pay" to paid.single(), open.node to open.key)

        assertTrue(second.resolveEffect("r", open.key, toolDone("paid 100, says the bank")))
        await("the run to finish") { status() == RunStatus.DONE }
        assertEquals(1, paid.size)
        assertEquals(listOf("paid 100, says the bank"), model.heard.toList())
    }

    @Test
    fun `a person who finds that nothing was paid lets the tool be called again, with its key`() {
        val second = lostAfterPaying(Scripted(AiMessage.from(call("t1", "pay"))), asks)
        settled(RunStatus.WAITING)
        assertTrue(second.resolveEffect("r", second.unresolvedEffects("r").single().key, EffectResolution.NotDone))
        await("the run to finish") { status() == RunStatus.DONE }
        assertEquals(2, paid.size)
        assertEquals(1, paid.toSet().size)
    }

    @Test
    fun `a tool whose system honours the key can be called again without asking`() {
        lostAfterPaying(Scripted(AiMessage.from(call("t1", "pay"))), Effect(EffectRetry.Never, UnknownOutcome.RETRY_WITH_KEY))
        await("the run to finish") { status() == RunStatus.DONE }
        assertEquals(2, paid.size)
        assertEquals(1, paid.toSet().size, "the same key, so that the system pays once")
    }

    @Test
    fun `a payment that finished is not repeated because a later tool of the message was cut short`() {
        // The search is not protected: it runs again, and the payment does not.
        val model = Scripted(AiMessage.from(call("t1", "pay"), call("t2", "search")))
        class Stuck {
            @Tool("looks something up")
            fun search(@P(name = "amount", value = "any") amount: Int): String { searches.incrementAndGet(); hang.await(30, TimeUnit.SECONDS); return "late" }
        }
        val first = runner(model) { effectTools(it, Payments(), mapOf("pay" to asks)).toolsFromObject(Stuck()) }
        first.go()
        await("the search") { searches.get() == 1 }
        first.close(Duration.ZERO)
        runner(model) { effectTools(it, Payments(), mapOf("pay" to asks)).toolsFromObject(Searches()) }.start()
        settled(RunStatus.DONE)
        assertEquals(1, paid.size)
        assertEquals(2, searches.get())
        assertEquals("found 2", model.heard.last())
    }

    @Test
    fun `calls the model gives no id, or the same id, are still calls of their own`() {
        val model = Scripted(AiMessage.from(call("0", "pay"), call("0", "pay")), AiMessage.from(call("0", "pay")), AiMessage.from(call(null, "pay")))
        runner(model) { effectTools(it, Payments(), mapOf("pay" to asks)) }.go()
        settled(RunStatus.DONE)
        assertEquals(4, paid.size)
        assertEquals(4, paid.toSet().size, "a key each, so that no payment is taken for another: $paid")
    }

    @Test
    fun `a tool that times out fails the run, and the model is not asked to try again`() {
        val model = Scripted(AiMessage.from(call("t1", "pay")), AiMessage.from(call("t2", "pay")))
        val r = runner(model) { effectTools(it, Payments(after = { throw java.io.IOException("timed out") }), mapOf("pay" to asks)) }
        r.go()
        settled(RunStatus.FAILED)
        assertContains(queue.get("r")!!.error!!, "timed out")
        assertEquals(1, paid.size)
        assertEquals(emptyList(), model.heard.toList())
        assertEquals(1, r.unresolvedEffects("r").size)
        // Asking for it again does not repeat it either: a person is asked.
        r.wake("r")
        await("the run to wait") { status() == RunStatus.WAITING }
        assertEquals(1, paid.size)
    }

    @Test
    fun `a tool's own database error is its failure, once, with its message`() {
        runner(Scripted(AiMessage.from(call("t1", "pay")))) {
            effectTools(it, Payments(after = { throw SQLException("duplicate invoice 7", "23505") }), mapOf("pay" to Effect(EffectRetry.Never, UnknownOutcome.RETRY_WITH_KEY)))
        }.go()
        settled(RunStatus.FAILED)
        assertContains(queue.get("r")!!.error!!, "duplicate invoice 7")
        assertEquals(1, paid.size)
        assertEquals(1L, queue.get("r")!!.epoch)
    }

    @Test
    fun `a tool that says nothing happened is tried again by its own policy, not the runner's`() {
        val refusals = AtomicInteger(2)
        val policy = RetryPolicy.exponential(5, Duration.ofMillis(10))
        runner(Scripted(AiMessage.from(call("t1", "pay")))) {
            effectTools(it, Payments(before = { if (refusals.getAndDecrement() > 0) throw EffectNotPerformed("bank closed") }), mapOf("pay" to Effect(EffectRetry.With(policy), UnknownOutcome.PAUSE)))
        }.go()
        settled(RunStatus.DONE)
        assertEquals(1, paid.size)
    }

    @Test
    fun `arguments the tool cannot take leave nothing to settle`() {
        val r = runner(Scripted(AiMessage.from(call("t1", "pay", "{\"amount\": \"a lot\"}"))), retry = RetryPolicy.exponential(5, Duration.ofMillis(10))) {
            effectTools(it, Payments(), mapOf("pay" to asks))
        }
        r.go()
        settled(RunStatus.FAILED)
        assertContains(queue.get("r")!!.error!!, "a lot")
        assertEquals(0, paid.size)
        assertEquals(emptyList(), r.unresolvedEffects("r"))
    }

    /** Loses the first checkpoint saved after [armed]: the tool's result is recorded, and the step is not. */
    private class LosesCheckpoint(private val log: HistoryStore) : HistoryStore by log {
        val armed = AtomicBoolean()
        override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
            if (events.any { it.kind == durable.Kind.CHECKPOINT_SAVED } && armed.compareAndSet(true, false)) throw SQLException("connection lost", "08006")
            return log.append(runId, expectedNextSeq, events)
        }
    }

    @Test
    fun `a result that was recorded is used by the next worker, with the state update the tool asked for`() {
        val flaky = LosesCheckpoint(store)
        class Closing {
            @Tool("pays and closes")
            fun payAndClose(parameters: InvocationParameters): String {
                paid.add(parameters.toolIdempotencyKey())
                flaky.armed.set(true)
                return LC4jToolResponseBuilder.of(parameters).update(mapOf("case" to "closed")).buildAndReturn("paid and closed")
            }
        }
        val model = Scripted(AiMessage.from(call("t1", "payAndClose", "{}")))
        runner(model, flaky) { effectTools(it, Closing(), mapOf("payAndClose" to asks)) }.go()
        settled(RunStatus.DONE)
        assertEquals(1, paid.size)
        assertFalse(flaky.armed.get(), "the checkpoint was lost")
        assertEquals(2L, queue.get("r")!!.epoch, "claimed again")
        assertEquals(listOf("paid and closed"), model.heard.toList())
        val states = EventLogCheckpointSaver(store, serializer, allowedStateClasses = listOf("dev.langchain4j.**"))
            .list(org.bsc.langgraph4j.RunnableConfig.builder().threadId("r").build())
        assertTrue(states.any { it.state["case"] == "closed" }, "the update reached the state: ${states.map { it.state.keys }}")
    }

    @Test
    fun `a tool given with its executor is protected too, and an error it reports is an unknown outcome`() {
        val specification = ToolSpecification.builder().name("send").description("sends").build()
        val executor = object : ToolExecutor {
            override fun execute(request: ToolExecutionRequest, memoryId: Any?): String = error("not used")
            override fun executeWithContext(request: ToolExecutionRequest, context: InvocationContext): ToolExecutionResult {
                paid.add(context.invocationParameters().toolIdempotencyKey())
                return ToolExecutionResult.builder().isError(true).resultText("gateway timeout").build()
            }
        }
        val r = runner(Scripted(AiMessage.from(call("t1", "send", "{}")))) { effectTool(it, specification, executor, asks) }
        r.go()
        settled(RunStatus.FAILED)
        assertContains(queue.get("r")!!.error!!, "gateway timeout")
        assertEquals("send", r.unresolvedEffects("r").single().node)
    }

    @Test
    fun `every tool of the object must be declared, and nothing else`() {
        val missing = assertFailsWith<IllegalArgumentException> { runner(Scripted()) { effectTools(it, Payments(), emptyMap()) } }
        assertContains(missing.message!!, "missing [pay]")
        val unknown = assertFailsWith<IllegalArgumentException> { runner(Scripted()) { effectTools(it, Payments(), mapOf("pay" to asks, "pya" to asks)) } }
        assertContains(unknown.message!!, "unknown [pya]")
    }
}

class EffectToolsStdSerializerTest : EffectToolsTest() {
    override val serializer: StateSerializer<AgentExecutor.State> = AgentExecutor.Serializers.STD.`object`()
}

class EffectToolsPostgresTest : EffectToolsTest() {
    private val pool = HikariDataSource(HikariConfig().apply { dataSource = TestPostgres.dataSource(); maximumPoolSize = 10 })
    override val store: HistoryStore = PostgresHistoryStore(pool).apply { migrate() }
    override val queue: RunQueue = PostgresRunQueue(pool)

    @AfterTest
    fun closePool() = pool.close()
}
