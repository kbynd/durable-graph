package durable.runner.postgres

import durable.RunStatus
import durable.runner.Effect
import durable.runner.EffectRetry
import durable.runner.Runner
import durable.runner.SignalResult
import durable.runner.UnknownOutcome
import durable.runner.effect
import durable.saver.EventLogCheckpointSaver
import durable.testkit.TestPostgres
import durable.trace.langgraph4j.idempotencyKey
import durable.trace.langgraph4j.trace
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.GraphStateException
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig.node_async
import org.bsc.langgraph4j.serializer.std.ObjectStreamStateSerializer
import org.bsc.langgraph4j.state.AgentState
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.TimeoutException
import javax.sql.DataSource
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

data class Order(val id: Int) : java.io.Serializable

class PostgresRunnerTest {
    private val state = ObjectStreamStateSerializer { AgentState(it) }
    private val long = Duration.ofSeconds(30)
    private val db = TestPostgres.dataSource()
    private val made = mutableListOf<Runner<AgentState>>()

    @AfterTest
    fun stop() = made.forEach { it.close(Duration.ofSeconds(5)) }

    private fun settings(change: (PostgresRunnerSettings<AgentState>) -> Unit = {}) =
        PostgresRunnerSettings<AgentState>().also { it.pollEvery = Duration.ofMillis(20) }.also(change)

    /** Says [name], then pays. */
    private fun graph(saver: EventLogCheckpointSaver<AgentState>, name: Any = "check") = StateGraph(state)
        .addNode("check", node_async { _, _ -> mapOf("by" to name) })
        .addNode(
            "pay",
            saver.effect("pay", Effect(EffectRetry.Never, UnknownOutcome.PAUSE), node_async { _, config -> mapOf("key" to config.idempotencyKey().get()) }),
        )
        .addEdge(START, "check").addEdge("check", "pay").addEdge("pay", END)

    private fun runner(
        settings: PostgresRunnerSettings<AgentState> = settings(),
        db: DataSource = this.db,
        name: Any = "check",
    ) = postgresRunner(db, state, settings) { graph(it, name) }.also { made += it }

    @Test
    fun `an empty database and a plain graph are enough`() {
        val runner = runner()
        runner.start()
        runner.submit("r")
        val end = runner.await("r", long)
        assertEquals("r/pay#0", end.data()["key"])
        assertEquals(listOf("check#0", "pay#0"), end.trace().map { it.id })
    }

    @Test
    fun `a run pauses where the settings say`() {
        val runner = runner(settings { it.interruptBefore = setOf("pay"); it.interruptAfter = setOf("check") })
        runner.start()
        runner.submit("r")
        assertFailsWith<TimeoutException> { runner.await("r", Duration.ofSeconds(2)) }
        assertEquals(RunStatus.WAITING, runner.status("r")!!.status)
        assertEquals(SignalResult.DELIVERED, runner.signal("r", "s", node = "pay"))
        runner.await("r", long)
    }

    @Test
    fun `graphs with queues of their own do not take each other's runs`() {
        val (one, two) = listOf("one", "two").map { name -> runner(settings { it.queue = name }, name = name) }
        listOf(one, two).forEach { it.start() }
        repeat(5) { one.submit("one-$it"); two.submit("two-$it") }
        repeat(5) {
            assertEquals("one", one.await("one-$it", long).data()["by"])
            assertEquals("two", two.await("two-$it", long).data()["by"])
        }
    }

    @Test
    fun `a class of your own is read back only if it is allowed, checkpoints stored as changes included`() {
        val allowed = runner(settings { it.allowedStateClasses = listOf(Order::class.java.name); it.snapshotEvery = 10 }, name = Order(7))
        allowed.start()
        allowed.submit("r")
        assertEquals(Order(7), allowed.await("r", long).data()["by"])
        val refused = assertFailsWith<Exception> { runner().await("r", long).data() }
        assertContains(generateSequence<Throwable>(refused) { it.cause }.joinToString { it.message.orEmpty() }, "allowedStateClasses")
    }

    @Test
    fun `the tables are left alone when asked`() {
        val runner = runner(settings { it.migrate = false }, db = TestPostgres.dataSource())
        assertFailsWith<SQLException> { runner.submit("r") }
    }

    @Test
    fun `a pause before a node that is not there is refused`() {
        assertFailsWith<GraphStateException> { runner(settings { it.interruptBefore = setOf("pya") }) }
    }
}
