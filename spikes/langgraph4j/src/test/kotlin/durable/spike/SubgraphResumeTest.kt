package durable.spike

import durable.InMemoryHistoryStore
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.state.AgentState
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/**
 * When a parent resumes at a compiled subgraph, LangGraph4j 1.9.10 resumes the
 * subgraph too, which needs a saver and a checkpoint of its own. These tests pin
 * that: if one starts failing, the limitation may be gone.
 *
 * An interrupt before the subgraph leaves the saved state that a process killed
 * between the parent's checkpoint and the subgraph's first one would leave.
 */
class SubgraphResumeTest {
    private val store = InMemoryHistoryStore()
    private val ran = mutableListOf<String>()

    private fun saver() = EventLogSaver(store, serializer())

    /** A -> sub(first -> second) */
    private fun app(childHasSaver: Boolean, interruptBeforeSub: Boolean = false, failIn: String? = null): CompiledGraph<AgentState> {
        val onRun = { name: String ->
            ran += name
            check(name != failIn) { "boom" }
        }
        val child = StateGraph<AgentState>(channels, serializer())
        child.addNode("first", node("first", onRun)).addNode("second", node("second", onRun))
        child.addEdge(START, "first").addEdge("first", "second").addEdge("second", END)

        val parent = StateGraph<AgentState>(channels, serializer())
        parent.addNode("A", node("A", onRun))
        parent.addNode("sub", if (childHasSaver) child.compile(compileConfig(saver())) else child.compile())
        parent.addEdge(START, "A").addEdge("A", "sub").addEdge("sub", END)
        return parent.compile(compileConfig(saver(), interruptBefore = if (interruptBeforeSub) "sub" else null))
    }

    private fun resumeError(app: CompiledGraph<AgentState>): String {
        val thrown = assertFailsWith<Exception> { app.invoke(GraphInput.resume(), config("r")) }
        return generateSequence<Throwable>(thrown) { it.cause }.last().message.orEmpty()
    }

    @Test
    fun `a failure inside a subgraph with a saver resumes`() {
        assertFailsWith<Exception> { app(childHasSaver = true, failIn = "second").invoke(GraphInput.args(emptyMap()), config("r")) }

        val result = app(childHasSaver = true).invoke(GraphInput.resume(), config("r")).get()

        assertEquals(listOf("A", "first", "second"), result.visits())
        assertEquals(listOf("A", "first", "second", "second"), ran)
    }

    @Test
    fun `a failure inside a subgraph without a saver cannot resume`() {
        assertFailsWith<Exception> { app(childHasSaver = false, failIn = "second").invoke(GraphInput.args(emptyMap()), config("r")) }

        assertContains(resumeError(app(childHasSaver = false)), "without a configured checkpoint saver")
    }

    @Test
    fun `a run stopped just before a subgraph cannot resume, even with a saver`() {
        app(childHasSaver = true, interruptBeforeSub = true).invoke(GraphInput.args(emptyMap()), config("r"))

        assertContains(resumeError(app(childHasSaver = true)), "without a valid checkpoint")
        assertEquals(listOf("A"), ran)
    }
}
