package durable.spike

import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.hook.NodeHook
import org.bsc.langgraph4j.state.AgentState
import java.util.Collections
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFails

/** Plan step 1.2: can a hook see every node before, after and on error, without editing nodes? */
class NodeHooksTest {
    private val seen: MutableList<String> = Collections.synchronizedList(mutableListOf())

    private val wrap = NodeHook.WrapCall<AgentState> { id, state, config, action ->
        seen += "before $id"
        action.apply(state, config).whenComplete { update, error ->
            seen += if (error == null) "after $id ${update.keys}" else "error $id"
        }
    }

    private fun run(onRun: (String) -> Unit = {}) {
        val graph = diamond(onRun)
        graph.addWrapCallNodeHook(wrap)
        graph.compile().invoke(GraphInput.args(emptyMap()), config("r"))
    }

    @Test
    fun `a wrap hook sees what the run loop executes`() {
        run()
        seen.forEach(::println)
        assertEquals(
            listOf("before A", "before __PARALLEL__(A)", "before D"),
            seen.filter { it.startsWith("before") },
        )
    }

    @Test
    fun `a hook registered for a branch node is accepted but never called`() {
        val graph = diamond()
        graph.addWrapCallNodeHook("B", wrap)
        graph.compile().invoke(GraphInput.args(emptyMap()), config("r"))
        assertEquals(emptyList(), seen.toList())
    }

    @Test
    fun `wrapping the action at registration sees each branch`() {
        fun traced(name: String) = AsyncNodeActionWithConfig<AgentState> { state, config ->
            wrap.applyWrap(name, state, config, { s, _ -> node(name).apply(s) })
        }
        val g = StateGraph<AgentState>(channels, serializer())
        listOf("A", "B", "C", "D").forEach { g.addNode(it, traced(it)) }
        g.addEdge(START, "A").addEdge("A", "B").addEdge("A", "C")
        g.addEdge("B", "D").addEdge("C", "D").addEdge("D", END)
        g.compile().invoke(GraphInput.args(emptyMap()), config("r"))
        assertEquals(
            listOf("before A", "before B", "before C", "before D"),
            seen.filter { it.startsWith("before") },
        )
    }

    @Test
    fun `a wrap hook sees a failure`() {
        assertFails { run { if (it == "C") error("boom") } }
        seen.forEach(::println)
        assertEquals("error __PARALLEL__(A)", seen.last())
    }
}
