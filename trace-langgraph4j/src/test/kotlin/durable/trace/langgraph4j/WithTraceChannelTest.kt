package durable.trace.langgraph4j

import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig.node_async
import org.bsc.langgraph4j.hook.NodeHook
import org.bsc.langgraph4j.state.AgentState
import org.bsc.langgraph4j.state.Channel
import org.bsc.langgraph4j.state.Channels
import org.bsc.langgraph4j.withTraceChannel
import java.lang.reflect.Modifier
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertSame

class WithTraceChannelTest {
    private fun graph(vararg channels: Pair<String, Channel<*>>) =
        StateGraph<AgentState>(mapOf("words" to Channels.appender<String> { ArrayList() }, *channels)) { AgentState(it) }
            .addNode("a", node_async { _, _ -> mapOf("words" to listOf("a")) })
            .addNode("b", node_async { _, _ -> mapOf("words" to listOf("b")) })
            .addEdge(START, "a").addEdge("a", "b").addEdge("b", END)

    @Test
    fun `the copy runs as the graph would, traced, and the graph is unchanged`() {
        val graph = graph()
        val traced = graph.withTraceChannel().apply { addTracing() }
        val state = traced.compile().invoke(emptyMap()).get()
        assertEquals(listOf("a", "b"), state.value<List<String>>("words").get())
        assertEquals(listOf("a#0", "b#0"), state.trace().map { it.id })
        assertFalse(TRACE_KEY in graph.compile().invoke(emptyMap()).get().data())
    }

    @Test
    fun `a graph that has the channel is returned itself, hooks and all`() {
        val graph = graph(TRACE_KEY to traceChannel()).withInputMapper { it }
        assertSame(graph, graph.withTraceChannel())
    }

    @Test
    fun `a graph with hooks or mappers is refused, not stripped of them`() {
        val hook = NodeHook.WrapCall<AgentState> { _, state, config, action -> action.apply(state, config) }
        val hooked = listOf(
            graph().withInputMapper { it },
            graph().withOutputMapper { it },
            graph().addWrapCallNodeHook(hook),
            graph().addWrapCallNodeHook("a", hook),
            graph().addWrapCallEdgeHook { _, state, config, action -> action.apply(state, config) },
        )
        hooked.forEach {
            assertContains(assertFailsWith<IllegalArgumentException> { it.withTraceChannel() }.message!!, "TRACE_KEY")
        }
    }

    /** If a LangGraph4j upgrade fails this, see whether withTraceChannel must copy or refuse what was added. */
    @Test
    fun `a graph holds nothing that the copy does not know of`() {
        assertEquals(
            setOf("nodes", "edges", "nodeHooks", "edgeHooks", "inputMapper", "outputMapper", "schema", "stateSerializer"),
            StateGraph::class.java.declaredFields.filterNot { Modifier.isStatic(it.modifiers) }.map { it.name }.toSet(),
        )
    }
}
