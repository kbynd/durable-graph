package durable.trace.langgraph4j

import durable.GraphDef
import durable.InternalDurableApi
import durable.START
import durable.trace.TraceStep
import durable.trace.TraceSteps
import durable.trace.TracedFailure
import org.bsc.langgraph4j.GraphDefinition
import org.bsc.langgraph4j.GraphInterruptException
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.action.InterruptibleAction
import org.bsc.langgraph4j.action.InterruptionMetadata
import org.bsc.langgraph4j.edge.Edge
import org.bsc.langgraph4j.node.Node
import org.bsc.langgraph4j.node.SubCompiledGraphNode
import org.bsc.langgraph4j.node.SubStateGraphNode
import org.bsc.langgraph4j.state.AgentState
import java.util.Optional
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException

private const val IDEMPOTENCY_KEY = "durable.idempotencyKey"

/**
 * The [TraceSteps.idempotencyKey] of the running step, in a node of a graph
 * traced with [addTracing]. Empty if the run has no thread id.
 */
public fun RunnableConfig.idempotencyKey(): Optional<String> = metadata(IDEMPOTENCY_KEY).map { it as String }

/** A copy of this config whose [idempotencyKey] is [key], for work that is not a traced node. */
@InternalDurableApi public fun RunnableConfig.withIdempotencyKey(key: String): RunnableConfig =
    RunnableConfig.builder(this).putMetadata(IDEMPOTENCY_KEY, key).build()

/**
 * Adds a trace to a graph without changing its nodes. Predecessors are read from
 * the graph's own edges, so there is nothing to declare twice.
 *
 * Call it after the last node and edge are added, before compiling; anything added
 * later is not traced until it is called again. The graph's schema must contain
 * `TRACE_KEY to traceChannel()`. Do not combine it with [traced].
 *
 * Flattened subgraphs are traced too, with stage names as LangGraph4j renames
 * their nodes (`<subgraph>-<node>`). The subgraph object itself is not changed.
 * Compiled and nested subgraphs are rejected.
 *
 * A failing node throws [TracedFailure] around its own exception. Failures in
 * edge conditions are not traced.
 *
 * Returns the edges it read.
 */
public fun <S : AgentState> StateGraph<S>.addTracing(): GraphDef {
    require(TRACE_KEY in channels()) { "The graph's schema needs TRACE_KEY to traceChannel()" }
    val (nodes, edges) = parts()
    val children = nodes.elements.filterIsInstance<SubStateGraphNode<S>>()
        .associate { it.id() to it.subGraph().parts() }
    nodes.elements.forEach { requireTraceable(it) }
    children.values.forEach { (childNodes, _) ->
        childNodes.elements.forEach {
            requireTraceable(it)
            require(it !is SubStateGraphNode<*>) { "Nested subgraph '${it.id()}' cannot be traced" }
        }
    }

    val def = readEdges(edges, children.mapValues { it.value.second })

    val traced = nodes.elements.map { node ->
        val child = children[node.id()]
        if (child == null) {
            tracedNode(node, node.id(), def)
        } else {
            // A copy, so that a subgraph object used elsewhere is not affected. LangGraph4j
            // takes only the nodes and edges from a subgraph it flattens.
            val subGraph = (node as SubStateGraphNode<S>).subGraph()
            val copy = StateGraph(subGraph.schema(), subGraph.stateSerializer())
            val (copyNodes, copyEdges) = copy.parts()
            copyNodes.elements.addAll(
                child.first.elements.map { tracedNode(it, node.formatId(it.id()), def) },
            )
            copyEdges.elements.addAll(child.second.elements)
            SubStateGraphNode(node.id(), copy)
        }
    }
    nodes.elements.clear()
    nodes.elements.addAll(traced)
    return def
}

private typealias Parts<S> = Pair<GraphDefinition.Nodes<S>, GraphDefinition.Edges<S>>

/** The graph's own node and edge collections: changing them changes the graph. */
private fun <S : AgentState> StateGraph<S>.parts(): Parts<S> =
    reduce<Parts<S>> { nodes, edges -> nodes to edges }

private fun requireTraceable(node: Node<*>) = require(node !is SubCompiledGraphNode<*>) {
    "Compiled subgraph '${node.id()}' cannot be traced: add the StateGraph instead of compiling it"
}

private fun Edge<*>.targetIds(): List<String> =
    targets().flatMap { t -> t.id()?.let { listOf(it) } ?: t.value().mappings().values }.distinct()

/** The edges as LangGraph4j will run them, with each flattened subgraph replaced by its nodes. */
private fun <S : AgentState> readEdges(
    edges: GraphDefinition.Edges<S>,
    children: Map<String, GraphDefinition.Edges<S>>,
): GraphDef {
    fun name(subgraph: String, node: String) = "$subgraph-$node"

    /** Nodes an edge into [id] leads to. */
    fun entries(id: String): List<String> = children[id]?.let { child ->
        child.elements.filter { it.sourceId() == GraphDefinition.START }
            .flatMap { it.targetIds() }
            .filter { it != GraphDefinition.END }
            .map { name(id, it) }
    } ?: listOf(id)

    /** Nodes an edge out of [id] comes from. */
    fun exits(id: String): List<String> = children[id]?.let { child ->
        child.elements.filter { it.sourceId() != GraphDefinition.START && GraphDefinition.END in it.targetIds() }
            .map { name(id, it.sourceId()) }
    } ?: listOf(id)

    val result = LinkedHashMap<String, LinkedHashSet<String>>()
    fun add(from: String, to: String) = result.getOrPut(from) { LinkedHashSet() }.add(to)

    for (edge in edges.elements) {
        val sources = if (edge.sourceId() == GraphDefinition.START) listOf(START) else exits(edge.sourceId())
        val targets = edge.targetIds().filter { it != GraphDefinition.END }.flatMap { entries(it) }
        sources.forEach { from -> targets.forEach { to -> add(from, to) } }
    }
    for ((id, child) in children) {
        for (edge in child.elements.filter { it.sourceId() != GraphDefinition.START }) {
            edge.targetIds().filter { it != GraphDefinition.END }
                .forEach { add(name(id, edge.sourceId()), name(id, it)) }
        }
    }
    return GraphDef(result.mapValues { it.value.toList() })
}

private class TracedNode<S : AgentState>(
    id: String,
    val original: Node.ActionFactory<S>,
    stage: String,
    preds: List<String>,
) : Node<S>(id, Node.ActionFactory<S> { config -> tracedAction(original.apply(config), stage, preds) })

private fun <S : AgentState> tracedNode(node: Node<S>, stage: String, def: GraphDef): Node<S> {
    // Tracing again starts from the original action, so calling addTracing twice is safe.
    val original = if (node is TracedNode<S>) node.original else node.actionFactory()
    return TracedNode(node.id(), original, stage, def.preds[stage].orEmpty())
}

private fun <S : AgentState> tracedAction(
    action: AsyncNodeActionWithConfig<S>,
    stage: String,
    preds: List<String>,
): AsyncNodeActionWithConfig<S> {
    val traced = AsyncNodeActionWithConfig<S> { state, config ->
        val next = TraceSteps.next(stage, preds, state.trace())
        val keyed = config.threadId()
            .map { config.withIdempotencyKey(TraceSteps.idempotencyKey(it, next.id)) }
            .orElse(config)
        val result = try {
            action.apply(state, keyed)
        } catch (e: Exception) {
            CompletableFuture.failedFuture(e)
        }
        result.handle { update, error -> update to error }.thenCompose { (update, error) ->
            if (error == null) {
                CompletableFuture.completedFuture(update + (TRACE_KEY to listOf(next)))
            } else {
                CompletableFuture.failedFuture(asFailure(error, next))
            }
        }
    }
    // LangGraph4j asks the action itself whether to interrupt, so that must survive wrapping.
    @Suppress("UNCHECKED_CAST")
    val interruptible = action as? InterruptibleAction<S> ?: return traced
    return object : AsyncNodeActionWithConfig<S> by traced, InterruptibleAction<S> {
        override fun interrupt(nodeId: String, state: S, config: RunnableConfig): Optional<InterruptionMetadata<S>> =
            interruptible.interrupt(nodeId, state, config)
    }
}

/** A failed step wraps the node's exception; an interrupt or a JVM error is not a failed step. */
private fun asFailure(error: Throwable, step: TraceStep): Throwable {
    val cause = if (error is CompletionException) error.cause ?: error else error
    if (cause !is Exception || GraphInterruptException.of(cause).isPresent) return cause
    return TracedFailure(step.copy(ok = false, note = cause.message), cause)
}
