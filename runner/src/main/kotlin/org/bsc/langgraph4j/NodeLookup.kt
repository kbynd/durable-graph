// In LangGraph4j's package because the compiled nodes are package-private there, and no public
// method lists them with the ids it gives parallel groups and flattened subgraphs.
package org.bsc.langgraph4j

import durable.runner.EffectAction
import org.bsc.langgraph4j.node.ParallelNode

/** Whether this graph can go on to [nodeId], as saved in a checkpoint. */
internal fun CompiledGraph<*>.canGoTo(nodeId: String): Boolean = nodeId == GraphDefinition.END || nodeId in nodes

/**
 * The parallel groups of the graph, by the id a checkpoint saves for each, with the
 * ids of their branches. Not those inside flattened subgraphs, whose edges the graph
 * given to `compile` does not hold.
 */
internal fun CompiledGraph<*>.parallelGroups(): Map<String, List<String>> = stateGraph.edges.elements
    .filter { it.targets().size > 1 }
    .associate { edge ->
        ParallelNode.formatNodeId(edge.sourceId()) to edge.targets().mapNotNull { it.id() }
    }

/** The nodes made with `effect()` that nothing has wrapped, tracing included. */
internal fun CompiledGraph<*>.untracedEffects(): Set<String> = nodes.filterValues { it is EffectAction }.keys
