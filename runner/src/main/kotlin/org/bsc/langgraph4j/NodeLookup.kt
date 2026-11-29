// In LangGraph4j's package because the compiled nodes are package-private there, and no public
// method lists them with the ids it gives parallel groups and flattened subgraphs.
package org.bsc.langgraph4j

/** Whether this graph can go on to [nodeId], as saved in a checkpoint. */
internal fun CompiledGraph<*>.canGoTo(nodeId: String): Boolean = nodeId == GraphDefinition.END || nodeId in nodes
