package durable

import java.security.MessageDigest

/** Pseudo-node every entry point hangs off. */
const val START = "__start__"

/**
 * The declared edges of a graph. LangGraph4j drives execution; this only
 * answers "what can come before this node" for the trace, and fingerprints the
 * topology so a run can later be refused against a changed graph.
 */
class GraphDef(val edges: Map<String, List<String>>) {
    val nodes: Set<String> = (edges.keys + edges.values.flatten()) - START

    /** node -> nodes with an edge into it (START included for entry nodes). */
    val preds: Map<String, List<String>> = buildMap {
        nodes.forEach { put(it, mutableListOf<String>()) }
        edges.forEach { (from, tos) -> tos.forEach { to -> (getValue(to) as MutableList<String>).add(from) } }
    }

    /** Independent of the order in which edges were declared. */
    val hash: String = MessageDigest.getInstance("SHA-256")
        .digest(edges.toSortedMap().map { (k, v) -> "$k>${v.sorted().joinToString(",")}" }.joinToString(";").toByteArray())
        .joinToString("") { "%02x".format(it) }
        .take(16)
}
