package durable

import java.security.MessageDigest

/** Pseudo-node every entry point hangs off. */
public const val START: String = "__start__"

/**
 * The declared edges of a graph. LangGraph4j drives execution; this only
 * answers "what can come before this node" for the trace, and fingerprints the
 * topology.
 */
public class GraphDef(public val edges: Map<String, List<String>>) {
    public val nodes: Set<String> = (edges.keys + edges.values.flatten()) - START

    /** node -> nodes with an edge into it (START included for entry nodes). */
    public val preds: Map<String, List<String>> = buildMap {
        nodes.forEach { put(it, mutableListOf<String>()) }
        edges.forEach { (from, tos) -> tos.forEach { to -> (getValue(to) as MutableList<String>).add(from) } }
    }

    /** Independent of the order in which edges were declared. */
    public val hash: String = MessageDigest.getInstance("SHA-256")
        .digest(edges.toSortedMap().map { (k, v) -> "$k>${v.sorted().joinToString(",")}" }.joinToString(";").toByteArray())
        .joinToString("") { "%02x".format(it) }
        .take(16)
}
