package durable

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals

// A -> (B, C) -> D : fan-out then fan-in
private val diamond = mapOf(START to listOf("A"), "A" to listOf("B", "C"), "B" to listOf("D"), "C" to listOf("D"))

class GraphDefTest {
    @Test
    fun `predecessors follow the declared edges`() {
        val g = GraphDef(diamond)
        assertEquals(setOf("A", "B", "C", "D"), g.nodes)
        assertEquals(listOf(START), g.preds["A"])
        assertEquals(listOf("B", "C"), g.preds["D"])
    }

    @Test
    fun `hash ignores declaration order and changes with the topology`() {
        val reordered = diamond.entries.reversed().associate { it.key to it.value.reversed() }
        assertEquals(GraphDef(diamond).hash, GraphDef(reordered).hash)
        assertNotEquals(GraphDef(diamond).hash, GraphDef(diamond - "C").hash)
    }
}
