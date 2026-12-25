package trips

import kotlin.test.Test
import kotlin.test.assertEquals

/** What the stand-in model understands. A real model understands more; the graph's rules stay the same. */
class ScriptedModelTest {
    private val model = ScriptedModel(Providers().cities)
    private fun read(message: String, offered: String = "") = model.reading(message, offered)

    @Test
    fun `it reads the details of a trip`() {
        assertEquals(
            "intent=info; to=Lisbon; from=Amsterdam; departs=2027-05-10; nights=5; travellers=2; budget=3000; wants=beach,food",
            read("A trip to Lisbon from Amsterdam on 2027-05-10, 5 nights, 2 travellers, budget 3000. We like beach and food"),
        )
    }

    @Test
    fun `it reads a change, a pick, a question and a goodbye`() {
        assertEquals("intent=info; to=Prague", read("Prague instead of Rome"))
        assertEquals("intent=pick; picks=P1,P3", read("Please book P1 and P3", "P1=cheapest,P2=balanced,P3=fastest"))
        assertEquals("intent=pick; picks=P3", read("I'll take the fastest", "P1=cheapest,P2=balanced,P3=fastest"))
        assertEquals("intent=question", read("What is in P2?", "P1=cheapest,P2=balanced"))
        assertEquals("intent=leave", read("never mind"))
    }

    @Test
    fun `just a city answers what was asked`() {
        assertEquals("intent=info; from=Amsterdam", model.reading("Amsterdam", "", "To plan this I still need where you start from, how many nights."))
        assertEquals("intent=info; to=Amsterdam", model.reading("Amsterdam", "", "To plan this I still need where you want to go, where you start from."))
    }

    @Test
    fun `a line that is not in the format is an empty reading`() {
        assertEquals(emptyMap(), Interpreter.parse("I am sorry, I cannot help with that"))
        assertEquals(mapOf("intent" to "pick", "picks" to "P1"), Interpreter.parse("intent=pick; picks=P1"))
    }
}
