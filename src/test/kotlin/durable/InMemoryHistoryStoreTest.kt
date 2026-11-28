package durable

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class InMemoryHistoryStoreTest {
    @Test
    fun `second writer at a stale seq is rejected and the log is untouched`() {
        val store = InMemoryHistoryStore()
        store.append("r", 0, listOf(NewEvent(Kind.SIGNAL)))
        assertFailsWith<ConcurrencyException> {
            store.append("r", 0, listOf(NewEvent(Kind.SIGNAL)))
        }
        assertEquals(1L, store.nextSeq("r"))
    }
}
