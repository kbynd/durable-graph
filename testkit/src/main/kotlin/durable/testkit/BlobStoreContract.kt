package durable.testkit

import durable.BlobStore
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** What every [durable.BlobStore] must do. Extend it once per store. */
abstract class BlobStoreContract {
    /** A store with nothing in it. */
    protected abstract fun newStore(): BlobStore

    private val store by lazy { newStore() }

    private fun keys(prefix: String) = store.list(prefix).map { it.key }.toSet()

    @Test
    fun `what is put is got, whatever the bytes`() {
        val bytes = ByteArray(300_000) { (it * 31).toByte() }
        store.put("ab/cd/1", bytes)
        assertContentEquals(bytes, store.get("ab/cd/1"))
        store.put("ab/cd/e0", ByteArray(0))
        assertContentEquals(ByteArray(0), store.get("ab/cd/e0"))
    }

    @Test
    fun `a blob that was never put is null, and deleting it is harmless`() {
        assertNull(store.get("ab/ee"))
        store.delete("ab/ee")
    }

    @Test
    fun `putting again replaces, and delete removes`() {
        store.put("ab/1", byteArrayOf(1))
        store.put("ab/1", byteArrayOf(2, 3))
        assertContentEquals(byteArrayOf(2, 3), store.get("ab/1"))
        store.delete("ab/1")
        assertNull(store.get("ab/1"))
        store.delete("ab/1")
    }

    @Test
    fun `list gives the blobs under a prefix, with when they were written`() {
        val before = System.currentTimeMillis() - 5_000
        listOf("ab/c/1", "ab/c/2", "ab/d/1", "abc/1", "ff/1").forEach { store.put(it, byteArrayOf(1)) }

        assertEquals(setOf("ab/c/1", "ab/c/2", "ab/d/1"), keys("ab/"))
        assertEquals(setOf("ab/c/1", "ab/c/2"), keys("ab/c/"))
        assertEquals(setOf("ab/c/1", "ab/c/2", "ab/d/1", "abc/1"), keys("ab"))
        assertEquals(emptySet(), keys("ee/"))
        assertEquals(5, keys("").size)
        assertTrue(store.list("ff/").single().modifiedMillis in before..System.currentTimeMillis() + 5_000)
    }
}
