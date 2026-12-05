package durable.testkit

import durable.BlobStore
import durable.ErasableStore
import durable.FileBlobStore
import durable.HistoryStore
import durable.InMemoryBlobStore
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class InMemoryBlobStoreTest : BlobStoreContract() {
    override fun newStore(): BlobStore = InMemoryBlobStore()
}

class FileBlobStoreTest : BlobStoreContract() {
    override fun newStore(): BlobStore = FileBlobStore(Files.createTempDirectory("blobs"))

    @Test
    fun `a key cannot leave the directory`() {
        val store = newStore()
        for (bad in listOf("../x", "ab/../../x", "/abs", "ab//c", "AB/c", "ab/c\u0000")) {
            assertFailsWith<IllegalArgumentException>(bad) { store.put(bad, byteArrayOf(1)) }
            assertFailsWith<IllegalArgumentException>(bad) { store.get(bad) }
        }
    }

    @Test
    fun `no temporary file is left behind or listed`() {
        val dir = Files.createTempDirectory("blobs")
        val store = FileBlobStore(dir)
        store.put("ab/1", byteArrayOf(1))
        assertTrue(Files.walk(dir).use { w -> w.filter { Files.isRegularFile(it) }.allMatch { it.fileName.toString() == "1" } })
        Files.write(dir.resolve("ab/put-stray.tmp"), byteArrayOf(9))
        assertTrue(store.list("").map { it.key } == listOf("ab/1"))
    }
}

class OffloadedHistoryStoreTest : HistoryStoreContract() {
    override fun newStore(): HistoryStore =
        durable.BlobOffloadingStore(durable.InMemoryHistoryStore(), InMemoryBlobStore(), threshold = 1_000)
}

class OffloadedErasureTest : ErasureContract() {
    override fun newStore(): ErasableStore =
        durable.BlobOffloadingStore(durable.InMemoryHistoryStore(), InMemoryBlobStore(), threshold = 1_000)
}

class InMemoryArchivableTest : ArchivableContract() {
    override fun newStore() = durable.InMemoryHistoryStore()
}

class ArchivedHistoryStoreTest : HistoryStoreContract() {
    override fun newStore(): HistoryStore = durable.ArchivingStore(durable.InMemoryHistoryStore(), InMemoryBlobStore())
}

class ArchivedErasureTest : ErasureContract() {
    override fun newStore(): ErasableStore = durable.ArchivingStore(durable.InMemoryHistoryStore(), InMemoryBlobStore())
}

class InMemoryArchiverTest : ArchiverContract() {
    override fun newBackend(clock: () -> Long): Backend {
        val log = durable.InMemoryHistoryStore(clock)
        return Backend(log, durable.InMemoryConversationRegistry(), durable.InMemoryRunQueue(clock)) {
            durable.ArchivingStore(log, it)
        }
    }
}
