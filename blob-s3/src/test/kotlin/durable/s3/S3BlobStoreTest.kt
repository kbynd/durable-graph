package durable.s3

import durable.ArchivingStore
import durable.BlobOffloadingStore
import durable.BlobStore
import durable.InMemoryHistoryStore
import durable.Kind
import durable.NewEvent
import durable.testkit.BlobStoreContract
import software.amazon.awssdk.core.ResponseBytes
import software.amazon.awssdk.core.sync.RequestBody
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse
import software.amazon.awssdk.services.s3.model.GetObjectRequest
import software.amazon.awssdk.services.s3.model.GetObjectResponse
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response
import software.amazon.awssdk.services.s3.model.NoSuchKeyException
import software.amazon.awssdk.services.s3.model.PutObjectRequest
import software.amazon.awssdk.services.s3.model.PutObjectResponse
import software.amazon.awssdk.services.s3.model.S3Exception
import software.amazon.awssdk.services.s3.model.S3Object
import java.time.Instant
import java.util.TreeMap
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

/** In-process fake [S3Client] exercising real AWS SDK v2 request/response types and pagination. */
private class FakeS3Client(
    private val pageSize: Int = 2,
    private val notFoundAsGeneric404: Boolean = false,
) : S3Client {
    private class Stored(val bytes: ByteArray, val modified: Instant)

    private val buckets = HashMap<String, TreeMap<String, Stored>>()
    var failGetWith: S3Exception? = null

    override fun serviceName(): String = "s3"

    override fun close() {}

    override fun putObject(request: PutObjectRequest, body: RequestBody): PutObjectResponse {
        val bytes = body.contentStreamProvider().newStream().use { it.readAllBytes() }
        buckets.getOrPut(request.bucket()) { TreeMap() }[request.key()] = Stored(bytes, Instant.now())
        return PutObjectResponse.builder().build()
    }

    override fun getObjectAsBytes(request: GetObjectRequest): ResponseBytes<GetObjectResponse> {
        failGetWith?.let { throw it }
        val stored = buckets[request.bucket()]?.get(request.key())
        if (stored == null) {
            if (notFoundAsGeneric404) {
                throw S3Exception.builder().statusCode(404).message("Not Found").build()
            }
            throw NoSuchKeyException.builder().statusCode(404).message("NoSuchKey").build()
        }
        return ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), stored.bytes.copyOf())
    }

    override fun deleteObject(request: DeleteObjectRequest): DeleteObjectResponse {
        buckets[request.bucket()]?.remove(request.key())
        return DeleteObjectResponse.builder().build()
    }

    override fun listObjectsV2(request: ListObjectsV2Request): ListObjectsV2Response {
        val all = buckets[request.bucket()].orEmpty()
            .entries
            .filter { it.key.startsWith(request.prefix().orEmpty()) }
            .map { (k, v) -> S3Object.builder().key(k).lastModified(v.modified).size(v.bytes.size.toLong()).build() }
        val offset = request.continuationToken()?.toInt() ?: 0
        val slice = all.drop(offset).take(pageSize)
        val nextOffset = offset + slice.size
        val truncated = nextOffset < all.size
        return ListObjectsV2Response.builder()
            .contents(slice)
            .isTruncated(truncated)
            .nextContinuationToken(if (truncated) nextOffset.toString() else null)
            .build()
    }
}

class S3BlobStoreContractTest : BlobStoreContract() {
    override fun newStore(): BlobStore = S3BlobStore(FakeS3Client(pageSize = 2), bucket = "test-bucket")
}

class PrefixedS3BlobStoreContractTest : BlobStoreContract() {
    override fun newStore(): BlobStore = S3BlobStore(FakeS3Client(pageSize = 2), bucket = "test-bucket", prefix = "/durable/blobs/")
}

class S3BlobStoreTest {
    @Test
    fun `prefixes isolate two stores sharing one bucket`() {
        val s3 = FakeS3Client(pageSize = 2)
        val a = S3BlobStore(s3, "shared", "app-a")
        val b = S3BlobStore(s3, "shared", "app-b/")

        a.put("k/1", byteArrayOf(1))
        b.put("k/1", byteArrayOf(2))
        b.put("k/2", byteArrayOf(3))

        assertContentEquals(byteArrayOf(1), a.get("k/1"))
        assertContentEquals(byteArrayOf(2), b.get("k/1"))
        assertEquals(listOf("k/1"), a.list("").map { it.key })
        assertEquals(listOf("k/1", "k/2"), b.list("").map { it.key })
    }

    @Test
    fun `generic 404 returns null and other S3 errors are rethrown`() {
        val s3 = FakeS3Client(notFoundAsGeneric404 = true)
        val store = S3BlobStore(s3, "bucket")
        assertNull(store.get("missing"))

        s3.failGetWith = S3Exception.builder().statusCode(403).message("Access Denied").build() as S3Exception
        assertFailsWith<S3Exception> { store.get("forbidden") }
    }

    @Test
    fun `works under BlobOffloadingStore and ArchivingStore`() {
        val s3 = FakeS3Client(pageSize = 2)
        val log = InMemoryHistoryStore()
        val archive = ArchivingStore(log, S3BlobStore(s3, "bucket", "archives"))
        val store = BlobOffloadingStore(archive, S3BlobStore(s3, "bucket", "payloads"), threshold = 1_000)

        val big = "x".repeat(2_000)
        store.append("run-1", 0, listOf(NewEvent(Kind.CHECKPOINT_SAVED, payload = big)))
        assertEquals(big, store.read("run-1").single().payload)

        archive.archive("run-1")
        assertEquals(big, store.read("run-1").single().payload)

        store.erase("run-1")
        assertEquals(emptyList(), S3BlobStore(s3, "bucket", "payloads").list(""))
        assertEquals(emptyList(), S3BlobStore(s3, "bucket", "archives").list(""))
    }

    @Test
    fun `blank bucket or prefix is refused`() {
        val s3 = FakeS3Client()
        assertFailsWith<IllegalArgumentException> { S3BlobStore(s3, "  ") }
        assertFailsWith<IllegalArgumentException> { S3BlobStore(s3, "bucket", "   ") }
        assertFailsWith<IllegalArgumentException> { S3BlobStore(s3, "bucket", "///") }
    }
}
