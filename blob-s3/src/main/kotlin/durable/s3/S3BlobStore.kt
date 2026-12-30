package durable.s3

import durable.BlobInfo
import durable.BlobStore
import software.amazon.awssdk.core.sync.RequestBody
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest
import software.amazon.awssdk.services.s3.model.GetObjectRequest
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request
import software.amazon.awssdk.services.s3.model.NoSuchKeyException
import software.amazon.awssdk.services.s3.model.PutObjectRequest
import software.amazon.awssdk.services.s3.model.S3Exception

/**
 * A [BlobStore] backed by Amazon S3 or any S3-compatible object store (MinIO, Cloudflare R2,
 * GCS S3 interoperability), using the caller's AWS SDK v2 [S3Client].
 *
 * Pass [prefix] (such as `"durable/payloads"`) to keep blobs under one key prefix of a shared
 * bucket. Leading and trailing slashes on [prefix] are normalised.
 *
 * Note on erasure: [delete] removes the current object version. If bucket versioning or backups
 * are enabled, configure lifecycle expiration rules on the bucket to match your retention policy.
 */
public class S3BlobStore @JvmOverloads constructor(
    private val s3: S3Client,
    private val bucket: String,
    prefix: String = "",
) : BlobStore {
    private val basePrefix: String

    init {
        require(bucket.isNotBlank()) { "bucket cannot be blank" }
        val trimmed = prefix.trim('/')
        require(prefix.isEmpty() || trimmed.isNotBlank()) { "prefix cannot be blank" }
        basePrefix = if (trimmed.isEmpty()) "" else "$trimmed/"
    }

    private fun fullKey(key: String): String {
        require(key.isNotEmpty() && !key.startsWith("/")) { "blob key \"$key\" must be non-empty and not start with '/'" }
        return basePrefix + key
    }

    override fun put(key: String, bytes: ByteArray) {
        s3.putObject(
            PutObjectRequest.builder().bucket(bucket).key(fullKey(key)).build(),
            RequestBody.fromBytes(bytes),
        )
    }

    override fun get(key: String): ByteArray? = try {
        s3.getObjectAsBytes(GetObjectRequest.builder().bucket(bucket).key(fullKey(key)).build()).asByteArray()
    } catch (e: NoSuchKeyException) {
        null
    } catch (e: S3Exception) {
        if (e.statusCode() == 404) null else throw e
    }

    override fun delete(key: String) {
        s3.deleteObject(DeleteObjectRequest.builder().bucket(bucket).key(fullKey(key)).build())
    }

    override fun list(prefix: String): List<BlobInfo> {
        require(!prefix.startsWith("/")) { "blob prefix \"$prefix\" must not start with '/'" }
        val request = ListObjectsV2Request.builder().bucket(bucket).prefix(basePrefix + prefix).build()
        val result = ArrayList<BlobInfo>()
        for (page in s3.listObjectsV2Paginator(request)) {
            for (obj in page.contents()) {
                result += BlobInfo(obj.key().removePrefix(basePrefix), obj.lastModified().toEpochMilli())
            }
        }
        return result
    }
}
