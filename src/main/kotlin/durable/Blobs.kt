package durable

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.util.concurrent.ConcurrentHashMap
import java.util.stream.Collectors

/** One stored blob: its key and when it was last written. */
public class BlobInfo(public val key: String, public val modifiedMillis: Long) {
    override fun equals(other: Any?): Boolean = other is BlobInfo &&
        key == other.key &&
        modifiedMillis == other.modifiedMillis

    override fun hashCode(): Int = java.util.Objects.hash(key, modifiedMillis)

    override fun toString(): String = "BlobInfo(key=$key, modifiedMillis=$modifiedMillis)"
}

/**
 * Somewhere to keep large payloads, such as S3, a shared disk or a database's
 * large-object store. Deliberately small so any of them can implement it.
 *
 * Keys are made by [BlobOffloadingStore]: only the characters `0-9`, `a-f`, `-`
 * and `/`, in segments. An implementation may refuse others.
 */
public interface BlobStore {
    /** Stores [bytes] under [key], replacing what was there. Durable once it returns. */
    public fun put(key: String, bytes: ByteArray)

    /** What [key] holds, or null if nothing does. */
    public fun get(key: String): ByteArray?

    /** Removes [key]. Does nothing if there is none. */
    public fun delete(key: String)

    /** Every blob whose key starts with [prefix], in any order. */
    public fun list(prefix: String): List<BlobInfo>
}

/** For tests and single-process use. */
public class InMemoryBlobStore(private val clock: () -> Long = System::currentTimeMillis) : BlobStore {
    private class Blob(val bytes: ByteArray, val modifiedMillis: Long)

    private val blobs = ConcurrentHashMap<String, Blob>()

    override fun put(key: String, bytes: ByteArray) {
        blobs[key] = Blob(bytes.copyOf(), clock())
    }

    override fun get(key: String): ByteArray? = blobs[key]?.bytes?.copyOf()

    override fun delete(key: String) {
        blobs.remove(key)
    }

    override fun list(prefix: String): List<BlobInfo> =
        blobs.entries.filter { it.key.startsWith(prefix) }.map { BlobInfo(it.key, it.value.modifiedMillis) }
}

/**
 * Keeps each blob as a file under [directory], which every process that shares
 * the store must see, such as a network disk. A blob is written to a temporary
 * file, flushed and then renamed, so a reader sees all of it or none.
 */
public class FileBlobStore(directory: Path) : BlobStore {
    private val root: Path = directory.toAbsolutePath().normalize().also { Files.createDirectories(it) }

    private fun path(key: String): Path {
        require(key.isNotEmpty() && key.all { it in '0'..'9' || it in 'a'..'f' || it == '-' || it == '/' }) {
            "blob key $key has characters a file name should not be made of"
        }
        require(key.split('/').none { it.isEmpty() }) { "blob key $key has an empty segment" }
        return root.resolve(key).normalize().also { require(it.startsWith(root)) { "blob key $key leaves the directory" } }
    }

    override fun put(key: String, bytes: ByteArray) {
        val target = path(key)
        Files.createDirectories(target.parent)
        val temporary = Files.createTempFile(target.parent, "put-", TEMPORARY)
        try {
            // Flushed to disk before the rename makes it visible.
            FileChannel.open(temporary, StandardOpenOption.WRITE).use { channel ->
                channel.write(ByteBuffer.wrap(bytes))
                channel.force(true)
            }
            try {
                Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
            } catch (e: AtomicMoveNotSupportedException) {
                throw IOException("the file system cannot rename atomically; use another BlobStore", e)
            }
        } finally {
            Files.deleteIfExists(temporary)
        }
    }

    override fun get(key: String): ByteArray? = try {
        Files.readAllBytes(path(key))
    } catch (e: NoSuchFileException) {
        null
    }

    override fun delete(key: String) {
        Files.deleteIfExists(path(key))
    }

    override fun list(prefix: String): List<BlobInfo> {
        require(prefix.all { it in '0'..'9' || it in 'a'..'f' || it == '-' || it == '/' }) { "blob prefix $prefix is not a key prefix" }
        // Start in the deepest directory the prefix names; the rest of it is matched by name.
        val base = root.resolve(prefix.substringBeforeLast('/', "")).normalize()
        if (!base.startsWith(root) || !Files.isDirectory(base)) return emptyList()
        Files.walk(base).use { walk ->
            return walk.filter { Files.isRegularFile(it) && !it.fileName.toString().endsWith(TEMPORARY) }
                .map { BlobInfo(root.relativize(it).joinToString("/"), Files.getLastModifiedTime(it).toMillis()) }
                .filter { it.key.startsWith(prefix) }
                .collect(Collectors.toList())
        }
    }

    private companion object {
        const val TEMPORARY = ".tmp"
    }
}
