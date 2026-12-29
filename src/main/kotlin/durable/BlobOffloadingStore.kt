package durable

import java.security.MessageDigest
import java.time.Duration
import java.util.UUID

/** A payload's blob is not there. It was erased or removed, or the blob store lost it. */
public class BlobMissingException(public val key: String) : RuntimeException("blob $key is missing")

/** A payload's blob is not what was written. */
public class BlobCorruptException(public val key: String, why: String) : RuntimeException("blob $key is corrupt: $why")

/**
 * Keeps payloads of [threshold] characters or more in a [BlobStore], and a short
 * reference to each in the log, so that the log's rows stay small. Everything
 * that reads the log through this store sees the whole payload again.
 *
 * A write uploads its blobs first and appends second. A crash between the two
 * leaves a blob nothing refers to, never a reference to nothing: [removeOrphans]
 * clears them. An append rejected for a conflict removes its own blobs.
 *
 * A reference holds the first [HEAD] characters of the payload, so a reader that
 * wants only the head ([HeadReading]) fetches no blob.
 *
 * Erasing a log erases its blobs: they are kept under a hash of the run's id, so
 * the blob store's key names do not say whose they are. Back-ups of the blob store,
 * and versions its provider keeps, are not reached.
 *
 * Wrap the store before giving it to savers, runners and [Cleanup]; use one
 * [threshold] for every process that shares the log, or none of them reads it
 * wrongly but a node may be given a larger payload than it expected.
 */
public class BlobOffloadingStore<S> @JvmOverloads constructor(
    private val log: S,
    private val blobs: BlobStore,
    /** Payloads at least this long, in characters, are offloaded. At least [MIN_THRESHOLD]. */
    private val threshold: Int,
    private val clock: () -> Long = System::currentTimeMillis,
    private val telemetry: Telemetry = Telemetry.NONE,
) : ErasableStore, RunCatalog, HeadReading where S : ErasableStore, S : RunCatalog {
    /** For Java callers supplying [telemetry] with the system clock. */
    public constructor(log: S, blobs: BlobStore, threshold: Int, telemetry: Telemetry) :
        this(log, blobs, threshold, System::currentTimeMillis, telemetry)
    init {
        require(threshold >= MIN_THRESHOLD) {
            "threshold $threshold is too small: a reference holds $HEAD characters of the payload, so it must be at least $MIN_THRESHOLD"
        }
    }

    override fun nextSeq(runId: String): Long = log.nextSeq(runId)

    override fun runIds(prefix: String): List<String> = log.runIds(prefix)

    override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
        requireStorable(runId, events)
        val uploaded = ArrayList<String>()
        val stored = try {
            events.map { event ->
                val payload = event.payload
                // A payload that looks like a reference is offloaded too, so that none is mistaken for one.
                if (payload == null || payload.length < threshold && !payload.startsWith(MAGIC)) {
                    event
                } else {
                    val key = prefixOf(runId) + UUID.randomUUID()
                    val bytes = payload.toByteArray(Charsets.UTF_8)
                    blobs.put(key, bytes)
                    uploaded += key
                    runCatching {
                        telemetry.count(Metric.BLOBS_OFFLOADED)
                        telemetry.record(Metric.BLOB_BYTES, bytes.size.toDouble())
                    }
                    event.copy(payload = Reference(key, sha256(bytes), head(payload)).text())
                }
            }
        } catch (e: Exception) {
            // Nothing was appended.
            discard(uploaded)
            throw e
        }
        try {
            return log.append(runId, expectedNextSeq, stored)
        } catch (e: ConcurrencyException) {
            // Known not to be written: the blobs are not wanted. For any other failure the append may have
            // committed, so the blobs stay: a reference to nothing is worse than a blob nothing refers to.
            discard(uploaded)
            throw e
        }
    }

    override fun read(runId: String, fromSeq: Long, limit: Int): List<WorkflowEvent> =
        log.read(runId, fromSeq, limit).map(::whole)

    override fun latest(runId: String, kind: Kind): WorkflowEvent? = log.latest(runId, kind)?.let(::whole)

    /**
     * Reads the log's own rows, which are small, and cuts them: a blob is fetched
     * only for a head longer than the reference holds.
     */
    override fun readHeads(runId: String, headLength: Int): List<WorkflowEvent> = log.read(runId).map { event ->
        val payload = event.payload ?: return@map event
        val reference = Reference.parse(payload)
        val full = if (reference == null) payload else if (headLength <= HEAD) reference.head else fetch(reference)
        event.copy(payload = cut(full, headLength))
    }

    override fun erase(logId: String, forever: Boolean, ifNextSeq: Long?): Boolean {
        // Listed before the log goes, so that blobs of writes made after it are not taken with it.
        val doomed = blobs.list(erasurePrefix(logId))
        if (!log.erase(logId, forever, ifNextSeq)) return false
        // If this throws, erasing again lists what is left and finishes.
        doomed.forEach { blobs.delete(it.key) }
        return true
    }

    /**
     * Removes the blobs of [runId] and its subgraphs that no event refers to and that are at
     * least [olderThan] old, such as those left by a writer that stopped between upload and
     * append. [olderThan] must be longer than any append takes. Returns how many were removed.
     */
    public fun removeOrphans(runId: String, olderThan: Duration): Int {
        val family = logFamily(runId)
        val referenced = HashSet<String>()
        (listOf(family) + log.runIds(family + SUBGRAPH_MARK)).forEach { id ->
            log.read(id).forEach { e -> e.payload?.let(Reference::parse)?.let { referenced += it.key } }
        }
        val cutoff = clock() - olderThan.toMillis()
        val orphans = blobs.list(familyPrefix(family)).filter { it.key !in referenced && it.modifiedMillis <= cutoff }
        orphans.forEach { blobs.delete(it.key) }
        return orphans.size
    }

    private fun whole(event: WorkflowEvent): WorkflowEvent {
        val reference = event.payload?.let(Reference::parse) ?: return event
        return event.copy(payload = fetch(reference))
    }

    private fun fetch(reference: Reference): String {
        val bytes = blobs.get(reference.key) ?: throw BlobMissingException(reference.key)
        if (sha256(bytes) != reference.sha256) throw BlobCorruptException(reference.key, "its contents changed")
        return String(bytes, Charsets.UTF_8)
    }

    private fun discard(keys: List<String>) = keys.forEach { runCatching { blobs.delete(it) } }

    private class Reference(val key: String, val sha256: String, val head: String) {
        fun text() = "$MAGIC$key\n$sha256\n$head"

        companion object {
            fun parse(payload: String): Reference? {
                if (!payload.startsWith(MAGIC)) return null
                val fields = payload.substring(MAGIC.length).split('\n', limit = 3)
                if (fields.size != 3) return null
                return Reference(fields[0], fields[1], fields[2])
            }
        }
    }

    public companion object {
        /** How much of a payload its reference holds, in code points. The checkpoint saver reads this much of each event. */
        internal const val HEAD = 300

        /** A reference is about [HEAD] characters and a key, so a payload shorter than this gains nothing. */
        public const val MIN_THRESHOLD: Int = 1_000

        private const val MAGIC = "blob1\n"
        private const val SUBGRAPH_MARK = "_subgraph_"

        private fun sha256(bytes: ByteArray) =
            MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) }

        private fun hash(text: String) = sha256(text.toByteArray(Charsets.UTF_8))

        private fun head(payload: String) = cut(payload, HEAD)

        private fun cut(payload: String, codePoints: Int): String =
            if (payload.codePointCount(0, payload.length) <= codePoints) {
                payload
            } else {
                payload.substring(0, payload.offsetByCodePoints(0, codePoints))
            }

        /** Every blob of a run and its subgraphs. */
        private fun familyPrefix(family: String) = hash("blob:$family") + "/"

        /** The blobs of one log. */
        private fun prefixOf(logId: String) = familyPrefix(logFamily(logId)) + hash("log:$logId").take(32) + "/"

        /** What erasing [logId] takes: its whole run if it is one, else just its own log's. */
        private fun erasurePrefix(logId: String) =
            if (logFamily(logId) == logId) familyPrefix(logId) else prefixOf(logId)
    }
}
