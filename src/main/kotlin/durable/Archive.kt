package durable

import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.security.MessageDigest
import java.util.zip.GZIPInputStream
import java.util.zip.GZIPOutputStream

/** The log was moved to the archive: it can be read, and nothing more can be written to it. */
public class LogArchivedException(logId: String) : ConcurrencyException("log $logId was archived and is read-only")

/** A store that can swap a whole log for one marker, in one step. What [ArchivingStore] needs. */
public interface ArchivableStore : ErasableStore {
    /**
     * Replaces every event of [logId] itself, not its subgraphs', by [marker] at seq 0,
     * atomically, if the log is at [ifNextSeq] and not empty. Returns false if it is not.
     * Throws [LogErasedException] if the log was erased for ever. Appends that run at the same time
     * either come first, so that this returns false, or are rejected.
     */
    public fun collapse(logId: String, ifNextSeq: Long, marker: NewEvent): Boolean
}

/** What [ArchivingStore.archive] did to one log. */
public enum class ArchiveOutcome {
    ARCHIVED,

    /** It had been archived already. */
    ALREADY,

    /** It has no events. */
    EMPTY,

    /** It was written to in the meantime: not archived, and may be tried again. */
    CHANGED,
}

private const val ARCHIVE_MAGIC = "arch1\n"
private const val SUBGRAPH_MARK = "_subgraph_"

/** How a log's events are kept in the archive: gzip of a plain binary form, in one blob. */
internal object ArchiveCodec {
    private const val FORMAT = 1

    fun encode(runId: String, events: List<WorkflowEvent>): ByteArray {
        val bytes = ByteArrayOutputStream()
        DataOutputStream(GZIPOutputStream(bytes)).use { out ->
            out.writeInt(FORMAT)
            out.writeUTF(runId)
            out.writeInt(events.size)
            for (e in events) {
                out.writeLong(e.seq)
                out.writeUTF(e.kind.name)
                text(out, e.node)
                out.writeInt(e.parents.size)
                e.parents.forEach(out::writeLong)
                text(out, e.payload)
                out.writeBoolean(e.conversational)
                out.writeInt(e.schemaVersion)
                out.writeLong(e.tsMillis)
            }
        }
        return bytes.toByteArray()
    }

    fun decode(bytes: ByteArray): List<WorkflowEvent> = DataInputStream(GZIPInputStream(ByteArrayInputStream(bytes))).use { input ->
        check(input.readInt() == FORMAT) { "an archive written by a newer version of this library" }
        val runId = input.readUTF()
        List(input.readInt()) {
            val seq = input.readLong()
            val kind = input.readUTF()
            check(Kind.entries.any { it.name == kind }) { "run $runId #$seq was written by a newer version of this library (kind $kind)" }
            WorkflowEvent(
                runId = runId,
                seq = seq,
                kind = Kind.valueOf(kind),
                node = text(input),
                parents = List(input.readInt()) { input.readLong() },
                payload = text(input),
                conversational = input.readBoolean(),
                schemaVersion = input.readInt().also {
                    check(it <= SCHEMA_VERSION) { "run $runId #$seq was written by a newer version of this library (schema $it)" }
                },
                tsMillis = input.readLong(),
            )
        }
    }

    // writeUTF stops at 64 KB, and payloads are larger.
    private fun text(out: DataOutputStream, value: String?) {
        if (value == null) {
            out.writeInt(-1)
        } else {
            val bytes = value.toByteArray(Charsets.UTF_8)
            out.writeInt(bytes.size)
            out.write(bytes)
        }
    }

    private fun text(input: DataInputStream): String? {
        val size = input.readInt()
        if (size < 0) return null
        return String(input.readNBytes(size).also { check(it.size == size) { "the archive is cut short" } }, Charsets.UTF_8)
    }
}

/** An archived log's blob is not there. */
public class ArchiveMissingException(public val key: String) : RuntimeException("archive $key is missing")

/** An archived log's blob is not what was written. */
public class ArchiveCorruptException(public val key: String) : RuntimeException("archive $key is corrupt: its contents changed")

/**
 * Moves whole logs that are no longer in use out of the database, into a [BlobStore], and
 * leaves one small marker in each. A log that was archived reads as it did before:
 * [read], [latest], [readHeads] and [nextSeq] give what they gave, so that
 * [Cleanup] and anything that reads history keep working. It is slower, as the whole log is loaded.
 *
 * An archived log is **read-only for ever**: an append throws [LogArchivedException]. Archive
 * only logs whose run is over; [Archiver] chooses them. A run that was archived cannot be resumed.
 *
 * [archive] uploads first and swaps second. A crash between leaves an archive that nothing
 * refers to, which the next [archive] of the log replaces, and erasing the log removes.
 * Erasing a log erases its archive. Archives are named by hashes, so the blob store's key
 * names do not say whose they are. Backups of the blob store are not reached.
 *
 * Put this under [BlobOffloadingStore], not over it, so that the archive holds the references and
 * not the payloads. Every process that reads the log must read it through this store.
 */
public class ArchivingStore<S> @JvmOverloads constructor(
    private val log: S,
    private val blobs: BlobStore,
    /** How many archived logs are kept decoded in memory. */
    cacheSize: Int = 8,
    private val telemetry: Telemetry = Telemetry.NONE,
) : ErasableStore, RunCatalog, HeadReading where S : ArchivableStore, S : RunCatalog, S : HeadReading {
    init {
        require(cacheSize >= 0) { "cacheSize cannot be negative" }
    }

    private class Marker(val key: String, val sha256: String, val nextSeq: Long) {
        fun text() = "$ARCHIVE_MAGIC$key\n$sha256\n$nextSeq"
    }

    private val cache = object : LinkedHashMap<String, List<WorkflowEvent>>(16, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, List<WorkflowEvent>>) = size > cacheSize
    }

    private fun marker(runId: String): Marker? = log.read(runId, 0, 1).firstOrNull()?.let(::markerOf)

    private fun markerOf(event: WorkflowEvent): Marker? {
        if (event.kind != Kind.ARCHIVED) return null
        val fields = checkNotNull(event.payload) { "run ${event.runId} has an archive marker with nothing in it" }
            .removePrefix(ARCHIVE_MAGIC).split('\n')
        check(fields.size == 3) { "run ${event.runId} has a marker this version cannot read" }
        return Marker(fields[0], fields[1], fields[2].toLong())
    }

    private fun events(runId: String, marker: Marker): List<WorkflowEvent> {
        synchronized(cache) { cache[marker.key] }?.let { return it }
        val bytes = blobs.get(marker.key) ?: throw ArchiveMissingException(marker.key)
        if (sha256(bytes) != marker.sha256) throw ArchiveCorruptException(marker.key)
        val decoded = ArchiveCodec.decode(bytes)
        check(decoded.size.toLong() == marker.nextSeq && decoded.all { it.runId == runId }) {
            "archive ${marker.key} does not hold run $runId"
        }
        runCatching { telemetry.count(Metric.ARCHIVE_LOADS) }
        synchronized(cache) { cache[marker.key] = decoded }
        return decoded
    }

    override fun nextSeq(runId: String): Long {
        val n = log.nextSeq(runId)
        // Only a log of one event can be an archived one.
        return if (n == 1L) marker(runId)?.nextSeq ?: n else n
    }

    override fun runIds(prefix: String): List<String> = log.runIds(prefix)

    override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
        if (expectedNextSeq == 1L && marker(runId) != null) throw LogArchivedException(runId)
        try {
            return log.append(runId, expectedNextSeq, events)
        } catch (e: LogErasedException) {
            throw e
        } catch (e: ConcurrencyException) {
            // A writer that saw the log before it was archived expected a later seq than the marker's.
            if (marker(runId) != null) throw LogArchivedException(runId)
            throw e
        }
    }

    override fun read(runId: String, fromSeq: Long, limit: Int): List<WorkflowEvent> {
        val raw = log.read(runId, fromSeq, limit)
        val first = raw.firstOrNull()
        if (first != null && first.kind != Kind.ARCHIVED) return raw
        // Empty is the end of a log, or the part of an archived one that the marker is not.
        val marker = (first?.let(::markerOf) ?: if (fromSeq > 0) marker(runId) else null) ?: return raw
        return events(runId, marker).drop(fromSeq.toInt()).take(limit)
    }

    override fun latest(runId: String, kind: Kind): WorkflowEvent? {
        log.latest(runId, kind)?.let { return it }
        return marker(runId)?.let { events(runId, it).lastOrNull { e -> e.kind == kind } }
    }

    override fun readHeads(runId: String, headLength: Int): List<WorkflowEvent> {
        val raw = log.readHeads(runId, headLength)
        if (raw.size != 1 || raw[0].kind != Kind.ARCHIVED) return raw
        val marker = marker(runId) ?: return raw
        return events(runId, marker).map { e ->
            val payload = e.payload
            if (payload == null || payload.codePointCount(0, payload.length) <= headLength) {
                e
            } else {
                e.copy(payload = payload.substring(0, payload.offsetByCodePoints(0, headLength)))
            }
        }
    }

    /**
     * Moves [logId]'s events to the archive. Not its subgraphs': see [archiveRun]. With
     * [ifNextSeq], does nothing unless the log is still at that position.
     */
    @JvmOverloads
    public fun archive(logId: String, ifNextSeq: Long? = null): ArchiveOutcome {
        val position = log.nextSeq(logId)
        if (position == 0L) return ArchiveOutcome.EMPTY
        if (ifNextSeq != null && position != ifNextSeq) {
            // An archived log is at the position its marker says.
            return if (nextSeq(logId) == ifNextSeq && marker(logId) != null) ArchiveOutcome.ALREADY else ArchiveOutcome.CHANGED
        }
        val events = log.read(logId)
        if (events.first().kind == Kind.ARCHIVED) return ArchiveOutcome.ALREADY
        if (events.size.toLong() != position) return ArchiveOutcome.CHANGED
        val bytes = ArchiveCodec.encode(logId, events)
        // The same key every time, so that a repeat after a crash replaces the earlier upload.
        val key = archivePrefix(logId, wholeRun = false)
        blobs.put(key, bytes)
        val marker = Marker(key, sha256(bytes), position)
        val swapped = log.collapse(logId, position, NewEvent(Kind.ARCHIVED, payload = marker.text()))
        if (!swapped) return ArchiveOutcome.CHANGED
        synchronized(cache) { cache.remove(key) }
        runCatching { telemetry.count(Metric.LOGS_ARCHIVED) }
        return ArchiveOutcome.ARCHIVED
    }

    /**
     * Archives [runId] and its subgraphs' logs, the run's own last, so that a run cut short
     * is still found by its own log. Returns the outcome for the run's own log.
     */
    @JvmOverloads
    public fun archiveRun(runId: String, ifNextSeq: Long? = null): ArchiveOutcome {
        log.runIds(runId + SUBGRAPH_MARK).forEach { archive(it) }
        return archive(runId, ifNextSeq)
    }

    override fun erase(logId: String, forever: Boolean, ifNextSeq: Long?): Boolean {
        // Listed before the log goes, as for blobs of [BlobOffloadingStore].
        val doomed = blobs.list(archivePrefix(logId, wholeRun = logFamily(logId) == logId))
        // The caller's position is the log's as it reads, which for an archived log is not the marker's.
        val raw = if (ifNextSeq == null) null else if (nextSeq(logId) != ifNextSeq) return false else log.nextSeq(logId)
        if (!log.erase(logId, forever, raw)) return false
        doomed.forEach { blobs.delete(it.key) }
        synchronized(cache) { doomed.forEach { cache.remove(it.key) } }
        return true
    }

    private companion object {
        fun sha256(bytes: ByteArray) =
            MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) }

        fun hash(text: String) = sha256(text.toByteArray(Charsets.UTF_8))

        /** Where [logId]'s archive is, or with [wholeRun] where all of its run's are. */
        fun archivePrefix(logId: String, wholeRun: Boolean): String {
            val run = hash("archive:" + logFamily(logId)) + "/"
            return if (wholeRun) run else run + hash("log:$logId").take(32)
        }
    }
}
