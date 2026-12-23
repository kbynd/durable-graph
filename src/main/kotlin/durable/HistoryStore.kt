package durable

import java.util.concurrent.ThreadLocalRandom

/** Another writer appended first, or the caller's view of the log was stale. Reload and retry. */
public open class ConcurrencyException(message: String) : RuntimeException(message)

/**
 * Append-only log per run. Deliberately small so any backend (Postgres,
 * SQLite, DynamoDB, an ADK session service) can implement it.
 */
public interface HistoryStore {
    /** The seq the next appended event will get (0 for an empty run). */
    public fun nextSeq(runId: String): Long

    /**
     * Appends [events] at [expectedNextSeq], atomically and in order.
     * Throws [ConcurrencyException] if the log has moved on. Returns the new next seq.
     * Run ids, node names and payloads must pass [requireStorable].
     */
    public fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long

    /** Events with seq >= [fromSeq], oldest first. */
    public fun read(runId: String, fromSeq: Long = 0, limit: Int = Int.MAX_VALUE): List<WorkflowEvent>

    /** The newest event of [kind], or null. Used to find the latest checkpoint or snapshot. */
    public fun latest(runId: String, kind: Kind): WorkflowEvent?
}

/** A store that can say which runs it holds. */
public interface RunCatalog {
    /** Ids of runs with at least one event whose id starts with [prefix], sorted by code point. */
    public fun runIds(prefix: String): List<String>
}

/** A store that can read events without transferring their whole payloads. */
public interface HeadReading {
    /**
     * Every event of a run, oldest first, each with at most the first
     * [headLength] code points of its payload.
     */
    public fun readHeads(runId: String, headLength: Int): List<WorkflowEvent>
}

/**
 * Appends at wherever the log has got to, trying again if another writer gets
 * there first. Only for events that are correct whatever came before them: a
 * writer that decides what to write from what it read must use [HistoryStore.append].
 */
@InternalDurableApi public fun HistoryStore.appendRetrying(runId: String, events: List<NewEvent>, attempts: Int = 20): Long {
    var last: ConcurrencyException? = null
    repeat(attempts) { attempt ->
        try {
            return append(runId, nextSeq(runId), events)
        } catch (e: LogErasedException) {
            throw e
        } catch (e: LogArchivedException) {
            throw e
        } catch (e: ConcurrencyException) {
            last = e
            // Random, growing pause so that writers stop colliding.
            Thread.sleep(ThreadLocalRandom.current().nextLong(1 + minOf(attempt, 20).toLong()))
        }
    }
    throw ConcurrencyException("run $runId: no append succeeded in $attempts attempts (${last?.message})")
}

/**
 * Refuses text that databases cannot hold unchanged: the NUL character and
 * unpaired surrogates. Every store applies it, so code tested against one store
 * behaves the same on another.
 */
@InternalDurableApi public fun requireStorable(runId: String, events: List<NewEvent>) {
    fun check(text: String?, what: String) {
        if (text == null) return
        var i = 0
        while (i < text.length) {
            val c = text[i]
            val paired = c.isHighSurrogate() && i + 1 < text.length && text[i + 1].isLowSurrogate()
            require(c != '\u0000' && (!c.isSurrogate() || paired)) {
                "$what contains a NUL character or an unpaired surrogate at index $i"
            }
            i += if (paired) 2 else 1
        }
    }
    check(runId, "run id")
    events.forEach {
        check(it.node, "node name")
        check(it.payload, "payload")
    }
}
