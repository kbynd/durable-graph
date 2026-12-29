package durable

/**
 * Where the library reports what it does. Every method does nothing unless
 * overridden, so an implementation need only take what it keeps, and methods
 * can be added later. Calls come from any thread, and must be quick and not throw:
 * exceptions are ignored.
 *
 * Names are in [Metric]; the `otel` module adapts this to OpenTelemetry.
 */
public interface Telemetry {
    /** Adds [by] to the counter [name]. */
    public fun count(name: String, attributes: Map<String, String> = emptyMap(), by: Long = 1) {}

    /** Records one value of the distribution [name]. For times, in milliseconds. */
    public fun record(name: String, value: Double, attributes: Map<String, String> = emptyMap()) {}

    /**
     * Reports the current value of [name] whenever the implementation samples it.
     * Registered once, by the code that can read it; [read] may be slow, since
     * implementations call it only now and then, and may throw.
     */
    public fun gauge(name: String, read: () -> Double) {}

    /** Starts a span, which its caller must [Span.end]. */
    public fun startSpan(name: String, attributes: Map<String, String> = emptyMap()): Span = Span.NONE

    public companion object {
        @JvmField public val NONE: Telemetry = object : Telemetry {}
    }
}

/** One piece of work in time. Not thread safe: one thread uses it at a time. */
public interface Span {
    public fun set(key: String, value: String) {}

    /** Marks the span as failed with [cause]. */
    public fun fail(cause: Throwable) {}

    public fun end() {}

    public companion object {
        @JvmField public val NONE: Span = object : Span {}
    }
}

/** What the library reports, and in what unit. */
public object Metric {
    /** Counter: appends to a run's log that were tried. Attribute `kind`: the first event's kind. */
    public const val APPENDS: String = "durable.appends"

    /** Counter: appends rejected because the log had moved on. Same attributes. Over [APPENDS] is the conflict rate. */
    public const val APPEND_CONFLICTS: String = "durable.append.conflicts"

    /** Distribution, ms: how long an append took, those rejected included. Same attributes: `kind=checkpoint_saved` is a save. */
    public const val APPEND_TIME: String = "durable.append.time"

    /**
     * Distribution, ms: how long a run waited between being due and being claimed.
     * Time a run is held back on purpose, by a retry delay, a timer or a hand-back, is not counted.
     */
    public const val CLAIM_DELAY: String = "durable.claim.delay"

    /** Counter: runs claimed. */
    public const val CLAIMS: String = "durable.claims"

    /**
     * Distribution, ms: how long rebuilding a run from its log took, from reading its latest checkpoint
     * to having claimed it. Nothing of the graph's own work is in it.
     */
    public const val RESUME_TIME: String = "durable.resume.time"

    /** Gauge: runs due and not claimed. Every runner reports the whole queue's: take the largest, not the sum. */
    public const val BACKLOG: String = "durable.backlog"

    /** Gauge, ms: how long the longest waiting of those has been due. */
    public const val BACKLOG_AGE: String = "durable.backlog.age"

    /** Counter: runs a worker was done with. Attribute `status`. */
    public const val RUNS_FINISHED: String = "durable.runs.finished"

    /** Distribution: events in a run's log when it ended. How the log grows. */
    public const val LOG_EVENTS: String = "durable.log.events"

    /** Counter: node failures that put a run back to be tried again. */
    public const val RETRIES: String = "durable.retries"

    /** Counter: runs a worker stopped on without finishing: another has them, or the database failed. */
    public const val ABANDONED: String = "durable.abandoned"

    /** Counter: runs left for a runner whose graph has the node they go on at. */
    public const val HANDED_BACK: String = "durable.handed_back"

    /** Counter: destructive work whose outcome is unknown and waits for a person. Worth an alert. */
    public const val EFFECTS_UNKNOWN: String = "durable.effects.unknown"

    /** Counter: payloads kept in blob storage, not in the log. */
    public const val BLOBS_OFFLOADED: String = "durable.blobs.offloaded"

    /** Distribution, bytes: the size of each payload kept in blob storage. */
    public const val BLOB_BYTES: String = "durable.blob.bytes"

    /** Counter: logs moved to the archive. */
    public const val LOGS_ARCHIVED: String = "durable.logs.archived"

    /** Counter: reads that had to load an archived log. A high rate means archived conversations are in use. */
    public const val ARCHIVE_LOADS: String = "durable.archive.loads"

    /** A span: one worker's hold on one run, from claim to finish. Attributes `run.id`, `epoch`, `attempt`, `status`. */
    public const val RUN_SPAN: String = "durable.run"

    /** The unit of each name that has one, for adapters. */
    @JvmField public val units: Map<String, String> = mapOf(
        APPEND_TIME to "ms",
        CLAIM_DELAY to "ms",
        RESUME_TIME to "ms",
        BACKLOG_AGE to "ms",
        BLOB_BYTES to "By",
    )
}

/**
 * Times an append for [telemetry]. For a [HistoryStore] to wrap its own: [events]
 * is what it was given and [append] does the write, returning the new next seq.
 * A [ConcurrencyException] is counted as a conflict, unless the log was erased.
 */
@InternalDurableApi public inline fun metered(telemetry: Telemetry, events: List<NewEvent>, append: () -> Long): Long {
    if (telemetry === Telemetry.NONE) return append()
    val attributes = mapOf("kind" to (events.firstOrNull()?.kind?.name?.lowercase() ?: "none"))
    val start = System.nanoTime()
    try {
        return append()
    } catch (e: ConcurrencyException) {
        if (e !is LogErasedException) runCatching { telemetry.count(Metric.APPEND_CONFLICTS, attributes) }
        throw e
    } finally {
        runCatching {
            telemetry.count(Metric.APPENDS, attributes)
            telemetry.record(Metric.APPEND_TIME, (System.nanoTime() - start) / 1e6, attributes)
        }
    }
}
