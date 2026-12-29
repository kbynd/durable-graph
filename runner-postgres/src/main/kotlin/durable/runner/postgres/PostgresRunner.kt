package durable.runner.postgres

import durable.postgres.PostgresHistoryStore
import durable.postgres.PostgresRunQueue
import durable.runner.Runner
import durable.runner.RunnerSettings
import durable.saver.EventLogCheckpointSaver
import durable.trace.langgraph4j.addTracing
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.GraphStateException
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.serializer.StateSerializer
import org.bsc.langgraph4j.state.AgentState
import org.bsc.langgraph4j.withTraceChannel
import javax.sql.DataSource

/** The settings of a [Runner], and those of what [postgresRunner] makes around it. */
public class PostgresRunnerSettings<S : AgentState> : RunnerSettings<S>() {
    /** The nodes a run pauses before, until [Runner.signal], [Runner.wake] or a timer sends it on. */
    public var interruptBefore: Set<String> = emptySet()

    /** The nodes a run pauses after. */
    public var interruptAfter: Set<String> = emptySet()

    /** The name of the graph's queue. Two graphs in one database need a queue each. Null, the default, is the unnamed one. */
    public var queue: String? = null

    /** Whether to create or upgrade the tables first. Turn it off if the database user may not, and migrate separately. */
    public var migrate: Boolean = true

    /** Classes of your own that the state holds: see [EventLogCheckpointSaver]. */
    public var allowedStateClasses: List<String> = emptyList()

    /** How often a checkpoint is stored whole. 0, the default, is always: see [EventLogCheckpointSaver]. */
    public var snapshotEvery: Int = 0
}

/** Builds an uncompiled [StateGraph] given its [EventLogCheckpointSaver]. */
public fun interface GraphFactory<S : AgentState> {
    @Throws(GraphStateException::class)
    public fun build(saver: EventLogCheckpointSaver<S>): StateGraph<S>
}

/**
 * A [Runner] for a graph, with its log and queue in the Postgres database [db]. It creates the
 * tables, traces the graph and compiles it:
 *
 * ```kotlin
 * val runner = postgresRunner(db, serializer) { saver -> refundGraph(saver) }
 * runner.start()
 * runner.submit("refund-1", mapOf("amount" to 120))
 * val state = runner.await("refund-1", Duration.ofMinutes(1))
 * ```
 *
 * [graph] returns the graph **before** `compile`, and is given the saver, which
 * [effect][durable.runner.effect] nodes need. Its schema need not have the trace channel. The
 * runner is not started: a process that only submits runs and waits for them never starts it.
 *
 * Use a connection pool for [db]: every write takes a connection. For compiled subgraphs, or
 * anything else this has no setting for, make the saver and the [Runner] yourself; both work on
 * the same database.
 */
@JvmOverloads
@Throws(GraphStateException::class)
public fun <S : AgentState> postgresRunner(
    db: DataSource,
    serializer: StateSerializer<S>,
    settings: PostgresRunnerSettings<S> = PostgresRunnerSettings(),
    graph: GraphFactory<S>,
): Runner<S> {
    val store = PostgresHistoryStore(db, telemetry = settings.telemetry)
    val queue = settings.queue?.let { PostgresRunQueue(db, it) } ?: PostgresRunQueue(db)
    val saver = EventLogCheckpointSaver(
        store,
        serializer,
        snapshotEvery = settings.snapshotEvery,
        allowedStateClasses = settings.allowedStateClasses,
    )
    val traced = graph.build(saver).withTraceChannel().apply { addTracing() }
    val compiled = traced.compile(
        CompileConfig.builder()
            .checkpointSaver(saver)
            .interruptsBefore(settings.interruptBefore)
            .interruptsAfter(settings.interruptAfter)
            .build(),
    )
    // After the graph, so that a mistake in it is found without a database.
    if (settings.migrate) store.migrate()
    return Runner(compiled, saver, store, queue, settings)
}
