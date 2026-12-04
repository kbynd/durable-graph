package durable.spike.pgsaver

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.HistoryStore
import durable.Kind
import durable.NewEvent
import durable.postgres.PostgresHistoryStore
import durable.saver.EventLogCheckpointSaver
import org.bsc.langgraph4j.CompileConfig
import org.bsc.langgraph4j.CompiledGraph
import org.bsc.langgraph4j.GraphDefinition.END
import org.bsc.langgraph4j.GraphDefinition.START
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.StateGraph
import org.bsc.langgraph4j.action.AsyncNodeAction
import org.bsc.langgraph4j.checkpoint.BaseCheckpointSaver
import org.bsc.langgraph4j.checkpoint.PostgresSaver
import org.bsc.langgraph4j.checkpoint.PostgresSaverV2
import org.bsc.langgraph4j.serializer.std.ObjectStreamStateSerializer
import org.bsc.langgraph4j.state.AgentState
import org.bsc.langgraph4j.state.Channel
import org.bsc.langgraph4j.state.Channels
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.SQLException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

const val VISITS = "visits"
val NODES = listOf("A", "B", "C", "D")

val channels: Map<String, Channel<*>> = mapOf(VISITS to Channels.appender<String> { ArrayList() })

fun serializer() = ObjectStreamStateSerializer { data -> AgentState(data) }

fun config(runId: String): RunnableConfig = RunnableConfig.builder().threadId(runId).build()

fun oneIn(n: Int) = ThreadLocalRandom.current().nextInt(n) == 0

/** START -> A -> B -> C -> D -> END; [onCall] runs inside each node. */
fun graph(saver: BaseCheckpointSaver, onCall: (String) -> Unit): CompiledGraph<AgentState> {
    val g = StateGraph<AgentState>(channels, serializer())
    NODES.forEach { name ->
        g.addNode(name, AsyncNodeAction<AgentState> {
            onCall(name)
            CompletableFuture.completedFuture(mapOf<String, Any>(VISITS to listOf(name)))
        })
    }
    g.addEdge(START, "A").addEdge("A", "B").addEdge("B", "C").addEdge("C", "D").addEdge("D", END)
    return g.compile(CompileConfig.builder().checkpointSaver(saver).build())
}

/** A saver set up on the shared database, and what it takes to look at the result. */
interface Kit {
    val name: String

    /** One for each worker, as a runner would have. */
    fun saver(): BaseCheckpointSaver

    /** A worker takes a run over. True if it is already known to be finished. Ours fences; LangGraph4j's has nothing to call. */
    fun take(saver: BaseCheckpointSaver, runId: String, epoch: Long): Boolean

    /** The node of each checkpoint ever saved for the run, oldest first, released or not. */
    fun checkpoints(runId: String): List<String>

    /** How many separate lives the run has in the database: more than one means it was started again. */
    fun generations(runId: String): Int
}

class ChaosDataSource(private val ds: DataSource, private val failures: AtomicInteger, private val on: () -> Boolean) :
    DataSource by ds {
    private fun fail(): Nothing {
        failures.incrementAndGet()
        throw SQLException("chaos")
    }

    private fun chance(n: Int) = on() && oneIn(n)

    override fun getConnection(): Connection {
        if (chance(60)) fail()
        val real = ds.connection
        return Proxy.newProxyInstance(Connection::class.java.classLoader, arrayOf(Connection::class.java)) { _, m, args ->
            try {
                if (m.name == "commit") {
                    if (chance(25)) {
                        real.rollback()
                        fail()
                    }
                    val result = m.invoke(real)
                    if (chance(25)) fail()
                    result
                } else {
                    m.invoke(real, *(args ?: emptyArray()))
                }
            } catch (e: InvocationTargetException) {
                throw e.targetException
            }
        } as Connection
    }

    override fun getConnection(username: String?, password: String?): Connection = connection
}

/** LangGraph4j's own Postgres saver, version 1 or 2 (which also keeps release tags). */
class LangGraph4jKit(
    private val version: Int,
    private val plain: DataSource,
    private val workers: DataSource,
) : Kit {
    override val name = "langgraph4j PostgresSaver" + if (version == 2) "V2" else ""

    override fun toString() = name

    init {
        build(plain, create = true)
    }

    private fun build(ds: DataSource, create: Boolean): BaseCheckpointSaver = if (version == 2) {
        PostgresSaverV2.builder().datasource(ds).stateSerializer(serializer()).createTables(create).build()
    } else {
        PostgresSaver.builder().datasource(ds).stateSerializer(serializer()).createTables(create).build()
    }

    override fun saver(): BaseCheckpointSaver = build(workers, create = false)

    /**
     * Version 2 can say that a run was released, by its first release tag (a null version finds
     * nothing). Version 1 cannot: its `tag` is always empty, so a worker that finds no checkpoints
     * cannot tell a finished run from one never started.
     */
    override fun take(saver: BaseCheckpointSaver, runId: String, epoch: Long): Boolean =
        version == 2 && saver.tag(config(runId), 1).map { it.checkpoints().isNotEmpty() }.orElse(false)

    private fun <T> query(sql: String, runId: String, read: (java.sql.ResultSet) -> T): List<T> =
        plain.connection.use { c ->
            c.prepareStatement(sql).use { ps ->
                (1..ps.parameterMetaData.parameterCount).forEach { ps.setString(it, runId) }
                ps.executeQuery().use { rs -> generateSequence { if (rs.next()) read(rs) else null }.toList() }
            }
        }

    override fun checkpoints(runId: String): List<String> = query(
        if (version == 2) {
            "SELECT c.node_id FROM LG4JCheckpoint c WHERE c.thread_id IN (SELECT thread_id FROM LG4JThread WHERE thread_name = ? " +
                "UNION SELECT thread_id FROM LG4JThreadTag WHERE thread_name = ?) ORDER BY c.saved_at"
        } else {
            "SELECT c.node_id FROM LG4JCheckpoint c JOIN LG4JThread t ON c.thread_id = t.thread_id WHERE t.thread_name = ? ORDER BY c.saved_at"
        },
        runId,
    ) { it.getString(1) }

    override fun generations(runId: String): Int = query(
        if (version == 2) {
            "SELECT (SELECT COUNT(*) FROM LG4JThread WHERE thread_name = ?) + (SELECT COUNT(*) FROM LG4JThreadTag WHERE thread_name = ?)"
        } else {
            "SELECT COUNT(*) FROM LG4JThread WHERE thread_name = ?"
        },
        runId,
    ) { it.getInt(1) }.single()
}

/** Our saver, with the claim a runner makes. */
class OurKit(private val plain: DataSource, workersStore: (HistoryStore) -> HistoryStore) : Kit {
    override val name = "durable-graph saver"

    override fun toString() = name
    private val store = PostgresHistoryStore(plain).apply { migrate() }
    private val workers = workersStore(store)

    override fun saver(): BaseCheckpointSaver = EventLogCheckpointSaver(workers, serializer())

    @Suppress("UNCHECKED_CAST")
    override fun take(saver: BaseCheckpointSaver, runId: String, epoch: Long): Boolean {
        val ours = saver as EventLogCheckpointSaver<AgentState>
        ours.forget(runId)
        return ours.claim(runId, epoch, "worker").finished
    }

    /** Checkpoints saved after a release count as another life. */
    private fun kinds(runId: String) = store.read(runId).map { it.kind }

    override fun checkpoints(runId: String): List<String> =
        store.read(runId).filter { it.kind == Kind.CHECKPOINT_SAVED }.map { it.node.orEmpty() }

    override fun generations(runId: String): Int {
        var lives = 0
        var open = false
        for (kind in kinds(runId)) {
            when (kind) {
                Kind.CHECKPOINT_SAVED -> if (!open) { lives++; open = true }
                Kind.CHECKPOINTS_RELEASED -> open = false
                else -> Unit
            }
        }
        return lives
    }
}

/** Fails some appends, some after they were committed. */
class ChaosStore(private val log: HistoryStore, private val failures: AtomicInteger, private val on: () -> Boolean) :
    HistoryStore by log {
    private fun fail(): Nothing {
        failures.incrementAndGet()
        throw SQLException("chaos")
    }

    override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
        if (on() && oneIn(25)) fail()
        val next = log.append(runId, expectedNextSeq, events)
        if (on() && oneIn(25)) fail()
        return next
    }
}

fun pool(url: String) = HikariDataSource(
    HikariConfig().apply {
        dataSource = org.postgresql.ds.PGSimpleDataSource().apply { setURL(url) }
        maximumPoolSize = 12
        minimumIdle = 0
    },
)
