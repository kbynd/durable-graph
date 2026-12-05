package durable.postgres

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.HistoryStore
import durable.Kind
import durable.NewEvent
import durable.appendRetrying
import durable.testkit.HistoryStoreContract
import durable.testkit.TestPostgres
import java.sql.Connection
import java.util.concurrent.Callable
import java.util.concurrent.Executors
import javax.sql.DataSource
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class PostgresHistoryStoreContractTest : HistoryStoreContract() {
    override fun newStore(): HistoryStore = PostgresHistoryStore(TestPostgres.dataSource()).apply { migrate() }
}

class OffloadedPostgresHistoryStoreContractTest : HistoryStoreContract() {
    override fun newStore(): HistoryStore = durable.BlobOffloadingStore(
        PostgresHistoryStore(TestPostgres.dataSource()).apply { migrate() }, durable.InMemoryBlobStore(), threshold = 1_000,
    )
}

class PostgresHistoryStoreTest {
    private val ds = TestPostgres.dataSource()
    private val store = PostgresHistoryStore(ds)

    private fun <T> query(sql: String, read: (java.sql.ResultSet) -> T): List<T> = ds.connection.use { c ->
        c.createStatement().use { st ->
            st.executeQuery(sql).use { rs -> generateSequence { if (rs.next()) read(rs) else null }.toList() }
        }
    }

    private fun execute(sql: String) = ds.connection.use { c -> c.createStatement().use { it.execute(sql) } }

    private fun versions() = query("SELECT version FROM durable_migrations ORDER BY version") { it.getInt(1) }

    /** The store writes only to a migrated database, so old data goes in directly. */
    private fun writeAsAnOlderLibraryDid() = execute(
        "INSERT INTO workflow_events (run_id, seq, kind, payload, schema_version, ts_millis) " +
            "VALUES ('old', 0, 'SIGNAL', 'kept', 1, 1)",
    )

    @Test
    fun `migrating an empty database applies every version once`() {
        repeat(2) { store.migrate() }

        assertEquals((1..PostgresSchema.version).toList(), versions())
    }

    @Test
    fun `processes migrating at the same time do not collide`() {
        val executor = Executors.newFixedThreadPool(8)
        try {
            executor.invokeAll((1..8).map { Callable { store.migrate() } }).forEach { it.get() }
        } finally {
            executor.shutdown()
        }

        assertEquals((1..PostgresSchema.version).toList(), versions())
    }

    @Test
    fun `a version 1 database is upgraded and its events still read`() {
        PostgresSchema.migrate(ds, upTo = 1)
        writeAsAnOlderLibraryDid()

        store.migrate()

        assertEquals((1..PostgresSchema.version).toList(), versions())
        assertEquals(listOf<String?>("kept"), store.read("old").map { it.payload })
    }

    @Test
    fun `a table made before migrations were recorded is adopted`() {
        PostgresSchema.migrate(ds, upTo = 1)
        writeAsAnOlderLibraryDid()
        execute("DROP TABLE durable_migrations")

        store.migrate()

        assertEquals(listOf<String?>("kept"), store.read("old").map { it.payload })
        assertEquals(1L, store.nextSeq("old"))
    }

    @Test
    fun `a database from a newer library is refused`() {
        store.migrate()
        execute("INSERT INTO durable_migrations (version) VALUES (${PostgresSchema.version + 1})")

        assertContains(assertFailsWith<IllegalStateException> { store.migrate() }.message!!, "newer")
    }

    @Test
    fun `a database that is not UTF-8 is refused`() {
        // SQL_ASCII counts bytes where heads must count characters.
        execute("CREATE DATABASE ascii ENCODING 'SQL_ASCII' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0")
        // The URL carries the user to connect as, so change only the database in it.
        val url = TestPostgres.newDatabaseUrl().replace(Regex("/durable_\\d+"), "/ascii")
        val ascii = PostgresHistoryStore(TestPostgres.dataSource(url))

        assertContains(assertFailsWith<IllegalStateException> { ascii.migrate() }.message!!, "UTF8")
    }

    @Test
    fun `an event from a newer library is refused with a clear message`() {
        store.migrate()
        store.append("r", 0, listOf(NewEvent(Kind.SIGNAL), NewEvent(Kind.SIGNAL)))
        execute("UPDATE workflow_events SET kind = 'FROM_THE_FUTURE' WHERE seq = 0")
        execute("UPDATE workflow_events SET schema_version = 99 WHERE seq = 1")

        for (from in 0L..1L) {
            assertContains(assertFailsWith<IllegalStateException> { store.read("r", from, 1) }.message!!, "newer version")
        }
    }

    @Test
    fun `fifty writers share a small pool and every connection comes back clean`() {
        store.migrate()
        val config = HikariConfig().apply {
            dataSource = ds
            maximumPoolSize = 5
        }
        HikariDataSource(config).use { pool ->
            val pooled = PostgresHistoryStore(CommitCheckingDataSource(pool))
            val executor = Executors.newFixedThreadPool(50)
            try {
                executor.invokeAll(
                    (1..50).map { n ->
                        Callable { pooled.appendRetrying("r", listOf(NewEvent(Kind.SIGNAL, payload = "$n")), attempts = 500) }
                    },
                ).forEach { it.get() }
            } finally {
                executor.shutdown()
            }

            assertEquals((1..50).map { "$it" }.toSet(), pooled.read("r").map { it.payload!! }.toSet())
            assertEquals(50, pooled.read("r").size)
            assertEquals(0, pool.hikariPoolMXBean.activeConnections)
        }
    }

    /** Fails if the store returns a connection with auto-commit left off. */
    private class CommitCheckingDataSource(private val pool: DataSource) : DataSource by pool {
        override fun getConnection(): Connection {
            val real = pool.connection
            return object : Connection by real {
                override fun close() {
                    check(real.autoCommit) { "connection returned inside a transaction" }
                    real.close()
                }
            }
        }
    }
}
