package durable.testkit

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres
import org.postgresql.ds.PGSimpleDataSource
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

/** One throwaway Postgres server per test JVM, with a fresh database for each caller. */
object TestPostgres {
    private val server: EmbeddedPostgres by lazy {
        EmbeddedPostgres.builder()
            .setServerConfig("max_connections", "200")
            .start()
            .also { started -> Runtime.getRuntime().addShutdownHook(Thread { started.close() }) }
    }
    private val databases = AtomicInteger()

    /** The JDBC URL of a new, empty database. Other local processes can connect to it too. */
    fun newDatabaseUrl(): String {
        val name = "durable_${databases.incrementAndGet()}"
        server.postgresDatabase.connection.use { c -> c.createStatement().use { it.execute("CREATE DATABASE $name") } }
        return server.getJdbcUrl("postgres", name)
    }

    fun dataSource(url: String = newDatabaseUrl()): DataSource = PGSimpleDataSource().apply { setURL(url) }
}
