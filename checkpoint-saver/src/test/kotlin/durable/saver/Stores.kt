package durable.saver

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.HistoryStore
import durable.InMemoryHistoryStore
import durable.postgres.PostgresHistoryStore
import durable.testkit.TestPostgres

/** A Postgres store in a database of its own, through a small connection pool. */
fun postgresStore(url: String = TestPostgres.newDatabaseUrl()): HistoryStore {
    val pool = HikariDataSource(
        HikariConfig().apply {
            dataSource = TestPostgres.dataSource(url)
            maximumPoolSize = 5
            minimumIdle = 0
            idleTimeout = 10_000
        },
    )
    return PostgresHistoryStore(pool).apply { migrate() }
}

class InMemoryCheckpointSaverTest : CheckpointSaverContract() {
    override fun newStore(): HistoryStore = InMemoryHistoryStore()
}

class PostgresCheckpointSaverTest : CheckpointSaverContract() {
    override fun newStore() = postgresStore()
}

class InMemorySubgraphResumeTest : SubgraphResumeContract() {
    override fun newStore(): HistoryStore = InMemoryHistoryStore()
}

class PostgresSubgraphResumeTest : SubgraphResumeContract() {
    override fun newStore() = postgresStore()
}

class InMemoryResultReuseTest : ResultReuseContract() {
    override fun newStore(): HistoryStore = InMemoryHistoryStore()
}

class PostgresResultReuseTest : ResultReuseContract() {
    override fun newStore() = postgresStore()
}

class InMemoryLazyHydrationTest : LazyHydrationContract() {
    override fun newStore(): HistoryStore = InMemoryHistoryStore()
}

class PostgresLazyHydrationTest : LazyHydrationContract() {
    override fun newStore() = postgresStore()
}
