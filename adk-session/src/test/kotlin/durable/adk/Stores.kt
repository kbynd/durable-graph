package durable.adk

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.HistoryStore
import durable.InMemoryHistoryStore
import durable.postgres.PostgresHistoryStore
import durable.testkit.TestPostgres

fun postgresStore(): HistoryStore {
    val pool = HikariDataSource(
        HikariConfig().apply {
            dataSource = TestPostgres.dataSource()
            maximumPoolSize = 5
            minimumIdle = 0
            idleTimeout = 10_000
        },
    )
    return PostgresHistoryStore(pool).apply { migrate() }
}

class InMemoryLogSessionServiceTest : LogSessionServiceContract() {
    override fun newStore(): HistoryStore = InMemoryHistoryStore()
}

class PostgresLogSessionServiceTest : LogSessionServiceContract() {
    override fun newStore() = postgresStore()
}

class InMemoryGraphWithAgentTest : GraphWithAgentContract() {
    override fun newStore(): HistoryStore = InMemoryHistoryStore()
}

class PostgresGraphWithAgentTest : GraphWithAgentContract() {
    override fun newStore() = postgresStore()
}
