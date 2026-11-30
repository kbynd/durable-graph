package durable.context

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.ErasableStore
import durable.InMemoryHistoryStore
import durable.postgres.PostgresHistoryStore
import durable.testkit.TestPostgres

class InMemoryUserContextTest : UserContextContract() {
    override fun newStore(): ErasableStore = InMemoryHistoryStore()
}

class PostgresUserContextTest : UserContextContract() {
    override fun newStore(): ErasableStore {
        val pool = HikariDataSource(
            HikariConfig().apply {
                dataSource = TestPostgres.dataSource()
                maximumPoolSize = 10
                minimumIdle = 0
                idleTimeout = 10_000
            },
        )
        return PostgresHistoryStore(pool).apply { migrate() }
    }
}
