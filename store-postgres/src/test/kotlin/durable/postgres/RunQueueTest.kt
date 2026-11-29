package durable.postgres

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.InMemoryRunQueue
import durable.RunQueue
import durable.testkit.RunQueueContract
import durable.testkit.TestPostgres

class InMemoryRunQueueTest : RunQueueContract() {
    override fun newQueue(): RunQueue = InMemoryRunQueue()
}

class PostgresRunQueueTest : RunQueueContract() {
    override fun newQueue(): RunQueue {
        val pool = HikariDataSource(
            HikariConfig().apply {
                dataSource = TestPostgres.dataSource()
                maximumPoolSize = 5
                minimumIdle = 0
                idleTimeout = 10_000
            },
        )
        return PostgresRunQueue(pool).apply { migrate() }
    }
}
