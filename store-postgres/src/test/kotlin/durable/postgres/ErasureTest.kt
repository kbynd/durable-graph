package durable.postgres

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.ConversationRegistry
import durable.ErasableStore
import durable.InMemoryConversationRegistry
import durable.InMemoryHistoryStore
import durable.InMemoryRunQueue
import durable.testkit.CleanupContract
import durable.testkit.ConversationRegistryContract
import durable.testkit.ErasureContract
import durable.testkit.TestPostgres

private fun pool() = HikariDataSource(
    HikariConfig().apply {
        dataSource = TestPostgres.dataSource()
        maximumPoolSize = 10
        minimumIdle = 0
        idleTimeout = 10_000
    },
)

class InMemoryErasureTest : ErasureContract() {
    override fun newStore(): ErasableStore = InMemoryHistoryStore()
}

class PostgresErasureTest : ErasureContract() {
    override fun newStore(): ErasableStore = PostgresHistoryStore(pool()).apply { migrate() }
}

class OffloadedPostgresErasureTest : ErasureContract() {
    override fun newStore(): ErasableStore = durable.BlobOffloadingStore(
        PostgresHistoryStore(pool()).apply { migrate() }, durable.InMemoryBlobStore(), threshold = 1_000,
    )
}

class PostgresArchivableTest : durable.testkit.ArchivableContract() {
    override fun newStore() = PostgresHistoryStore(pool()).apply { migrate() }
}

class ArchivedPostgresHistoryStoreTest : durable.testkit.HistoryStoreContract() {
    override fun newStore(): durable.HistoryStore =
        durable.ArchivingStore(PostgresHistoryStore(pool()).apply { migrate() }, durable.InMemoryBlobStore())
}

class ArchivedPostgresErasureTest : ErasureContract() {
    override fun newStore(): ErasableStore =
        durable.ArchivingStore(PostgresHistoryStore(pool()).apply { migrate() }, durable.InMemoryBlobStore())
}

class PostgresArchiverTest : durable.testkit.ArchiverContract() {
    override fun newBackend(clock: () -> Long): Backend {
        val pool = pool()
        val log = PostgresHistoryStore(pool, clock).apply { migrate() }
        return Backend(log, PostgresConversationRegistry(pool), PostgresRunQueue(pool)) { durable.ArchivingStore(log, it) }
    }
}

class InMemoryConversationRegistryTest : ConversationRegistryContract() {
    override fun newRegistry(): ConversationRegistry = InMemoryConversationRegistry()
}

class PostgresConversationRegistryTest : ConversationRegistryContract() {
    override fun newRegistry(): ConversationRegistry = PostgresConversationRegistry(pool()).apply { migrate() }
}

class InMemoryCleanupTest : CleanupContract() {
    override fun newBackend(clock: () -> Long) =
        Backend(InMemoryHistoryStore(clock), InMemoryConversationRegistry(), InMemoryRunQueue(clock))
}

class PostgresCleanupTest : CleanupContract() {
    override fun newBackend(clock: () -> Long): Backend {
        val pool = pool()
        val store = PostgresHistoryStore(pool, clock).apply { migrate() }
        return Backend(store, PostgresConversationRegistry(pool), PostgresRunQueue(pool))
    }
}
