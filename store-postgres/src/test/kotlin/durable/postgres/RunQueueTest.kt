package durable.postgres

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.InMemoryRunQueue
import durable.RunQueue
import durable.RunStatus
import durable.testkit.RunQueueContract
import durable.testkit.TestPostgres
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class InMemoryRunQueueTest : RunQueueContract() {
    override fun newQueue(): RunQueue = InMemoryRunQueue()
}

class PostgresRunQueueTest : RunQueueContract() {
    override fun newQueue(): RunQueue = PostgresRunQueue(newPool()).apply { migrate() }

    private fun newPool(): HikariDataSource =
        HikariDataSource(
            HikariConfig().apply {
                dataSource = TestPostgres.dataSource()
                maximumPoolSize = 5
                minimumIdle = 0
                idleTimeout = 10_000
            },
        )

    @Test
    fun `queues in one database give out only their own runs, and know each other's by id`() {
        val pool = newPool()
        val cases = PostgresRunQueue(pool).apply { migrate() }
        val chats = PostgresRunQueue(pool, "chats")
        assertTrue(cases.submit("case"))
        assertTrue(chats.submit("chat-1"))
        assertTrue(chats.submit("chat-2"))
        assertFalse(cases.submit("chat-1"), "a run id is one run, whatever the queue")

        assertEquals(1, cases.backlog().due)
        assertEquals(2, chats.backlog().due)
        assertEquals(mapOf(RunStatus.RUNNABLE to 1), cases.counts())
        assertEquals(mapOf(RunStatus.RUNNABLE to 2), chats.counts())
        assertEquals(listOf("case"), cases.list(RunStatus.RUNNABLE).map { it.runId })
        assertEquals(listOf("chat-1", "chat-2"), chats.list(RunStatus.RUNNABLE).map { it.runId })
        assertEquals(listOf("case"), cases.claim("a", 60_000, 10).map { it.runId })
        assertEquals(setOf("chat-1", "chat-2"), chats.claim("b", 60_000, 10).map { it.runId }.toSet())
        assertEquals(RunStatus.RUNNING, cases.get("chat-1")?.status, "so that one cleanup can look after both")
        assertTrue(cases.remove("chat-1"))
    }
}
