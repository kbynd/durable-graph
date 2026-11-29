package durable.saver

import durable.InMemoryHistoryStore
import durable.postgres.PostgresHistoryStore
import durable.testkit.TestPostgres
import org.bsc.langgraph4j.GraphInput
import kotlin.test.Test
import kotlin.test.assertEquals

/** Plan step 2.3: a run saved in a version 1 database still resumes after migrating. */
class MigrationHydrationTest {
    @Test
    fun `a run saved before migrating resumes after it`() {
        val ds = TestPostgres.dataSource()
        // The table as it was before migrations were recorded.
        ds.connection.use { c ->
            c.createStatement().use {
                it.execute(
                    "CREATE TABLE workflow_events (run_id TEXT NOT NULL, seq BIGINT NOT NULL, kind TEXT NOT NULL, " +
                        "node TEXT, parents TEXT NOT NULL DEFAULT '', payload TEXT, " +
                        "conversational BOOLEAN NOT NULL DEFAULT FALSE, schema_version INT NOT NULL, " +
                        "ts_millis BIGINT NOT NULL, PRIMARY KEY (run_id, seq))",
                )
            }
        }
        // The store writes only to a migrated database, so the old rows go in directly.
        val old = InMemoryHistoryStore()
        diamond().compile(compileConfig(saver(old), interruptBefore = "D")).invoke(GraphInput.args(emptyMap()), config("r"))
        ds.connection.use { c ->
            c.prepareStatement(
                "INSERT INTO workflow_events (run_id, seq, kind, node, payload, schema_version, ts_millis) " +
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
            ).use { ps ->
                old.read("r").forEach {
                    listOf(it.runId, it.seq, it.kind.name, it.node, it.payload, it.schemaVersion, it.tsMillis)
                        .forEachIndexed { i, value -> ps.setObject(i + 1, value) }
                    ps.executeUpdate()
                }
            }
        }

        val migrated = PostgresHistoryStore(ds).apply { migrate() }
        val result = diamond().compile(compileConfig(saver(migrated), interruptBefore = "D"))
            .invoke(GraphInput.resume(), config("r")).get()

        assertEquals(listOf("A", "B", "C", "D"), result.visits())
    }
}
