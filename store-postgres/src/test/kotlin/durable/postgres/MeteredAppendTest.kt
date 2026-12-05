package durable.postgres

import durable.ConcurrencyException
import durable.HistoryStore
import durable.InMemoryHistoryStore
import durable.Kind
import durable.LogErasedException
import durable.Metric
import durable.NewEvent
import durable.Telemetry
import durable.testkit.RecordingTelemetry
import durable.testkit.TestPostgres
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** What every store reports about its appends. */
abstract class MeteredAppendContract {
    protected val telemetry = RecordingTelemetry()
    protected abstract fun store(telemetry: Telemetry): HistoryStore
    protected abstract fun erase(store: HistoryStore, runId: String)


    private val store by lazy { store(telemetry) }

    @Test
    fun `appends are counted and timed by the kind they start with, and a rejected one is a conflict`() {
        store.append("r", 0, listOf(NewEvent(Kind.RUN_SUBMITTED)))
        store.append("r", 1, listOf(NewEvent(Kind.CHECKPOINT_SAVED), NewEvent(Kind.RUN_WOKEN)))
        assertFailsWith<ConcurrencyException> { store.append("r", 1, listOf(NewEvent(Kind.CHECKPOINT_SAVED))) }

        assertEquals(1, telemetry.count(Metric.APPENDS, mapOf("kind" to "run_submitted")))
        assertEquals(2, telemetry.count(Metric.APPENDS, mapOf("kind" to "checkpoint_saved")), "the rejected one too")
        assertEquals(1, telemetry.count(Metric.APPEND_CONFLICTS, mapOf("kind" to "checkpoint_saved")))
        assertEquals(1, telemetry.total(Metric.APPEND_CONFLICTS))
        assertEquals(3, telemetry.values(Metric.APPEND_TIME).size)
        assertTrue(telemetry.values(Metric.APPEND_TIME).all { it >= 0 })
    }

    @Test
    fun `an erased log is not a conflict`() {
        store.append("r", 0, listOf(NewEvent(Kind.RUN_SUBMITTED)))
        erase(store, "r")
        assertFailsWith<LogErasedException> { store.append("r", 0, listOf(NewEvent(Kind.RUN_SUBMITTED))) }
        assertEquals(0, telemetry.total(Metric.APPEND_CONFLICTS))
        assertEquals(2, telemetry.total(Metric.APPENDS))
    }

    @Test
    fun `a telemetry that throws does not fail the append`() {
        val broken = object : Telemetry {
            override fun count(name: String, attributes: Map<String, String>, by: Long) = error("broken")
            override fun record(name: String, value: Double, attributes: Map<String, String>) = error("broken")
        }
        val s = store(broken)
        assertEquals(1, s.append("r", 0, listOf(NewEvent(Kind.RUN_SUBMITTED))))
        assertFailsWith<ConcurrencyException> { s.append("r", 0, listOf(NewEvent(Kind.RUN_SUBMITTED))) }
    }
}

class InMemoryMeteredAppendTest : MeteredAppendContract() {
    override fun store(telemetry: Telemetry): HistoryStore = InMemoryHistoryStore(telemetry = telemetry)
    override fun erase(store: HistoryStore, runId: String) {
        (store as InMemoryHistoryStore).erase(runId, forever = true)
    }
}

class PostgresMeteredAppendTest : MeteredAppendContract() {
    private val url = TestPostgres.newDatabaseUrl()
    override fun store(telemetry: Telemetry): HistoryStore =
        PostgresHistoryStore(TestPostgres.dataSource(url), telemetry = telemetry).apply { migrate() }
    override fun erase(store: HistoryStore, runId: String) {
        (store as PostgresHistoryStore).erase(runId, forever = true)
    }
}
