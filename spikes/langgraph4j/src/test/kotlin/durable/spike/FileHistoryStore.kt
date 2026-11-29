package durable.spike

import durable.ConcurrencyException
import durable.HistoryStore
import durable.Kind
import durable.NewEvent
import durable.SCHEMA_VERSION
import durable.WorkflowEvent
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption.APPEND
import java.nio.file.StandardOpenOption.CREATE
import java.util.Base64

/** Test only: lets a log outlive a killed process. One writing process at a time. */
class FileHistoryStore(private val dir: Path) : HistoryStore {
    private fun file(runId: String) = dir.resolve("$runId.log")

    private fun all(runId: String): List<WorkflowEvent> {
        val f = file(runId)
        if (!Files.exists(f)) return emptyList()
        return Files.readAllLines(f).mapIndexed { i, line ->
            val (kind, node, payload) = line.split("\t")
            WorkflowEvent(runId, i.toLong(), Kind.valueOf(kind), text(node), emptyList(), text(payload), false, SCHEMA_VERSION, 0)
        }
    }

    private fun field(s: String?) = s?.let { "+" + Base64.getEncoder().encodeToString(it.toByteArray()) } ?: "-"
    private fun text(s: String) = if (s == "-") null else String(Base64.getDecoder().decode(s.drop(1)))

    override fun nextSeq(runId: String) = all(runId).size.toLong()

    @Synchronized
    override fun append(runId: String, expectedNextSeq: Long, events: List<NewEvent>): Long {
        if (nextSeq(runId) != expectedNextSeq) throw ConcurrencyException("run $runId: stale seq $expectedNextSeq")
        val lines = events.joinToString("") { "${it.kind.name}\t${field(it.node)}\t${field(it.payload)}\n" }
        Files.writeString(file(runId), lines, CREATE, APPEND)
        return expectedNextSeq + events.size
    }

    override fun read(runId: String, fromSeq: Long, limit: Int) = all(runId).drop(fromSeq.toInt()).take(limit)

    override fun latest(runId: String, kind: Kind) = all(runId).lastOrNull { it.kind == kind }
}
