package durable.spike

import org.bsc.langgraph4j.GraphInput
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.checkpoint.BaseCheckpointSaver
import org.bsc.langgraph4j.checkpoint.FileSystemSaver
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption.APPEND
import java.nio.file.StandardOpenOption.CREATE
import java.util.concurrent.Executors
import kotlin.system.exitProcess

const val KILLED = 42
const val RUN_ID = "run-1"

fun saverFor(kind: String, dir: Path): BaseCheckpointSaver = when (kind) {
    "library-file" -> FileSystemSaver(dir.resolve("checkpoints"), serializer())
    "event-log" -> EventLogSaver(FileHistoryStore(dir), serializer())
    else -> error("unknown saver $kind")
}

/**
 * Child process for the kill test.
 * args: dir saver (start|resume) parallelThreads (node to die in, or "-")
 */
fun main(args: Array<String>) {
    val (dirArg, saverKind, mode, threads, dieIn) = args
    val dir = Path.of(dirArg)
    val trail = dir.resolve("executed.txt")
    val pool = if (threads.toInt() > 0) Executors.newFixedThreadPool(threads.toInt()) else null

    val graph = diamond { name ->
        // When branches run concurrently, give the others time to finish before dying.
        if (name == dieIn) {
            if (pool != null) Thread.sleep(500)
            Runtime.getRuntime().halt(KILLED) // no shutdown hooks, no finally blocks
        }
        Files.writeString(trail, "$mode $name\n", CREATE, APPEND) // written once the node's work is done
    }.compile(compileConfig(saverFor(saverKind, dir)))

    val config = if (pool == null) {
        config(RUN_ID)
    } else {
        RunnableConfig.builder().threadId(RUN_ID).addParallelNodeExecutor("A", pool).build()
    }
    val input = if (mode == "resume") GraphInput.resume() else GraphInput.args(emptyMap())
    val result = graph.invoke(input, config).get()
    Files.writeString(dir.resolve("result.txt"), result.visits().joinToString(","))
    exitProcess(0)
}
