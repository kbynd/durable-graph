package durable.runner

import java.io.File

/** A JVM running [mainClass], with its output kept in a file. */
class Child(mainClass: String, args: List<String>, jvmArgs: List<String> = emptyList()) {
    val output: File = File.createTempFile("child", ".log").apply { deleteOnExit() }
    val process: Process = ProcessBuilder(
        listOf(File(System.getProperty("java.home"), "bin/java").path) + jvmArgs +
            listOf("-cp", System.getProperty("java.class.path"), mainClass) + args,
    ).redirectErrorStream(true).redirectOutput(output).start()
}
