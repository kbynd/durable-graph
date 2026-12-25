import io.zonky.test.db.postgres.embedded.EmbeddedPostgres

/** Runs the quickstart on a throwaway Postgres, kills it while it pays, and runs it again. */
fun main() {
    EmbeddedPostgres.start().use { postgres ->
        val url = postgres.getJdbcUrl("postgres", "postgres")
        println("--- first process, killed while it pays")
        quickstart(url, killAt = "paying")
        println("--- second process")
        quickstart(url)
    }
}

/** Runs the quickstart in a process of its own, killed at the first line that starts with [killAt], and returns what it printed. */
fun quickstart(url: String, killAt: String? = null): List<String> {
    val java = ProcessHandle.current().info().command().get()
    val process = ProcessBuilder(java, "-cp", System.getProperty("java.class.path"), "QuickstartKt", url)
        .redirectErrorStream(true)
        .start()
    val printed = mutableListOf<String>()
    try {
        for (line in process.inputStream.bufferedReader().lineSequence()) {
            println(line)
            printed += line
            // Leaving the loop kills it.
            if (killAt != null && line.startsWith(killAt)) return printed
        }
        check(killAt == null) { "it ended before it printed '$killAt'" }
        check(process.waitFor() == 0) { "it failed, with exit code ${process.exitValue()}" }
        return printed
    } finally {
        // Gone before the next one starts. Does nothing to a process that has ended.
        process.destroyForcibly().waitFor()
    }
}
