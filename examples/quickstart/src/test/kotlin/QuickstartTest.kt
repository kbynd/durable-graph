import durable.testkit.TestPostgres
import java.io.File
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals

class QuickstartTest {
    private val repo = File(System.getProperty("repo"))

    @Test
    fun `killed while it pays, it goes on with the same key`() {
        val url = TestPostgres.newDatabaseUrl()
        val first = quickstart(url, killAt = "paying")
        assertEquals(listOf("submitted: true", "paying, key refund-1/pay#0"), first)
        assertEquals(
            listOf("submitted: false", "paying, key refund-1/pay#0", "done: receipt for refund-1/pay#0"),
            quickstart(url),
        )
        // Once it is done, running it again pays nothing.
        assertEquals(listOf("submitted: false", "done: receipt for refund-1/pay#0"), quickstart(url))
    }

    @Test
    fun `the README shows the program as it is`() {
        val source = repo.resolve("examples/quickstart/src/main/kotlin/Quickstart.kt").readText()
        assertContains(repo.resolve("README.md").readText(), "```kotlin\n$source```\n")
    }
}
