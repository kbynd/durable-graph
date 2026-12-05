package durable.testkit

import durable.ConversationRegistry
import durable.Subject
import java.time.Duration
import java.time.Instant
import java.util.concurrent.Callable
import java.util.concurrent.Executors
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

/** What every [ConversationRegistry] must do. */
abstract class ConversationRegistryContract {
    /** A registry with nothing in it. */
    protected abstract fun newRegistry(): ConversationRegistry

    private val registry by lazy { newRegistry() }

    private val start = Instant.parse("2030-01-01T00:00:00Z")
    private fun at(minutes: Long) = start + Duration.ofMinutes(minutes)

    private val ann = Subject.known("ann")
    private val visitor = Subject.anonymous("v1")

    private fun claim(now: Long, anonymous: Long? = null, known: Long? = null, limit: Int = 100, hold: Long = now) =
        registry.claimQuiet(at(now), anonymous?.let(::at), known?.let(::at), limit, at(hold)).map { it.logId }

    @Test
    fun `the first record stands`() {
        assertNull(registry.get("c"))
        val first = registry.register("c", ann, at(1))
        assertEquals(listOf("c", ann, at(1), at(1), false), first.run { listOf(logId, subject, startedAt, lastActiveAt, shared) })
        assertEquals(first, registry.register("c", visitor, at(9), shared = true))
        assertEquals(first, registry.get("c"))
        assertEquals(true, registry.register("s", ann, at(2), shared = true).shared)
    }

    @Test
    fun `times are kept to the millisecond, and ids as given`() {
        val odd = "adk/session/a%2F/ü 'quoted'/漢🚀"
        val kept = registry.register(odd, Subject.known("o'Brien ü"), start.plusNanos(1_999_999))
        assertEquals(start.plusMillis(1), kept.startedAt)
        assertEquals(kept, registry.get(odd))
        assertEquals(listOf(kept), registry.of(Subject.known("o'Brien ü")))
    }

    @Test
    fun `unstorable ids, blank subjects and subgraph logs are refused`() {
        assertFailsWith<IllegalArgumentException> { registry.register("a\u0000", ann, start) }
        assertFailsWith<IllegalArgumentException> { registry.register("c", Subject.known("a\u0000"), start) }
        assertFailsWith<IllegalArgumentException> { registry.register("r_subgraph_x", ann, start) }
        assertFailsWith<IllegalArgumentException> { Subject.anonymous(" ") }
    }

    @Test
    fun `a subject's conversations are found by kind and id, oldest first`() {
        registry.register("b", ann, at(2))
        registry.register("a", ann, at(3))
        registry.register("c", ann, at(1))
        registry.register("other", Subject.anonymous("ann"), at(1))
        assertEquals(listOf("c", "b", "a"), registry.of(ann).map { it.logId })
        assertEquals(listOf("other"), registry.of(Subject.anonymous("ann")).map { it.logId })
        assertEquals(emptyList(), registry.of(Subject.known("nobody")))
    }

    @Test
    fun `a visitor's conversations pass to the user they become`() {
        registry.register("a", visitor, at(1))
        registry.register("b", visitor, at(2))
        registry.register("c", Subject.anonymous("v2"), at(2))
        assertEquals(2, registry.reassign(visitor, ann))
        assertEquals(listOf("a", "b"), registry.of(ann).map { it.logId })
        assertEquals(emptyList(), registry.of(visitor))
        assertEquals(at(1), registry.get("a")!!.startedAt)
        assertEquals(0, registry.reassign(visitor, ann))
    }

    @Test
    fun `only conversations quiet since their kind's cutoff are claimed`() {
        registry.register("anon-old", visitor, at(1))
        registry.register("anon-new", visitor, at(20))
        registry.register("known-old", ann, at(2))
        assertEquals(emptyList(), claim(now = 100))
        assertEquals(listOf("anon-old"), claim(now = 100, anonymous = 10))
        assertEquals(listOf("known-old"), claim(now = 101, known = 10))
        assertEquals(listOf("anon-old", "known-old", "anon-new"), claim(now = 102, anonymous = 20, known = 2))
    }

    @Test
    fun `later activity moves the cutoff, earlier activity does not`() {
        registry.register("c", visitor, at(1))
        registry.active("c", at(30))
        registry.active("c", at(10))
        assertEquals(at(30), registry.get("c")!!.lastActiveAt)
        assertEquals(at(1), registry.get("c")!!.startedAt)
        assertEquals(emptyList(), claim(now = 100, anonymous = 29))
        assertEquals(listOf("c"), claim(now = 100, anonymous = 30))
        registry.active("unknown", at(1))
        assertNull(registry.get("unknown"))
    }

    @Test
    fun `a claim takes the longest quiet first and holds them`() {
        listOf("c" to 3L, "a" to 1L, "b" to 2L).forEach { (id, t) -> registry.register(id, visitor, at(t)) }
        assertEquals(listOf("a", "b"), claim(now = 10, anonymous = 5, limit = 2, hold = 20))
        assertEquals(listOf("c"), claim(now = 11, anonymous = 5, hold = 30))
        assertEquals(emptyList(), claim(now = 19, anonymous = 5))
        assertEquals(listOf("a", "b"), claim(now = 20, anonymous = 5, hold = 40))
        registry.hold("c", at(21))
        assertEquals(listOf("c"), claim(now = 21, anonymous = 5))
    }

    @Test
    fun `claims running at once take different conversations`() {
        repeat(200) { registry.register("c$it", visitor, at(1)) }
        val pool = Executors.newFixedThreadPool(8)
        try {
            val taken = pool.invokeAll(List(8) { Callable { claim(now = 10, anonymous = 5, limit = 60, hold = 100) } })
                .flatMap { it.get() }
            assertEquals(taken.size, taken.toSet().size)
            assertEquals(200, taken.toSet().size + claim(now = 11, anonymous = 5, limit = 200, hold = 100).size)
        } finally {
            pool.shutdownNow()
        }
    }

    @Test
    fun `a removed conversation is forgotten`() {
        registry.register("c", visitor, at(1))
        registry.remove("c")
        registry.remove("c")
        assertNull(registry.get("c"))
        assertEquals(emptyList(), claim(now = 10, anonymous = 5))
        assertEquals(ann, registry.register("c", ann, at(2)).subject)
    }

    private fun toArchive(now: Long, anonymous: Long? = null, known: Long? = null, limit: Int = 100, hold: Long = now) =
        registry.claimToArchive(at(now), anonymous?.let(::at), known?.let(::at), limit, at(hold)).map { it.logId }

    @Test
    fun `conversations to archive are quiet, not shared and not archived, longest quiet first`() {
        registry.register("old", ann, at(1))
        registry.register("older", ann, at(0))
        registry.register("new", ann, at(50))
        registry.register("shared", ann, at(0), shared = true)
        registry.register("visit", visitor, at(2))

        assertEquals(emptyList(), toArchive(100))
        assertEquals(listOf("older", "old"), toArchive(100, known = 10, hold = 200))
        assertEquals(listOf("visit"), toArchive(100, anonymous = 10, known = 10, hold = 100), "held ones are not taken again")
        registry.archived("older", at(100))
        assertEquals(listOf("old", "visit"), toArchive(300, anonymous = 10, known = 10), "an archived one is not offered")
        assertEquals(null, registry.get("old")?.archivedAt)
        assertEquals(at(100), registry.get("older")?.archivedAt)
    }

    @Test
    fun `an archived conversation is not offered for archiving again, and is still found for erasing`() {
        registry.register("c", ann, at(0))
        registry.archived("c", at(5))
        assertEquals(emptyList(), toArchive(1_000, known = 500))
        assertEquals(listOf("c"), claim(1_000, known = 500), "the erasing side still sees it")
    }

    @Test
    fun `holding for archiving does not hold for erasing, nor the other way`() {
        registry.register("c", ann, at(0))
        assertEquals(listOf("c"), toArchive(10, known = 5, hold = 100))
        assertEquals(listOf("c"), claim(10, known = 5, hold = 100))
        assertEquals(emptyList(), toArchive(20, known = 5))
        registry.holdArchive("c", at(0))
        assertEquals(listOf("c"), toArchive(20, known = 5))
    }

    @Test
    fun `activity brings a conversation back out of the archive's reach`() {
        registry.register("c", ann, at(0))
        registry.active("c", at(90))
        assertEquals(emptyList(), toArchive(100, known = 50))
    }
}
