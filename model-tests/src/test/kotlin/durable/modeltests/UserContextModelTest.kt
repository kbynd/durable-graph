package durable.modeltests

import com.google.adk.agents.LlmAgent
import com.google.adk.apps.App
import com.google.adk.runner.Runner
import com.google.adk.summarizer.EventsCompactionConfig
import com.google.adk.summarizer.LlmEventSummarizer
import com.google.genai.types.Content
import com.google.genai.types.Part
import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import durable.adk.LogSessionService
import durable.postgres.PostgresHistoryStore
import durable.testkit.TestPostgres
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable
import java.util.Optional
import java.util.concurrent.ConcurrentHashMap
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertTrue

private const val APP = "shop"

/** Made-up facts: a value before and after a change, and a question that asks for it. */
private class Fact(val key: String, val label: String, val before: String, val after: String, val question: String)

private val FACTS = listOf(
    Fact("city", "delivery city", "Pune", "Nagpur", "Which city will my parcel be delivered to?"),
    Fact("name", "name", "Meera", "Farida", "What is my name?"),
    Fact("plan", "subscription plan", "Bronze", "Platinum", "Which subscription plan am I on?"),
    Fact("colour", "favourite colour", "green", "purple", "What is my favourite colour?"),
    Fact("pickup", "pickup point", "Locker 17", "Locker 82", "Which pickup point do I use?"),
    // Answers are matched in English: a fact about language invites an answer in that language.
    Fact("slot", "delivery time slot", "morning", "evening", "Which delivery time slot have I chosen?"),
)

/**
 * Whether a real model uses the user context named in an agent's instruction,
 * and which value it follows once the context has changed but the old value is
 * still in the conversation. The library's part is asserted for every model:
 * what the model is sent. What it answers is printed, and asserted only where
 * [Models.judgeAnswers].
 */
@EnabledIfEnvironmentVariable(named = "DURABLE_MODEL", matches = "openai|ollama")
class UserContextModelTest {
    private val pool = HikariDataSource(
        HikariConfig().apply {
            dataSource = TestPostgres.dataSource()
            maximumPoolSize = 5
        },
    )
    private val store = PostgresHistoryStore(pool).apply { migrate() }
    private val sessions = LogSessionService(store)
    private val model = Models.create()

    private fun runner(instruction: String, compaction: EventsCompactionConfig? = null): Runner {
        val agent = LlmAgent.builder().name("assistant").model(model).instruction(instruction).build()
        val app = App.builder().name(APP).rootAgent(agent).eventsCompactionConfig(compaction).build()
        return Runner.builder().app(app).sessionService(sessions).build()
    }

    private fun Runner.ask(user: String, text: String): String {
        val message = Content.builder().role("user").parts(listOf(Part.fromText(text))).build()
        return runAsync(user, "chat", message).toList().blockingGet().last()
            .content().flatMap { it.parts() }.orElse(emptyList()).joinToString("") { it.text().orElse("") }
    }

    private fun start(user: String) =
        sessions.createSession(APP, user, ConcurrentHashMap<String, Any>(), "chat").blockingGet()

    private fun String.says(value: String) = contains(value, ignoreCase = true)

    private class Tally {
        var asked = 0
        var first = 0
        var current = 0
        var stale = 0
        var both = 0
        var neither = 0
    }

    /** Asks about each fact, changes it, and asks again in the same conversation. */
    private fun changeEachFact(wording: String, instruction: (Fact) -> String, compact: Boolean = false): Tally {
        val tally = Tally()
        for (fact in FACTS) {
            val user = "$wording-${fact.key}"
            sessions.updateUserState(APP, user, mapOf(fact.key to fact.before))
            start(user)
            val compaction = if (compact) {
                EventsCompactionConfig.builder().compactionInterval(1).overlapSize(0)
                    .summarizer(LlmEventSummarizer(model)).build()
            } else {
                null
            }
            val runner = runner(instruction(fact), compaction)

            val first = runner.ask(user, fact.question)
            assertContains(model.lastAgentInstruction, fact.before)

            if (compact) {
                val events = sessions.getSession(APP, user, "chat", Optional.empty()).blockingGet()!!.immutableEvents()
                assertTrue(events.any { it.actions().compaction().isPresent }, "the first turn was not summarised")
            }

            sessions.updateUserState(APP, user, mapOf(fact.key to fact.after))
            val second = runner.ask(user, fact.question)
            // The library's part: the new value is in the instruction.
            assertContains(model.lastAgentInstruction, fact.after)

            tally.asked++
            if (first.says(fact.before)) tally.first++
            val new = second.says(fact.after)
            val old = second.says(fact.before)
            when {
                new && old -> tally.both++
                new -> tally.current++
                old -> tally.stale++
                else -> tally.neither++
            }
            println("[${Models.name}] $wording / ${fact.key}: before='${first.oneLine()}' after='${second.oneLine()}'")
        }
        println(
            "[${Models.name}] $wording: used the value first time ${tally.first}/${tally.asked}; after the change " +
                "new ${tally.current}, old ${tally.stale}, both ${tally.both}, neither ${tally.neither}",
        )
        return tally
    }

    private fun String.oneLine() = replace('\n', ' ').take(160)

    private fun plain(fact: Fact) = "Answer in one short sentence. The user's ${fact.label} is {user:${fact.key}}."

    private fun current(fact: Fact) =
        "Answer in one short sentence. Current record, which replaces anything said earlier in the " +
            "conversation: the user's ${fact.label} is {user:${fact.key}}."

    private fun judge(tally: Tally) {
        if (!Models.judgeAnswers) return
        assertTrue(tally.first == tally.asked, "the model did not use the context: ${tally.first}/${tally.asked}")
        assertTrue(tally.current == tally.asked, "the model did not follow the change: ${tally.current}/${tally.asked}")
    }

    @Test
    fun `a changed value, with a plain instruction`() = judge(changeEachFact("plain", ::plain))

    @Test
    fun `a changed value, with an instruction that says it replaces earlier turns`() =
        judge(changeEachFact("replaces", ::current))

    @Test
    fun `a changed value, after the old turns were summarised`() =
        judge(changeEachFact("summarised", ::current, compact = true))
}
