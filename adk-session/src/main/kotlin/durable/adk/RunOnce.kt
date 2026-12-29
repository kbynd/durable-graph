package durable.adk

import com.google.adk.agents.RunConfig
import com.google.adk.events.Event
import com.google.adk.runner.Runner
import com.google.adk.sessions.BaseSessionService
import com.google.genai.types.Content
import io.reactivex.rxjava3.core.Single
import java.util.Optional

/** The session state key under which [runOnce] marks the message of a turn. */
internal const val TURN_KEY: String = "durable:turn"

/**
 * Sends [message] to the agent unless the turn named [key] has already been
 * answered, in which case the recorded answer is returned and the model is not
 * called. For graph nodes, which can run again after a failure: use the node's
 * idempotency key.
 *
 * Returns the events that followed the message. The message is marked in the
 * same event that stores it, and the answer is recognised from the log, so there
 * is no gap between an answer and the record of it. A turn that stopped before
 * its answer is run again, and its first message stays in the conversation.
 *
 * "Answered" means the turn holds a final response with something in it, so an
 * empty or error reply is asked again. That is right for a single
 * agent. With several agents taking turns, the first final response would count
 * even if later agents had not run.
 */
@JvmOverloads
public fun Runner.runOnce(
    sessionService: BaseSessionService,
    userId: String,
    sessionId: String,
    key: String,
    message: Content,
    runConfig: RunConfig = RunConfig.builder().build(),
): Single<List<Event>> = sessionService.getSession(appName(), userId, sessionId, Optional.empty())
    .map { session -> answerTo(key, session.immutableEvents()) }
    .defaultIfEmpty(emptyList())
    .flatMap { recorded ->
        if (recorded.isNotEmpty()) {
            Single.just(recorded)
        } else {
            runAsync(userId, sessionId, message, runConfig, mapOf<String, Any>(TURN_KEY to key)).toList()
        }
    }

/** The events after the message marked [key], if one of them is a final response. */
private fun answerTo(key: String, events: List<Event>): List<Event> {
    for (message in events.filter { it.actions().stateDelta()[TURN_KEY] == key }) {
        val after = events.filter { it.invocationId() == message.invocationId() && it.id() != message.id() }
            .filter { !it.actions().compaction().isPresent }
        if (after.any { it.author() != "user" && it.finalResponse() && it.saysSomething() }) return after
    }
    return emptyList()
}

/** True if the event has any part other than blank text. */
private fun Event.saysSomething(): Boolean = content().flatMap { it.parts() }.orElse(emptyList()).any { part ->
    part.text().map { it.isNotBlank() }.orElse(false) || part.functionCall().isPresent ||
        part.functionResponse().isPresent || part.inlineData().isPresent || part.fileData().isPresent
}
