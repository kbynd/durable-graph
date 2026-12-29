package durable.managed

import com.google.adk.events.Event
import com.google.adk.events.EventActions
import com.google.adk.sessions.Session
import com.google.adk.sessions.State
import com.google.adk.summarizer.EventCompactor
import com.google.genai.types.Content
import com.google.genai.types.CustomMetadata
import com.google.genai.types.Part
import dev.langchain4j.data.message.AiMessage
import dev.langchain4j.data.message.ChatMessage
import dev.langchain4j.data.message.ChatMessageDeserializer
import dev.langchain4j.data.message.ChatMessageSerializer
import dev.langchain4j.data.message.ToolExecutionResultMessage
import dev.langchain4j.data.message.UserMessage
import durable.adk.LogSessionService
import org.bsc.async.AsyncGenerator
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.agent.ConversationContextPolicy
import org.bsc.langgraph4j.agentexecutor.AgentExecutor
import org.bsc.langgraph4j.hook.NodeHook
import org.bsc.langgraph4j.prebuilt.MessagesState
import org.bsc.langgraph4j.state.AgentState
import java.util.Optional
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executor

/** The state key that holds what the model was last given besides messages: the summary, the facts, and what is known of the customer. */
public const val MANAGED_CONTEXT_KEY: String = "managedContext"

private const val MESSAGES = "messages"
private const val PREPARED = "durable.preparedContext"

/** On a session's events: the message as it was, and the record a reply was made with. */
private const val MESSAGE = "durable.message"
private const val RECORD = "durable.record"

/** In a session's state: the session that replaces it, because messages it holds were changed. */
private const val REPLACED_BY = "durable.replacedBy"

/** What a [ManagedContext] tells the model besides the conversation. It is read once, when that is made. */
public class ManagedContextSettings {
    /**
     * What the model must know exactly, such as an amount or an order number: keys of the graph's
     * state, or names that [lookUpFacts] gives a value. They are sent with every call as they are at
     * that moment, and one that has no value any more is no longer sent.
     */
    public var facts: List<String> = emptyList()

    /**
     * Gives the values of [facts] that live outside the graph, such as an order's status in the
     * shop's database. It is asked right before each call of the model, so also after a tool has
     * changed something, and when a run goes on that waited for a person. Null, the default: all
     * facts come from the graph's state.
     *
     * A value it returns counts more than the state's. A fact it leaves out is taken from the state,
     * so do not keep a second copy there. A name that is not in [facts] is refused, so that nothing is
     * told, or left out, by mistake.
     *
     * Take the customer from the state it is given, never from a message. It should only read: a step
     * that is run again asks again. It holds the worker up, so give it a timeout. If it throws, the
     * model is not called, and the step fails like any other.
     */
    public var lookUpFacts: ((AgentExecutor.State) -> Map<String, Any>)? = null

    /** Keys of the customer's ADK user state ([LogSessionService.userState]) to tell the model. The others are not sent. */
    public var memory: List<String> = emptyList()

    /**
     * The key of the graph's state that holds the conversation's id, for a conversation that takes
     * several runs, such as one for each thing the customer says. Each run is then given only its new
     * messages, and the earlier ones come from the ADK session. Null, the default: each run is a
     * conversation of its own, named by its thread id.
     */
    public var conversationKey: String? = null
}

/**
 * Gives LangGraph4j's stock agent a compact context that stays right in a long conversation. Add it with [managedContext].
 *
 * Before each call of the model, the run's new messages are copied to the conversation's ADK
 * session, and [compactor] may summarise the older ones there. The model is then given:
 *
 * - the summary, and the messages it does not cover, as they were said;
 * - just before the message to answer, a **record**: the facts as they are now, in the graph's
 *   state or where [ManagedContextSettings.lookUpFacts] finds them, and what is remembered about
 *   the customer.
 *
 * **Who owns what.** The graph's state owns its messages and facts, and the session has a copy.
 * The session owns the summary, and the user state the memory; the graph gets a copy of what was
 * sent under [MANAGED_CONTEXT_KEY], never in its messages.
 *
 * **Workers.** A reply is recorded in the session as soon as it is there. A step that is run again
 * uses it, and does not ask the model again. A summary is not made again either.
 *
 * **Changed messages.** If messages that were already copied are changed or removed in the
 * graph's state, the conversation goes on in a new session that holds only those that stand, so
 * that no summary repeats what was taken back. The old session stays in the log.
 *
 * **One run at a time** may work on a conversation: a second one is refused with
 * [durable.ConcurrencyException], which a `Runner` tries again when the lease has run out.
 *
 * [customerKey] is the key of the graph's state that holds the ADK user id.
 */
public class ManagedContext @JvmOverloads constructor(
    private val sessions: LogSessionService,
    private val compactor: EventCompactor,
    private val appName: String,
    private val customerKey: String,
    settings: ManagedContextSettings = ManagedContextSettings(),
) {
    private val facts = settings.facts.toList()
    private val lookUpFacts = settings.lookUpFacts
    private val memory = settings.memory.toList()
    private val conversationKey = settings.conversationKey

    /** A message in the session, and the run it came from. */
    private class Copy(val event: Event, private val json: String, val record: String?) {
        val run: String = event.invocationId()
        val message: ChatMessage by lazy { ChatMessageDeserializer.messageFromJson(json) }
    }

    private class Prepared(val messages: List<ChatMessage>)

    internal fun install(builder: AgentExecutor.Builder): AgentExecutor.Builder = builder
        .addCallModelHook(
            NodeHook.WrapCall { _, state, config, action ->
                try {
                    call(state, config) { action.apply(state, it) }
                } catch (e: Exception) {
                    CompletableFuture.failedFuture(e)
                }
            },
        )
        .conversationContextPolicy(
            object : ConversationContextPolicy<ChatMessage> {
                override fun <S : MessagesState<ChatMessage>> filter(state: S, config: RunnableConfig): List<ChatMessage> =
                    (config.metadata(PREPARED).orElseThrow() as Prepared).messages
            },
        )

    private fun call(
        state: AgentExecutor.State,
        config: RunnableConfig,
        model: (RunnableConfig) -> CompletableFuture<Map<String, Any>>,
    ): CompletableFuture<Map<String, Any>> {
        val messages = state.messages()
        // The agent had the last word, so what came in was a message it had already answered.
        if ((messages.lastOrNull() as? AiMessage)?.hasToolExecutionRequests() == false) return CompletableFuture.completedFuture(emptyMap())
        require(messages.isNotEmpty()) { "no input provided!" }

        val run = config.threadId().orElseThrow { IllegalStateException("a managed context needs a thread id") }
        val conversation = conversationKey?.let { state.required(it) } ?: run
        var session = open(state.required(customerKey), conversation)
        val mine = copies(session).filter { it.run == run }
        val same = mine.zip(messages).takeWhile { (copy, message) -> copy.message.said() == message.said() }.size
        val ahead = mine.drop(same)
        // The session is further on than the graph, which was run again: the next reply is there. It can
        // be several steps ahead if the graph has no checkpoints, as when it runs inside a node of another.
        if (same == messages.size && ahead.none { it.message is UserMessage }) {
            val reply = ahead.firstOrNull()
            (reply?.message as? AiMessage)?.let { return CompletableFuture.completedFuture(answer(it, reply.record.orEmpty())) }
        }
        if (same < mine.size) session = replace(session, conversation, dropped = ahead.map { it.event.id() }.toSet())
        messages.drop(same).forEach { copy(session, run, it) }
        compactor.compact(session, sessions).blockingAwait()
        // Only now: a summary can take seconds, and the facts are to be as new as they can be.
        val now = facts(state)
        syncFacts(session, now, run)

        val summary = summary(session)?.let { "Earlier in this conversation (summary):\n${it.compactedContent().text()}\n" }
        val facts = record(session, now)
        val record = summary.orEmpty() + facts
        val (earlier, current) = recent(session, run, messages)
        // Next to the question, not first: a model that reads an old value after the record believes the old one.
        val question = current.indexOfLast { it is UserMessage }.coerceAtLeast(0)
        val prepared = listOfNotNull(summary?.let(UserMessage::from)) + earlier + current.take(question) + UserMessage.from(facts) + current.drop(question)
        val told = RunnableConfig.builder(config).putMetadata(PREPARED, Prepared(prepared)).build()
        val used = session
        val finish = { update: Map<String, Any> ->
            val reply = (update[MESSAGES] as AiMessage).named(run, messages)
            copy(used, run, reply, record)
            update + (MESSAGES to reply) + (MANAGED_CONTEXT_KEY to record)
        }
        return model(told).thenApply { update ->
            val streamed = update.entries.firstOrNull { it.value is AsyncGenerator<*> } ?: return@thenApply finish(update)
            @Suppress("UNCHECKED_CAST")
            update + (streamed.key to Finishing(streamed.value as AsyncGenerator<Any>) { finish(it as Map<String, Any>) })
        }
    }

    private fun AgentExecutor.State.required(key: String): String =
        value<Any>(key).orElseThrow { IllegalStateException("a managed context needs \"$key\" in the state") }.toString()

    /** What the agent's own step returns for [reply]. */
    private fun answer(reply: AiMessage, record: String): Map<String, Any> = mapOf(
        MESSAGES to reply,
        AgentExecutor.State.FINAL_RESPONSE to if (reply.hasToolExecutionRequests()) AgentState.MARK_FOR_REMOVAL else reply.text().orEmpty(),
        MANAGED_CONTEXT_KEY to record,
    )

    // ---- the session

    private fun load(user: String, id: String): Session? = sessions.getSession(appName, user, id, Optional.empty()).blockingGet()

    private fun create(user: String, id: String, state: Map<String, Any> = emptyMap()): Session =
        @Suppress("DEPRECATION")
        sessions.createSession(appName, user, ConcurrentHashMap(state), id).blockingGet()

    /** The conversation's session, or the one that has replaced it. */
    private fun open(user: String, conversation: String): Session {
        var session = load(user, conversation) ?: return create(user, conversation)
        while (true) {
            val next = session.state()[REPLACED_BY] as String? ?: return session
            session = checkNotNull(load(user, next)) { "session $next, which replaced ${session.id()}, is gone" }
        }
    }

    /** ADK's own live list of events, to which it adds what is appended. */
    @Suppress("DEPRECATION")
    private fun events(session: Session): List<Event> = synchronized(session.events()) { session.events().toList() }

    private fun copies(session: Session): List<Copy> = events(session).mapNotNull { event ->
        val metadata = event.customMetadata().orElse(null)?.associate { it.key().orElse("") to it.stringValue().orElse("") }.orEmpty()
        metadata[MESSAGE]?.let { Copy(event, it, metadata[RECORD]) }
    }

    private fun event(run: String, author: String) =
        Event.builder().id(UUID.randomUUID().toString()).invocationId(run).author(author).timestamp(System.currentTimeMillis())

    private fun append(session: Session, event: Event) {
        sessions.appendEvent(session, event).blockingGet()
    }

    private fun copy(session: Session, run: String, message: ChatMessage, record: String? = null) {
        val agent = message is AiMessage
        val metadata = listOfNotNull(MESSAGE to ChatMessageSerializer.messageToJson(message), record?.let { RECORD to it })
            .map { (key, value) -> CustomMetadata.builder().key(key).stringValue(value).build() }
        append(
            session,
            event(run, if (agent) appName else "user")
                .content(Content.builder().role(if (agent) "model" else "user").parts(listOf(Part.fromText(message.words()))).build())
                .customMetadata(metadata)
                .build(),
        )
    }

    /**
     * A session with the messages of [old] except the [dropped], and no summary: that may repeat
     * what was dropped. The old one names it only when it is complete, so that a crash before
     * then leaves a session nobody reads, and the next try makes another.
     */
    private fun replace(old: Session, conversation: String, dropped: Set<String>): Session {
        val own = old.state().filterKeys { key -> SHARED.none { key.startsWith(it) } }
        val new = create(old.userId(), "$conversation#${UUID.randomUUID()}", own)
        copies(old).filter { it.event.id() !in dropped }.forEach { append(new, it.event) }
        append(old, event(conversation, "graph").actions(EventActions.builder().stateDelta(ConcurrentHashMap(mapOf<String, Any>(REPLACED_BY to new.id()))).build()).build())
        return new
    }

    /** The facts in the session's state, where an ADK agent of the same conversation finds them. */
    private fun syncFacts(session: Session, now: Map<String, Any>, run: String) {
        val changes = ConcurrentHashMap<String, Any>()
        now.forEach { (key, value) -> if (session.state()[key]?.toString() != value.toString()) changes[key] = value }
        facts.filter { it !in now && session.state().containsKey(it) }.forEach { changes[it] = State.REMOVED }
        if (changes.isNotEmpty()) append(session, event(run, "graph").actions(EventActions.builder().stateDelta(changes).build()).build())
    }

    // ---- what the model is told

    /** Values that JSON gives back as they were, or their text. */
    private fun facts(state: AgentExecutor.State): Map<String, Any> {
        val found = lookUpFacts?.invoke(state).orEmpty()
        val unknown = found.keys - facts.toSet()
        require(unknown.isEmpty()) { "lookUpFacts gave $unknown, which ManagedContextSettings.facts does not list" }
        return facts.mapNotNull { key ->
            (found[key] ?: state.value<Any>(key).orElse(null))?.let { key to if (it is Int || it is Long || it is Boolean) it else it.toString() }
        }.toMap()
    }

    private fun record(session: Session, facts: Map<String, Any>) = buildString {
        // One line each: a value that holds line breaks must not look like a fact of its own.
        fun line(key: String, value: Any) = append("- $key: ${value.toString().replace(LINE_BREAKS, " ")}\n")
        append("Current record, read just now. It is newer than everything above: where they differ, the record is right.\n")
        facts.forEach { (key, value) -> line(key, value) }
        val known = if (memory.isEmpty()) emptyMap() else sessions.userState(appName, session.userId())
        if (memory.any { it in known }) {
            append("Known about this customer:\n")
            memory.forEach { key -> known[key]?.let { line(key, it) } }
        }
    }

    private fun summary(session: Session) = events(session).lastOrNull { it.actions().compaction().isPresent }?.actions()?.compaction()?.get()

    /**
     * The messages the summary does not cover: the earlier runs' as they were recorded, and then
     * this run's from its state. Another run may have gone on while this one waited for a person,
     * so in the session a tool's result can be far from its call. The model is given each call with
     * its results right after it, and neither if a result is missing because the run failed or
     * still waits: models refuse one without the other.
     */
    private fun recent(session: Session, run: String, messages: List<ChatMessage>): Pair<List<ChatMessage>, List<ChatMessage>> {
        val mine = messages.iterator()
        val copies = copies(session).map { copy -> copy to if (copy.run == run) mine.next() else copy.message }
        val until = summary(session)?.endTimestamp()
        // The message to answer is always sent, however much the compactor took.
        val answering = copies.indexOfLast { it.first.run == run }

        val earlier = ArrayList<ChatMessage>()
        val current = ArrayList<ChatMessage>()
        copies.forEachIndexed { i, (copy, message) ->
            if (message is ToolExecutionResultMessage) return@forEachIndexed
            val calls = (message as? AiMessage)?.toolExecutionRequests().orEmpty().map { it.id() }
            val results = if (calls.isEmpty()) emptyList() else copies.withIndex().drop(i + 1)
                .filter { (_, other) -> other.first.run == copy.run && (other.second as? ToolExecutionResultMessage)?.id() in calls }
            if (results.size < calls.size) return@forEachIndexed
            val places = listOf(i) + results.map { it.index }
            if (places.any { until == null || it == answering || copies[it].first.event.timestamp() > until }) {
                (if (copy.run == run) current else earlier) += listOf(message) + results.map { it.value.second }
            }
        }
        return earlier to current
    }

    /** A streamed reply, whose end result goes through [finish]. */
    private class Finishing(
        private val inner: AsyncGenerator<Any>,
        private val finish: (Any) -> Any,
    ) : AsyncGenerator.BaseCancellable<Any>(), AsyncGenerator.HasResultValue {
        private var result: Any? = null

        override fun executor(): Executor = inner.executor()

        override fun resultValue(): Optional<Any> = Optional.ofNullable(result)

        override fun next(): AsyncGenerator.Data<Any> {
            val data = inner.next()
            if (!data.isDone || data.isError || data.resultValue() !is Map<*, *>) return data
            return try {
                val finished = result ?: finish(data.resultValue()).also { result = it }
                AsyncGenerator.Data.done(finished)
            } catch (e: Exception) {
                AsyncGenerator.Data.error(e)
            }
        }

        override fun cancel(mayInterruptIfRunning: Boolean): Boolean {
            (inner as? AsyncGenerator.Cancellable<*>)?.cancel(mayInterruptIfRunning)
            return super.cancel(mayInterruptIfRunning)
        }
    }
}

private val LINE_BREAKS = Regex("\\s*\\R\\s*")
private val SHARED = listOf(State.APP_PREFIX, State.USER_PREFIX, State.TEMP_PREFIX)

/** Has [context] choose what the agent's model is given, in place of any `conversationContextPolicy` set before. */
public fun AgentExecutor.Builder.managedContext(context: ManagedContext): AgentExecutor.Builder = context.install(this)
