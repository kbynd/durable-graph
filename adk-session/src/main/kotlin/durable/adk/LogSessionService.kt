package durable.adk

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import com.google.adk.events.Event
import com.google.adk.sessions.BaseSessionService
import com.google.adk.sessions.GetSessionConfig
import com.google.adk.sessions.ListEventsResponse
import com.google.adk.sessions.ListSessionsResponse
import com.google.adk.sessions.Session
import com.google.adk.sessions.SessionException
import com.google.adk.sessions.State
import durable.ConcurrencyException
import durable.ConversationRegistry
import durable.LogErasedException
import durable.Subject
import durable.HistoryStore
import durable.Kind
import durable.NewEvent
import durable.RunCatalog
import durable.WorkflowEvent
import durable.appendRetrying
import io.reactivex.rxjava3.core.Completable
import io.reactivex.rxjava3.core.Maybe
import io.reactivex.rxjava3.core.Single
import java.time.Clock
import java.time.Instant
import java.util.Collections
import java.util.Optional
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentMap
import java.util.concurrent.ThreadLocalRandom

private const val UPDATE_ATTEMPTS = 50

/**
 * An ADK session service whose only storage is the append-only event log, with
 * one log per session and one for each app's and each user's shared state. ADK
 * sees only the events flagged conversational. Summaries made by compaction are
 * events like any other: the events they cover stay in the log.
 *
 * **One writer at a time.** An append is rejected with [ConcurrencyException]
 * unless the session object being appended to holds the session's newest event,
 * so a second writer cannot interleave with the first. A session loaded with its
 * newest events filtered out cannot be appended to.
 *
 * **Differences from ADK's in-memory service:**
 * - An event that would not be later than the one before it is stamped one
 *   millisecond after it. ADK otherwise drops an event from context if it shares
 *   a millisecond with the end of a summary.
 * - A change to shared `app:` or `user:` state is saved just after the event
 *   that made it, not atomically with it. Concurrent changes: the last one wins.
 * - [deleteSession] is not supported: erase conversations with [durable.Cleanup].
 * - [listSessions] needs a store that is also a [RunCatalog].
 *
 * **User context.** [userState] and [updateUserState] read and change a user's
 * shared state without a session. Their keys have no `user:` prefix; sessions
 * and agents see the same entries with it.
 *
 * **Whose data.** With a conversation registry in [conversations], each session,
 * and each user's shared state, is recorded as belonging to [subjectOf] its user:
 * a known subject with the user id, unless you say otherwise. An application's
 * shared state belongs to nobody and is never erased: keep personal data out of it.
 */
public class LogSessionService @JvmOverloads constructor(
    private val store: HistoryStore,
    private val conversations: ConversationRegistry? = null,
    private val clock: Clock = Clock.systemUTC(),
    private val subjectOf: (appName: String, userId: String) -> Subject = { _, userId -> Subject.known(userId) },
) : BaseSessionService {
    private val json = ObjectMapper()

    @Deprecated("Deprecated in ADK, but still the abstract method")
    override fun createSession(
        appName: String,
        userId: String,
        state: ConcurrentMap<String, Any>?,
        sessionId: String?,
    ): Single<Session> = Single.fromCallable {
        val id = sessionId?.trim()?.ifEmpty { null } ?: UUID.randomUUID().toString()
        val (shared, own) = state.orEmpty().filterKeys { !it.startsWith(State.TEMP_PREFIX) }
            .entries.partition { sharedScope(it.key) != null }
        val created = NewEvent(Kind.SESSION_CREATED, payload = encodeState(own.associate { it.key to it.value }))
        val log = sessionLog(appName, userId, id)
        // Before anything is written, so that no data is left without an owner.
        conversations?.let { registry ->
            val subject = subjectOf(appName, userId)
            if (registry.register(log, subject, clock.instant()).subject != subject) {
                throw SessionException("Session $id already belongs to another subject")
            }
        }
        try {
            // Appending at position 0 refuses a session that already exists.
            store.append(log, 0, listOf(created))
        } catch (e: LogErasedException) {
            conversations?.remove(log)
            throw SessionException("Session $id was erased: use another id")
        } catch (e: ConcurrencyException) {
            throw SessionException("Session $id already exists")
        }
        saveSharedState(appName, userId, shared.associate { it.key to it.value })
        load(appName, userId, id)!!
    }

    override fun getSession(
        appName: String,
        userId: String,
        sessionId: String,
        config: Optional<GetSessionConfig>,
    ): Maybe<Session> = Maybe.fromCallable {
        load(appName, userId, sessionId)?.also { session ->
            val events = session.events()
            config.flatMap { it.numRecentEvents() }.ifPresent { n ->
                if (n < events.size) events.subList(0, events.size - n).clear()
            }
            config.flatMap { it.afterTimestamp() }.ifPresent { after ->
                events.removeIf { Instant.ofEpochMilli(it.timestamp()).isBefore(after) }
            }
        }
    }

    @Suppress("DEPRECATION") // Session.events() is how ADK exposes the live list.
    override fun appendEvent(session: Session, event: Event): Single<Event> = Single.defer {
        if (event.partial().orElse(false)) return@defer Single.just(event)
        val appName = session.appName()
        val userId = session.userId()
        val log = sessionLog(appName, userId, session.id())

        // The position is read first: anything appended after it makes the append fail.
        val position = store.nextSeq(log)
        if (position == 0L) throw SessionException("Session ${session.id()} does not exist")
        val newest = newestEvent(log)
        val newestId = newest?.let { json.readTree(it.payload).path("id").asText() }
        val held = synchronized(session.events()) { session.events().toList() }
        if (newestId != held.lastOrNull()?.id()) {
            throw ConcurrencyException(
                "Session ${session.id()} has changed: its newest event is $newestId, " +
                    "and the caller's is ${held.lastOrNull()?.id()}. Load the session again.",
            )
        }

        val compaction = event.actions().compaction().isPresent
        val previous = held.filter { !it.actions().compaction().isPresent }.maxOfOrNull { it.timestamp() }
        val stamped = if (!compaction && previous != null && event.timestamp() <= previous) {
            event.toBuilder().timestamp(previous + 1).build()
        } else {
            event
        }
        val kind = if (compaction) Kind.CONTEXT_COMPACTED else Kind.SESSION_EVENT
        store.append(log, position, listOf(NewEvent(kind, payload = encode(stamped), conversational = true)))
        saveSharedState(
            appName,
            userId,
            stamped.actions().stateDelta().filterKeys { sharedScope(it) != null },
        )
        // The default updates the caller's session object: its state and event list.
        super.appendEvent(session, stamped)
    }

    override fun listEvents(appName: String, userId: String, sessionId: String): Single<ListEventsResponse> =
        Single.fromCallable {
            ListEventsResponse.builder().events(load(appName, userId, sessionId)?.immutableEvents().orEmpty()).build()
        }

    /** The user's sessions with their state, without their events. */
    override fun listSessions(appName: String, userId: String): Single<ListSessionsResponse> = Single.fromCallable {
        val catalog = store as? RunCatalog
            ?: throw UnsupportedOperationException("Listing sessions needs a store that is a RunCatalog")
        val prefix = sessionLog(appName, userId, "")
        val sessions = catalog.runIds(prefix).mapNotNull { run ->
            load(appName, userId, unescape(run.removePrefix(prefix)), withEvents = false)
        }
        ListSessionsResponse.builder().sessions(sessions).build()
    }

    override fun deleteSession(appName: String, userId: String, sessionId: String): Completable =
        Completable.error(UnsupportedOperationException("The event log is append-only: erase with durable.Cleanup"))

    /**
     * The user's state, which all their sessions share, as it is in the log now:
     * what is meant to outlast one conversation. Keys have no `user:` prefix.
     * Empty if there is none. Reads the user's whole state log.
     */
    public fun userState(appName: String, userId: String): Map<String, Any> =
        foldUserState(store.read(sharedLog(State.USER_PREFIX, appName, userId)))

    /**
     * Sets the entries of [changes] in the user's state, removing those whose
     * value is null, and returns the new state. Other entries stay. Values are
     * stored as JSON, and read back as JSON types: objects as maps.
     */
    public fun updateUserState(appName: String, userId: String, changes: Map<String, Any?>): Map<String, Any> =
        updateUserState(appName, userId) { changes }

    /**
     * As above, with changes worked out from the current state, for a new value
     * that depends on the old one, such as adding to a list. If someone else
     * writes in between, [change] is called again with what they left.
     *
     * Sessions already loaded see the change when they are loaded again.
     */
    public fun updateUserState(
        appName: String,
        userId: String,
        change: (Map<String, Any>) -> Map<String, Any?>,
    ): Map<String, Any> {
        val log = sharedLog(State.USER_PREFIX, appName, userId)
        repeat(UPDATE_ATTEMPTS) { attempt ->
            val events = store.read(log)
            val current = foldUserState(events)
            val changes = change(Collections.unmodifiableMap(current))
            if (changes.isEmpty()) return current
            changes.keys.forEach { key ->
                require(key.isNotBlank() && PREFIXES.none { key.startsWith(it) }) {
                    "give user state keys without a prefix, not \"$key\""
                }
            }
            val payload = encodeState(changes.mapKeys { State.USER_PREFIX + it.key })
            recordUserState(appName, userId, log)
            try {
                val position = events.lastOrNull()?.let { it.seq + 1 } ?: 0
                store.append(log, position, listOf(NewEvent(Kind.SHARED_STATE, payload = payload)))
                return foldUserState(store.read(log))
            } catch (e: LogErasedException) {
                throw e
            } catch (e: ConcurrencyException) {
                // Random, growing pause so that writers stop colliding.
                Thread.sleep(ThreadLocalRandom.current().nextLong(1 + minOf(attempt, 20).toLong()))
            }
        }
        throw ConcurrencyException("user $userId: no update succeeded in $UPDATE_ATTEMPTS attempts")
    }

    private fun foldUserState(events: List<WorkflowEvent>): Map<String, Any> {
        val state = LinkedHashMap<String, Any>()
        events.filter { it.kind == Kind.SHARED_STATE }.forEach { applyState(state, stateOf(it)) }
        return state.mapKeys { it.key.removePrefix(State.USER_PREFIX) }
    }

    private fun recordUserState(appName: String, userId: String, log: String) {
        conversations?.register(log, subjectOf(appName, userId), clock.instant(), shared = true)
    }

    /** The newest event ADK knows about, read without loading the whole log where possible. */
    private fun newestEvent(log: String): WorkflowEvent? {
        val latest = listOfNotNull(store.latest(log, Kind.SESSION_EVENT), store.latest(log, Kind.CONTEXT_COMPACTED))
        return if (latest.all { it.conversational }) {
            latest.maxByOrNull { it.seq }
        } else {
            store.read(log).lastOrNull { it.isSessionEvent() }
        }
    }

    private fun WorkflowEvent.isSessionEvent() =
        conversational && (kind == Kind.SESSION_EVENT || kind == Kind.CONTEXT_COMPACTED)

    private fun sessionLog(appName: String, userId: String, sessionId: String) =
        "adk/session/${escape(appName)}/${escape(userId)}/${escape(sessionId)}"

    private fun sharedLog(scope: String, appName: String, userId: String) =
        if (scope == State.APP_PREFIX) "adk/app/${escape(appName)}" else "adk/user/${escape(appName)}/${escape(userId)}"

    private fun escape(part: String) = part.replace("%", "%25").replace("/", "%2F")

    private fun unescape(part: String) = part.replace("%2F", "/").replace("%25", "%")

    private fun sharedScope(key: String): String? =
        listOf(State.APP_PREFIX, State.USER_PREFIX).firstOrNull { key.startsWith(it) }

    private fun saveSharedState(appName: String, userId: String, delta: Map<String, Any>) {
        delta.entries.groupBy { sharedScope(it.key)!! }.forEach { (scope, entries) ->
            val change = NewEvent(Kind.SHARED_STATE, payload = encodeState(entries.associate { it.key to it.value }))
            val log = sharedLog(scope, appName, userId)
            if (scope == State.USER_PREFIX) recordUserState(appName, userId, log)
            store.appendRetrying(log, listOf(change))
        }
    }

    private fun encodeState(state: Map<String, Any?>): String = json.writeValueAsString(state)

    private fun applyState(target: MutableMap<String, Any>, delta: Map<String, Any?>) {
        delta.forEach { (key, value) ->
            if (value == null || value == State.REMOVED || value == REMOVED_MARKER) {
                target.remove(key)
            } else {
                target[key] = value
            }
        }
    }

    @Suppress("UNCHECKED_CAST")
    private fun stateOf(event: WorkflowEvent) = json.readValue(event.payload, Map::class.java) as Map<String, Any?>

    /** The event as JSON, without temporary state, which is for the running invocation only. */
    private fun encode(event: Event): String {
        val tree = json.readTree(event.toJson()) as ObjectNode
        (tree.path("actions").path("stateDelta") as? ObjectNode)?.let { delta ->
            delta.remove(delta.fieldNames().asSequence().filter { it.startsWith(State.TEMP_PREFIX) }.toList())
        }
        return json.writeValueAsString(tree)
    }

    /**
     * ADK writes [State.REMOVED] to JSON as a marker string, and [Event.fromJson]
     * reads it back as that string, which would store it instead of removing the key.
     */
    private fun decode(payload: String): Event = Event.fromJson(payload).also { event ->
        event.actions().stateDelta().replaceAll { _, value -> if (value == REMOVED_MARKER) State.REMOVED else value }
    }

    /** A session is a fold over its log, plus the shared state. */
    private fun load(appName: String, userId: String, sessionId: String, withEvents: Boolean = true): Session? {
        val log = store.read(sessionLog(appName, userId, sessionId))
        val created = log.firstOrNull { it.kind == Kind.SESSION_CREATED } ?: return null
        val events = log
            .filter { it.isSessionEvent() }
            .map { decode(it.payload!!) }
        val state = ConcurrentHashMap<String, Any>()
        applyState(state, stateOf(created))
        events.forEach { event ->
            applyState(
                state,
                event.actions().stateDelta()
                    .filterKeys { !it.startsWith(State.TEMP_PREFIX) && sharedScope(it) == null },
            )
        }
        for (scope in listOf(State.APP_PREFIX, State.USER_PREFIX)) {
            store.read(sharedLog(scope, appName, userId))
                .filter { it.kind == Kind.SHARED_STATE }
                .forEach { applyState(state, stateOf(it)) }
        }
        return Session.builder(sessionId)
            .appName(appName)
            .userId(userId)
            .state(state)
            .events(if (withEvents) events.toMutableList() else mutableListOf())
            .lastUpdateTime(Instant.ofEpochMilli(log.last().tsMillis))
            .build()
    }

    private companion object {
        val REMOVED_MARKER: String = ObjectMapper().convertValue(State.REMOVED, String::class.java)
        val PREFIXES = listOf(State.APP_PREFIX, State.USER_PREFIX, State.TEMP_PREFIX)
    }
}
