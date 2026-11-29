package durable.spike.adk

import com.fasterxml.jackson.core.type.TypeReference
import com.fasterxml.jackson.databind.ObjectMapper
import com.google.adk.events.Event
import com.google.adk.sessions.BaseSessionService
import com.google.adk.sessions.GetSessionConfig
import com.google.adk.sessions.ListEventsResponse
import com.google.adk.sessions.ListSessionsResponse
import com.google.adk.sessions.Session
import com.google.adk.sessions.State
import durable.HistoryStore
import durable.Kind
import durable.NewEvent
import io.reactivex.rxjava3.core.Completable
import io.reactivex.rxjava3.core.Maybe
import io.reactivex.rxjava3.core.Single
import java.time.Instant
import java.util.Optional
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentMap

private val REMOVED_MARKER: String = ObjectMapper().convertValue(State.REMOVED, String::class.java)

/**
 * SPIKE (plan step 1.7): an ADK session service whose only storage is the event
 * log, one log per session. ADK sees only the events flagged conversational.
 *
 * Not fenced (it appends wherever the log has got to), and it does not share
 * "app:" or "user:" state between sessions.
 */
class LogSessionService(private val store: HistoryStore) : BaseSessionService {
    private val json = ObjectMapper()

    fun logId(appName: String, userId: String, sessionId: String) = "adk/$appName/$userId/$sessionId"

    @Deprecated("Deprecated in ADK, but still the abstract method")
    override fun createSession(
        appName: String,
        userId: String,
        state: ConcurrentMap<String, Any>?,
        sessionId: String?,
    ): Single<Session> = Single.fromCallable {
        val id = sessionId ?: UUID.randomUUID().toString()
        // Appending at seq 0 refuses a session that already exists.
        val created = NewEvent(Kind.SESSION_CREATED, payload = json.writeValueAsString(state.orEmpty()))
        store.append(logId(appName, userId, id), 0, listOf(created))
        load(appName, userId, id)!!
    }

    override fun getSession(
        appName: String,
        userId: String,
        sessionId: String,
        config: Optional<GetSessionConfig>,
    ): Maybe<Session> = Maybe.fromCallable {
        load(appName, userId, sessionId)?.also { session ->
            config.flatMap { it.numRecentEvents() }.ifPresent { n ->
                if (n < session.events().size) session.events().subList(0, session.events().size - n).clear()
            }
            config.flatMap { it.afterTimestamp() }.ifPresent { after ->
                session.events().removeIf { Instant.ofEpochMilli(it.timestamp()).isBefore(after) }
            }
        }
    }

    override fun appendEvent(session: Session, event: Event): Single<Event> {
        if (event.partial().orElse(false)) return Single.just(event)
        val id = logId(session.appName(), session.userId(), session.id())
        val kind = if (event.actions().compaction().isPresent) Kind.CONTEXT_COMPACTED else Kind.SESSION_EVENT
        store.append(id, store.nextSeq(id), listOf(NewEvent(kind, payload = event.toJson(), conversational = true)))
        // The default updates the caller's session object: its state and event list.
        return super.appendEvent(session, event)
    }

    override fun listEvents(appName: String, userId: String, sessionId: String): Single<ListEventsResponse> =
        Single.fromCallable {
            ListEventsResponse.builder().events(load(appName, userId, sessionId)?.events().orEmpty()).build()
        }

    override fun listSessions(appName: String, userId: String): Single<ListSessionsResponse> =
        Single.error(UnsupportedOperationException("HistoryStore cannot list runs"))

    override fun deleteSession(appName: String, userId: String, sessionId: String): Completable =
        Completable.error(UnsupportedOperationException("The event log is append-only"))

    /**
     * ADK writes [State.REMOVED] to JSON as a marker string, and [Event.fromJson]
     * reads it back as that string, which would store it instead of removing the key.
     */
    private fun decode(payload: String): Event = Event.fromJson(payload).also { event ->
        event.actions().stateDelta().replaceAll { _, value -> if (value == REMOVED_MARKER) State.REMOVED else value }
    }

    /** The session is a fold over its log. */
    private fun load(appName: String, userId: String, sessionId: String): Session? {
        val log = store.read(logId(appName, userId, sessionId))
        val created = log.firstOrNull { it.kind == Kind.SESSION_CREATED } ?: return null
        val state = ConcurrentHashMap<String, Any>(
            json.readValue(created.payload, object : TypeReference<Map<String, Any>>() {}),
        )
        val events = log
            .filter { it.conversational && (it.kind == Kind.SESSION_EVENT || it.kind == Kind.CONTEXT_COMPACTED) }
            .map { decode(it.payload!!) }
        events.forEach { event ->
            event.actions().stateDelta().forEach { (key, value) ->
                if (key.startsWith(State.TEMP_PREFIX)) return@forEach
                if (value == State.REMOVED) state.remove(key) else state[key] = value
            }
        }
        return Session.builder(sessionId)
            .appName(appName)
            .userId(userId)
            .state(state)
            .events(events.toMutableList())
            .lastUpdateTime(Instant.ofEpochMilli(events.lastOrNull()?.timestamp() ?: log.last().tsMillis))
            .build()
    }
}
