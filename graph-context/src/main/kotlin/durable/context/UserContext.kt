package durable.context

import durable.adk.LogSessionService
import org.bsc.langgraph4j.RunnableConfig
import org.bsc.langgraph4j.action.AsyncNodeActionWithConfig
import org.bsc.langgraph4j.state.AgentState
import java.util.concurrent.CompletableFuture

/** The state key [loadUserContext] writes to unless told another. */
public const val USER_CONTEXT_KEY: String = "userContext"

/**
 * A node that copies a user's long-term context, the user state of
 * [LogSessionService], into the graph's state under [key], replacing what was
 * there. Nodes after it read it like any other state.
 *
 * [userId] says whose, from the run's state or config; null loads nothing and
 * leaves an empty map.
 *
 * The copy is saved in the run's checkpoints: a resumed run sees it as it was
 * loaded, and erasing the user reaches it only if the run is recorded under
 * their subject. Add [key] to the schema only if it needs a reducer other than
 * replacement.
 */
@JvmOverloads
public fun <S : AgentState> loadUserContext(
    sessions: LogSessionService,
    appName: String,
    key: String = USER_CONTEXT_KEY,
    userId: (S, RunnableConfig) -> String?,
): AsyncNodeActionWithConfig<S> = AsyncNodeActionWithConfig { state, config ->
    val context = userId(state, config)?.let { sessions.userState(appName, it) }.orEmpty()
    // A map of its own, which the graph's serializer can store.
    CompletableFuture.completedFuture(mapOf<String, Any>(key to HashMap(context)))
}

/**
 * A node that writes [changes], worked out from the run's state, to a user's
 * long-term context: entries are set, and those with a null value removed. It
 * changes no graph state. A null [userId] writes nothing.
 *
 * The node can run again after a failure. Setting a value twice does no harm,
 * though it overwrites a change made elsewhere in between. For a value that
 * builds on the old one, such as a counter, call
 * [LogSessionService.updateUserState] yourself and make it safe to repeat.
 */
public fun <S : AgentState> saveUserContext(
    sessions: LogSessionService,
    appName: String,
    userId: (S, RunnableConfig) -> String?,
    changes: (S) -> Map<String, Any?>,
): AsyncNodeActionWithConfig<S> = AsyncNodeActionWithConfig { state, config ->
    userId(state, config)?.let { sessions.updateUserState(appName, it, changes(state)) }
    CompletableFuture.completedFuture(emptyMap())
}
