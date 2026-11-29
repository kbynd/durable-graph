package durable.saver

import java.io.Serializable

/**
 * A checkpoint's state, decoded when first used. Read only, like the map
 * LangGraph4j's serializer returns. A resume uses one checkpoint of a run, so
 * the others are never decoded.
 */
internal class LazyState(decode: () -> Map<String, Any>) : AbstractMap<String, Any>(), Serializable {
    @Transient
    private val state = lazy(decode)

    override val entries: Set<Map.Entry<String, Any>> get() = state.value.entries

    override fun containsKey(key: String): Boolean = state.value.containsKey(key)

    override fun get(key: String): Any? = state.value[key]

    /** Whoever serializes a checkpoint gets the plain map. */
    private fun writeReplace(): Any = HashMap(state.value)

    private companion object {
        private const val serialVersionUID = 1L
    }
}
