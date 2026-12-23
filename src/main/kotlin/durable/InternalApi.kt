package durable

/**
 * Marks something public only because the library's own modules share it: helpers for
 * writing a store, a queue or a registry, and similar. It carries no stability promise
 * and may change or go in any release. Using it takes an explicit opt-in
 * (`@OptIn(InternalDurableApi::class)`), so you will not use it by accident.
 */
@RequiresOptIn(
    level = RequiresOptIn.Level.ERROR,
    message = "This is internal to durable-graph and may change without notice.",
)
@Target(
    AnnotationTarget.CLASS,
    AnnotationTarget.FUNCTION,
    AnnotationTarget.PROPERTY,
)
public annotation class InternalDurableApi
