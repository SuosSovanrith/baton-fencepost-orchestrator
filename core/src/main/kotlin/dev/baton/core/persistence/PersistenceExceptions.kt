package dev.baton.core.persistence

/** A DAG, run or task row that the caller named does not exist. */
class NotFoundException(message: String) : RuntimeException(message)

/**
 * The guarded UPDATE touched no row because the row is no longer in the state the caller expected
 * (another writer moved it first). [actual] is the state read back after the failed UPDATE; nothing was written.
 *
 * Both are `TaskState` for a task transition and `RunState` for a run transition.
 */
class StaleTransitionException(
    val expected: Enum<*>,
    val actual: Enum<*>,
    message: String,
) : RuntimeException(message)