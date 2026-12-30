package dev.baton.core.dag

/**
 * The task state machine of design section 6.1 as data. Pure: no DB, no clock.
 *
 * Seven legal edges:
 * ```
 * PENDING -> QUEUED -> LEASED -> RUNNING -> SUCCEEDED
 *                                  RUNNING -> FAILED -> QUEUED        (a retry remains)
 *                                             FAILED -> DEAD_LETTERED (no retry remains)
 * ```
 * Everything else, including staying in the same state, is illegal.
 *
 * Retry guard: [attempt] is 1-based and counts the attempt that just failed. A retry remains while
 * `attempt <= maxRetries`, so a task makes `1 + maxRetries` attempts in total. FAILED -> QUEUED
 * moves to the next attempt ([attemptAfter]).
 *
 * The persistence layer repeats the guard inside its guarded UPDATE so concurrent writers cannot
 * skip it; this object is the single definition both sides must agree with.
 */
object TaskTransitions {
    private val edges: Map<TaskState, Set<TaskState>> = mapOf(
        TaskState.PENDING to setOf(TaskState.QUEUED),
        TaskState.QUEUED to setOf(TaskState.LEASED),
        TaskState.LEASED to setOf(TaskState.RUNNING),
        TaskState.RUNNING to setOf(TaskState.SUCCEEDED, TaskState.FAILED),
        TaskState.FAILED to setOf(TaskState.QUEUED, TaskState.DEAD_LETTERED),
        TaskState.SUCCEEDED to emptySet<TaskState>(),
        TaskState.DEAD_LETTERED to emptySet<TaskState>(),
    )

    /** States reachable from [from] in one step. */
    fun legalTargets(from: TaskState): Set<TaskState> = edges.getValue(from)

    fun isLegal(from: TaskState, to: TaskState): Boolean = to in legalTargets(from)

    /** A state with no exits. */
    fun isTerminal(state: TaskState): Boolean = legalTargets(state).isEmpty()

    /** Checks the edge only (no retry guard). Throws [IllegalTransitionException]. */
    fun requireLegal(from: TaskState, to: TaskState) {
        if (!isLegal(from, to)) {
            throw IllegalTransitionException("task transition $from -> $to is not allowed")
        }
    }

    /** True while the task may be retried after the failed [attempt] (1-based). */
    fun retriesRemain(attempt: Int, maxRetries: Int): Boolean {
        require(attempt >= 1) { "attempt is 1-based, got $attempt" }
        require(maxRetries >= 0) { "maxRetries must be non-negative, got $maxRetries" }
        return attempt <= maxRetries
    }

    /**
     * Checks the edge and, for the two edges out of FAILED, the retry guard.
     * An illegal edge throws [IllegalTransitionException]; a guard violation throws [RetryGuardException].
     */
    fun requireRetryGuard(from: TaskState, to: TaskState, attempt: Int, maxRetries: Int) {
        requireLegal(from, to)
        if (from != TaskState.FAILED) return
        val remain = retriesRemain(attempt, maxRetries)
        if (to == TaskState.QUEUED && !remain) {
            throw RetryGuardException(
                attempt,
                maxRetries,
                "cannot retry: attempt $attempt failed and maxRetries=$maxRetries leaves no retry",
            )
        }
        if (to == TaskState.DEAD_LETTERED && remain) {
            throw RetryGuardException(
                attempt,
                maxRetries,
                "cannot dead-letter: attempt $attempt failed but maxRetries=$maxRetries still allows a retry",
            )
        }
    }

    /** The attempt number a task has after moving [from] -> [to]: only a retry (FAILED -> QUEUED) advances it. */
    fun attemptAfter(from: TaskState, to: TaskState, attempt: Int): Int =
        if (from == TaskState.FAILED && to == TaskState.QUEUED) attempt + 1 else attempt
}