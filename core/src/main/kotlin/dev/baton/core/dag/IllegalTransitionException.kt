package dev.baton.core.dag

/** A requested state change that the state machine does not allow. */
open class IllegalTransitionException(message: String) : RuntimeException(message)

/**
 * The edge exists in the state machine, but the retry guard forbids it for this task:
 * FAILED -> QUEUED needs a retry left, FAILED -> DEAD_LETTERED needs none left.
 *
 * [attempt] is the 1-based attempt that just failed; [maxRetries] is the task's retry budget.
 */
class RetryGuardException(
    val attempt: Int,
    val maxRetries: Int,
    message: String,
) : IllegalTransitionException(message)

/** The edge is legal but belongs to a lease holder or the reaper, so `transitionTask` refuses it. */
class LeaseRequiredException(message: String) : IllegalTransitionException(message)
