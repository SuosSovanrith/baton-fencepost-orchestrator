package dev.baton.core.dag

/**
 * DAG-run states from design section 6.2.
 *
 * This is only the vocabulary. Which transitions are legal is decided by [RunTransitions];
 * which terminal state a settled run gets is decided by [RunOutcome].
 */
enum class RunState {
    CREATED,
    RUNNING,
    SUCCEEDED,
    FAILED,
    PARTIALLY_FAILED,
    CANCELLED,
}