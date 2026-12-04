package dev.baton.core.dag

/**
 * Task-attempt states from design section 6.1.
 *
 * This is only the vocabulary. Which transitions are legal is decided in S2.
 */
enum class TaskState {
    PENDING,
    QUEUED,
    LEASED,
    RUNNING,
    SUCCEEDED,
    FAILED,
    DEAD_LETTERED,
}