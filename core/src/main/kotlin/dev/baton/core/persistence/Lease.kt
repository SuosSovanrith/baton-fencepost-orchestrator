package dev.baton.core.persistence

import dev.baton.core.dag.TaskState
import java.util.UUID

/** Names one task of one run. This is all a queue message carries. */
data class TaskRef(val runId: UUID, val taskName: String)

/** A granted lease. [fencingToken] must accompany every write made under it. */
data class Lease(
    val runId: UUID,
    val dagName: String,
    val taskName: String,
    val attempt: Int,
    val fencingToken: Long,
    val owner: String,
) {
    val task: TaskRef get() = TaskRef(runId, taskName)
}

/**
 * The lease presented no longer allows the write: a newer token was granted, the task has left the state
 * the write needs, or (renewal only) the lease has expired. Nothing was written.
 */
class StaleLeaseException(
    val task: TaskRef,
    val presentedToken: Long,
    val currentToken: Long,
    val actualState: TaskState,
    message: String,
) : RuntimeException(message)
