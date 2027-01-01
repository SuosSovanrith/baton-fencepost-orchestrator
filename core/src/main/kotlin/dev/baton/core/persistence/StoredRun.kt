package dev.baton.core.persistence

import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskState
import java.time.OffsetDateTime
import java.util.UUID

/** A DAG run row. [versionId] pins the stored definition version the run started with. */
data class RunRecord(
    val id: UUID,
    val dagName: String,
    val versionId: Long,
    val state: RunState,
)

/** One task's row within a run. [attempt] is 1-based and advances only on a retry. */
data class TaskRunRecord(
    val runId: UUID,
    val taskName: String,
    val state: TaskState,
    val attempt: Int,
)

/** A task a worker may act on, with the DAG name needed to find its handler. */
data class WorkItem(
    val runId: UUID,
    val dagName: String,
    val taskName: String,
    val state: TaskState,
)

enum class TransitionEntity { RUN, TASK }

/**
 * One accepted transition. For RUN entries [taskName] and [attempt] are null. For TASK entries [attempt] is the
 * attempt number after the transition (a retry logs the new, incremented attempt). States are the enum names.
 */
data class TransitionLogEntry(
    val id: Long,
    val entity: TransitionEntity,
    val runId: UUID,
    val taskName: String?,
    val from: String,
    val to: String,
    val attempt: Int?,
    val at: OffsetDateTime,
    /** Token the move was made under; null for moves without a lease. */
    val fencingToken: Long? = null,
)
