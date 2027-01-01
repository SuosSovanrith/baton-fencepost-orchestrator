package dev.baton.core.persistence

import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskState
import io.kotest.matchers.nulls.shouldNotBeNull
import java.time.Duration
import java.util.UUID

/** Legal routes from a fresh (PENDING) task to each state. DEAD_LETTERED needs a task with maxRetries = 0. */
internal val taskPaths: Map<TaskState, List<TaskState>> = mapOf(
    TaskState.PENDING to emptyList<TaskState>(),
    TaskState.QUEUED to listOf(TaskState.QUEUED),
    TaskState.LEASED to listOf(TaskState.QUEUED, TaskState.LEASED),
    TaskState.RUNNING to listOf(TaskState.QUEUED, TaskState.LEASED, TaskState.RUNNING),
    TaskState.SUCCEEDED to listOf(TaskState.QUEUED, TaskState.LEASED, TaskState.RUNNING, TaskState.SUCCEEDED),
    TaskState.FAILED to listOf(TaskState.QUEUED, TaskState.LEASED, TaskState.RUNNING, TaskState.FAILED),
    TaskState.DEAD_LETTERED to listOf(
        TaskState.QUEUED, TaskState.LEASED, TaskState.RUNNING, TaskState.FAILED, TaskState.DEAD_LETTERED,
    ),
)

/** Legal routes from a fresh (CREATED) run to each state. */
internal val runPaths: Map<RunState, List<RunState>> = mapOf(
    RunState.CREATED to emptyList<RunState>(),
    RunState.RUNNING to listOf(RunState.RUNNING),
    RunState.SUCCEEDED to listOf(RunState.RUNNING, RunState.SUCCEEDED),
    RunState.FAILED to listOf(RunState.RUNNING, RunState.FAILED),
    RunState.PARTIALLY_FAILED to listOf(RunState.RUNNING, RunState.PARTIALLY_FAILED),
    RunState.CANCELLED to listOf(RunState.CANCELLED),
)

/**
 * Walks a fresh task to [target] the way production does: lease edges go through claim/start/complete.
 * A claim needs a RUNNING run, so a CREATED run is started first (one extra RUN log row).
 * Returns the lease, if the path took one.
 */
internal fun RunRepository.driveTask(runId: UUID, task: String, target: TaskState): Lease? {
    val path = taskPaths.getValue(target)
    if (TaskState.LEASED in path && getRun(runId)!!.state == RunState.CREATED) {
        transitionRun(runId, RunState.CREATED, RunState.RUNNING)
    }
    var current = TaskState.PENDING
    var lease: Lease? = null
    for (next in path) {
        when (next) {
            TaskState.LEASED -> lease = claim(runId, task, "driver", Duration.ofHours(1)).shouldNotBeNull()
            TaskState.RUNNING -> start(lease!!)
            TaskState.SUCCEEDED, TaskState.FAILED -> complete(lease!!, next)
            else -> transitionTask(runId, task, current, next)
        }
        current = next
    }
    return lease
}

/** Walks a fresh run to [target] through legal transitions. */
internal fun RunRepository.driveRun(runId: UUID, target: RunState) {
    var current = RunState.CREATED
    for (next in runPaths.getValue(target)) {
        transitionRun(runId, current, next)
        current = next
    }
}

/** What identifies a log entry, ignoring its timestamp. */
internal fun TransitionLogEntry.key(): List<Any?> = listOf(id, entity, runId, taskName, from, to, attempt)