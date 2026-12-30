package dev.baton.core.persistence

import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskState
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

/** Walks a fresh task to [target] through legal transitions. */
internal fun RunRepository.driveTask(runId: UUID, task: String, target: TaskState) {
    var current = TaskState.PENDING
    for (next in taskPaths.getValue(target)) {
        transitionTask(runId, task, current, next)
        current = next
    }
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