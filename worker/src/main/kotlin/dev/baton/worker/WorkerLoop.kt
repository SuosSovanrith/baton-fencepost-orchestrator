package dev.baton.worker

import dev.baton.core.dag.Pipeline
import dev.baton.core.dag.TaskContext
import dev.baton.core.dag.TaskState
import dev.baton.core.persistence.RunRepository
import dev.baton.core.persistence.WorkItem
import org.slf4j.LoggerFactory
import java.sql.SQLException
import javax.sql.DataSource

/**
 * Executes one task at a time. S3 is at-least-once: a task whose worker dies (or cannot record the result)
 * runs again if it has a retry left.
 *
 * Assumes it is the only worker, which [lock] enforces: that is why any task found RUNNING between two
 * executions belongs to nobody.
 */
class WorkerLoop(
    dataSource: DataSource,
    pipelines: List<Pipeline>,
    private val lock: WorkerLock,
) {
    private val log = LoggerFactory.getLogger(WorkerLoop::class.java)
    private val runs = RunRepository(dataSource)
    private val pipelines = pipelines.associateBy { it.definition.name }
    private var waitingForSchema = false

    /**
     * Fails orphaned tasks, then claims and executes at most one. Returns true if it executed one.
     * Returns false while the scheduler has not yet migrated the database. Other database errors are thrown.
     *
     * Not thread-safe: call from one thread.
     */
    fun runOnce(): Boolean {
        lock.ensureHeld()
        val task = try {
            failOrphans()
            runs.claimableTask()
        } catch (e: SQLException) {
            if (e.sqlState != UNDEFINED_TABLE) throw e
            if (!waitingForSchema) log.info("waiting for the scheduler to migrate the database")
            waitingForSchema = true
            return false
        }
        waitingForSchema = false
        if (task == null) return false

        if (task.state == TaskState.QUEUED) move(task, TaskState.QUEUED, TaskState.LEASED)
        move(task, TaskState.LEASED, TaskState.RUNNING)
        move(task, TaskState.RUNNING, execute(task))
        return true
    }

    /** S3 stopgap, to be replaced by S4's lease expiry. The scheduler then applies the retry rule. */
    private fun failOrphans() {
        for (task in runs.runningTasks()) {
            log.warn("run {} task '{}' was left RUNNING, marking it FAILED", task.runId, task.taskName)
            move(task, TaskState.RUNNING, TaskState.FAILED)
        }
    }

    /** Catches [Exception] only: an [Error] leaves the task RUNNING, as a crash would. */
    private fun execute(task: WorkItem): TaskState {
        val handler = pipelines[task.dagName]?.handlers?.get(task.taskName)
        if (handler == null) {
            log.error("no handler for '{}/{}' in this worker", task.dagName, task.taskName)
            return TaskState.FAILED
        }
        return try {
            handler.handle(TaskContext(task.dagName, task.taskName))
            TaskState.SUCCEEDED
        } catch (e: Exception) {
            log.error("run {} task '{}' failed", task.runId, task.taskName, e)
            TaskState.FAILED
        }
    }

    private fun move(task: WorkItem, from: TaskState, to: TaskState) {
        runs.transitionTask(task.runId, task.taskName, from, to)
    }

    private companion object {
        const val UNDEFINED_TABLE = "42P01"
    }
}
