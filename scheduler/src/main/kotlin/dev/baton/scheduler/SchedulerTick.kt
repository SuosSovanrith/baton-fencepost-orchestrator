package dev.baton.scheduler

import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.RunOutcome
import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskState
import dev.baton.core.dag.TaskTransitions
import dev.baton.core.dag.readyTasks
import dev.baton.core.persistence.DagRepository
import dev.baton.core.persistence.RunRecord
import dev.baton.core.persistence.RunRepository
import dev.baton.core.persistence.StaleTransitionException
import dev.baton.core.queue.TaskQueue
import dev.baton.core.runtime.RetryDelay
import org.slf4j.LoggerFactory
import java.time.Duration
import javax.sql.DataSource

/**
 * One scheduling pass: take back expired leases, advance every CREATED or RUNNING run, then publish the
 * QUEUED tasks that are due. All state lives in Postgres, so a restarted scheduler simply carries on.
 * Only the scheduler publishes; a message is a wake-up, and the worker's claim decides.
 */
class SchedulerTick(
    dataSource: DataSource,
    private val queue: TaskQueue,
    private val republishAfter: Duration = Duration.ofSeconds(30),
    private val retryDelay: RetryDelay = RetryDelay.DEFAULT,
) {
    private val log = LoggerFactory.getLogger(SchedulerTick::class.java)
    private val dags = DagRepository(dataSource)
    private val runs = RunRepository(dataSource)

    /** Keyed by version id. Versions are insert-only, so an entry can never go stale. */
    private val definitions = HashMap<Long, DagDefinition>()

    /** Not thread-safe: call from one thread. A failure in one run does not stop the others. */
    fun tick() {
        reclaimExpiredLeases()
        for (run in runs.activeRuns()) {
            try {
                advance(run)
            } catch (e: StaleTransitionException) {
                log.info("run {} changed under us, will look again next tick: {}", run.id, e.message)
            } catch (e: Exception) {
                log.error("could not advance run {}", run.id, e)
            }
        }
        publishDueTasks()
    }

    /** One statement per task, so one that fails does not hold back the others. */
    private fun reclaimExpiredLeases() {
        for (task in runs.expiredLeases()) {
            try {
                runs.reclaimExpired(task)?.let { state ->
                    log.warn("lease on task '{}' of run {} expired; now {}", task.taskName, task.runId, state)
                }
            } catch (e: Exception) {
                log.error("could not reclaim task '{}' of run {}", task.taskName, task.runId, e)
            }
        }
    }

    /** Stops at the first failure: Redis is most likely down, and the rest stay due for the next tick. */
    private fun publishDueTasks() {
        for (task in runs.dueForPublish(republishAfter)) {
            try {
                queue.publish(task)
                runs.markPublished(task)
            } catch (e: Exception) {
                log.warn("could not publish task '{}' of run {}, retrying next tick: {}", task.taskName, task.runId, e.message)
                return
            }
        }
    }

    private fun advance(run: RunRecord) {
        val definition = definitions.getOrPut(run.versionId) {
            checkNotNull(dags.version(run.versionId)) { "version ${run.versionId} is missing" }.definition
        }
        if (run.state == RunState.CREATED) runs.transitionRun(run.id, RunState.CREATED, RunState.RUNNING)

        for (task in runs.tasks(run.id).filter { it.state == TaskState.FAILED }) {
            val maxRetries = checkNotNull(definition.taskNamed(task.taskName)).maxRetries
            val next = if (TaskTransitions.retriesRemain(task.attempt, maxRetries)) {
                TaskState.QUEUED
            } else {
                TaskState.DEAD_LETTERED
            }
            val delay = if (next == TaskState.QUEUED) retryDelay.after(task.attempt) else Duration.ZERO
            runs.transitionTask(run.id, task.taskName, TaskState.FAILED, next, delay)
        }

        for (task in definition.readyTasks(runs.taskStates(run.id))) {
            runs.transitionTask(run.id, task.name, TaskState.PENDING, TaskState.QUEUED)
        }

        val states = runs.taskStates(run.id)
        RunOutcome.of(definition, states)?.let { outcome ->
            runs.transitionRun(run.id, RunState.RUNNING, outcome)
            log.info("run {} of '{}' finished: {}", run.id, run.dagName, outcome)
            val blocked = RunOutcome.blockedTasks(definition, states)
            if (blocked.isNotEmpty()) {
                log.warn("run {}: tasks never run because a dependency was dead-lettered: {}", run.id, blocked)
            }
        }
    }
}
