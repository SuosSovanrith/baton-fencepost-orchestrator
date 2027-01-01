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
import org.slf4j.LoggerFactory
import java.time.Duration
import javax.sql.DataSource

/**
 * One scheduling pass over every CREATED or RUNNING run. All state lives in Postgres, so a restarted
 * scheduler simply carries on. Moving a task to QUEUED is the handoff to the worker.
 */
class SchedulerTick(
    dataSource: DataSource,
    private val queue: TaskQueue,
    private val republishAfter: Duration = Duration.ofSeconds(30),
) {
    private val log = LoggerFactory.getLogger(SchedulerTick::class.java)
    private val dags = DagRepository(dataSource)
    private val runs = RunRepository(dataSource)

    /** Keyed by version id. Versions are insert-only, so an entry can never go stale. */
    private val definitions = HashMap<Long, DagDefinition>()

    /** Not thread-safe: call from one thread. A failure in one run does not stop the others. */
    fun tick() {
        for (run in runs.activeRuns()) {
            try {
                advance(run)
            } catch (e: StaleTransitionException) {
                log.info("run {} changed under us, will look again next tick: {}", run.id, e.message)
            } catch (e: Exception) {
                log.error("could not advance run {}", run.id, e)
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
            runs.transitionTask(run.id, task.taskName, TaskState.FAILED, next)
        }

        for (task in definition.readyTasks(runs.taskStates(run.id))) {
            runs.transitionTask(run.id, task.name, TaskState.PENDING, TaskState.QUEUED)
        }

        RunOutcome.of(definition, runs.taskStates(run.id))?.let { outcome ->
            runs.transitionRun(run.id, RunState.RUNNING, outcome)
            log.info("run {} of '{}' finished: {}", run.id, run.dagName, outcome)
        }
    }
}
