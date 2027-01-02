package dev.baton.worker

import dev.baton.core.dag.Pipeline
import dev.baton.core.dag.TaskContext
import dev.baton.core.dag.TaskState
import dev.baton.core.persistence.Lease
import dev.baton.core.persistence.RunRepository
import dev.baton.core.persistence.StaleLeaseException
import dev.baton.core.queue.Delivery
import dev.baton.core.queue.TaskQueue
import dev.baton.core.runtime.Backoff
import org.slf4j.LoggerFactory
import java.time.Duration
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import javax.sql.DataSource

data class WorkerSettings(
    val workerId: String,
    val leaseTtl: Duration = Duration.ofSeconds(30),
    val heartbeatInterval: Duration = Duration.ofSeconds(10),
    val claimIdle: Duration = Duration.ofSeconds(30),
    val receiveBlock: Duration = Duration.ofMillis(500),
    val backoffInitial: Duration = Duration.ofMillis(500),
    val backoffMax: Duration = Duration.ofSeconds(10),
)

/**
 * Takes one message at a time: claim, acknowledge, run. A heartbeat renews the lease while the handler runs.
 * A failed renewal never aborts the handler or skips the finish; the fenced finish decides.
 *
 * Any throwable from a handler fails the task, except [VirtualMachineError], which is rethrown with the
 * task left RUNNING for the reaper. A database error after the claim also leaves the task to the reaper.
 *
 * The fencing token protects task state only. It does not stop a late handler from writing its own data.
 */
class WorkerLoop(
    dataSource: DataSource,
    pipelines: List<Pipeline>,
    private val queue: TaskQueue,
    private val settings: WorkerSettings,
) {
    private val log = LoggerFactory.getLogger(WorkerLoop::class.java)
    private val runs = RunRepository(dataSource)
    private val pipelines = pipelines.associateBy { it.definition.name }
    private val backoff = Backoff(settings.backoffInitial, settings.backoffMax)

    /** The delay after the latest Redis failure; zero while Redis is healthy. */
    val redisBackoff: Duration get() = backoff.current

    /** Returns true if it consumed a message. Not thread-safe: call from one thread. */
    fun runOnce(): Boolean {
        val delivery = try {
            queue.claimStale(settings.workerId, settings.claimIdle)
                ?: queue.receive(settings.workerId, settings.receiveBlock)
        } catch (e: Exception) {
            val delay = backoff.next()
            log.warn("cannot read the task queue, waiting {}: {}", delay, e.message)
            Thread.sleep(delay.toMillis())
            return false
        }
        backoff.reset()
        if (delivery == null) return false

        val task = delivery.task
        val lease = try {
            runs.claim(task.runId, task.taskName, settings.workerId, settings.leaseTtl)
        } catch (e: Exception) {
            // Not acknowledged: it is taken over later, and the scheduler publishes again anyway.
            log.error("could not claim task '{}' of run {}", task.taskName, task.runId, e)
            return false
        }
        acknowledge(delivery)
        if (lease != null) execute(lease)
        return true
    }

    private fun acknowledge(delivery: Delivery) {
        try {
            queue.ack(delivery)
        } catch (e: Exception) {
            // Harmless: a redelivered message no longer matches a QUEUED task. The claim stands.
            log.warn("could not acknowledge message {}: {}", delivery.id, e.message)
        }
    }

    private fun execute(lease: Lease) {
        try {
            runs.start(lease)
        } catch (e: StaleLeaseException) {
            log.warn("lost the lease before starting: {}", e.message)
            return
        }

        val heartbeat = startHeartbeat(lease)
        val outcome = try {
            runHandler(lease)
        } finally {
            heartbeat.close()
        }

        try {
            runs.complete(lease, outcome.result, outcome.cause)
        } catch (e: StaleLeaseException) {
            log.warn("result {} discarded: {}", outcome.result, e.message)
        }
    }

    private class Outcome(val result: TaskState, val cause: String? = null)

    private fun runHandler(lease: Lease): Outcome {
        val handler = pipelines[lease.dagName]?.handlers?.get(lease.taskName)
        if (handler == null) {
            val cause = "no handler for task '${lease.taskName}' of DAG '${lease.dagName}'"
            log.error(cause)
            return Outcome(TaskState.FAILED, cause)
        }
        return try {
            handler.handle(TaskContext(lease.dagName, lease.taskName, lease.attempt, lease.fencingToken))
            Outcome(TaskState.SUCCEEDED)
        } catch (e: VirtualMachineError) {
            throw e
        } catch (e: Throwable) {
            log.error("task '{}' of run {} failed", lease.taskName, lease.runId, e)
            Outcome(TaskState.FAILED, e.toString())
        } finally {
            // An interrupt flag left by the handler would break the heartbeat shutdown and the finish.
            Thread.interrupted()
        }
    }

    /** Renews every heartbeat interval until closed. Close waits for a renewal already in progress. */
    private fun startHeartbeat(lease: Lease): AutoCloseable {
        val executor = Executors.newSingleThreadScheduledExecutor { runnable ->
            Thread(runnable, "heartbeat-${lease.taskName}").apply { isDaemon = true }
        }
        val interval = settings.heartbeatInterval.toMillis()
        executor.scheduleWithFixedDelay(
            {
                try {
                    runs.renew(lease, settings.leaseTtl)
                } catch (e: Exception) {
                    // Must not propagate: that would end the schedule.
                    log.warn("could not renew the lease on task '{}': {}", lease.taskName, e.message)
                }
            },
            interval,
            interval,
            TimeUnit.MILLISECONDS,
        )
        return AutoCloseable {
            executor.shutdown()
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                log.warn("heartbeat of task '{}' is still busy", lease.taskName)
            }
        }
    }
}
