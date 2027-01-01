package dev.baton.worker

import dev.baton.core.dag.Pipeline
import dev.baton.core.queue.TaskQueue
import java.time.Duration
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
 * S4 scaffolding: does nothing yet.
 */
class WorkerLoop(
    private val dataSource: DataSource,
    private val pipelines: List<Pipeline>,
    private val queue: TaskQueue,
    private val settings: WorkerSettings,
) {
    /** The delay after the latest Redis failure; zero while Redis is healthy. */
    val redisBackoff: Duration = Duration.ZERO

    /** Returns true if it consumed a message. Not thread-safe: call from one thread. */
    fun runOnce(): Boolean = false
}
