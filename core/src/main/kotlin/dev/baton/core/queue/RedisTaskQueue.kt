package dev.baton.core.queue

import dev.baton.core.persistence.TaskRef
import java.time.Duration

/**
 * Redis Streams [TaskQueue]. Connects lazily, so constructing it never fails when Redis is down.
 * The group reads from the start of the stream and is recreated if it disappears.
 *
 * S4 scaffolding: does nothing yet.
 */
class RedisTaskQueue(private val host: String, private val port: Int) : TaskQueue {
    override fun publish(task: TaskRef) {}

    override fun receive(consumer: String, block: Duration): Delivery? = null

    override fun claimStale(consumer: String, minIdle: Duration): Delivery? = null

    override fun ack(delivery: Delivery) {}

    override fun close() {}

    companion object {
        const val STREAM = "baton:tasks"
        const val GROUP = "baton-workers"
    }
}
