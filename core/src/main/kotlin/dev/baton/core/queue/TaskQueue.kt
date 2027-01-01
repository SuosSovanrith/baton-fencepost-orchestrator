package dev.baton.core.queue

import dev.baton.core.persistence.TaskRef
import java.time.Duration

/** One delivered message. [id] is what gets acknowledged. */
data class Delivery(val id: String, val task: TaskRef)

/** Wake-ups only; Postgres decides who may run a task. Duplicates and stale messages are harmless. */
interface TaskQueue : AutoCloseable {
    fun publish(task: TaskRef)

    /** At most one new message, waiting up to [block] (which must be positive). */
    fun receive(consumer: String, block: Duration): Delivery?

    /** At most one message another consumer has left unacknowledged for [minIdle]. */
    fun claimStale(consumer: String, minIdle: Duration): Delivery?

    /** Acknowledges and removes the message. */
    fun ack(delivery: Delivery)
}
