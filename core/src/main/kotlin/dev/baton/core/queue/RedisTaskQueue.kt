package dev.baton.core.queue

import dev.baton.core.persistence.TaskRef
import org.slf4j.LoggerFactory
import redis.clients.jedis.RedisClient
import redis.clients.jedis.StreamEntryID
import redis.clients.jedis.exceptions.JedisDataException
import redis.clients.jedis.params.XAddParams
import redis.clients.jedis.params.XAutoClaimParams
import redis.clients.jedis.params.XReadGroupParams
import redis.clients.jedis.resps.StreamEntry
import java.time.Duration
import java.util.UUID

/**
 * Redis Streams [TaskQueue]. Connects lazily, so constructing it never fails when Redis is down.
 * The group reads from the start of the stream and is recreated if it disappears. Thread-safe (pooled).
 */
class RedisTaskQueue(host: String, port: Int) : TaskQueue {
    private val log = LoggerFactory.getLogger(RedisTaskQueue::class.java)
    private val redis: RedisClient = RedisClient.create(host, port)

    /** Where the next XAUTOCLAIM scan of the pending list starts. */
    @Volatile
    private var scanFrom = StreamEntryID(0, 0)

    override fun publish(task: TaskRef) {
        redis.xadd(STREAM, XAddParams.xAddParams(), mapOf(RUN to task.runId.toString(), TASK to task.taskName))
    }

    override fun receive(consumer: String, block: Duration): Delivery? {
        require(block > Duration.ZERO) { "block must be positive: XREADGROUP treats 0 as forever" }
        val params = XReadGroupParams.xReadGroupParams().count(1).block(block.toMillis().toInt().coerceAtLeast(1))
        val reply = withGroup {
            redis.xreadGroup(GROUP, consumer, params, mapOf(STREAM to StreamEntryID.XREADGROUP_UNDELIVERED_ENTRY))
        }
        return reply?.firstOrNull()?.value?.firstOrNull()?.let(::delivery)
    }

    override fun claimStale(consumer: String, minIdle: Duration): Delivery? {
        val params = XAutoClaimParams.xAutoClaimParams().count(1)
        val reply = withGroup { redis.xautoclaim(STREAM, GROUP, consumer, minIdle.toMillis(), scanFrom, params) }
        scanFrom = reply.key
        return reply.value.firstOrNull()?.let(::delivery)
    }

    override fun ack(delivery: Delivery) {
        remove(StreamEntryID(delivery.id))
    }

    override fun close() = redis.close()

    private fun remove(id: StreamEntryID) {
        redis.xack(STREAM, GROUP, id)
        redis.xdel(STREAM, id)
    }

    /** An entry that cannot be read is dropped, or it would be taken over again for ever. */
    private fun delivery(entry: StreamEntry): Delivery? {
        val runId = entry.fields[RUN]?.let { runCatching { UUID.fromString(it) }.getOrNull() }
        val taskName = entry.fields[TASK]
        if (runId == null || taskName == null) {
            log.warn("dropping unreadable stream entry {}: {}", entry.id, entry.fields)
            remove(entry.id)
            return null
        }
        return Delivery(entry.id.toString(), TaskRef(runId, taskName))
    }

    private fun <T> withGroup(command: () -> T): T =
        try {
            command()
        } catch (e: JedisDataException) {
            if (e.message?.startsWith("NOGROUP") != true) throw e
            createGroup()
            command()
        }

    private fun createGroup() {
        try {
            redis.xgroupCreate(STREAM, GROUP, StreamEntryID(0, 0), true)
        } catch (e: JedisDataException) {
            if (e.message?.startsWith("BUSYGROUP") != true) throw e // another consumer created it first
        }
    }

    companion object {
        const val STREAM = "baton:tasks"
        const val GROUP = "baton-workers"
        private const val RUN = "run"
        private const val TASK = "task"
    }
}
