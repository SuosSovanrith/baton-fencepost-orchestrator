package dev.baton.core.queue

import dev.baton.core.ComposeImages
import dev.baton.core.persistence.TaskRef
import org.testcontainers.containers.GenericContainer
import org.testcontainers.utility.DockerImageName
import redis.clients.jedis.Jedis
import redis.clients.jedis.exceptions.JedisDataException
import java.time.Duration

/** Concrete subtype so Kotlin can satisfy GenericContainer's self-referential type parameter. */
class RedisTestContainer(image: DockerImageName) : GenericContainer<RedisTestContainer>(image)

/** Shared plumbing for the Redis-backed specs. Each spec starts and stops its own single container. */
object TestRedis {
    fun newContainer(): RedisTestContainer =
        RedisTestContainer(DockerImageName.parse(ComposeImages.of("redis"))).withExposedPorts(6379)

    fun queue(container: RedisTestContainer): RedisTaskQueue =
        RedisTaskQueue(container.host, container.getMappedPort(6379))

    /** A queue pointed at a port nothing listens on: "Redis is down". */
    fun unreachableQueue(): RedisTaskQueue = RedisTaskQueue("127.0.0.1", 1)

    private fun <T> withClient(container: RedisTestContainer, block: (Jedis) -> T): T =
        Jedis(container.host, container.getMappedPort(6379)).use(block)

    /** Removes everything, stream and consumer group included. */
    fun flush(container: RedisTestContainer) {
        withClient(container) { it.flushAll() }
    }

    /** Entries in the task stream, delivered or not. */
    fun length(container: RedisTestContainer): Long = withClient(container) { it.xlen(RedisTaskQueue.STREAM) }

    /** Delivered but unacknowledged entries; 0 while the group does not exist. */
    fun pending(container: RedisTestContainer): Long = withClient(container) {
        try {
            it.xpending(RedisTaskQueue.STREAM, RedisTaskQueue.GROUP).total
        } catch (e: JedisDataException) {
            0L
        }
    }
}

/** Receives and acknowledges everything waiting, in order. */
fun TaskQueue.drain(): List<TaskRef> =
    generateSequence { receive("test-drain", Duration.ofMillis(100))?.also { ack(it) } }.map { it.task }.toList()
