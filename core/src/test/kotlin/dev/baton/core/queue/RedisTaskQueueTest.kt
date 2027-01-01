package dev.baton.core.queue

import dev.baton.core.persistence.TaskRef
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import java.time.Duration
import java.util.UUID

/** Redis only. */
class RedisTaskQueueTest : FunSpec({
    val redis = TestRedis.newContainer().apply { start() }
    val queue = TestRedis.queue(redis)

    afterSpec {
        queue.close()
        redis.stop()
    }
    beforeTest { TestRedis.flush(redis) }

    val first = TaskRef(UUID.randomUUID(), "a")
    val second = TaskRef(UUID.randomUUID(), "b")
    val block = Duration.ofMillis(100)

    test("delivers one message at a time in order; it stays pending until acknowledged, then is removed") {
        queue.publish(first)
        queue.publish(second)

        val delivery = queue.receive("c1", block).shouldNotBeNull()

        delivery.task shouldBe first
        TestRedis.pending(redis) shouldBe 1L
        queue.ack(delivery)
        TestRedis.pending(redis) shouldBe 0L
        TestRedis.length(redis) shouldBe 1L
        queue.drain() shouldBe listOf(second)
        queue.receive("c1", block) shouldBe null
    }

    test("another consumer takes over an entry a dead consumer never acknowledged") {
        queue.publish(first)
        queue.receive("dead", block).shouldNotBeNull()
        queue.claimStale("live", Duration.ofHours(1)) shouldBe null

        val taken = queue.claimStale("live", Duration.ZERO).shouldNotBeNull()

        taken.task shouldBe first
        queue.ack(taken)
        TestRedis.pending(redis) shouldBe 0L
    }

    test("keeps working after the stream and group are lost") {
        queue.publish(first)
        queue.drain() shouldBe listOf(first)
        TestRedis.flush(redis)

        queue.receive("c1", block) shouldBe null
        queue.publish(second)

        queue.drain() shouldBe listOf(second)
    }
})
