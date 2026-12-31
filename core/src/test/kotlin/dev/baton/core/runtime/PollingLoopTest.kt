package dev.baton.core.runtime

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class PollingLoopTest : FunSpec({
    val idle = Duration.ofMillis(10)
    val patience = Duration.ofSeconds(5)

    fun CountDownLatch.arrived() = await(5, TimeUnit.SECONDS)

    test("keeps polling after a step throws, as it would on a transient database error") {
        val calls = AtomicInteger()
        val third = CountDownLatch(1)
        PollingLoop("t", idle, patience) {
            val n = calls.incrementAndGet()
            if (n == 1) throw java.sql.SQLException("connection reset")
            if (n >= 3) third.countDown()
            false
        }.use {
            it.start()
            third.arrived() shouldBe true
        }
    }

    test("close waits for the step in flight and starts no more") {
        val started = CountDownLatch(1)
        val release = CountDownLatch(1)
        val finished = AtomicBoolean()
        val calls = AtomicInteger()
        val loop = PollingLoop("t", idle, patience) {
            calls.incrementAndGet()
            started.countDown()
            release.await()
            finished.set(true)
            true
        }
        loop.start()
        started.arrived() shouldBe true
        val releaser = Thread {
            Thread.sleep(200)
            release.countDown()
        }.apply { start() }

        loop.close()

        finished.get() shouldBe true
        loop.isAlive shouldBe false
        calls.get() shouldBe 1
        releaser.join()
    }

    test("close gives up after the shutdown timeout without interrupting the step") {
        val started = CountDownLatch(1)
        val release = CountDownLatch(1)
        val loop = PollingLoop("t", idle, Duration.ofMillis(100)) {
            started.countDown()
            release.await()
            true
        }
        loop.start()
        started.arrived() shouldBe true

        loop.close()

        loop.isAlive shouldBe true
        release.countDown()
    }

    test("an Error ends the loop and reaches onFatal") {
        val fatal = CountDownLatch(1)
        val loop = PollingLoop("t", idle, patience, onFatal = { fatal.countDown() }) { throw AssertionError("boom") }
        loop.start()
        fatal.arrived() shouldBe true
        loop.close()
        loop.isAlive shouldBe false
    }
})
