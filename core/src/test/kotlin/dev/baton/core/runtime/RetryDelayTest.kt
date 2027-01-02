package dev.baton.core.runtime

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import java.time.Duration

class RetryDelayTest : FunSpec({
    fun s(value: Long) = Duration.ofSeconds(value)

    test("doubles from the initial delay up to the maximum") {
        val delay = RetryDelay(s(5), s(60))

        (1..6).map { delay.after(it) } shouldBe listOf(s(5), s(10), s(20), s(40), s(60), s(60))
    }

    test("a huge attempt number gives the maximum without overflowing") {
        RetryDelay(s(5), s(60)).after(Int.MAX_VALUE) shouldBe s(60)
    }

    test("rejects a negative delay, a maximum below the initial delay and an attempt below 1") {
        shouldThrow<IllegalArgumentException> { RetryDelay(s(-1), s(60)) }
        shouldThrow<IllegalArgumentException> { RetryDelay(s(5), s(4)) }
        shouldThrow<IllegalArgumentException> { RetryDelay(s(5), s(60)).after(0) }
    }
})
