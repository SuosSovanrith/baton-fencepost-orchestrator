package dev.baton.core.runtime

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import java.time.Duration

class BackoffTest : FunSpec({
    test("doubles up to the maximum and starts over after reset") {
        fun ms(value: Long) = Duration.ofMillis(value)
        val backoff = Backoff(ms(10), ms(40))

        List(4) { backoff.next() } shouldBe listOf(ms(10), ms(20), ms(40), ms(40))
        backoff.current shouldBe ms(40)
        backoff.reset()
        backoff.current shouldBe Duration.ZERO
        backoff.next() shouldBe ms(10)
    }
})
