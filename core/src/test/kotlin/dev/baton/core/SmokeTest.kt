package dev.baton.core

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe

class SmokeTest : FunSpec({
    test("test infrastructure is wired up") {
        (1 + 1) shouldBe 2
    }
})
