package dev.baton.core.dag

import io.kotest.assertions.throwables.shouldThrowExactly
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe

class RunTransitionsTest : FunSpec({
    // Design section 6.2, plus CREATED -> CANCELLED (approved in S2).
    val legal = setOf(
        RunState.CREATED to RunState.RUNNING,
        RunState.CREATED to RunState.CANCELLED,
        RunState.RUNNING to RunState.SUCCEEDED,
        RunState.RUNNING to RunState.FAILED,
        RunState.RUNNING to RunState.PARTIALLY_FAILED,
        RunState.RUNNING to RunState.CANCELLED,
    )
    val allPairs = RunState.entries.flatMap { from -> RunState.entries.map { to -> from to to } }

    test("the table has exactly six legal edges") {
        legal.size shouldBe 6
        allPairs.filter { (from, to) -> RunTransitions.isLegal(from, to) }.toSet() shouldBe legal
        for ((from, to) in legal) RunTransitions.requireLegal(from, to)
    }

    test("the other 30 of the 36 pairs are illegal, including staying in the same state") {
        val illegal = allPairs.filter { it !in legal }
        illegal.size shouldBe 30
        for ((from, to) in illegal) {
            RunTransitions.isLegal(from, to) shouldBe false
            shouldThrowExactly<IllegalTransitionException> { RunTransitions.requireLegal(from, to) }
        }
    }

    test("the four end states are terminal and have no exits") {
        val terminal = setOf(RunState.SUCCEEDED, RunState.FAILED, RunState.PARTIALLY_FAILED, RunState.CANCELLED)
        RunState.entries.filter { RunTransitions.isTerminal(it) }.toSet() shouldBe terminal
        for (state in terminal) RunTransitions.legalTargets(state) shouldBe emptySet()
    }

    test("every state has an entry in the table") {
        for (state in RunState.entries) RunTransitions.legalTargets(state)
    }
})