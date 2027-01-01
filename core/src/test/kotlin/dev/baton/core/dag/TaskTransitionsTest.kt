package dev.baton.core.dag

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.assertions.throwables.shouldThrowExactly
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe

class TaskTransitionsTest : FunSpec({
    // Written out independently of the implementation: design section 6.1,
    // including the two lease-expiry edges added in S4.
    val legal = setOf(
        TaskState.PENDING to TaskState.QUEUED,
        TaskState.QUEUED to TaskState.LEASED,
        TaskState.LEASED to TaskState.RUNNING,
        TaskState.LEASED to TaskState.QUEUED,
        TaskState.RUNNING to TaskState.QUEUED,
        TaskState.RUNNING to TaskState.SUCCEEDED,
        TaskState.RUNNING to TaskState.FAILED,
        TaskState.FAILED to TaskState.QUEUED,
        TaskState.FAILED to TaskState.DEAD_LETTERED,
    )
    val allPairs = TaskState.entries.flatMap { from -> TaskState.entries.map { to -> from to to } }

    test("the table has exactly the nine edges of section 6.1") {
        legal.size shouldBe 9
        allPairs.filter { (from, to) -> TaskTransitions.isLegal(from, to) }.toSet() shouldBe legal
        for ((from, to) in legal) TaskTransitions.requireLegal(from, to)
    }

    test("the other 40 of the 49 pairs are illegal, including staying in the same state") {
        val illegal = allPairs.filter { it !in legal }
        illegal.size shouldBe 40
        for ((from, to) in illegal) {
            TaskTransitions.isLegal(from, to) shouldBe false
            shouldThrowExactly<IllegalTransitionException> { TaskTransitions.requireLegal(from, to) }
        }
    }

    test("SUCCEEDED and DEAD_LETTERED are the only terminal states") {
        TaskState.entries.filter { TaskTransitions.isTerminal(it) }.toSet() shouldBe
                setOf(TaskState.SUCCEEDED, TaskState.DEAD_LETTERED)
    }

    test("every state has an entry in the table") {
        for (state in TaskState.entries) TaskTransitions.legalTargets(state)
    }

    test("maxRetries 0: the first failure dead-letters and a retry is refused") {
        TaskTransitions.retriesRemain(1, 0) shouldBe false
        TaskTransitions.requireRetryGuard(TaskState.FAILED, TaskState.DEAD_LETTERED, 1, 0)
        val refused = shouldThrow<RetryGuardException> {
            TaskTransitions.requireRetryGuard(TaskState.FAILED, TaskState.QUEUED, 1, 0)
        }
        refused.attempt shouldBe 1
        refused.maxRetries shouldBe 0
    }

    test("maxRetries 2: two retries are allowed, the third failure dead-letters") {
        TaskTransitions.requireRetryGuard(TaskState.FAILED, TaskState.QUEUED, 1, 2)
        TaskTransitions.requireRetryGuard(TaskState.FAILED, TaskState.QUEUED, 2, 2)
        shouldThrow<RetryGuardException> { TaskTransitions.requireRetryGuard(TaskState.FAILED, TaskState.QUEUED, 3, 2) }
        shouldThrow<RetryGuardException> { TaskTransitions.requireRetryGuard(TaskState.FAILED, TaskState.DEAD_LETTERED, 1, 2) }
        shouldThrow<RetryGuardException> { TaskTransitions.requireRetryGuard(TaskState.FAILED, TaskState.DEAD_LETTERED, 2, 2) }
        TaskTransitions.requireRetryGuard(TaskState.FAILED, TaskState.DEAD_LETTERED, 3, 2)
    }

    test("a task makes exactly 1 + maxRetries attempts before it is dead-lettered") {
        for (maxRetries in 0..5) {
            var attempt = 1
            while (true) {
                if (TaskTransitions.retriesRemain(attempt, maxRetries)) {
                    TaskTransitions.requireRetryGuard(TaskState.FAILED, TaskState.QUEUED, attempt, maxRetries)
                    attempt = TaskTransitions.attemptAfter(TaskState.FAILED, TaskState.QUEUED, attempt)
                } else {
                    TaskTransitions.requireRetryGuard(TaskState.FAILED, TaskState.DEAD_LETTERED, attempt, maxRetries)
                    break
                }
            }
            attempt shouldBe 1 + maxRetries
        }
    }

    test("reclaiming a RUNNING task needs an attempt left; reclaiming a LEASED one does not") {
        TaskTransitions.requireRetryGuard(TaskState.RUNNING, TaskState.QUEUED, 1, 1)
        shouldThrow<RetryGuardException> {
            TaskTransitions.requireRetryGuard(TaskState.RUNNING, TaskState.QUEUED, 1, 0)
        }
        TaskTransitions.requireRetryGuard(TaskState.LEASED, TaskState.QUEUED, 1, 0)
    }

    test("the retry guard constrains only the edges out of FAILED and RUNNING -> QUEUED") {
        val guarded = setOf(TaskState.RUNNING to TaskState.QUEUED)
        for ((from, to) in legal.filter { it.first != TaskState.FAILED && it !in guarded }) {
            for (attempt in 1..4) TaskTransitions.requireRetryGuard(from, to, attempt, 0)
        }
    }

    test("an illegal edge fails as a plain IllegalTransitionException, not a guard violation") {
        shouldThrowExactly<IllegalTransitionException> {
            TaskTransitions.requireRetryGuard(TaskState.SUCCEEDED, TaskState.QUEUED, 1, 5)
        }
    }

    test("only FAILED -> QUEUED and RUNNING -> QUEUED advance the attempt") {
        for ((from, to) in allPairs) {
            val spends = to == TaskState.QUEUED && (from == TaskState.FAILED || from == TaskState.RUNNING)
            val expected = if (spends) 4 else 3
            TaskTransitions.attemptAfter(from, to, 3) shouldBe expected
        }
    }

    test("attempt is 1-based and maxRetries is non-negative") {
        shouldThrow<IllegalArgumentException> { TaskTransitions.retriesRemain(0, 1) }
        shouldThrow<IllegalArgumentException> { TaskTransitions.retriesRemain(1, -1) }
    }
})