package dev.baton.core.dag

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain

class RunOutcomeTest : FunSpec({
    fun dag(vararg tasks: Pair<String, List<String>>) =
        DagDefinition("d", tasks.map { (name, deps) -> TaskDefinition(name, deps) })

    fun states(vararg entries: Pair<String, TaskState>): Map<String, TaskState> = mapOf(*entries)

    val S = TaskState.SUCCEEDED
    val D = TaskState.DEAD_LETTERED
    val P = TaskState.PENDING

    val linear = dag("a" to emptyList(), "b" to listOf("a"), "c" to listOf("b"))
    val diamond = dag(
        "a" to emptyList(),
        "b" to listOf("a"),
        "c" to listOf("a"),
        "d" to listOf("b", "c"),
    )
    // Two independent three-task branches, the shape of the weather + OpenAQ pipeline.
    val twoSource = dag(
        "w_ingest" to emptyList(),
        "w_transform" to listOf("w_ingest"),
        "w_store" to listOf("w_transform"),
        "aq_ingest" to emptyList(),
        "aq_transform" to listOf("aq_ingest"),
        "aq_store" to listOf("aq_transform"),
    )

    test("not settled: a task that is still moving keeps the run open") {
        for (moving in listOf(TaskState.QUEUED, TaskState.LEASED, TaskState.RUNNING, TaskState.FAILED)) {
            RunOutcome.of(linear, states("a" to S, "b" to moving, "c" to P)) shouldBe null
        }
        RunOutcome.of(linear, states("a" to P, "b" to P, "c" to P)) shouldBe null
    }

    test("not settled: a pending task with no dead-lettered ancestor is not blocked") {
        val twoRoots = dag("a" to emptyList(), "b" to emptyList())
        RunOutcome.blockedTasks(twoRoots, states("a" to D, "b" to P)) shouldBe emptySet()
        RunOutcome.of(twoRoots, states("a" to D, "b" to P)) shouldBe null
    }

    test("every task succeeded: SUCCEEDED") {
        RunOutcome.of(linear, states("a" to S, "b" to S, "c" to S)) shouldBe RunState.SUCCEEDED
        RunOutcome.blockedTasks(linear, states("a" to S, "b" to S, "c" to S)) shouldBe emptySet()
    }

    test("linear chain with the middle task dead-lettered: C is blocked, run is FAILED") {
        val s = states("a" to S, "b" to D, "c" to P)
        RunOutcome.blockedTasks(linear, s) shouldBe setOf("c")
        RunOutcome.of(linear, s) shouldBe RunState.FAILED
    }

    test("transitive blocking: A dead-lettered blocks B and C, and the run settles as FAILED") {
        val s = states("a" to D, "b" to P, "c" to P)
        RunOutcome.blockedTasks(linear, s) shouldBe setOf("b", "c")
        RunOutcome.of(linear, s) shouldBe RunState.FAILED
    }

    test("a single dead-lettered task is a failed run") {
        RunOutcome.of(dag("only" to emptyList()), states("only" to D)) shouldBe RunState.FAILED
    }

    test("diamond with an independent success: PARTIALLY_FAILED") {
        val s = states("a" to S, "b" to D, "c" to S, "d" to P)
        RunOutcome.blockedTasks(diamond, s) shouldBe setOf("d")
        RunOutcome.of(diamond, s) shouldBe RunState.PARTIALLY_FAILED
    }

    test("diamond where the only success is upstream of the failure: FAILED") {
        // a succeeded, b dead-lettered, c never ran because it is still pending but not blocked -> not settled
        RunOutcome.of(diamond, states("a" to S, "b" to D, "c" to P, "d" to P)) shouldBe null
        // once c is dead-lettered too, nothing independent succeeded
        RunOutcome.of(diamond, states("a" to S, "b" to D, "c" to D, "d" to P)) shouldBe RunState.FAILED
    }

    test("two-source shape: one branch finishes, the other dead-letters: PARTIALLY_FAILED") {
        val s = states(
            "w_ingest" to S, "w_transform" to S, "w_store" to S,
            "aq_ingest" to S, "aq_transform" to D, "aq_store" to P,
        )
        RunOutcome.blockedTasks(twoSource, s) shouldBe setOf("aq_store")
        RunOutcome.of(twoSource, s) shouldBe RunState.PARTIALLY_FAILED
    }

    test("two-source shape: both branches dead-letter: FAILED") {
        val s = states(
            "w_ingest" to S, "w_transform" to D, "w_store" to P,
            "aq_ingest" to S, "aq_transform" to D, "aq_store" to P,
        )
        RunOutcome.of(twoSource, s) shouldBe RunState.FAILED
    }

    test("blocked tasks are reported in declaration order") {
        val s = states(
            "w_ingest" to D, "w_transform" to P, "w_store" to P,
            "aq_ingest" to D, "aq_transform" to P, "aq_store" to P,
        )
        RunOutcome.blockedTasks(twoSource, s).toList() shouldBe
                listOf("w_transform", "w_store", "aq_transform", "aq_store")
    }

    test("a state map missing a task throws and names it in single quotes") {
        val ex = shouldThrow<IllegalArgumentException> { RunOutcome.of(linear, states("a" to S, "b" to S)) }
        ex.message!! shouldContain "'c'"
        shouldThrow<IllegalArgumentException> { RunOutcome.blockedTasks(linear, states("a" to S)) }
    }
})