package dev.baton.core.dag

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain

private fun taskDef(name: String, vararg deps: String, maxRetries: Int = 0) =
    TaskDefinition(name, deps.toList(), maxRetries)

/** The path is closed and every step is a real "depends on" edge. */
private fun assertIsCycle(path: List<String>, tasks: List<TaskDefinition>) {
    val deps = tasks.associate { it.name to it.dependsOn }
    (path.size >= 2) shouldBe true
    path.first() shouldBe path.last()
    path.zipWithNext().forEach { (from, to) ->
        (to in deps.getValue(from)) shouldBe true
    }
}

class CycleDetectionTest : FunSpec({

    test("a self-dependency is reported as a cycle") {
        val e = shouldThrow<CycleDetectedException> {
            DagDefinition("d", listOf(taskDef("a", "a")))
        }
        e.path shouldBe listOf("a", "a")
    }

    test("a two-task cycle is detected with a closed path") {
        val tasks = listOf(taskDef("a", "b"), taskDef("b", "a"))
        val e = shouldThrow<CycleDetectedException> { DagDefinition("d", tasks) }
        assertIsCycle(e.path, tasks)
        e.message.orEmpty() shouldContain "a -> b -> a"
    }

    test("a three-task cycle is detected with a closed path") {
        val tasks = listOf(taskDef("a", "b"), taskDef("b", "c"), taskDef("c", "a"))
        val e = shouldThrow<CycleDetectedException> { DagDefinition("d", tasks) }
        assertIsCycle(e.path, tasks)
        e.path.toSet() shouldBe setOf("a", "b", "c")
    }

    test("a cycle inside a larger graph with acyclic parts is detected") {
        val tasks = listOf(
            taskDef("root"),
            taskDef("left", "root"),
            taskDef("cycleA", "left", "cycleB"),
            taskDef("cycleB", "cycleA"),
            taskDef("lonely"),
        )
        val e = shouldThrow<CycleDetectedException> { DagDefinition("d", tasks) }
        assertIsCycle(e.path, tasks)
        e.path.toSet() shouldBe setOf("cycleA", "cycleB")
    }

    test("a diamond is accepted") {
        val dag = DagDefinition(
            "d",
            listOf(
                taskDef("top"),
                taskDef("left", "top"),
                taskDef("right", "top"),
                taskDef("bottom", "left", "right"),
            ),
        )
        dag.topologicalOrder().map { it.name } shouldBe listOf("top", "left", "right", "bottom")
    }

    test("disconnected acyclic graphs are accepted") {
        val dag = DagDefinition(
            "d",
            listOf(taskDef("a"), taskDef("b", "a"), taskDef("x"), taskDef("y", "x"), taskDef("solo")),
        )
        dag.topologicalOrder().size shouldBe 5
    }

    test("a 5000-task chain neither overflows the stack nor reports a false cycle") {
        val n = 5_000
        val chain = List(n) { i -> if (i == 0) taskDef("t0") else taskDef("t$i", "t${i - 1}") }
        val dag = DagDefinition("chain", chain)
        dag.topologicalOrder().map { it.name } shouldBe List(n) { "t$it" }
    }

    test("a 5000-task ring is detected without overflowing the stack") {
        val n = 5_000
        val ring = List(n) { i -> taskDef("t$i", "t${(i + n - 1) % n}") }
        val e = shouldThrow<CycleDetectedException> { DagDefinition("ring", ring) }
        assertIsCycle(e.path, ring)
    }
})