package dev.baton.core.dag

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.shouldNotBe
import io.kotest.matchers.string.shouldContain

private fun taskDef(name: String, vararg deps: String, maxRetries: Int = 0) =
    TaskDefinition(name, deps.toList(), maxRetries)

class DagDefinitionTest : FunSpec({

    test("a DAG with no tasks is rejected") {
        shouldThrow<InvalidDagException> { DagDefinition("d", emptyList()) }
    }

    test("blank or untrimmed DAG names are rejected") {
        for (bad in listOf("", "   ", " d", "d ")) {
            shouldThrow<InvalidDagException> { DagDefinition(bad, listOf(taskDef("a"))) }
        }
    }

    test("blank or untrimmed task names are rejected") {
        for (bad in listOf("", "  ", " a", "a ")) {
            shouldThrow<InvalidDagException> { TaskDefinition(bad) }
        }
    }

    test("a duplicate task name is rejected and named in the message") {
        val e = shouldThrow<InvalidDagException> {
            DagDefinition("d", listOf(taskDef("a"), taskDef("b"), taskDef("a")))
        }
        e.message.orEmpty() shouldContain "'a'"
    }

    test("an unknown dependency is rejected and both tasks are named") {
        val e = shouldThrow<InvalidDagException> {
            DagDefinition("d", listOf(taskDef("a", "ghost")))
        }
        e.message.orEmpty() shouldContain "'a'"
        e.message.orEmpty() shouldContain "'ghost'"
    }

    test("negative maxRetries is rejected") {
        shouldThrow<InvalidDagException> { TaskDefinition("a", maxRetries = -1) }
    }

    test("duplicate dependsOn entries collapse to one and are stored sorted") {
        TaskDefinition("a", listOf("y", "x", "y", "x")).dependsOn shouldBe listOf("x", "y")
    }

    test("mutating the source collections after construction does not change the definition") {
        val deps = mutableListOf("a")
        val b = TaskDefinition("b", deps)
        deps.add("z")
        b.dependsOn shouldBe listOf("a")

        val tasks = mutableListOf(TaskDefinition("a"), b)
        val dag = DagDefinition("d", tasks)
        tasks.clear()
        dag.tasks.size shouldBe 2
    }

    test("exposed collections cannot be mutated") {
        val dag = DagDefinition("d", listOf(taskDef("a"), taskDef("b", "a")))
        shouldThrow<UnsupportedOperationException> {
            (dag.tasks as MutableList<TaskDefinition>).add(taskDef("x"))
        }
        shouldThrow<UnsupportedOperationException> {
            (dag.taskNamed("b")!!.dependsOn as MutableList<String>).add("x")
        }
        shouldThrow<UnsupportedOperationException> {
            (dag.dependentsOf("a") as MutableList<String>).add("x")
        }
    }

    test("canonical form has the exact documented shape") {
        val dag = DagDefinition("d", listOf(taskDef("a", maxRetries = 2), taskDef("b", "a")))
        dag.canonicalForm() shouldBe
                "baton-dag/v1\n" +
                "dag=1:d\n" +
                "task=1:a retries=2 deps=\n" +
                "task=1:b retries=0 deps=1:a\n"
    }

    test("canonical form does not depend on declaration order or dependency order") {
        val one = DagDefinition("d", listOf(taskDef("a"), taskDef("b"), taskDef("c", "a", "b")))
        val two = DagDefinition("d", listOf(taskDef("c", "b", "a"), taskDef("b"), taskDef("a")))
        one.canonicalForm() shouldBe two.canonicalForm()
    }

    test("canonical form changes when structure or retries change") {
        val base = DagDefinition("d", listOf(taskDef("a"), taskDef("b", "a")))
        val variants = listOf(
            DagDefinition("d", listOf(taskDef("a"), taskDef("b", "a", maxRetries = 1))),
            DagDefinition("d", listOf(taskDef("a"), taskDef("b"))),
            DagDefinition("other", listOf(taskDef("a"), taskDef("b", "a"))),
            DagDefinition("d", listOf(taskDef("a"), taskDef("c", "a"))),
        )
        for (variant in variants) {
            variant.canonicalForm() shouldNotBe base.canonicalForm()
        }
    }

    test("definitions built from the same input are equal and hash alike") {
        val one = DagDefinition("d", listOf(taskDef("a"), taskDef("b", "a", maxRetries = 2)))
        val two = DagDefinition("d", listOf(taskDef("a"), taskDef("b", "a", maxRetries = 2)))
        one shouldBe two
        one.hashCode() shouldBe two.hashCode()
    }
})