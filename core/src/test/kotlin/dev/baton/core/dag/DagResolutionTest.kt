package dev.baton.core.dag

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import kotlin.random.Random

private fun taskDef(name: String, vararg deps: String, maxRetries: Int = 0) =
    TaskDefinition(name, deps.toList(), maxRetries)

/** The section 14 pipeline, structure only. */
private fun pipelineDefinition() = DagDefinition(
    "data-pipeline",
    listOf(
        taskDef("ingest-weather", maxRetries = 3),
        taskDef("ingest-air-quality", maxRetries = 3),
        taskDef("transform", "ingest-weather", "ingest-air-quality"),
        taskDef("store", "transform"),
    ),
)

private fun allIn(dag: DagDefinition, state: TaskState): Map<String, TaskState> =
    dag.tasks.associate { it.name to state }

class DagResolutionTest : FunSpec({

    test("on the section 14 pipeline both ingests precede transform and transform precedes store") {
        val order = pipelineDefinition().topologicalOrder().map { it.name }
        order shouldBe listOf("ingest-weather", "ingest-air-quality", "transform", "store")
    }

    test("order is deterministic and ties break by declaration order") {
        // x depends on a; a and b are roots. a is ready first, which releases x (declared first).
        val dag = DagDefinition("d", listOf(taskDef("x", "a"), taskDef("a"), taskDef("b")))
        dag.topologicalOrder().map { it.name } shouldBe listOf("a", "x", "b")
        dag.topologicalOrder().map { it.name } shouldBe dag.topologicalOrder().map { it.name }
    }

    test("200 seeded random DAGs: every task once, every edge respected") {
        val random = Random(20260101)
        repeat(200) { round ->
            val n = random.nextInt(1, 40)
            val names = List(n) { "t$it" }
            // A task only depends on lower-numbered tasks, so the graph is acyclic by construction.
            val deps = List(n) { i -> (0 until i).filter { random.nextInt(100) < 15 }.map { names[it] } }
            // Declare in shuffled order so the result cannot lean on declaration order.
            val declared = names.indices.shuffled(random)
            val dag = DagDefinition("rnd-$round", declared.map { TaskDefinition(names[it], deps[it]) })

            val order = dag.topologicalOrder()
            order.size shouldBe n
            order.map { it.name }.toSet().size shouldBe n

            val position = order.mapIndexed { i, task -> task.name to i }.toMap()
            for (task in order) {
                for (dep in task.dependsOn) {
                    (position.getValue(dep) < position.getValue(task.name)) shouldBe true
                }
            }
        }
    }

    test("with everything PENDING only the roots are ready, in declaration order") {
        val dag = pipelineDefinition()
        dag.readyTasks(allIn(dag, TaskState.PENDING)).map { it.name } shouldBe
                listOf("ingest-weather", "ingest-air-quality")
    }

    test("transform becomes ready only after both ingests are SUCCEEDED") {
        val dag = pipelineDefinition()
        val half = allIn(dag, TaskState.PENDING) + ("ingest-weather" to TaskState.SUCCEEDED)
        dag.readyTasks(half).map { it.name } shouldBe listOf("ingest-air-quality")

        val both = half + ("ingest-air-quality" to TaskState.SUCCEEDED)
        dag.readyTasks(both).map { it.name } shouldBe listOf("transform")
    }

    test("only PENDING tasks are ever ready") {
        val dag = DagDefinition("d", listOf(taskDef("solo")))
        for (state in TaskState.entries) {
            val expected = if (state == TaskState.PENDING) listOf("solo") else emptyList<String>()
            dag.readyTasks(mapOf("solo" to state)).map { it.name } shouldBe expected
        }
    }

    test("a dependency in any state other than SUCCEEDED, including FAILED and DEAD_LETTERED, releases nothing") {
        val dag = DagDefinition("d", listOf(taskDef("a"), taskDef("b", "a")))
        for (state in TaskState.entries.filter { it != TaskState.SUCCEEDED }) {
            val ready = dag.readyTasks(mapOf("a" to state, "b" to TaskState.PENDING)).map { it.name }
            ("b" in ready) shouldBe false
        }
    }

    test("a state map missing a task throws and names the task") {
        val dag = pipelineDefinition()
        val states = allIn(dag, TaskState.PENDING) - "store"
        val e = shouldThrow<IllegalArgumentException> { dag.readyTasks(states) }
        e.message.orEmpty() shouldContain "'store'"
    }

    test("dependenciesOf and dependentsOf are correct") {
        val dag = pipelineDefinition()
        dag.dependenciesOf("transform") shouldBe listOf("ingest-air-quality", "ingest-weather")
        dag.dependenciesOf("ingest-weather") shouldBe emptyList<String>()
        dag.dependentsOf("ingest-weather") shouldBe listOf("transform")
        dag.dependentsOf("transform") shouldBe listOf("store")
        dag.dependentsOf("store") shouldBe emptyList<String>()
        shouldThrow<IllegalArgumentException> { dag.dependenciesOf("nope") }
        shouldThrow<IllegalArgumentException> { dag.dependentsOf("nope") }
    }
})