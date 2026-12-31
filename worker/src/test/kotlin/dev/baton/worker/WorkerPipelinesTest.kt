package dev.baton.worker

import dev.baton.core.dag.InvalidDagException
import dev.baton.core.dag.TaskHandler
import dev.baton.definitions.Dags
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import java.time.Duration

class WorkerPipelinesTest : FunSpec({
    val good = ToyHandlers.all(Duration.ZERO)
    val tasks = good.getValue("toy-etl")
    val noop = TaskHandler { }

    test("the shipped handlers match the shipped definitions") {
        WorkerPipelines.bind(Dags.all, good).map { it.definition } shouldBe Dags.all
    }

    test("fails when a task has no handler") {
        shouldThrow<InvalidDagException> {
            WorkerPipelines.bind(Dags.all, mapOf("toy-etl" to tasks - "store"))
        }
    }

    test("fails when there is a handler for a task that does not exist") {
        shouldThrow<InvalidDagException> {
            WorkerPipelines.bind(Dags.all, mapOf("toy-etl" to tasks + ("publish" to noop)))
        }
    }

    test("fails when a whole DAG has no handlers") {
        shouldThrow<InvalidDagException> { WorkerPipelines.bind(Dags.all, emptyMap()) }
    }

    test("fails when there are handlers for a DAG that does not exist") {
        shouldThrow<InvalidDagException> {
            WorkerPipelines.bind(Dags.all, good + ("ghost" to mapOf("a" to noop)))
        }
    }
})
