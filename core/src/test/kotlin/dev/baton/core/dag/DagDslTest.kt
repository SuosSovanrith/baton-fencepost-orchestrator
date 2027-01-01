package dev.baton.core.dag

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain

private fun taskDef(name: String, vararg deps: String, maxRetries: Int = 0) =
    TaskDefinition(name, deps.toList(), maxRetries)

// Stand-ins so the section 14 call sites below compile exactly as written in the design doc.
// One returns a value on purpose: the handler lambda must accept a non-Unit last expression.
private object WeatherIngestor { fun run() {} }
private object AirQualityIngestor { fun run(): Int = 42 }
private object Transformer { fun run() {} }
private object Storer { fun run() {} }

class DagDslTest : FunSpec({

    test("the section 14 example compiles as written and builds the expected definition") {
        val pipeline = dag("data-pipeline") {
            task("ingest-weather") { maxRetries = 3; execute { WeatherIngestor.run() } }
            task("ingest-air-quality") { maxRetries = 3; execute { AirQualityIngestor.run() } }
            task("transform") { dependsOn("ingest-weather", "ingest-air-quality"); execute { Transformer.run() } }
            task("store") { dependsOn("transform"); execute { Storer.run() } }
        }

        pipeline.definition shouldBe DagDefinition(
            "data-pipeline",
            listOf(
                taskDef("ingest-weather", maxRetries = 3),
                taskDef("ingest-air-quality", maxRetries = 3),
                taskDef("transform", "ingest-air-quality", "ingest-weather"),
                taskDef("store", "transform"),
            ),
        )
    }

    test("handlers are stored beside the definition and invoking one runs its lambda") {
        val seen = mutableListOf<TaskContext>()
        val pipeline = dag("d") {
            task("a") { execute { seen.add(it) } }
            task("b") { dependsOn("a"); execute { } }
        }

        pipeline.handlers.keys shouldBe setOf("a", "b")
        pipeline.handlerFor("a").handle(TaskContext("d", "a", 1, 1))
        seen shouldBe listOf(TaskContext("d", "a", 1, 1))
        shouldThrow<IllegalArgumentException> { pipeline.handlerFor("nope") }
    }

    test("maxRetries defaults to 0") {
        val pipeline = dag("d") { task("a") { execute { } } }
        pipeline.definition.taskNamed("a")!!.maxRetries shouldBe 0
    }

    test("a duplicate task name fails while the DAG is built") {
        shouldThrow<InvalidDagException> {
            dag("d") {
                task("a") { execute { } }
                task("a") { execute { } }
            }
        }
    }

    test("an unknown dependency fails while the DAG is built") {
        val e = shouldThrow<InvalidDagException> {
            dag("d") { task("a") { dependsOn("ghost"); execute { } } }
        }
        e.message.orEmpty() shouldContain "'ghost'"
    }

    test("a cycle fails while the DAG is built") {
        shouldThrow<CycleDetectedException> {
            dag("d") {
                task("a") { dependsOn("b"); execute { } }
                task("b") { dependsOn("a"); execute { } }
            }
        }
    }

    test("a task without execute fails while the DAG is built") {
        val e = shouldThrow<InvalidDagException> {
            dag("d") { task("a") { maxRetries = 1 } }
        }
        e.message.orEmpty() shouldContain "execute"
    }

    test("declaring execute twice on one task fails") {
        shouldThrow<InvalidDagException> {
            dag("d") { task("a") { execute { }; execute { } } }
        }
    }

    test("building the same DAG twice gives equal definitions") {
        fun build() = dag("d") {
            task("a") { maxRetries = 2; execute { } }
            task("b") { dependsOn("a"); execute { } }
        }
        build().definition shouldBe build().definition
        build().definition.canonicalForm() shouldBe build().definition.canonicalForm()
    }

    test("different handlers over the same structure give equal definitions") {
        val one = dag("d") { task("a") { execute { println("one") } } }
        val two = dag("d") { task("a") { execute { println("two") } } }
        one.definition shouldBe two.definition
    }
})