package dev.baton.scheduler

import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskDefinition
import dev.baton.core.dag.TaskState
import dev.baton.core.persistence.DagRepository
import dev.baton.core.persistence.Migrations
import dev.baton.core.persistence.RunRepository
import dev.baton.core.persistence.Sql
import dev.baton.core.persistence.TestPostgres
import dev.baton.definitions.Dags
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import java.util.UUID

class SchedulerTickTest : FunSpec({
    val container = TestPostgres.newContainer().apply { start() }
    val pool = TestPostgres.pool(container)
    Migrations.migrate(pool)
    val sql = Sql(pool)
    val dags = DagRepository(pool)
    val runs = RunRepository(pool)

    afterSpec {
        pool.close()
        container.stop()
    }
    beforeTest { sql.truncateAll() }

    // left and right are independent roots; join needs both.
    val fork = DagDefinition(
        "fork",
        listOf(
            TaskDefinition("left"),
            TaskDefinition("right"),
            TaskDefinition("join", dependsOn = listOf("left", "right")),
        ),
    )

    fun newRun(definition: DagDefinition): UUID {
        dags.sync(definition)
        return runs.createRun(definition.name).id
    }

    /** Plays the worker: QUEUED -> LEASED -> RUNNING -> result. */
    fun work(runId: UUID, task: String, result: TaskState = TaskState.SUCCEEDED) {
        runs.transitionTask(runId, task, TaskState.QUEUED, TaskState.LEASED)
        runs.transitionTask(runId, task, TaskState.LEASED, TaskState.RUNNING)
        runs.transitionTask(runId, task, TaskState.RUNNING, result)
    }

    fun state(runId: UUID) = runs.getRun(runId)!!.state

    test("starts a CREATED run and queues only the roots") {
        val id = newRun(fork)

        SchedulerTick(pool).tick()

        state(id) shouldBe RunState.RUNNING
        runs.taskStates(id) shouldBe mapOf(
            "left" to TaskState.QUEUED,
            "right" to TaskState.QUEUED,
            "join" to TaskState.PENDING,
        )
    }

    test("queues a dependent only after all its dependencies succeeded") {
        val id = newRun(fork)
        val tick = SchedulerTick(pool)
        tick.tick()
        work(id, "left")
        tick.tick()
        runs.getTask(id, "join")!!.state shouldBe TaskState.PENDING

        work(id, "right")
        tick.tick()

        runs.getTask(id, "join")!!.state shouldBe TaskState.QUEUED
    }

    test("a tick with nothing to do writes nothing") {
        val id = newRun(fork)
        val tick = SchedulerTick(pool)
        tick.tick()
        val before = runs.transitionLog(id).size

        tick.tick()

        runs.transitionLog(id).size shouldBe before
    }

    test("finishes the run SUCCEEDED once every task succeeded") {
        val id = newRun(fork)
        val tick = SchedulerTick(pool)
        tick.tick()
        work(id, "left")
        work(id, "right")
        tick.tick()
        work(id, "join")

        tick.tick()

        state(id) shouldBe RunState.SUCCEEDED
    }

    test("requeues a failed task with a retry left, then dead-letters it and fails the run") {
        val id = newRun(Dags.toyEtl)
        val tick = SchedulerTick(pool)
        tick.tick()
        work(id, "ingest", TaskState.FAILED)

        tick.tick()

        runs.getTask(id, "ingest")!!.let {
            it.state shouldBe TaskState.QUEUED
            it.attempt shouldBe 2
        }

        work(id, "ingest", TaskState.FAILED)
        tick.tick()

        runs.getTask(id, "ingest")!!.state shouldBe TaskState.DEAD_LETTERED
        runs.getTask(id, "transform")!!.state shouldBe TaskState.PENDING
        state(id) shouldBe RunState.FAILED
    }

    test("advances several runs independently") {
        val first = newRun(Dags.toyEtl)
        val second = runs.createRun(Dags.toyEtl.name).id
        val tick = SchedulerTick(pool)
        tick.tick()
        work(first, "ingest")

        tick.tick()

        runs.getTask(first, "transform")!!.state shouldBe TaskState.QUEUED
        runs.getTask(second, "transform")!!.state shouldBe TaskState.PENDING
    }

    test("a run keeps its pinned definition when a newer version is synced") {
        fun version(vararg names: String) = DagDefinition("v", names.map { TaskDefinition(it) })
        val old = newRun(version("a"))
        val new = newRun(version("a", "b"))

        SchedulerTick(pool).tick()

        runs.taskStates(old) shouldBe mapOf("a" to TaskState.QUEUED)
        runs.taskStates(new) shouldBe mapOf("a" to TaskState.QUEUED, "b" to TaskState.QUEUED)
    }

    test("startup syncs, and creates a run only when a trigger is given") {
        SchedulerStartup.run(pool, Dags.all, "") shouldBe null
        sql.count("dag_run") shouldBe 0L

        SchedulerStartup.run(pool, Dags.all, "toy-etl")!!.state shouldBe RunState.CREATED
        sql.count("dag_run") shouldBe 1L
    }
})
