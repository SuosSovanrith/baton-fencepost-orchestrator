package dev.baton.worker

import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskDefinition
import dev.baton.core.dag.TaskHandler
import dev.baton.core.dag.TaskState
import dev.baton.core.persistence.DagRepository
import dev.baton.core.persistence.Migrations
import dev.baton.core.persistence.RunRepository
import dev.baton.core.persistence.Sql
import dev.baton.core.persistence.TestPostgres
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import java.util.UUID

class WorkerLoopTest : FunSpec({
    val container = TestPostgres.newContainer().apply { start() }
    val pool = TestPostgres.pool(container)
    Migrations.migrate(pool)
    val sql = Sql(pool)
    val dags = DagRepository(pool)
    val runs = RunRepository(pool)
    val lock = WorkerLock(pool).apply { acquire() }

    afterSpec {
        lock.close()
        pool.close()
        container.stop()
    }
    beforeTest { sql.truncateAll() }

    val definition = DagDefinition("work", listOf(TaskDefinition("a"), TaskDefinition("b")))
    val executed = ArrayList<String>()

    fun worker(a: TaskHandler = TaskHandler { executed.add("a") }): WorkerLoop {
        executed.clear()
        val handlers = mapOf("a" to a, "b" to TaskHandler { executed.add("b") })
        return WorkerLoop(pool, WorkerPipelines.bind(listOf(definition), mapOf("work" to handlers)), lock)
    }

    /** A RUNNING run with both tasks QUEUED. */
    fun queuedRun(of: DagDefinition = definition): UUID {
        dags.sync(of)
        val id = runs.createRun(of.name).id
        runs.transitionRun(id, RunState.CREATED, RunState.RUNNING)
        of.tasks.forEach { runs.transitionTask(id, it.name, TaskState.PENDING, TaskState.QUEUED) }
        return id
    }

    fun moves(id: UUID, task: String) =
        runs.transitionLog(id).filter { it.taskName == task }.map { "${it.from}>${it.to}" }

    test("claims in declaration order and logs every step of a successful task") {
        val id = queuedRun()
        val worker = worker()

        worker.runOnce() shouldBe true

        executed shouldBe listOf("a")
        moves(id, "a") shouldBe listOf("PENDING>QUEUED", "QUEUED>LEASED", "LEASED>RUNNING", "RUNNING>SUCCEEDED")
        runs.getTask(id, "b")!!.state shouldBe TaskState.QUEUED
    }

    test("takes the oldest run first and ignores runs that are not RUNNING") {
        val cancelled = queuedRun()
        runs.transitionRun(cancelled, RunState.RUNNING, RunState.CANCELLED)
        val older = queuedRun()
        val newer = queuedRun()
        val worker = worker()

        worker.runOnce()
        worker.runOnce()
        worker.runOnce()

        runs.taskStates(older).values.toSet() shouldBe setOf(TaskState.SUCCEEDED)
        runs.getTask(newer, "a")!!.state shouldBe TaskState.SUCCEEDED
        runs.getTask(newer, "b")!!.state shouldBe TaskState.QUEUED
        runs.taskStates(cancelled).values.toSet() shouldBe setOf(TaskState.QUEUED)
    }

    test("a handler exception fails the task and the worker carries on") {
        val id = queuedRun()
        val worker = worker(a = { throw IllegalStateException("bad data") })

        worker.runOnce()
        worker.runOnce()

        runs.getTask(id, "a")!!.state shouldBe TaskState.FAILED
        runs.getTask(id, "b")!!.state shouldBe TaskState.SUCCEEDED
    }

    test("a task this worker has no handler for is failed, not skipped") {
        val newerCode = DagDefinition("work", listOf(TaskDefinition("added-later")))
        val id = queuedRun(newerCode)

        worker().runOnce()

        runs.getTask(id, "added-later")!!.state shouldBe TaskState.FAILED
    }

    test("runs a task left LEASED, since it never started") {
        val id = queuedRun()
        runs.transitionTask(id, "b", TaskState.QUEUED, TaskState.LEASED)

        worker().runOnce()

        executed shouldBe listOf("b")
        runs.getTask(id, "b")!!.state shouldBe TaskState.SUCCEEDED
    }

    test("fails a task left RUNNING before claiming anything") {
        val id = queuedRun()
        runs.transitionTask(id, "b", TaskState.QUEUED, TaskState.LEASED)
        runs.transitionTask(id, "b", TaskState.LEASED, TaskState.RUNNING)

        worker().runOnce()

        runs.getTask(id, "b")!!.state shouldBe TaskState.FAILED
        executed shouldBe listOf("a")
    }

    test("an Error is not caught and leaves the task RUNNING") {
        val id = queuedRun()
        val worker = worker(a = { throw AssertionError("process dying") })

        shouldThrow<AssertionError> { worker.runOnce() }

        runs.getTask(id, "a")!!.state shouldBe TaskState.RUNNING
    }

    test("does nothing while the database has no schema yet") {
        val empty = TestPostgres.newContainer().apply { start() }
        val emptyPool = TestPostgres.pool(empty)
        try {
            WorkerLock(emptyPool).use { emptyLock ->
                emptyLock.acquire()
                WorkerLoop(emptyPool, emptyList(), emptyLock).runOnce() shouldBe false
            }
        } finally {
            emptyPool.close()
            empty.stop()
        }
    }
})
