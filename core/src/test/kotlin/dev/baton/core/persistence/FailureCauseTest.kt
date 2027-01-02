package dev.baton.core.persistence

import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.TaskDefinition
import dev.baton.core.dag.TaskState
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import java.util.UUID

class FailureCauseTest : FunSpec({
    val postgres = TestPostgres.newContainer().apply { start() }
    val pool = TestPostgres.pool(postgres)
    Migrations.migrate(pool)
    val sql = Sql(pool)
    val runs = RunRepository(pool)

    afterSpec {
        pool.close()
        postgres.stop()
    }
    beforeTest { sql.truncateAll() }

    val definition = DagDefinition("causes", listOf(TaskDefinition("a", maxRetries = 1), TaskDefinition("once")))

    fun newRun(): UUID {
        DagRepository(pool).sync(definition)
        return runs.createRun(definition.name).id
    }

    fun running(run: UUID, task: String = "a"): Lease = runs.driveTask(run, task, TaskState.RUNNING).shouldNotBeNull()

    test("the cause is stored on the FAILED row, without NUL characters and cut to the limit") {
        val run = newRun()
        val lease = running(run)

        runs.complete(lease, TaskState.FAILED, "x\u0000" + "y".repeat(5000))

        runs.transitionLog(run).single { it.to == "FAILED" }.cause shouldBe
            "x" + "y".repeat(RunRepository.MAX_CAUSE_LENGTH - 1)
    }

    test("a stale completion writes neither the state nor the cause") {
        val run = newRun()
        val lease = running(run)
        sql.expireLease(run, "a")
        runs.reclaimExpired(lease.task) shouldBe TaskState.QUEUED

        shouldThrow<StaleLeaseException> { runs.complete(lease, TaskState.FAILED, "too late") }

        runs.getTask(run, "a").shouldNotBeNull().state shouldBe TaskState.QUEUED
        runs.transitionLog(run).count { it.cause == "too late" } shouldBe 0
    }

    test("a reclaim records the expired lease as the cause, with or without a retry left") {
        val run = newRun()
        for (task in listOf("a", "once")) {
            val lease = running(run, task)
            sql.expireLease(run, task)
            runs.reclaimExpired(lease.task).shouldNotBeNull()
        }

        runs.transitionLog(run).filter { it.from == "RUNNING" }.map { it.to to it.cause } shouldBe listOf(
            "QUEUED" to RunRepository.LEASE_EXPIRED_CAUSE,
            "FAILED" to RunRepository.LEASE_EXPIRED_CAUSE,
        )
    }
})
