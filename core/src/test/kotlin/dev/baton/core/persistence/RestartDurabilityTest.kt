package dev.baton.core.persistence

import com.zaxxer.hikari.HikariDataSource
import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskDefinition
import dev.baton.core.dag.TaskState
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import java.time.Duration

/**
 * "State survives restart", at the level this slice can prove: everything an application holds in memory
 * (connection pool, repositories) is thrown away, a brand-new pool is opened on the same database, and the
 * committed rows are read back and carried on. It does not restart the Postgres process itself.
 */
class RestartDurabilityTest : FunSpec({
    val postgres = TestPostgres.newContainer()
    lateinit var admin: HikariDataSource
    lateinit var sql: Sql

    beforeSpec {
        postgres.start()
        admin = TestPostgres.pool(postgres, maxPoolSize = 2)
        Migrations.migrate(admin)
        sql = Sql(admin)
    }
    afterSpec {
        admin.close()
        postgres.stop()
    }

    val flow = DagDefinition(
        "flow",
        listOf(
            TaskDefinition("once"),
            TaskDefinition("retry", maxRetries = 2),
            TaskDefinition("last", dependsOn = listOf("once")),
        ),
    )

    test("a new connection pool re-reads the committed definition, run, tasks and log, and carries on") {
        sql.truncateAll()

        // --- first "process": advance a run part-way, then drop the pool ---
        val poolA = TestPostgres.pool(postgres, maxPoolSize = 4)
        val dagsA = DagRepository(poolA)
        val runsA = RunRepository(poolA)
        dagsA.sync(flow)
        val run = runsA.createRun("flow")
        runsA.transitionRun(run.id, RunState.CREATED, RunState.RUNNING)
        val lease = runsA.driveTask(run.id, "once", TaskState.RUNNING)!!
        runsA.driveTask(run.id, "retry", TaskState.FAILED)
        runsA.transitionTask(run.id, "retry", TaskState.FAILED, TaskState.QUEUED)
        val logBefore = runsA.transitionLog(run.id).map { it.key() }
        poolA.close()
        poolA.isClosed shouldBe true

        // --- second "process": nothing shared with the first except the database ---
        val poolB = TestPostgres.pool(postgres, maxPoolSize = 4)
        val dagsB = DagRepository(poolB)
        val runsB = RunRepository(poolB)

        runsB.getRun(run.id) shouldBe RunRecord(run.id, "flow", run.versionId, RunState.RUNNING)
        runsB.tasks(run.id) shouldBe listOf(
            TaskRunRecord(run.id, "once", TaskState.RUNNING, 1),
            TaskRunRecord(run.id, "retry", TaskState.QUEUED, 2),
            TaskRunRecord(run.id, "last", TaskState.PENDING, 1),
        )
        runsB.transitionLog(run.id).map { it.key() } shouldBe logBefore
        dagsB.version(run.versionId).shouldNotBeNull().definition shouldBe flow

        // The state machine carries on from the committed state, guards included.
        runsB.complete(lease, TaskState.SUCCEEDED) // the holder outlived its pool; the token is in Postgres
        runsB.claim(run.id, "retry", "b", Duration.ofHours(1)).shouldNotBeNull().attempt shouldBe 2
        poolB.close()

        // --- third "process": sees what the second one committed ---
        val poolC = TestPostgres.pool(postgres, maxPoolSize = 2)
        val runsC = RunRepository(poolC)
        runsC.taskStates(run.id) shouldBe mapOf(
            "once" to TaskState.SUCCEEDED,
            "retry" to TaskState.LEASED,
            "last" to TaskState.PENDING,
        )
        runsC.transitionLog(run.id).size shouldBe logBefore.size + 2
        poolC.close()
    }
})