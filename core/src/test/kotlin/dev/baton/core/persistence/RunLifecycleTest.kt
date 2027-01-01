package dev.baton.core.persistence

import com.zaxxer.hikari.HikariDataSource
import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.IllegalTransitionException
import dev.baton.core.dag.RetryGuardException
import dev.baton.core.dag.RunOutcome
import dev.baton.core.dag.RunState
import dev.baton.core.dag.RunTransitions
import dev.baton.core.dag.TaskDefinition
import dev.baton.core.dag.TaskState
import dev.baton.core.dag.TaskTransitions
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.assertions.throwables.shouldThrowExactly
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import java.time.Duration
import java.util.UUID

class RunLifecycleTest : FunSpec({
    val postgres = TestPostgres.newContainer()
    lateinit var pool: HikariDataSource
    lateinit var sql: Sql
    lateinit var dags: DagRepository
    lateinit var runs: RunRepository

    beforeSpec {
        postgres.start()
        pool = TestPostgres.pool(postgres)
        Migrations.migrate(pool)
        sql = Sql(pool)
        dags = DagRepository(pool)
        runs = RunRepository(pool)
    }
    afterSpec {
        pool.close()
        postgres.stop()
    }

    // "once" has no retries, "retry" has two, "last" waits for "once".
    val flow = DagDefinition(
        "flow",
        listOf(
            TaskDefinition("once"),
            TaskDefinition("retry", maxRetries = 2),
            TaskDefinition("last", dependsOn = listOf("once")),
        ),
    )

    fun reset() {
        sql.truncateAll()
        dags.sync(flow)
    }

    fun logCount(run: UUID): Long = sql.long("SELECT count(*) FROM transition_log WHERE run_id = ?", run)

    test("createRun pins the current version and inserts a CREATED run with one PENDING row per task, unlogged") {
        reset()
        val run = runs.createRun("flow")

        run.state shouldBe RunState.CREATED
        run.dagName shouldBe "flow"
        run.versionId shouldBe dags.currentVersion("flow").shouldNotBeNull().id
        runs.getRun(run.id) shouldBe run
        runs.tasks(run.id) shouldBe listOf(
            TaskRunRecord(run.id, "once", TaskState.PENDING, 1),
            TaskRunRecord(run.id, "retry", TaskState.PENDING, 1),
            TaskRunRecord(run.id, "last", TaskState.PENDING, 1),
        )
        logCount(run.id) shouldBe 0
    }

    test("createRun for a DAG that is not stored fails and writes nothing") {
        reset()
        shouldThrow<NotFoundException> { runs.createRun("nope") }
        sql.count("dag_run") shouldBe 0
        sql.count("task_run") shouldBe 0
    }

    test("editing the DAG leaves an in-flight run on its original version; new runs get the new one") {
        reset()
        val inFlight = runs.createRun("flow")
        val edited = DagDefinition("flow", flow.tasks + TaskDefinition("extra"))
        dags.sync(edited)

        dags.version(inFlight.versionId).shouldNotBeNull().definition shouldBe flow
        runs.tasks(inFlight.id).size shouldBe 3

        val fresh = runs.createRun("flow")
        (fresh.versionId == inFlight.versionId) shouldBe false
        dags.version(fresh.versionId).shouldNotBeNull().definition shouldBe edited
        runs.tasks(fresh.id).size shouldBe 4
    }

    test("every legal task transition succeeds, updates the row and logs exactly one row") {
        reset()
        val legal = listOf(
            TaskState.PENDING to TaskState.QUEUED,
            TaskState.QUEUED to TaskState.LEASED,
            TaskState.LEASED to TaskState.RUNNING,
            TaskState.LEASED to TaskState.QUEUED,
            TaskState.RUNNING to TaskState.SUCCEEDED,
            TaskState.RUNNING to TaskState.FAILED,
            TaskState.RUNNING to TaskState.QUEUED,
            TaskState.FAILED to TaskState.QUEUED,
            TaskState.FAILED to TaskState.DEAD_LETTERED,
        )
        for ((from, to) in legal) {
            val run = runs.createRun("flow").id
            val spends = to == TaskState.QUEUED && (from == TaskState.FAILED || from == TaskState.RUNNING)
            val task = if (spends) "retry" else "once"
            val lease = runs.driveTask(run, task, from)
            // Claims need a RUNNING run.
            if (runs.getRun(run)!!.state == RunState.CREATED) runs.driveRun(run, RunState.RUNNING)
            val before = logCount(run)

            when {
                to == TaskState.LEASED -> runs.claim(run, task, "w", Duration.ofHours(1)).shouldNotBeNull()
                to == TaskState.RUNNING -> runs.start(lease!!)
                from == TaskState.RUNNING && to != TaskState.QUEUED -> runs.complete(lease!!, to)
                to == TaskState.QUEUED && (from == TaskState.LEASED || from == TaskState.RUNNING) -> {
                    sql.expireLease(run, task)
                    runs.reclaimExpired(TaskRef(run, task)) shouldBe TaskState.QUEUED
                }
                else -> runs.transitionTask(run, task, from, to)
            }

            runs.getTask(run, task) shouldBe TaskRunRecord(run, task, to, if (spends) 2 else 1)
            logCount(run) shouldBe before + 1
            val last = runs.transitionLog(run).last()
            last.from shouldBe from.name
            last.to shouldBe to.name
            last.taskName shouldBe task
        }
    }

    test("every illegal task transition is rejected without touching the row or the log") {
        reset()
        val run = runs.createRun("flow").id
        var tried = 0
        for (from in TaskState.entries) {
            for (to in TaskState.entries) {
                if (TaskTransitions.isLegal(from, to)) continue
                shouldThrowExactly<IllegalTransitionException> { runs.transitionTask(run, "once", from, to) }
                tried++
            }
        }
        tried shouldBe 40
        runs.tasks(run).all { it.state == TaskState.PENDING && it.attempt == 1 } shouldBe true
        logCount(run) shouldBe 0
    }

    test("every legal run transition succeeds, updates the row and logs exactly one row") {
        reset()
        val legal = listOf(
            RunState.CREATED to RunState.RUNNING,
            RunState.CREATED to RunState.CANCELLED,
            RunState.RUNNING to RunState.SUCCEEDED,
            RunState.RUNNING to RunState.FAILED,
            RunState.RUNNING to RunState.PARTIALLY_FAILED,
            RunState.RUNNING to RunState.CANCELLED,
        )
        for ((from, to) in legal) {
            val run = runs.createRun("flow").id
            runs.driveRun(run, from)
            val before = logCount(run)

            runs.transitionRun(run, from, to)

            runs.getRun(run).shouldNotBeNull().state shouldBe to
            logCount(run) shouldBe before + 1
            val last = runs.transitionLog(run).last()
            last.entity shouldBe TransitionEntity.RUN
            last.from shouldBe from.name
            last.to shouldBe to.name
        }
    }

    test("every illegal run transition is rejected without touching the row or the log") {
        reset()
        val run = runs.createRun("flow").id
        var tried = 0
        for (from in RunState.entries) {
            for (to in RunState.entries) {
                if (RunTransitions.isLegal(from, to)) continue
                shouldThrowExactly<IllegalTransitionException> { runs.transitionRun(run, from, to) }
                tried++
            }
        }
        tried shouldBe 30
        runs.getRun(run).shouldNotBeNull().state shouldBe RunState.CREATED
        logCount(run) shouldBe 0
    }

    test("a task whose state is not the expected one is stale: reports the actual state, writes nothing") {
        reset()
        val run = runs.createRun("flow").id
        runs.transitionTask(run, "once", TaskState.PENDING, TaskState.QUEUED)

        val ex = shouldThrow<StaleTransitionException> {
            runs.transitionTask(run, "once", TaskState.PENDING, TaskState.QUEUED)
        }
        ex.expected shouldBe TaskState.PENDING
        ex.actual shouldBe TaskState.QUEUED
        runs.getTask(run, "once").shouldNotBeNull().state shouldBe TaskState.QUEUED
        logCount(run) shouldBe 1
    }

    test("a run whose state is not the expected one is stale: reports the actual state, writes nothing") {
        reset()
        val run = runs.createRun("flow").id
        runs.transitionRun(run, RunState.CREATED, RunState.RUNNING)

        val ex = shouldThrow<StaleTransitionException> {
            runs.transitionRun(run, RunState.CREATED, RunState.RUNNING)
        }
        ex.expected shouldBe RunState.CREATED
        ex.actual shouldBe RunState.RUNNING
        runs.getRun(run).shouldNotBeNull().state shouldBe RunState.RUNNING
        logCount(run) shouldBe 1
    }

    test("a missing run or task is NotFound, not stale, and writes nothing") {
        reset()
        val run = runs.createRun("flow").id
        shouldThrow<NotFoundException> {
            runs.transitionTask(UUID.randomUUID(), "once", TaskState.PENDING, TaskState.QUEUED)
        }
        shouldThrow<NotFoundException> {
            runs.transitionTask(run, "ghost", TaskState.PENDING, TaskState.QUEUED)
        }
        shouldThrow<NotFoundException> {
            runs.transitionRun(UUID.randomUUID(), RunState.CREATED, RunState.RUNNING)
        }
        sql.count("transition_log") shouldBe 0
    }

    test("the retry guard refuses a retry with none left and a dead-letter with retries left, in SQL") {
        reset()
        val run = runs.createRun("flow").id
        runs.driveTask(run, "once", TaskState.FAILED)
        runs.driveTask(run, "retry", TaskState.FAILED)
        val before = logCount(run)

        val noRetryLeft = shouldThrow<RetryGuardException> {
            runs.transitionTask(run, "once", TaskState.FAILED, TaskState.QUEUED)
        }
        noRetryLeft.attempt shouldBe 1
        noRetryLeft.maxRetries shouldBe 0

        val retriesLeft = shouldThrow<RetryGuardException> {
            runs.transitionTask(run, "retry", TaskState.FAILED, TaskState.DEAD_LETTERED)
        }
        retriesLeft.attempt shouldBe 1
        retriesLeft.maxRetries shouldBe 2

        runs.getTask(run, "once").shouldNotBeNull().state shouldBe TaskState.FAILED
        runs.getTask(run, "retry").shouldNotBeNull().state shouldBe TaskState.FAILED
        logCount(run) shouldBe before
    }

    test("a retry increments the attempt, and an exhausted task cannot retry again") {
        reset()
        val run = runs.createRun("flow").id
        var lease = runs.driveTask(run, "retry", TaskState.RUNNING)!!

        for (nextAttempt in 2..3) {
            runs.complete(lease, TaskState.FAILED)
            runs.transitionTask(run, "retry", TaskState.FAILED, TaskState.QUEUED).attempt shouldBe nextAttempt
            lease = runs.claim(run, "retry", "w", Duration.ofHours(1)).shouldNotBeNull()
            runs.start(lease)
        }
        runs.complete(lease, TaskState.FAILED)

        val refused = shouldThrow<RetryGuardException> {
            runs.transitionTask(run, "retry", TaskState.FAILED, TaskState.QUEUED)
        }
        refused.attempt shouldBe 3
        refused.maxRetries shouldBe 2

        val last = runs.transitionTask(run, "retry", TaskState.FAILED, TaskState.DEAD_LETTERED)
        last.state shouldBe TaskState.DEAD_LETTERED
        last.attempt shouldBe 3 // 1 + maxRetries attempts in total
    }

    test("the transition log records task and run entries with the right shape, oldest first") {
        reset()
        val run = runs.createRun("flow").id
        runs.transitionTask(run, "once", TaskState.PENDING, TaskState.QUEUED)
        runs.transitionRun(run, RunState.CREATED, RunState.RUNNING)
        runs.driveTask(run, "retry", TaskState.FAILED)
        runs.transitionTask(run, "retry", TaskState.FAILED, TaskState.QUEUED)

        val log = runs.transitionLog(run)
        log.map { it.id } shouldBe log.map { it.id }.sorted()

        val first = log[0]
        first.entity shouldBe TransitionEntity.TASK
        first.runId shouldBe run
        first.taskName shouldBe "once"
        first.from shouldBe "PENDING"
        first.to shouldBe "QUEUED"
        first.attempt shouldBe 1

        val second = log[1]
        second.entity shouldBe TransitionEntity.RUN
        second.taskName shouldBe null
        second.attempt shouldBe null
        second.from shouldBe "CREATED"
        second.to shouldBe "RUNNING"

        log.last().attempt shouldBe 2 // a retry logs the new attempt
        log.size shouldBe 2 + 4 + 1
    }

    test("task states from the database feed RunOutcome, and the run can then take its outcome") {
        reset()
        val branches = DagDefinition(
            "branches",
            listOf(
                TaskDefinition("a"),
                TaskDefinition("b", dependsOn = listOf("a")),
                TaskDefinition("c"),
            ),
        )
        dags.sync(branches)
        val run = runs.createRun("branches")
        val definition = dags.version(run.versionId).shouldNotBeNull().definition
        runs.transitionRun(run.id, RunState.CREATED, RunState.RUNNING)

        runs.driveTask(run.id, "a", TaskState.SUCCEEDED)
        RunOutcome.of(definition, runs.taskStates(run.id)) shouldBe null

        runs.driveTask(run.id, "b", TaskState.DEAD_LETTERED)
        runs.driveTask(run.id, "c", TaskState.SUCCEEDED)
        val outcome = RunOutcome.of(definition, runs.taskStates(run.id))
        outcome shouldBe RunState.PARTIALLY_FAILED

        runs.transitionRun(run.id, RunState.RUNNING, outcome.shouldNotBeNull())
        runs.getRun(run.id).shouldNotBeNull().state shouldBe RunState.PARTIALLY_FAILED
    }
})