package dev.baton.core.persistence

import com.zaxxer.hikari.HikariDataSource
import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskDefinition
import dev.baton.core.dag.TaskState
import io.kotest.assertions.withClue
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import io.kotest.matchers.types.shouldBeInstanceOf
import java.time.Duration
import java.util.UUID

/**
 * Many threads, each on its own pooled connection, race the same guarded transition against real Postgres.
 * Exactly one may win; every loser must get StaleTransitionException; and the transition log must hold
 * exactly one row for the move.
 */
class TransitionRaceTest : FunSpec({
    val postgres = TestPostgres.newContainer()
    lateinit var pool: HikariDataSource
    lateinit var sql: Sql
    lateinit var dags: DagRepository
    lateinit var runs: RunRepository

    val threads = 16

    beforeSpec {
        postgres.start()
        pool = TestPostgres.pool(postgres, maxPoolSize = 20)
        Migrations.migrate(pool)
        sql = Sql(pool)
        dags = DagRepository(pool)
        runs = RunRepository(pool)
    }
    afterSpec {
        pool.close()
        postgres.stop()
    }

    val race = DagDefinition("race", listOf(TaskDefinition("t", maxRetries = 5)))

    fun reset() {
        sql.truncateAll()
        dags.sync(race)
    }

    fun logRows(run: UUID, where: String): Long =
        sql.long("SELECT count(*) FROM transition_log WHERE run_id = ? AND $where", run)

    test("16 workers race to claim one task, 20 rounds: one lease with token 1, one log row") {
        reset()
        repeat(20) { round ->
            val run = runs.createRun("race").id
            runs.driveRun(run, RunState.RUNNING)
            runs.driveTask(run, "t", TaskState.QUEUED)

            val results = TestPostgres.concurrently(threads) { i ->
                runs.claim(run, "t", "worker-$i", Duration.ofHours(1))
            }

            withClue("round $round") {
                results.filterNotNull().map { it.fencingToken } shouldBe listOf(1L)
            }
            runs.getTask(run, "t").shouldNotBeNull().state shouldBe TaskState.LEASED
            logRows(run, "to_state = 'LEASED'") shouldBe 1
            logRows(run, "entity = 'TASK'") shouldBe 2 // PENDING -> QUEUED, then the one winning claim
        }
    }

    test("SUCCEEDED racing FAILED under one lease: exactly one winner, the log shows one exit from RUNNING") {
        reset()
        repeat(10) {
            val run = runs.createRun("race").id
            val lease = runs.driveTask(run, "t", TaskState.RUNNING)!!

            val results = TestPostgres.concurrently(threads) { i ->
                val target = if (i % 2 == 0) TaskState.SUCCEEDED else TaskState.FAILED
                target to runCatching { runs.complete(lease, target) }
            }

            val winners = results.filter { it.second.isSuccess }
            winners.size shouldBe 1
            val winningState = winners.single().first
            runs.getTask(run, "t").shouldNotBeNull().state shouldBe winningState
            for ((_, outcome) in results.filter { it.second.isFailure }) {
                val stale = outcome.exceptionOrNull().shouldBeInstanceOf<StaleLeaseException>()
                stale.actualState shouldBe winningState
            }
            logRows(run, "from_state = 'RUNNING'") shouldBe 1
        }
    }

    test("16 threads race FAILED -> QUEUED: one winner, and the attempt is incremented exactly once") {
        reset()
        val run = runs.createRun("race").id
        runs.driveTask(run, "t", TaskState.FAILED)

        val results = TestPostgres.concurrently(threads) {
            runCatching { runs.transitionTask(run, "t", TaskState.FAILED, TaskState.QUEUED) }
        }

        results.count { it.isSuccess } shouldBe 1
        results.single { it.isSuccess }.getOrThrow().attempt shouldBe 2
        for (loser in results.filter { it.isFailure }) {
            loser.exceptionOrNull().shouldBeInstanceOf<StaleTransitionException>().actual shouldBe TaskState.QUEUED
        }
        runs.getTask(run, "t").shouldNotBeNull().attempt shouldBe 2
        logRows(run, "from_state = 'FAILED' AND to_state = 'QUEUED'") shouldBe 1
    }

    test("run RUNNING -> CANCELLED racing RUNNING -> SUCCEEDED: exactly one winner and one log row") {
        reset()
        repeat(10) {
            val run = runs.createRun("race").id
            runs.driveRun(run, RunState.RUNNING)

            val results = TestPostgres.concurrently(threads) { i ->
                val target = if (i % 2 == 0) RunState.CANCELLED else RunState.SUCCEEDED
                target to runCatching { runs.transitionRun(run, RunState.RUNNING, target) }
            }

            val winners = results.filter { it.second.isSuccess }
            winners.size shouldBe 1
            val winningState = winners.single().first
            runs.getRun(run).shouldNotBeNull().state shouldBe winningState
            for ((_, outcome) in results.filter { it.second.isFailure }) {
                outcome.exceptionOrNull().shouldBeInstanceOf<StaleTransitionException>().actual shouldBe winningState
            }
            logRows(run, "entity = 'RUN' AND from_state = 'RUNNING'") shouldBe 1
        }
    }
})