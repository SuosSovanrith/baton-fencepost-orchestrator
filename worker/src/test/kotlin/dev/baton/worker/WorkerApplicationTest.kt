package dev.baton.worker

import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskState
import dev.baton.core.persistence.DagRepository
import dev.baton.core.persistence.Migrations
import dev.baton.core.persistence.RunRepository
import dev.baton.core.persistence.TestPostgres
import dev.baton.definitions.Dags
import io.kotest.assertions.nondeterministic.eventually
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import org.springframework.boot.runApplication
import kotlin.time.Duration.Companion.seconds

class WorkerApplicationTest : FunSpec({
    test("starts before the schema exists, waits, then executes a queued task") {
        val container = TestPostgres.newContainer().apply { start() }
        val pool = TestPostgres.pool(container)
        try {
            runApplication<WorkerApplication>(
                "--baton.db.url=${container.jdbcUrl}",
                "--baton.db.user=${container.username}",
                "--baton.db.password=${container.password}",
                "--baton.worker.interval=100ms",
            ).use {
                Thread.sleep(500) // a few polls against the empty database
                Migrations.migrate(pool)
                DagRepository(pool).sync(Dags.toyEtl)
                val runs = RunRepository(pool)
                val id = runs.createRun(Dags.toyEtl.name).id
                runs.transitionRun(id, RunState.CREATED, RunState.RUNNING)
                runs.transitionTask(id, "ingest", TaskState.PENDING, TaskState.QUEUED)

                eventually(20.seconds) { runs.getTask(id, "ingest")!!.state shouldBe TaskState.SUCCEEDED }
            }
        } finally {
            pool.close()
            container.stop()
        }
    }
})
