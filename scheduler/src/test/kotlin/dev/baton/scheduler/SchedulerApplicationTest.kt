package dev.baton.scheduler

import dev.baton.core.persistence.Sql
import dev.baton.core.persistence.TestPostgres
import io.kotest.assertions.nondeterministic.eventually
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import org.springframework.boot.runApplication
import kotlin.time.Duration.Companion.seconds

class SchedulerApplicationTest : FunSpec({
    test("starts against an empty database, migrates, triggers a run and queues its first task") {
        val container = TestPostgres.newContainer().apply { start() }
        val pool = TestPostgres.pool(container)
        try {
            runApplication<SchedulerApplication>(
                "--baton.db.url=${container.jdbcUrl}",
                "--baton.db.user=${container.username}",
                "--baton.db.password=${container.password}",
                "--baton.scheduler.interval=100ms",
                "--baton.trigger=toy-etl",
            ).use {
                eventually(20.seconds) {
                    Sql(pool).long(
                        "SELECT count(*) FROM task_run WHERE task_name = 'ingest' AND state = 'QUEUED'",
                    ) shouldBe 1L
                }
            }
        } finally {
            pool.close()
            container.stop()
        }
    }
})
