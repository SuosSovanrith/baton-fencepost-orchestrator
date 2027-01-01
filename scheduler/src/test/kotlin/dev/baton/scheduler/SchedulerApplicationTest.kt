package dev.baton.scheduler

import dev.baton.core.persistence.Sql
import dev.baton.core.persistence.TestPostgres
import dev.baton.core.queue.TestRedis
import io.kotest.assertions.nondeterministic.eventually
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.longs.shouldBeGreaterThanOrEqual
import io.kotest.matchers.shouldBe
import org.springframework.boot.runApplication
import kotlin.time.Duration.Companion.seconds

class SchedulerApplicationTest : FunSpec({
    test("migrates, triggers a run, queues its first task and republishes it at the configured age") {
        val container = TestPostgres.newContainer().apply { start() }
        val pool = TestPostgres.pool(container)
        val redis = TestRedis.newContainer().apply { start() }
        try {
            runApplication<SchedulerApplication>(
                "--baton.db.url=${container.jdbcUrl}",
                "--baton.db.user=${container.username}",
                "--baton.db.password=${container.password}",
                "--baton.scheduler.interval=100ms",
                "--baton.trigger=toy-etl",
                "--baton.redis.host=${redis.host}",
                "--baton.redis.port=${redis.getMappedPort(6379)}",
                "--baton.scheduler.republish-after=200ms",
            ).use {
                eventually(20.seconds) {
                    Sql(pool).long(
                        "SELECT count(*) FROM task_run WHERE task_name = 'ingest' AND state = 'QUEUED'",
                    ) shouldBe 1L
                }
                // No worker is running, so the same task is published again and again.
                eventually(10.seconds) { TestRedis.length(redis) shouldBeGreaterThanOrEqual 2L }
            }
        } finally {
            pool.close()
            container.stop()
            redis.stop()
        }
    }
})
