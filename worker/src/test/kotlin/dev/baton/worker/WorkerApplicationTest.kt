package dev.baton.worker

import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskState
import dev.baton.core.persistence.DagRepository
import dev.baton.core.persistence.Migrations
import dev.baton.core.persistence.RunRepository
import dev.baton.core.persistence.Sql
import dev.baton.core.persistence.TaskRef
import dev.baton.core.persistence.TestPostgres
import dev.baton.core.persistence.leaseExpiry
import dev.baton.core.queue.TestRedis
import dev.baton.definitions.Dags
import io.kotest.assertions.nondeterministic.eventually
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.comparables.shouldBeGreaterThan
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import org.springframework.boot.runApplication
import kotlin.time.Duration.Companion.seconds

class WorkerApplicationTest : FunSpec({
    test("starts before the schema exists, then runs a published task with the configured lease and heartbeat") {
        val container = TestPostgres.newContainer().apply { start() }
        val redis = TestRedis.newContainer().apply { start() }
        val pool = TestPostgres.pool(container)
        val queue = TestRedis.queue(redis)
        try {
            runApplication<WorkerApplication>(
                "--baton.db.url=${container.jdbcUrl}",
                "--baton.db.user=${container.username}",
                "--baton.db.password=${container.password}",
                "--baton.redis.host=${redis.host}",
                "--baton.redis.port=${redis.getMappedPort(6379)}",
                "--baton.worker.interval=100ms",
                "--baton.worker.lease-ttl=1h",
                "--baton.worker.heartbeat-interval=100ms",
                "--baton.toy.delay=3s",
            ).use {
                Thread.sleep(500) // a few polls against the empty database
                Migrations.migrate(pool)
                DagRepository(pool).sync(Dags.toyEtl)
                val runs = RunRepository(pool)
                val sql = Sql(pool)
                val id = runs.createRun(Dags.toyEtl.name).id
                runs.transitionRun(id, RunState.CREATED, RunState.RUNNING)
                runs.transitionTask(id, "ingest", TaskState.PENDING, TaskState.QUEUED)
                queue.publish(TaskRef(id, "ingest"))

                eventually(10.seconds) { runs.getTask(id, "ingest")!!.state shouldBe TaskState.RUNNING }
                sql.long(
                    "SELECT count(*) FROM task_run WHERE run_id = ? AND lease_expires_at > NOW() + interval '50 minutes'",
                    id,
                ) shouldBe 1L
                val first = sql.leaseExpiry(id, "ingest").shouldNotBeNull()
                eventually(2.seconds) { sql.leaseExpiry(id, "ingest").shouldNotBeNull() shouldBeGreaterThan first }
                eventually(10.seconds) { runs.getTask(id, "ingest")!!.state shouldBe TaskState.SUCCEEDED }
            }
        } finally {
            queue.close()
            pool.close()
            redis.stop()
            container.stop()
        }
    }
})
