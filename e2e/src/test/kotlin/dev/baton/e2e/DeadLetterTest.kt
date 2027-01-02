package dev.baton.e2e

import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.Pipeline
import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskDefinition
import dev.baton.core.dag.TaskHandler
import dev.baton.core.dag.TaskState
import dev.baton.core.persistence.RunRepository
import dev.baton.core.persistence.Sql
import dev.baton.core.persistence.TaskRef
import dev.baton.core.persistence.TestPostgres
import dev.baton.core.persistence.expireBackoff
import dev.baton.core.queue.TestRedis
import dev.baton.scheduler.SchedulerStartup
import dev.baton.scheduler.SchedulerTick
import dev.baton.worker.WorkerLoop
import dev.baton.worker.WorkerSettings
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import java.time.Duration

class DeadLetterTest : FunSpec({
    val postgres = TestPostgres.newContainer().apply { start() }
    val pool = TestPostgres.pool(postgres)
    val redis = TestRedis.newContainer().apply { start() }
    val queue = TestRedis.queue(redis)

    afterSpec {
        queue.close()
        redis.stop()
        pool.close()
        postgres.stop()
    }

    test("an always-failing task is retried after its backoff, then dead-lettered with each attempt's cause") {
        val poison = DagDefinition("poison", listOf(TaskDefinition("p", maxRetries = 1)))
        val id = SchedulerStartup.run(pool, listOf(poison), poison.name)!!.id
        var calls = 0
        val handler = TaskHandler {
            calls++
            throw IllegalStateException("boom ${it.attempt}")
        }
        val runs = RunRepository(pool)
        val scheduler = SchedulerTick(pool, queue)
        val worker = WorkerLoop(
            pool,
            listOf(Pipeline(poison, mapOf("p" to handler))),
            queue,
            WorkerSettings("dead-letter", receiveBlock = Duration.ofMillis(200)),
        )
        scheduler.tick()
        worker.runOnce()
        scheduler.tick() // queues attempt 2 with a backoff

        queue.publish(TaskRef(id, "p")) // a duplicate wake-up arrives early
        worker.runOnce()
        calls shouldBe 1

        Sql(pool).expireBackoff(id, "p")
        scheduler.tick()
        worker.runOnce()
        scheduler.tick()

        calls shouldBe 2
        runs.getTask(id, "p")!!.state shouldBe TaskState.DEAD_LETTERED
        runs.getRun(id)!!.state shouldBe RunState.FAILED
        val causes = runs.transitionLog(id).filter { it.to == "FAILED" && it.taskName == "p" }.map { it.cause.orEmpty() }
        causes.size shouldBe 2
        causes[0] shouldContain "IllegalStateException: boom 1"
        causes[1] shouldContain "IllegalStateException: boom 2"
    }
})
