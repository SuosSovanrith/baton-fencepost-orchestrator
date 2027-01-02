package dev.baton.scheduler

import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskDefinition
import dev.baton.core.dag.TaskState
import dev.baton.core.persistence.DagRepository
import dev.baton.core.persistence.Migrations
import dev.baton.core.persistence.RunRepository
import dev.baton.core.persistence.Sql
import dev.baton.core.persistence.TaskRef
import dev.baton.core.persistence.TaskRunRecord
import dev.baton.core.persistence.backoffSeconds
import dev.baton.core.persistence.expireBackoff
import dev.baton.core.persistence.backdatePublished
import dev.baton.core.persistence.expireLease
import dev.baton.core.persistence.isPublished
import dev.baton.core.persistence.TestPostgres
import dev.baton.core.queue.TestRedis
import dev.baton.core.queue.drain
import dev.baton.core.runtime.RetryDelay
import dev.baton.definitions.Dags
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import java.time.Duration
import java.util.UUID

class SchedulerTickTest : FunSpec({
    val container = TestPostgres.newContainer().apply { start() }
    val pool = TestPostgres.pool(container)
    Migrations.migrate(pool)
    val sql = Sql(pool)
    val dags = DagRepository(pool)
    val runs = RunRepository(pool)
    val redis = TestRedis.newContainer().apply { start() }
    val queue = TestRedis.queue(redis)

    afterSpec {
        queue.close()
        redis.stop()
        pool.close()
        container.stop()
    }
    beforeTest {
        sql.truncateAll()
        TestRedis.flush(redis)
    }

    fun newTick(retryDelay: RetryDelay = RetryDelay.DEFAULT) = SchedulerTick(pool, queue, retryDelay = retryDelay)

    // left and right are independent roots; join needs both.
    val fork = DagDefinition(
        "fork",
        listOf(
            TaskDefinition("left"),
            TaskDefinition("right"),
            TaskDefinition("join", dependsOn = listOf("left", "right")),
        ),
    )

    fun newRun(definition: DagDefinition): UUID {
        dags.sync(definition)
        return runs.createRun(definition.name).id
    }

    /** Plays the worker: QUEUED -> LEASED -> RUNNING -> result. */
    fun work(runId: UUID, task: String, result: TaskState = TaskState.SUCCEEDED) {
        val lease = runs.claim(runId, task, "test", Duration.ofHours(1)).shouldNotBeNull()
        runs.start(lease)
        runs.complete(lease, result)
    }

    fun state(runId: UUID) = runs.getRun(runId)!!.state

    test("starts a CREATED run and queues only the roots") {
        val id = newRun(fork)

        newTick().tick()

        state(id) shouldBe RunState.RUNNING
        runs.taskStates(id) shouldBe mapOf(
            "left" to TaskState.QUEUED,
            "right" to TaskState.QUEUED,
            "join" to TaskState.PENDING,
        )
    }

    test("queues a dependent only after all its dependencies succeeded") {
        val id = newRun(fork)
        val tick = newTick()
        tick.tick()
        work(id, "left")
        tick.tick()
        runs.getTask(id, "join")!!.state shouldBe TaskState.PENDING

        work(id, "right")
        tick.tick()

        runs.getTask(id, "join")!!.state shouldBe TaskState.QUEUED
    }

    test("a tick with nothing to do writes nothing") {
        val id = newRun(fork)
        val tick = newTick()
        tick.tick()
        val before = runs.transitionLog(id).size

        tick.tick()

        runs.transitionLog(id).size shouldBe before
    }

    test("finishes the run SUCCEEDED once every task succeeded") {
        val id = newRun(fork)
        val tick = newTick()
        tick.tick()
        work(id, "left")
        work(id, "right")
        tick.tick()
        work(id, "join")

        tick.tick()

        state(id) shouldBe RunState.SUCCEEDED
    }

    test("requeues a failed task with a retry left, then dead-letters it and fails the run") {
        val id = newRun(Dags.toyEtl)
        val tick = newTick(RetryDelay(Duration.ZERO, Duration.ZERO))
        tick.tick()
        work(id, "ingest", TaskState.FAILED)

        tick.tick()

        runs.getTask(id, "ingest")!!.let {
            it.state shouldBe TaskState.QUEUED
            it.attempt shouldBe 2
        }

        work(id, "ingest", TaskState.FAILED)
        tick.tick()

        runs.getTask(id, "ingest")!!.state shouldBe TaskState.DEAD_LETTERED
        runs.getTask(id, "transform")!!.state shouldBe TaskState.PENDING
        state(id) shouldBe RunState.FAILED
    }

    test("advances several runs independently") {
        val first = newRun(Dags.toyEtl)
        val second = runs.createRun(Dags.toyEtl.name).id
        val tick = newTick()
        tick.tick()
        work(first, "ingest")

        tick.tick()

        runs.getTask(first, "transform")!!.state shouldBe TaskState.QUEUED
        runs.getTask(second, "transform")!!.state shouldBe TaskState.PENDING
    }

    test("a run keeps its pinned definition when a newer version is synced") {
        fun version(vararg names: String) = DagDefinition("v", names.map { TaskDefinition(it) })
        val old = newRun(version("a"))
        val new = newRun(version("a", "b"))

        newTick().tick()

        runs.taskStates(old) shouldBe mapOf("a" to TaskState.QUEUED)
        runs.taskStates(new) shouldBe mapOf("a" to TaskState.QUEUED, "b" to TaskState.QUEUED)
    }

    test("publishes queued tasks, oldest run first in declaration order, and marks them") {
        val first = newRun(fork)
        val second = runs.createRun(fork.name).id

        newTick().tick()

        queue.drain() shouldBe listOf(
            TaskRef(first, "left"),
            TaskRef(first, "right"),
            TaskRef(second, "left"),
            TaskRef(second, "right"),
        )
        sql.isPublished(first, "left") shouldBe true
    }

    test("publishes a lost message again once it is old enough, and not before") {
        val id = newRun(Dags.toyEtl)
        val tick = newTick()
        tick.tick()
        TestRedis.length(redis) shouldBe 1L
        TestRedis.flush(redis) // Redis loses the message

        tick.tick()
        TestRedis.length(redis) shouldBe 0L
        sql.backdatePublished(id, "ingest")
        tick.tick()

        queue.drain() shouldBe listOf(TaskRef(id, "ingest"))
    }

    test("reclaims an expired lease and publishes the task in the same tick") {
        val id = newRun(Dags.toyEtl)
        val tick = newTick()
        tick.tick()
        queue.drain()
        val lease = runs.claim(id, "ingest", "gone", Duration.ofHours(1)).shouldNotBeNull()
        runs.start(lease)
        tick.tick()
        runs.getTask(id, "ingest")!!.state shouldBe TaskState.RUNNING
        sql.expireLease(id, "ingest")

        tick.tick()

        runs.getTask(id, "ingest") shouldBe TaskRunRecord(id, "ingest", TaskState.QUEUED, 2)
        queue.drain() shouldBe listOf(TaskRef(id, "ingest"))
    }

    test("with Redis down it still advances state and publishes on a later tick") {
        val id = newRun(Dags.toyEtl)

        TestRedis.unreachableQueue().use { SchedulerTick(pool, it).tick() }

        runs.getTask(id, "ingest")!!.state shouldBe TaskState.QUEUED
        sql.isPublished(id, "ingest") shouldBe false

        newTick().tick()

        queue.drain() shouldBe listOf(TaskRef(id, "ingest"))
        sql.isPublished(id, "ingest") shouldBe true
    }

    test("one expired lease that cannot be reclaimed does not block the others") {
        val id = newRun(fork)
        val tick = newTick()
        tick.tick()
        for (task in listOf("left", "right")) {
            runs.claim(id, task, "gone", Duration.ofHours(1)).shouldNotBeNull()
            sql.expireLease(id, task)
        }
        // "left" is reclaimed first (declaration order); make its statement fail.
        sql.update(
            "CREATE FUNCTION refuse_left() RETURNS trigger LANGUAGE plpgsql AS " +
                    "'BEGIN RAISE EXCEPTION ''refused by the test''; END'",
        )
        sql.update(
            "CREATE TRIGGER refuse_left BEFORE UPDATE ON task_run FOR EACH ROW " +
                    "WHEN (OLD.task_name = 'left' AND OLD.state = 'LEASED') EXECUTE FUNCTION refuse_left()",
        )
        try {
            tick.tick()

            runs.getTask(id, "left")!!.state shouldBe TaskState.LEASED
            runs.getTask(id, "right")!!.state shouldBe TaskState.QUEUED
        } finally {
            sql.update("DROP TRIGGER refuse_left ON task_run")
            sql.update("DROP FUNCTION refuse_left()")
        }

        tick.tick()

        runs.getTask(id, "left")!!.state shouldBe TaskState.QUEUED
    }

    fun claim(runId: UUID, task: String) = runs.claim(runId, task, "test", Duration.ofHours(1))

    test("a retried task cannot be claimed before its backoff has passed") {
        val id = newRun(Dags.toyEtl)
        val tick = newTick()
        tick.tick()
        work(id, "ingest", TaskState.FAILED)
        tick.tick()
        runs.getTask(id, "ingest") shouldBe TaskRunRecord(id, "ingest", TaskState.QUEUED, 2)
        val logged = runs.transitionLog(id).size

        claim(id, "ingest") shouldBe null
        runs.transitionLog(id).size shouldBe logged

        sql.expireBackoff(id, "ingest")
        claim(id, "ingest").shouldNotBeNull()
    }

    test("a retried task is not published before its backoff has passed, and is once due") {
        val id = newRun(Dags.toyEtl)
        val tick = newTick()
        tick.tick()
        queue.drain()
        work(id, "ingest", TaskState.FAILED)

        tick.tick()

        queue.drain() shouldBe emptyList<TaskRef>()
        sql.isPublished(id, "ingest") shouldBe false
        sql.expireBackoff(id, "ingest")
        tick.tick()
        queue.drain() shouldBe listOf(TaskRef(id, "ingest"))
    }

    test("the second retry waits twice as long as the first") {
        val id = newRun(DagDefinition("twice", listOf(TaskDefinition("t", maxRetries = 2))))
        val tick = newTick()
        tick.tick()
        work(id, "t", TaskState.FAILED)
        tick.tick()
        claim(id, "t") shouldBe null
        sql.backoffSeconds(id, "t") shouldBe 5L

        sql.expireBackoff(id, "t")
        work(id, "t", TaskState.FAILED)
        tick.tick()

        sql.backoffSeconds(id, "t") shouldBe 10L
    }

    test("a reclaimed task is claimable at once") {
        val id = newRun(Dags.toyEtl)
        val tick = newTick()
        tick.tick()
        runs.start(claim(id, "ingest").shouldNotBeNull())
        sql.expireLease(id, "ingest")

        tick.tick()

        claim(id, "ingest").shouldNotBeNull().attempt shouldBe 2
    }

    test("a run that is stale or throws leaves the other runs advancing") {
        // RETURN NULL skips the row, which the repository reports as stale; RAISE is any other failure.
        for (body in listOf("RETURN NULL;", "RAISE EXCEPTION ''refused by the test'';")) {
            sql.truncateAll()
            val broken = newRun(Dags.toyEtl)
            val healthy = runs.createRun(Dags.toyEtl.name).id
            sql.update("CREATE FUNCTION break_run() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN $body END'")
            sql.update(
                "CREATE TRIGGER break_run BEFORE UPDATE ON dag_run FOR EACH ROW " +
                        "WHEN (OLD.id = '$broken') EXECUTE FUNCTION break_run()",
            )
            try {
                newTick().tick()

                state(broken) shouldBe RunState.CREATED
                state(healthy) shouldBe RunState.RUNNING
                runs.getTask(healthy, "ingest")!!.state shouldBe TaskState.QUEUED
            } finally {
                sql.update("DROP TRIGGER break_run ON dag_run")
                sql.update("DROP FUNCTION break_run()")
            }
        }
    }

    test("a dead-lettered branch lets the other finish, then settles PARTIALLY_FAILED with blocked tasks PENDING") {
        val branches = DagDefinition(
            "branches",
            listOf(
                TaskDefinition("bad"),
                TaskDefinition("blocked", dependsOn = listOf("bad")),
                TaskDefinition("good"),
                TaskDefinition("after-good", dependsOn = listOf("good")),
            ),
        )
        val id = newRun(branches)
        val tick = newTick()
        tick.tick()
        work(id, "bad", TaskState.FAILED)
        tick.tick()
        runs.getTask(id, "bad")!!.state shouldBe TaskState.DEAD_LETTERED
        state(id) shouldBe RunState.RUNNING

        work(id, "good")
        tick.tick()
        state(id) shouldBe RunState.RUNNING
        work(id, "after-good")
        tick.tick()

        state(id) shouldBe RunState.PARTIALLY_FAILED
        runs.getTask(id, "blocked")!!.state shouldBe TaskState.PENDING
    }

    test("startup syncs, and creates a run only when a trigger is given") {
        SchedulerStartup.run(pool, Dags.all, "") shouldBe null
        sql.count("dag_run") shouldBe 0L

        SchedulerStartup.run(pool, Dags.all, "toy-etl")!!.state shouldBe RunState.CREATED
        sql.count("dag_run") shouldBe 1L
    }
})
