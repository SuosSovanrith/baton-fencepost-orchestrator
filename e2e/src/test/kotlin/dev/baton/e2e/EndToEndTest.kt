package dev.baton.e2e

import com.zaxxer.hikari.HikariDataSource
import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.Pipeline
import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskDefinition
import dev.baton.core.dag.TaskHandler
import dev.baton.core.dag.TaskState
import dev.baton.core.persistence.RunRepository
import dev.baton.core.persistence.Sql
import dev.baton.core.persistence.TestPostgres
import dev.baton.core.persistence.expireLease
import dev.baton.core.queue.RedisTestContainer
import dev.baton.core.queue.TestRedis
import dev.baton.definitions.Dags
import dev.baton.scheduler.SchedulerStartup
import dev.baton.scheduler.SchedulerTick
import dev.baton.worker.WorkerLoop
import dev.baton.worker.WorkerPipelines
import dev.baton.worker.WorkerSettings
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import org.testcontainers.postgresql.PostgreSQLContainer
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

/** Stands in for a dead process: the one kind of Error the worker must not catch. */
private class SimulatedCrash : VirtualMachineError("the worker process died")

private fun settings(id: String) = WorkerSettings(id, receiveBlock = Duration.ofMillis(200))

/** One lifetime of both processes. Closing it discards everything except what is in Postgres and Redis. */
private class Processes(
    container: PostgreSQLContainer,
    redis: RedisTestContainer,
    executed: MutableList<String>,
    crashIn: String? = null,
) : AutoCloseable {
    val pool: HikariDataSource = TestPostgres.pool(container)
    val runs = RunRepository(pool)
    private val queue = TestRedis.queue(redis)
    val scheduler = SchedulerTick(pool, queue)
    val worker = WorkerLoop(
        pool,
        WorkerPipelines.bind(
            Dags.all,
            mapOf(
                "toy-etl" to Dags.toyEtl.tasks.associate { task ->
                    task.name to TaskHandler {
                        if (task.name == crashIn) throw SimulatedCrash()
                        executed.add(task.name)
                    }
                },
            ),
        ),
        queue,
        settings("e2e"),
    )

    fun runToCompletion(id: UUID): RunState {
        repeat(20) {
            scheduler.tick()
            val state = runs.getRun(id)!!.state
            if (state != RunState.CREATED && state != RunState.RUNNING) return state
            worker.runOnce()
        }
        return runs.getRun(id)!!.state // not finished: the caller's assertion reports it
    }

    fun log(id: UUID): List<String> = runs.transitionLog(id).map {
        "${it.taskName ?: "run"} ${it.from}>${it.to}" + (it.attempt?.let { n -> " #$n" } ?: "")
    }

    override fun close() {
        queue.close()
        pool.close()
    }
}

class EndToEndTest : FunSpec({
    val container = TestPostgres.newContainer().apply { start() }
    val admin = TestPostgres.pool(container)
    val executed = ArrayList<String>()
    val redis = TestRedis.newContainer().apply { start() }

    afterSpec {
        admin.close()
        redis.stop()
        container.stop()
    }

    fun trigger(): UUID {
        executed.clear()
        return SchedulerStartup.run(admin, Dags.all, "toy-etl")!!.id
    }

    fun steps(task: String, attempt: Int) = listOf(
        "$task PENDING>QUEUED #$attempt",
        "$task QUEUED>LEASED #$attempt",
        "$task LEASED>RUNNING #$attempt",
        "$task RUNNING>SUCCEEDED #$attempt",
    )

    beforeTest {
        SchedulerStartup.run(admin, Dags.all, "")
        Sql(admin).truncateAll()
        TestRedis.flush(redis)
    }

    test("the three tasks run end to end and every transition is logged") {
        val id = trigger()

        Processes(container, redis, executed).use {
            it.runToCompletion(id) shouldBe RunState.SUCCEEDED
            it.log(id) shouldBe listOf("run CREATED>RUNNING") +
                    steps("ingest", 1) + steps("transform", 1) + steps("store", 1) +
                    "run RUNNING>SUCCEEDED"
        }
        executed shouldBe listOf("ingest", "transform", "store")
    }

    test("survives a restart between tasks") {
        val id = trigger()
        Processes(container, redis, executed).use {
            it.scheduler.tick()
            it.worker.runOnce()
            it.scheduler.tick()
            it.runs.getTask(id, "transform")!!.state shouldBe TaskState.QUEUED
        }

        Processes(container, redis, executed).use { it.runToCompletion(id) shouldBe RunState.SUCCEEDED }

        executed shouldBe listOf("ingest", "transform", "store")
    }

    test("survives a worker dying while a task is RUNNING") {
        val id = trigger()
        Processes(container, redis, executed, crashIn = "transform").use {
            it.scheduler.tick()
            it.worker.runOnce()
            it.scheduler.tick()
            shouldThrow<SimulatedCrash> { it.worker.runOnce() }
            it.runs.getTask(id, "transform")!!.state shouldBe TaskState.RUNNING
        }
        Sql(admin).expireLease(id, "transform") // instead of waiting out the TTL

        Processes(container, redis, executed).use {
            it.runToCompletion(id) shouldBe RunState.SUCCEEDED
            it.runs.getTask(id, "transform")!!.attempt shouldBe 2
            it.log(id).filter { line -> line.startsWith("transform") } shouldBe listOf(
                "transform PENDING>QUEUED #1",
                "transform QUEUED>LEASED #1",
                "transform LEASED>RUNNING #1",
                "transform RUNNING>QUEUED #2",
                "transform QUEUED>LEASED #2",
                "transform LEASED>RUNNING #2",
                "transform RUNNING>SUCCEEDED #2",
            )
        }
        executed shouldBe listOf("ingest", "transform", "store")
    }

    test("two workers run a diamond DAG end to end, with both branches in flight at once") {
        val diamond = DagDefinition(
            "diamond",
            listOf(
                TaskDefinition("a"),
                TaskDefinition("b", dependsOn = listOf("a")),
                TaskDefinition("c", dependsOn = listOf("a")),
                TaskDefinition("d", dependsOn = listOf("b", "c")),
            ),
        )
        val id = SchedulerStartup.run(admin, listOf(diamond), diamond.name)!!.id
        val ran = CopyOnWriteArrayList<String>()
        val bothBranches = CountDownLatch(2)
        val handlers = diamond.tasks.associate { task ->
            task.name to TaskHandler {
                if (task.name == "b" || task.name == "c") {
                    bothBranches.countDown()
                    check(bothBranches.await(10, TimeUnit.SECONDS)) { "the branches never overlapped" }
                }
                ran.add(task.name)
            }
        }
        val runs = RunRepository(admin)
        val queue = TestRedis.queue(redis)
        val scheduler = SchedulerTick(admin, queue)
        val stop = AtomicBoolean()
        val executor = Executors.newFixedThreadPool(2)
        try {
            val workers = listOf("w1", "w2").map { name ->
                val loop = WorkerLoop(admin, listOf(Pipeline(diamond, handlers)), queue, settings(name))
                executor.submit {
                    while (!stop.get()) {
                        if (!loop.runOnce()) Thread.sleep(20)
                    }
                }
            }

            val deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos()
            while (System.nanoTime() < deadline && runs.getRun(id)!!.state != RunState.SUCCEEDED) {
                scheduler.tick()
                Thread.sleep(50)
            }

            runs.getRun(id)!!.state shouldBe RunState.SUCCEEDED
            stop.set(true)
            workers.forEach { it.get(10, TimeUnit.SECONDS) }
            ran.sorted() shouldBe listOf("a", "b", "c", "d")
        } finally {
            stop.set(true)
            executor.shutdownNow()
            queue.close()
        }
    }
})
