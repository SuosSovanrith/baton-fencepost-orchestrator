package dev.baton.e2e

import com.zaxxer.hikari.HikariDataSource
import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskHandler
import dev.baton.core.dag.TaskState
import dev.baton.core.persistence.RunRepository
import dev.baton.core.persistence.Sql
import dev.baton.core.persistence.TestPostgres
import dev.baton.definitions.Dags
import dev.baton.scheduler.SchedulerStartup
import dev.baton.scheduler.SchedulerTick
import dev.baton.worker.WorkerLock
import dev.baton.worker.WorkerLoop
import dev.baton.worker.WorkerPipelines
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import org.testcontainers.postgresql.PostgreSQLContainer
import java.time.Duration
import java.util.UUID

private class SimulatedCrash : Error("the worker process died")

/** One lifetime of both processes. Closing it discards everything except what is in Postgres. */
private class Processes(
    container: PostgreSQLContainer,
    executed: MutableList<String>,
    crashIn: String? = null,
) : AutoCloseable {
    val pool: HikariDataSource = TestPostgres.pool(container)
    val runs = RunRepository(pool)
    val scheduler = SchedulerTick(pool)
    private val lock = WorkerLock(pool, Duration.ofSeconds(15)).apply { acquire() }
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
        lock,
    )

    fun runToCompletion(id: UUID): RunState {
        repeat(20) {
            scheduler.tick()
            val state = runs.getRun(id)!!.state
            if (state != RunState.CREATED && state != RunState.RUNNING) return state
            worker.runOnce()
        }
        error("run $id did not finish")
    }

    fun log(id: UUID): List<String> = runs.transitionLog(id).map {
        "${it.taskName ?: "run"} ${it.from}>${it.to}" + (it.attempt?.let { n -> " #$n" } ?: "")
    }

    override fun close() {
        lock.close()
        pool.close()
    }
}

class EndToEndTest : FunSpec({
    val container = TestPostgres.newContainer().apply { start() }
    val admin = TestPostgres.pool(container)
    val executed = ArrayList<String>()

    afterSpec {
        admin.close()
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
    }

    test("the three tasks run end to end and every transition is logged") {
        val id = trigger()

        Processes(container, executed).use {
            it.runToCompletion(id) shouldBe RunState.SUCCEEDED
            it.log(id) shouldBe listOf("run CREATED>RUNNING") +
                    steps("ingest", 1) + steps("transform", 1) + steps("store", 1) +
                    "run RUNNING>SUCCEEDED"
        }
        executed shouldBe listOf("ingest", "transform", "store")
    }

    test("survives a restart between tasks") {
        val id = trigger()
        Processes(container, executed).use {
            it.scheduler.tick()
            it.worker.runOnce()
            it.scheduler.tick()
            it.runs.getTask(id, "transform")!!.state shouldBe TaskState.QUEUED
        }

        Processes(container, executed).use { it.runToCompletion(id) shouldBe RunState.SUCCEEDED }

        executed shouldBe listOf("ingest", "transform", "store")
    }

    test("survives a worker dying while a task is RUNNING") {
        val id = trigger()
        Processes(container, executed, crashIn = "transform").use {
            it.scheduler.tick()
            it.worker.runOnce()
            it.scheduler.tick()
            shouldThrow<SimulatedCrash> { it.worker.runOnce() }
            it.runs.getTask(id, "transform")!!.state shouldBe TaskState.RUNNING
        }

        Processes(container, executed).use {
            it.runToCompletion(id) shouldBe RunState.SUCCEEDED
            it.runs.getTask(id, "transform")!!.attempt shouldBe 2
            it.log(id).filter { line -> line.startsWith("transform") } shouldBe listOf(
                "transform PENDING>QUEUED #1",
                "transform QUEUED>LEASED #1",
                "transform LEASED>RUNNING #1",
                "transform RUNNING>FAILED #1",
                "transform FAILED>QUEUED #2",
                "transform QUEUED>LEASED #2",
                "transform LEASED>RUNNING #2",
                "transform RUNNING>SUCCEEDED #2",
            )
        }
        executed shouldBe listOf("ingest", "transform", "store")
    }
})
