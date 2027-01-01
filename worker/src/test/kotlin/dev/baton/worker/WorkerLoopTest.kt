package dev.baton.worker

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.Pipeline
import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskContext
import dev.baton.core.dag.TaskDefinition
import dev.baton.core.dag.TaskHandler
import dev.baton.core.dag.TaskState
import dev.baton.core.persistence.DagRepository
import dev.baton.core.persistence.Migrations
import dev.baton.core.persistence.RunRepository
import dev.baton.core.persistence.Sql
import dev.baton.core.persistence.TaskRef
import dev.baton.core.persistence.TaskRunRecord
import dev.baton.core.persistence.TestPostgres
import dev.baton.core.persistence.expireLease
import dev.baton.core.persistence.fencingToken
import dev.baton.core.persistence.leaseExpiry
import dev.baton.core.queue.TaskQueue
import dev.baton.core.queue.TestRedis
import io.kotest.assertions.nondeterministic.eventually
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.assertions.withClue
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.comparables.shouldBeGreaterThan
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource
import kotlin.time.Duration.Companion.seconds

/** Stands in for a dead process: the one kind of Error the worker must not catch. */
private class SimulatedCrash : VirtualMachineError("simulated crash")

/** Holds a handler open until the test releases it. */
private class Gate {
    private val entered = CountDownLatch(1)
    private val release = CountDownLatch(1)

    val handler = TaskHandler {
        entered.countDown()
        check(release.await(30, TimeUnit.SECONDS)) { "gate never released" }
    }

    fun awaitEntered() {
        entered.await(5, TimeUnit.SECONDS) shouldBe true
    }

    fun open() = release.countDown()
}

/** A real pool that can be told to refuse connections. */
private class FlakyDataSource(private val delegate: DataSource) : DataSource by delegate {
    val failing = AtomicBoolean()
    val calls = AtomicInteger()
    val refused = AtomicInteger()

    override fun getConnection(): Connection {
        calls.incrementAndGet()
        if (failing.get()) {
            refused.incrementAndGet()
            throw SQLException("simulated outage", "08006")
        }
        return delegate.connection
    }
}

class WorkerLoopTest : FunSpec({
    val postgres = TestPostgres.newContainer().apply { start() }
    val pool = TestPostgres.pool(postgres)
    Migrations.migrate(pool)
    val sql = Sql(pool)
    val dags = DagRepository(pool)
    val runs = RunRepository(pool)
    val redis = TestRedis.newContainer().apply { start() }
    val queue = TestRedis.queue(redis)
    val executor = Executors.newCachedThreadPool()

    afterSpec {
        executor.shutdownNow()
        queue.close()
        redis.stop()
        pool.close()
        postgres.stop()
    }
    beforeTest {
        sql.truncateAll()
        TestRedis.flush(redis)
    }

    val definition = DagDefinition("d", listOf(TaskDefinition("a", maxRetries = 1), TaskDefinition("b")))
    val executed = CopyOnWriteArrayList<TaskContext>()
    val record = TaskHandler { executed.add(it) }

    // Long TTL and heartbeat by default, so nothing moves unless a test makes it move.
    fun settings(
        id: String = "w1",
        heartbeat: Duration = Duration.ofHours(1),
        claimIdle: Duration = Duration.ofHours(1),
    ) = WorkerSettings(
        id,
        leaseTtl = Duration.ofHours(1),
        heartbeatInterval = heartbeat,
        claimIdle = claimIdle,
        receiveBlock = Duration.ofMillis(200),
        backoffInitial = Duration.ofMillis(10),
        backoffMax = Duration.ofMillis(40),
    )

    fun worker(
        a: TaskHandler = record,
        b: TaskHandler = record,
        settings: WorkerSettings = settings(),
        taskQueue: TaskQueue = queue,
        dataSource: DataSource = pool,
    ) = WorkerLoop(dataSource, listOf(Pipeline(definition, mapOf("a" to a, "b" to b))), taskQueue, settings)

    /** A RUNNING run with [tasks] QUEUED. Nothing is published. */
    fun queuedRun(vararg tasks: String = arrayOf("a"), of: DagDefinition = definition): UUID {
        dags.sync(of)
        val id = runs.createRun(of.name).id
        runs.transitionRun(id, RunState.CREATED, RunState.RUNNING)
        for (task in tasks) runs.transitionTask(id, task, TaskState.PENDING, TaskState.QUEUED)
        return id
    }

    fun publish(id: UUID, task: String = "a") = queue.publish(TaskRef(id, task))

    fun task(id: UUID, name: String = "a") = runs.getTask(id, name).shouldNotBeNull()

    fun inBackground(loop: WorkerLoop) = executor.submit(Callable { loop.runOnce() })

    test("executes the published task and passes attempt and token to the handler") {
        val id = queuedRun()
        publish(id)

        worker().runOnce() shouldBe true

        task(id).state shouldBe TaskState.SUCCEEDED
        executed.last() shouldBe TaskContext("d", "a", 1, 1L)
        runs.transitionLog(id).filter { it.fencingToken != null }.map { "${it.from}>${it.to}" } shouldBe
            listOf("QUEUED>LEASED", "LEASED>RUNNING", "RUNNING>SUCCEEDED")
        TestRedis.length(redis) shouldBe 0L
        TestRedis.pending(redis) shouldBe 0L
    }

    test("takes one message and acknowledges it before running the handler") {
        val id = queuedRun("a", "b")
        publish(id, "a")
        publish(id, "b")
        val gate = Gate()
        val running = inBackground(worker(a = gate.handler))
        try {
            gate.awaitEntered()

            TestRedis.pending(redis) shouldBe 0L
            TestRedis.length(redis) shouldBe 1L // b's message was never read
        } finally {
            gate.open()
        }
        running.get(10, TimeUnit.SECONDS) shouldBe true
    }

    test("consumes and ignores a message for a task in a run that is not RUNNING") {
        val cancelled = queuedRun()
        runs.transitionRun(cancelled, RunState.RUNNING, RunState.CANCELLED)
        publish(cancelled)
        executed.clear()
        val loop = worker()

        loop.runOnce() shouldBe true

        executed.size shouldBe 0
        task(cancelled).state shouldBe TaskState.QUEUED
        TestRedis.length(redis) shouldBe 0L
    }

    test("a duplicate message executes the task once") {
        val id = queuedRun()
        publish(id)
        publish(id)
        executed.clear()
        val loop = worker()

        loop.runOnce() shouldBe true
        loop.runOnce() shouldBe true
        loop.runOnce() shouldBe false

        executed.size shouldBe 1
    }

    test("takes over the message of a consumer that died before acknowledging") {
        val id = queuedRun()
        publish(id)
        queue.receive("dead", Duration.ofMillis(100)).shouldNotBeNull()

        worker(settings = settings(claimIdle = Duration.ZERO)).runOnce() shouldBe true

        task(id).state shouldBe TaskState.SUCCEEDED
        TestRedis.pending(redis) shouldBe 0L
    }

    test("a handler Exception or ordinary Error fails the task and the worker carries on") {
        for (thrown in listOf(RuntimeException("x"), AssertionError("x"), NotImplementedError("x"), LinkageError("x"))) {
            withClue(thrown.javaClass.simpleName) {
                val id = queuedRun()
                publish(id)

                worker(a = { throw thrown }).runOnce() shouldBe true

                task(id).state shouldBe TaskState.FAILED
            }
        }
    }

    test("a VirtualMachineError propagates, leaves the task RUNNING and stops the heartbeat") {
        val id = queuedRun()
        publish(id)
        val loop = worker(a = { throw SimulatedCrash() }, settings = settings(heartbeat = Duration.ofMillis(100)))

        shouldThrow<SimulatedCrash> { loop.runOnce() }

        task(id).state shouldBe TaskState.RUNNING
        val expiry = sql.leaseExpiry(id, "a").shouldNotBeNull()
        Thread.sleep(400)
        sql.leaseExpiry(id, "a") shouldBe expiry
    }

    test("a task with no handler is failed") {
        val other = DagDefinition("other", listOf(TaskDefinition("x")))
        val id = queuedRun("x", of = other)
        publish(id, "x")

        worker().runOnce() shouldBe true

        task(id, "x").state shouldBe TaskState.FAILED
    }

    test("the heartbeat renews the lease while the handler runs") {
        val id = queuedRun()
        publish(id)
        val gate = Gate()
        val running = inBackground(worker(a = gate.handler, settings = settings(heartbeat = Duration.ofMillis(100))))
        try {
            gate.awaitEntered()
            val first = sql.leaseExpiry(id, "a").shouldNotBeNull()

            eventually(5.seconds) { sql.leaseExpiry(id, "a").shouldNotBeNull() shouldBeGreaterThan first }
        } finally {
            gate.open()
        }
        running.get(10, TimeUnit.SECONDS) shouldBe true
    }

    test("refused renewals neither abort the handler nor skip the finish") {
        val id = queuedRun()
        publish(id)
        val gate = Gate()
        val running = inBackground(worker(a = gate.handler, settings = settings(heartbeat = Duration.ofMillis(100))))
        try {
            gate.awaitEntered()
            sql.expireLease(id, "a")
            Thread.sleep(400) // several renewals are refused
            running.isDone shouldBe false
        } finally {
            gate.open()
        }

        running.get(10, TimeUnit.SECONDS) shouldBe true
        task(id).state shouldBe TaskState.SUCCEEDED // not reclaimed, so the token is still current
    }

    test("a zombie that finishes after its task was reclaimed and rerun is rejected") {
        val id = queuedRun()
        publish(id)
        val gate = Gate()
        val zombie = inBackground(worker(a = gate.handler))
        try {
            gate.awaitEntered()
            sql.expireLease(id, "a")
            runs.reclaimExpired(TaskRef(id, "a")) shouldBe TaskState.QUEUED
            publish(id)

            worker(a = { throw IllegalStateException("second worker's result") }, settings = settings("w2"))
                .runOnce() shouldBe true
        } finally {
            gate.open()
        }

        zombie.get(10, TimeUnit.SECONDS) shouldBe true // rejected quietly, no crash
        sql.fencingToken(id, "a") shouldBe 2L
        task(id) shouldBe TaskRunRecord(id, "a", TaskState.FAILED, 2) // the zombie's success did not land
        runs.transitionLog(id).count { it.to == "SUCCEEDED" } shouldBe 0
    }

    test("the heartbeat survives database errors and stops when the task ends") {
        val id = queuedRun()
        publish(id)
        val flaky = FlakyDataSource(pool)
        val gate = Gate()
        val loop = worker(
            a = gate.handler,
            settings = settings(heartbeat = Duration.ofMillis(100)),
            dataSource = flaky,
        )
        val running = inBackground(loop)
        try {
            gate.awaitEntered()
            flaky.failing.set(true)
            eventually(5.seconds) { flaky.refused.get() shouldBeGreaterThan 1 }
            flaky.failing.set(false)
            val afterOutage = sql.leaseExpiry(id, "a").shouldNotBeNull()

            eventually(5.seconds) { sql.leaseExpiry(id, "a").shouldNotBeNull() shouldBeGreaterThan afterOutage }
        } finally {
            flaky.failing.set(false)
            gate.open()
        }
        running.get(10, TimeUnit.SECONDS) shouldBe true
        val calls = flaky.calls.get()
        Thread.sleep(400)
        flaky.calls.get() shouldBe calls
    }

    test("leaves a message pending while the database has no schema") {
        sql.update("CREATE DATABASE no_schema")
        val config = HikariConfig().apply {
            jdbcUrl = postgres.jdbcUrl.replace("/${postgres.databaseName}", "/no_schema")
            username = postgres.username
            password = postgres.password
            maximumPoolSize = 2
        }
        publish(UUID.randomUUID())

        HikariDataSource(config).use { empty ->
            worker(dataSource = empty).runOnce() shouldBe false
        }

        TestRedis.pending(redis) shouldBe 1L
    }

    test("with Redis down it backs off, doubling up to the maximum, without throwing") {
        TestRedis.unreachableQueue().use { down ->
            val loop = worker(taskQueue = down)

            val delays = List(4) {
                loop.runOnce() shouldBe false
                loop.redisBackoff.toMillis()
            }

            delays shouldBe listOf(10L, 20L, 40L, 40L)
        }
    }
})
