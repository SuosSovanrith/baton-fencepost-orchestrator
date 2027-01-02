package dev.baton.core.persistence

import com.zaxxer.hikari.HikariDataSource
import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.LeaseRequiredException
import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskDefinition
import dev.baton.core.dag.TaskState
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.comparables.shouldBeGreaterThan
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import java.time.Duration
import java.util.UUID

/** Leases and fencing against real Postgres. No Redis. */
class LeaseTest : FunSpec({
    val postgres = TestPostgres.newContainer()
    lateinit var pool: HikariDataSource
    lateinit var sql: Sql
    lateinit var dags: DagRepository
    lateinit var runs: RunRepository

    beforeSpec {
        postgres.start()
        pool = TestPostgres.pool(postgres)
        Migrations.migrate(pool)
        sql = Sql(pool)
        dags = DagRepository(pool)
        runs = RunRepository(pool)
    }
    afterSpec {
        pool.close()
        postgres.stop()
    }

    val flow = DagDefinition("lease", listOf(TaskDefinition("once"), TaskDefinition("retry", maxRetries = 2)))
    val ttl = Duration.ofHours(1)

    fun newRun(state: RunState = RunState.RUNNING): UUID {
        sql.truncateAll()
        dags.sync(flow)
        val id = runs.createRun(flow.name).id
        runs.driveRun(id, state)
        return id
    }

    fun queued(run: UUID, task: String = "retry") {
        runs.transitionTask(run, task, TaskState.PENDING, TaskState.QUEUED)
    }

    fun claim(run: UUID, task: String = "retry", owner: String = "w1"): Lease =
        runs.claim(run, task, owner, ttl).shouldNotBeNull()

    fun running(run: UUID, task: String = "retry"): Lease = claim(run, task).also { runs.start(it) }

    fun state(run: UUID, task: String = "retry") = runs.getTask(run, task)!!.state

    fun logSize(run: UUID) = runs.transitionLog(run).size

    test("a claim grants token 1 with an expiry ahead of NOW and logs the token") {
        val run = newRun()
        queued(run)

        val lease = claim(run)

        lease shouldBe Lease(run, "lease", "retry", 1, 1L, "w1")
        state(run) shouldBe TaskState.LEASED
        sql.long(
            "SELECT count(*) FROM task_run WHERE run_id = ? AND lease_owner = 'w1' " +
                "AND lease_expires_at > NOW() + interval '50 minutes'",
            run,
        ) shouldBe 1L
        runs.transitionLog(run).map { it.fencingToken } shouldBe listOf(null, null, 1L) // run, queue, claim
    }

    test("a task of a run that is not RUNNING cannot be claimed") {
        for (runState in listOf(RunState.CREATED, RunState.CANCELLED)) {
            val run = newRun(runState)
            queued(run)

            runs.claim(run, "retry", "w1", ttl) shouldBe null

            state(run) shouldBe TaskState.QUEUED
        }
        val run = newRun()
        queued(run)
        claim(run) // positive control
        runs.claim(run, "retry", "w2", ttl) shouldBe null // no longer QUEUED
    }

    test("a write with a stale token is rejected and writes nothing") {
        val run = newRun()
        queued(run)
        val lease = claim(run)
        val stale = lease.copy(fencingToken = lease.fencingToken - 1)
        val before = logSize(run)

        shouldThrow<StaleLeaseException> { runs.start(stale) }
        state(run) shouldBe TaskState.LEASED
        logSize(run) shouldBe before

        runs.start(lease)
        val refused = shouldThrow<StaleLeaseException> { runs.complete(stale, TaskState.SUCCEEDED) }

        refused.presentedToken shouldBe 0L
        refused.currentToken shouldBe 1L
        state(run) shouldBe TaskState.RUNNING
        logSize(run) shouldBe before + 1
    }

    test("an expired lease is reclaimed, the next token is higher and the old one stays rejected") {
        val run = newRun()
        queued(run)
        queued(run, "once")
        val old = running(run)
        running(run, "once") // live lease, must be left alone
        sql.expireLease(run, "retry")

        runs.expiredLeases() shouldBe listOf(TaskRef(run, "retry"))
        runs.reclaimExpired(TaskRef(run, "once")) shouldBe null
        runs.reclaimExpired(old.task) shouldBe TaskState.QUEUED
        // Between reclaim and the next claim:
        shouldThrow<StaleLeaseException> { runs.complete(old, TaskState.SUCCEEDED) }

        val new = claim(run, owner = "w2")

        new.fencingToken shouldBeGreaterThan old.fencingToken
        runs.start(new)
        shouldThrow<StaleLeaseException> { runs.complete(old, TaskState.SUCCEEDED) }
        state(run) shouldBe TaskState.RUNNING
        state(run, "once") shouldBe TaskState.RUNNING
    }

    test("reclaim spends no attempt when LEASED, one when RUNNING, and fails a task with none left") {
        val run = newRun()
        queued(run)
        claim(run)
        sql.expireLease(run, "retry")
        runs.reclaimExpired(TaskRef(run, "retry")) shouldBe TaskState.QUEUED
        runs.getTask(run, "retry")!!.attempt shouldBe 1

        running(run)
        sql.expireLease(run, "retry")
        runs.reclaimExpired(TaskRef(run, "retry")) shouldBe TaskState.QUEUED
        runs.getTask(run, "retry")!!.attempt shouldBe 2
        runs.transitionLog(run).last().fencingToken shouldBe 2L // the revoked token

        queued(run, "once")
        running(run, "once")
        sql.expireLease(run, "once")
        runs.reclaimExpired(TaskRef(run, "once")) shouldBe TaskState.FAILED
        runs.getTask(run, "once")!!.attempt shouldBe 1
    }

    test("a finish with the current token is accepted after expiry if nobody has reclaimed") {
        val run = newRun()
        queued(run)
        val lease = running(run)
        sql.expireLease(run, "retry")

        runs.complete(lease, TaskState.SUCCEEDED)

        state(run) shouldBe TaskState.SUCCEEDED
    }

    test("renewal extends a live lease and is refused when stale, expired or finished") {
        val run = newRun()
        queued(run)
        val lease = runs.claim(run, "retry", "w1", Duration.ofMinutes(1)).shouldNotBeNull()
        val first = sql.leaseExpiry(run, "retry").shouldNotBeNull()

        runs.renew(lease, ttl)
        val renewed = sql.leaseExpiry(run, "retry").shouldNotBeNull()
        renewed shouldBeGreaterThan first

        shouldThrow<StaleLeaseException> { runs.renew(lease.copy(fencingToken = 0), ttl) }
        sql.leaseExpiry(run, "retry") shouldBe renewed

        sql.expireLease(run, "retry")
        shouldThrow<StaleLeaseException> { runs.renew(lease, ttl) }

        runs.start(lease)
        runs.complete(lease, TaskState.SUCCEEDED)
        shouldThrow<StaleLeaseException> { runs.renew(lease, ttl) }
    }

    test("transitionTask refuses every lease edge and writes nothing") {
        val run = newRun()
        val leaseEdges = listOf(
            TaskState.QUEUED to TaskState.LEASED,
            TaskState.LEASED to TaskState.RUNNING,
            TaskState.LEASED to TaskState.QUEUED,
            TaskState.RUNNING to TaskState.SUCCEEDED,
            TaskState.RUNNING to TaskState.FAILED,
            TaskState.RUNNING to TaskState.QUEUED,
        )
        val before = logSize(run)

        for ((from, to) in leaseEdges) {
            shouldThrow<LeaseRequiredException> { runs.transitionTask(run, "retry", from, to) }
        }

        state(run) shouldBe TaskState.PENDING
        logSize(run) shouldBe before
    }

    test("every entry into QUEUED resets published_at") {
        val run = newRun()
        val task = TaskRef(run, "retry")
        fun entersQueued(move: () -> Unit) {
            sql.setPublished(run, "retry")
            move()
            state(run) shouldBe TaskState.QUEUED
            sql.isPublished(run, "retry") shouldBe false
        }

        entersQueued { queued(run) } // from PENDING

        claim(run)
        sql.expireLease(run, "retry")
        entersQueued { runs.reclaimExpired(task) } // from LEASED

        running(run)
        sql.expireLease(run, "retry")
        entersQueued { runs.reclaimExpired(task) } // from RUNNING

        runs.complete(running(run), TaskState.FAILED)
        entersQueued { runs.transitionTask(run, "retry", TaskState.FAILED, TaskState.QUEUED) } // retry
    }

    test("a QUEUED task is due for publishing until marked, again once old, never outside a RUNNING run") {
        val run = newRun()
        queued(run)
        val task = TaskRef(run, "retry")
        val age = Duration.ofMinutes(5)

        runs.dueForPublish(age) shouldBe listOf(task)
        runs.markPublished(task)
        runs.dueForPublish(age) shouldBe emptyList()
        sql.backdatePublished(run, "retry")
        runs.dueForPublish(age) shouldBe listOf(task)

        runs.transitionRun(run, RunState.RUNNING, RunState.CANCELLED)
        runs.dueForPublish(age) shouldBe emptyList()
    }

    test("a LEASED or RUNNING task without an expiry, as S3 left them, counts as expired") {
        val run = newRun()
        queued(run)
        queued(run, "once")
        claim(run)
        val active = running(run, "once")
        sql.update("UPDATE task_run SET lease_owner = NULL, lease_expires_at = NULL WHERE run_id = ?", run)

        runs.expiredLeases() shouldBe listOf(TaskRef(run, "once"), TaskRef(run, "retry"))
        shouldThrow<StaleLeaseException> { runs.renew(active, ttl) }
        runs.reclaimExpired(TaskRef(run, "retry")) shouldBe TaskState.QUEUED
        runs.reclaimExpired(TaskRef(run, "once")) shouldBe TaskState.FAILED // maxRetries = 0
    }

    test("complete accepts only SUCCEEDED or FAILED and otherwise writes nothing") {
        val run = newRun()
        queued(run)
        val lease = running(run)
        val before = logSize(run)
        val expiry = sql.leaseExpiry(run, "retry")

        for (result in TaskState.entries - TaskState.SUCCEEDED - TaskState.FAILED) {
            shouldThrow<IllegalArgumentException> { runs.complete(lease, result) }
        }

        state(run) shouldBe TaskState.RUNNING
        sql.leaseExpiry(run, "retry") shouldBe expiry
        logSize(run) shouldBe before
    }

    test("markPublished applies only while the task is QUEUED") {
        val run = newRun()
        val task = TaskRef(run, "retry")

        runs.markPublished(task) // PENDING
        sql.isPublished(run, "retry") shouldBe false

        queued(run)
        claim(run)
        runs.markPublished(task) // LEASED: the worker got there between the publish and the mark
        sql.isPublished(run, "retry") shouldBe false

        sql.expireLease(run, "retry")
        runs.reclaimExpired(task)
        runs.markPublished(task) // QUEUED
        sql.isPublished(run, "retry") shouldBe true
    }
})
