package dev.baton.e2e

import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskState
import dev.baton.core.persistence.RunRepository
import dev.baton.core.persistence.Sql
import dev.baton.core.persistence.TaskRunRecord
import dev.baton.core.persistence.TestPostgres
import dev.baton.core.persistence.fencingToken
import dev.baton.core.queue.TestRedis
import dev.baton.scheduler.SchedulerStartup
import dev.baton.scheduler.SchedulerTick
import io.kotest.assertions.withClue
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import java.io.File
import java.nio.charset.Charset
import java.time.Duration
import java.time.OffsetDateTime
import java.util.concurrent.TimeUnit

private val logDirectory = File("build/chaos").absoluteFile

/**
 * A Java argument file holding the test classpath, which is too long for a Windows command line.
 * Inside quotes the launcher treats a backslash as an escape, so backslashes and quotes are escaped.
 */
private fun classpathArgumentFile(): File {
    val classpath = System.getProperty("java.class.path").replace("\\", "\\\\").replace("\"", "\\\"")
    val file = File(logDirectory, "classpath.args")
    val charset = Charset.forName(System.getProperty("native.encoding"))
    file.writeText("-cp\n\"$classpath\"\n", charset)
    return file
}

class WorkerKillChaosTest : FunSpec({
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

    test("a worker process killed after writing is replaced, and the write lands once") {
        logDirectory.mkdirs()
        val run = SchedulerStartup.run(pool, listOf(chaosDag), chaosDag.name)!!.id
        val sql = Sql(pool)
        sql.update(
            "CREATE TABLE chaos_attempt (dag_name text NOT NULL, task_name text NOT NULL, " +
                    "pid bigint NOT NULL, attempt int NOT NULL, fencing_token bigint NOT NULL)",
        )
        sql.update(
            "CREATE TABLE chaos_sink (dag_name text NOT NULL, task_name text NOT NULL, " +
                    "pid bigint NOT NULL, fencing_token bigint NOT NULL)",
        )
        sql.update("CREATE UNIQUE INDEX chaos_sink_key ON chaos_sink (dag_name, task_name)")

        val runs = RunRepository(pool)
        val scheduler = SchedulerTick(pool, queue)
        val arguments = classpathArgumentFile()
        val children = mutableListOf<Process>()

        fun startWorker(name: String, mode: String): Process =
            ProcessBuilder(
                File(System.getProperty("java.home"), "bin/java").path,
                "@${arguments.path}",
                "dev.baton.e2e.ChaosWorkerMainKt",
                postgres.jdbcUrl,
                postgres.username,
                postgres.password,
                redis.host,
                redis.getMappedPort(6379).toString(),
                mode,
            )
                .redirectErrorStream(true)
                .redirectOutput(File(logDirectory, "$name.log"))
                .start()
                .also { children.add(it) }

        /** Runs the scheduler until [done], failing after [limit]. */
        fun tickUntil(what: String, limit: Duration = Duration.ofSeconds(60), done: () -> Boolean) {
            val deadline = System.nanoTime() + limit.toNanos()
            while (!done()) {
                withClue("timed out waiting for $what; see the logs in $logDirectory") {
                    (System.nanoTime() < deadline) shouldBe true
                }
                scheduler.tick()
                Thread.sleep(200)
            }
        }

        fun attempts() = sql.query("SELECT pid, attempt, fencing_token FROM chaos_attempt ORDER BY fencing_token") {
            Triple(it.getLong(1), it.getInt(2), it.getLong(3))
        }

        try {
            val victim = startWorker("victim", "hang")
            tickUntil("the first write") { attempts().isNotEmpty() }

            // Outlive the TTL with the reaper running: only heartbeats can keep the lease.
            val beyondTtl = System.nanoTime() + chaosLeaseTtl.plusSeconds(2).toNanos()
            tickUntil("the TTL to pass") { System.nanoTime() >= beyondTtl }
            victim.isAlive shouldBe true
            runs.getTask(run, "write") shouldBe TaskRunRecord(run, "write", TaskState.RUNNING, 1)
            sql.fencingToken(run, "write") shouldBe 1L
            sql.long(
                "SELECT count(*) FROM task_run WHERE run_id = ? AND lease_expires_at > NOW()",
                run,
            ) shouldBe 1L

            victim.destroyForcibly()
            victim.waitFor(10, TimeUnit.SECONDS) shouldBe true
            val exitedAt = sql.query("SELECT clock_timestamp()") { it.getObject(1, OffsetDateTime::class.java) }.single()

            val rescuer = startWorker("rescuer", "finish")
            tickUntil("the run to succeed") { runs.getRun(run)!!.state == RunState.SUCCEEDED }

            // The write was really attempted twice, by two processes, under two tokens.
            (victim.pid() == rescuer.pid()) shouldBe false
            attempts() shouldBe listOf(Triple(victim.pid(), 1, 1L), Triple(rescuer.pid(), 2, 2L))

            // ...and it landed once, from the second.
            sql.query("SELECT pid, fencing_token FROM chaos_sink") { it.getLong(1) to it.getLong(2) } shouldBe
                listOf(rescuer.pid() to 2L)

            val log = runs.transitionLog(run)
            log.single { it.to == "LEASED" && it.fencingToken == 2L }.at.isAfter(exitedAt) shouldBe true
            log.single { it.to == "SUCCEEDED" && it.taskName == "write" }.fencingToken shouldBe 2L
        } finally {
            children.forEach {
                it.destroyForcibly()
                it.waitFor(10, TimeUnit.SECONDS)
            }
        }
    }
})
