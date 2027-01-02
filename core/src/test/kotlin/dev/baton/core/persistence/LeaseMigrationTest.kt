package dev.baton.core.persistence

import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskDefinition
import dev.baton.core.dag.TaskState
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import org.flywaydb.core.Flyway
import java.sql.SQLException

/** V2 applied to a database that S3 has used. */
class LeaseMigrationTest : FunSpec({
    test("V2 migrates rows left by S3, with its columns, defaults and token check") {
        val postgres = TestPostgres.newContainer().apply { start() }
        val pool = TestPostgres.pool(postgres)
        try {
            Flyway.configure(Migrations::class.java.classLoader)
                .dataSource(pool)
                .locations(Migrations.LOCATION)
                .target("1")
                .load()
                .migrate()
            val sql = Sql(pool)
            val runs = RunRepository(pool)
            val dag = DagDefinition("old", listOf(TaskDefinition("a", maxRetries = 1), TaskDefinition("b")))
            DagRepository(pool).sync(dag)
            val run = runs.createRun(dag.name).id
            runs.transitionRun(run, RunState.CREATED, RunState.RUNNING)
            sql.update("UPDATE task_run SET state = 'RUNNING' WHERE run_id = ? AND task_name = 'a'", run)
            sql.update("UPDATE task_run SET state = 'LEASED' WHERE run_id = ? AND task_name = 'b'", run)

            Migrations.migrate(pool) shouldBe 2 // V2 and V3

            val columns = sql.query(
                "SELECT table_name, column_name, data_type, is_nullable, column_default " +
                        "FROM information_schema.columns WHERE table_schema = 'public' AND column_name IN " +
                        "('fencing_token', 'lease_owner', 'lease_expires_at', 'published_at') " +
                        "ORDER BY table_name, column_name",
            ) { rs -> (1..5).joinToString("|") { rs.getString(it) ?: "-" } }
            columns shouldBe listOf(
                "task_run|fencing_token|bigint|NO|0",
                "task_run|lease_expires_at|timestamp with time zone|YES|-",
                "task_run|lease_owner|text|YES|-",
                "task_run|published_at|timestamp with time zone|YES|-",
                "transition_log|fencing_token|bigint|YES|-",
            )
            sql.long("SELECT count(*) FROM task_run WHERE fencing_token = 0 AND lease_owner IS NULL") shouldBe 2L
            shouldThrow<SQLException> {
                sql.update("UPDATE task_run SET fencing_token = -1 WHERE run_id = ?", run)
            }.sqlState shouldBe "23514"

            for (task in runs.expiredLeases()) runs.reclaimExpired(task)
            runs.taskStates(run) shouldBe mapOf("a" to TaskState.QUEUED, "b" to TaskState.QUEUED)
        } finally {
            pool.close()
            postgres.stop()
        }
    }
})
