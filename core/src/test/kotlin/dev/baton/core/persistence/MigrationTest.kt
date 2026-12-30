package dev.baton.core.persistence

import com.zaxxer.hikari.HikariDataSource
import dev.baton.core.dag.RunState
import dev.baton.core.dag.TaskState
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.collections.shouldBeEmpty
import io.kotest.matchers.collections.shouldContain
import io.kotest.matchers.collections.shouldContainAll
import io.kotest.matchers.ints.shouldBeGreaterThan
import io.kotest.matchers.shouldBe
import java.sql.SQLException
import java.util.UUID

/**
 * Applies V1 to an empty Postgres and probes the constraints with raw SQL, so the schema itself
 * (not just the Kotlin code in front of it) rejects bad data. One container is shared by the spec.
 */
class MigrationTest : FunSpec({
    val postgres = TestPostgres.newContainer()
    lateinit var pool: HikariDataSource
    lateinit var sql: Sql
    var firstMigration = -1

    beforeSpec {
        postgres.start()
        pool = TestPostgres.pool(postgres)
        sql = Sql(pool)
        firstMigration = Migrations.migrate(pool)
    }
    afterSpec {
        pool.close()
        postgres.stop()
    }

    val checkViolation = "23514"
    val foreignKeyViolation = "23503"
    val uniqueViolation = "23505"

    fun rejected(sqlState: String, block: () -> Unit) {
        shouldThrow<SQLException> { block() }.sqlState shouldBe sqlState
    }

    var hashSeq = 0

    /** A DAG (created if missing), one version of it, and the named tasks in declaration order. Returns the version id. */
    fun seedVersion(dag: String, vararg tasks: String): Long {
        sql.update("INSERT INTO dag (name) VALUES (?) ON CONFLICT DO NOTHING", dag)
        val id = sql.long(
            "INSERT INTO dag_version (dag_name, hash, canonical_form) VALUES (?, ?, ?) RETURNING id",
            dag, "%064x".format(++hashSeq), "x",
        )
        tasks.forEachIndexed { i, name ->
            sql.update("INSERT INTO dag_version_task (version_id, name, ordinal) VALUES (?, ?, ?)", id, name, i)
        }
        return id
    }

    fun seedRun(versionId: Long): UUID =
        sql.query("INSERT INTO dag_run (version_id) VALUES (?) RETURNING id", versionId) {
            it.getObject(1, UUID::class.java)
        }.single()

    test("migrating an empty database creates the schema; migrating again does nothing") {
        firstMigration shouldBeGreaterThan 0
        Migrations.migrate(pool) shouldBe 0
        val tables = sql.query("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'") {
            it.getString(1)
        }
        tables shouldContainAll listOf(
            "dag", "dag_version", "dag_version_task", "dag_version_dependency",
            "dag_run", "task_run", "transition_log",
        )
    }

    test("every timestamp column is timestamptz") {
        val naive = sql.query(
            "SELECT table_name || '.' || column_name FROM information_schema.columns " +
                    "WHERE table_schema = 'public' AND table_name <> 'flyway_schema_history' " +
                    "AND data_type IN ('timestamp without time zone', 'time without time zone', 'time with time zone')",
        ) { it.getString(1) }
        naive.shouldBeEmpty()
        val aware = sql.query(
            "SELECT table_name || '.' || column_name FROM information_schema.columns " +
                    "WHERE table_schema = 'public' AND data_type = 'timestamp with time zone'",
        ) { it.getString(1) }
        aware shouldContain "transition_log.occurred_at"
        aware shouldContain "dag_run.created_at"
        aware shouldContain "task_run.updated_at"
    }

    test("task_run accepts every TaskState and rejects anything else") {
        sql.truncateAll()
        val names = TaskState.entries.map { "t_${it.name}" } + "t_extra"
        val version = seedVersion("d", *names.toTypedArray())
        val run = seedRun(version)
        for (state in TaskState.entries) {
            sql.update(
                "INSERT INTO task_run (run_id, version_id, task_name, state) VALUES (?, ?, ?, ?)",
                run, version, "t_${state.name}", state.name,
            ) shouldBe 1
        }
        rejected(checkViolation) {
            sql.update(
                "INSERT INTO task_run (run_id, version_id, task_name, state) VALUES (?, ?, ?, ?)",
                run, version, "t_extra", "BOGUS",
            )
        }
    }

    test("task_run attempt must be at least 1") {
        sql.truncateAll()
        val version = seedVersion("d", "a")
        val run = seedRun(version)
        rejected(checkViolation) {
            sql.update(
                "INSERT INTO task_run (run_id, version_id, task_name, attempt) VALUES (?, ?, ?, ?)",
                run, version, "a", 0,
            )
        }
    }

    test("dag_run accepts every RunState and rejects anything else") {
        sql.truncateAll()
        val version = seedVersion("d", "a")
        for (state in RunState.entries) {
            sql.update("INSERT INTO dag_run (version_id, state) VALUES (?, ?)", version, state.name) shouldBe 1
        }
        rejected(checkViolation) {
            sql.update("INSERT INTO dag_run (version_id, state) VALUES (?, ?)", version, "BOGUS")
        }
    }

    test("a new run starts CREATED and a new task row starts PENDING at attempt 1") {
        sql.truncateAll()
        val version = seedVersion("d", "a")
        val run = seedRun(version)
        sql.update("INSERT INTO task_run (run_id, version_id, task_name) VALUES (?, ?, ?)", run, version, "a")
        sql.query("SELECT state FROM dag_run WHERE id = ?", run) { it.getString(1) }.single() shouldBe "CREATED"
        sql.query("SELECT state, attempt FROM task_run WHERE run_id = ?", run) {
            it.getString(1) to it.getInt(2)
        }.single() shouldBe ("PENDING" to 1)
    }

    test("max_retries cannot be negative") {
        sql.truncateAll()
        val version = seedVersion("d")
        rejected(checkViolation) {
            sql.update(
                "INSERT INTO dag_version_task (version_id, name, ordinal, max_retries) VALUES (?, ?, ?, ?)",
                version, "a", 0, -1,
            )
        }
    }

    test("DAG and task names must be non-blank with no leading or trailing spaces") {
        sql.truncateAll()
        for (bad in listOf("", "   ", " lead", "trail ")) {
            rejected(checkViolation) { sql.update("INSERT INTO dag (name) VALUES (?)", bad) }
        }
        val version = seedVersion("d")
        for (bad in listOf("", "   ", " lead", "trail ")) {
            rejected(checkViolation) {
                sql.update("INSERT INTO dag_version_task (version_id, name, ordinal) VALUES (?, ?, ?)", version, bad, 0)
            }
        }
    }

    test("a version cannot store two tasks with the same name or the same position") {
        sql.truncateAll()
        val version = seedVersion("d", "a")
        rejected(uniqueViolation) {
            sql.update("INSERT INTO dag_version_task (version_id, name, ordinal) VALUES (?, ?, ?)", version, "a", 5)
        }
        rejected(uniqueViolation) {
            sql.update("INSERT INTO dag_version_task (version_id, name, ordinal) VALUES (?, ?, ?)", version, "b", 0)
        }
    }

    test("a DAG cannot have two versions with the same hash") {
        sql.truncateAll()
        sql.update("INSERT INTO dag (name) VALUES (?)", "d")
        val hash = "a".repeat(64)
        sql.update("INSERT INTO dag_version (dag_name, hash, canonical_form) VALUES (?, ?, ?)", "d", hash, "x")
        rejected(uniqueViolation) {
            sql.update("INSERT INTO dag_version (dag_name, hash, canonical_form) VALUES (?, ?, ?)", "d", hash, "x")
        }
        rejected(checkViolation) {
            sql.update("INSERT INTO dag_version (dag_name, hash, canonical_form) VALUES (?, ?, ?)", "d", "not-a-hash", "x")
        }
    }

    test("a task cannot depend on itself") {
        sql.truncateAll()
        val version = seedVersion("d", "a")
        rejected(checkViolation) {
            sql.update(
                "INSERT INTO dag_version_dependency (version_id, task_name, depends_on) VALUES (?, ?, ?)",
                version, "a", "a",
            )
        }
    }

    test("a dependency must name a task of the same version") {
        sql.truncateAll()
        seedVersion("d", "a")
        val other = seedVersion("d", "b")
        rejected(foreignKeyViolation) {
            sql.update(
                "INSERT INTO dag_version_dependency (version_id, task_name, depends_on) VALUES (?, ?, ?)",
                other, "b", "a",
            )
        }
        rejected(foreignKeyViolation) {
            sql.update(
                "INSERT INTO dag_version_dependency (version_id, task_name, depends_on) VALUES (?, ?, ?)",
                other, "a", "b",
            )
        }
    }

    test("a task_run cannot name a task outside its run's version") {
        sql.truncateAll()
        val v1 = seedVersion("d", "a")
        val v2 = seedVersion("d", "b")
        val run = seedRun(v1)
        // right version, but that version has no task 'b'
        rejected(foreignKeyViolation) {
            sql.update("INSERT INTO task_run (run_id, version_id, task_name) VALUES (?, ?, ?)", run, v1, "b")
        }
        // a real task of another version, claimed for a run pinned to v1
        rejected(foreignKeyViolation) {
            sql.update("INSERT INTO task_run (run_id, version_id, task_name) VALUES (?, ?, ?)", run, v2, "b")
        }
        sql.update("INSERT INTO task_run (run_id, version_id, task_name) VALUES (?, ?, ?)", run, v1, "a") shouldBe 1
    }

    test("a DAG can point at its own versions but not at another DAG's") {
        sql.truncateAll()
        val d1 = seedVersion("d1", "a")
        seedVersion("d2", "a")
        rejected(foreignKeyViolation) {
            sql.update("UPDATE dag SET current_version_id = ? WHERE name = ?", d1, "d2")
        }
        sql.update("UPDATE dag SET current_version_id = ? WHERE name = ?", d1, "d1") shouldBe 1
    }

    test("transition_log rows must have a consistent shape and a real task row") {
        sql.truncateAll()
        val version = seedVersion("d", "a")
        val run = seedRun(version)
        sql.update("INSERT INTO task_run (run_id, version_id, task_name) VALUES (?, ?, ?)", run, version, "a")

        sql.update(
            "INSERT INTO transition_log (entity, run_id, from_state, to_state) VALUES ('RUN', ?, 'CREATED', 'RUNNING')",
            run,
        ) shouldBe 1
        sql.update(
            "INSERT INTO transition_log (entity, run_id, task_name, from_state, to_state, attempt) " +
                    "VALUES ('TASK', ?, 'a', 'PENDING', 'QUEUED', 1)",
            run,
        ) shouldBe 1

        rejected(checkViolation) {
            sql.update(
                "INSERT INTO transition_log (entity, run_id, task_name, from_state, to_state) " +
                        "VALUES ('RUN', ?, 'a', 'CREATED', 'RUNNING')",
                run,
            )
        }
        rejected(checkViolation) {
            sql.update(
                "INSERT INTO transition_log (entity, run_id, from_state, to_state, attempt) " +
                        "VALUES ('TASK', ?, 'PENDING', 'QUEUED', 1)",
                run,
            )
        }
        rejected(foreignKeyViolation) {
            sql.update(
                "INSERT INTO transition_log (entity, run_id, task_name, from_state, to_state, attempt) " +
                        "VALUES ('TASK', ?, 'ghost', 'PENDING', 'QUEUED', 1)",
                run,
            )
        }
    }
})