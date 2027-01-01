package dev.baton.core.persistence

import dev.baton.core.dag.RunState
import dev.baton.core.dag.RunTransitions
import dev.baton.core.dag.TaskState
import dev.baton.core.dag.TaskTransitions
import java.sql.Connection
import java.sql.ResultSet
import java.time.Duration
import java.time.OffsetDateTime
import java.util.UUID
import javax.sql.DataSource

/**
 * DAG runs, task rows and guarded state transitions (plain JDBC, DD-5).
 *
 * Every state change is ONE statement:
 * ```
 * WITH upd AS (UPDATE ... SET state = :to ... WHERE <key> AND state = :from [AND <retry guard>] RETURNING ...)
 * INSERT INTO transition_log ... SELECT ... FROM upd RETURNING ...
 * ```
 * so a transition and its log row commit together or not at all, and a loser or illegal move writes nothing.
 * The row count (here: whether the INSERT returned a row) says who won. Under READ COMMITTED a loser blocks on
 * the winner's row lock, re-evaluates its WHERE after the winner commits, and matches nothing.
 *
 * Order of checks: the pure transition table first (no DB call), then the guarded statement. If it matched
 * nothing the row is re-read and the cause is reported:
 * - no such row                    -> [NotFoundException]
 * - row is in a different state    -> [StaleTransitionException] (carries the actual state)
 * - row is in `from` but the retry guard refuses -> [dev.baton.core.dag.RetryGuardException]
 *
 * Transitions do not consult each other: task moves do not look at the run's state and run moves do not check
 * that its tasks agree. Deciding that is the scheduler's job (see `RunOutcome`).
 */
class RunRepository(private val dataSource: DataSource) {

    /**
     * Starts a run pinned to the DAG's current stored version: one CREATED run row and one PENDING task row
     * (attempt 1) per task of that version, in one transaction. Creating a run is not a transition and is not logged.
     */
    fun createRun(dagName: String): RunRecord = dataSource.transaction { conn ->
        val versionId = conn.prepareStatement("SELECT current_version_id FROM dag WHERE name = ?").use { ps ->
            ps.setString(1, dagName)
            ps.executeQuery().use { rs ->
                if (!rs.next()) throw NotFoundException("DAG '$dagName' is not stored; sync it first")
                val id = rs.getLong(1)
                if (rs.wasNull()) throw NotFoundException("DAG '$dagName' has no current version")
                id
            }
        }
        val runId = conn.prepareStatement("INSERT INTO dag_run (version_id) VALUES (?) RETURNING id").use { ps ->
            ps.setLong(1, versionId)
            ps.executeQuery().use { rs ->
                check(rs.next()) { "INSERT INTO dag_run returned no id" }
                rs.getObject(1, UUID::class.java)
            }
        }
        conn.prepareStatement(
            "INSERT INTO task_run (run_id, version_id, task_name) " +
                    "SELECT ?, version_id, name FROM dag_version_task WHERE version_id = ?",
        ).use { ps ->
            ps.setObject(1, runId)
            ps.setLong(2, versionId)
            ps.executeUpdate()
        }
        RunRecord(runId, dagName, versionId, RunState.CREATED)
    }

    /**
     * Moves one task [from] -> [to] if, and only if, it is still in [from] (and the retry guard allows it).
     * FAILED -> QUEUED increments `attempt` in the same statement. Returns the row after the move.
     *
     * @throws dev.baton.core.dag.IllegalTransitionException the edge is not in the state machine (no DB call)
     * @throws dev.baton.core.dag.RetryGuardException the edge exists but the task has no retry left / still has one
     * @throws StaleTransitionException another writer moved the task first
     * @throws NotFoundException no such run or task
     */
    fun transitionTask(runId: UUID, taskName: String, from: TaskState, to: TaskState): TaskRunRecord {
        TaskTransitions.requireLegal(from, to)
        return dataSource.transaction { conn ->
            val guard = when {
                from == TaskState.FAILED && to == TaskState.QUEUED -> " AND t.attempt <= d.max_retries"
                from == TaskState.FAILED && to == TaskState.DEAD_LETTERED -> " AND t.attempt > d.max_retries"
                else -> ""
            }
            val attemptDelta = TaskTransitions.attemptAfter(from, to, 0)
            val sql = """
                WITH upd AS (
                    UPDATE task_run t
                       SET state = ?, attempt = t.attempt + ?, updated_at = NOW()
                      FROM dag_version_task d
                     WHERE t.run_id = ? AND t.task_name = ? AND t.state = ?
                       AND d.version_id = t.version_id AND d.name = t.task_name$guard
                    RETURNING t.run_id, t.task_name, t.attempt
                )
                INSERT INTO transition_log (entity, run_id, task_name, from_state, to_state, attempt)
                SELECT 'TASK', run_id, task_name, ?, ?, attempt FROM upd
                RETURNING attempt
            """.trimIndent()
            val attempt = conn.prepareStatement(sql).use { ps ->
                ps.setString(1, to.name)
                ps.setInt(2, attemptDelta)
                ps.setObject(3, runId)
                ps.setString(4, taskName)
                ps.setString(5, from.name)
                ps.setString(6, from.name)
                ps.setString(7, to.name)
                ps.executeQuery().use { rs -> if (rs.next()) rs.getInt(1) else null }
            } ?: throw diagnoseTask(conn, runId, taskName, from, to)
            TaskRunRecord(runId, taskName, to, attempt)
        }
    }

    /**
     * Moves a run [from] -> [to] if, and only if, it is still in [from]. Same contract as [transitionTask]
     * (there is no retry guard for runs).
     */
    fun transitionRun(runId: UUID, from: RunState, to: RunState) {
        RunTransitions.requireLegal(from, to)
        dataSource.transaction { conn ->
            val sql = """
                WITH upd AS (
                    UPDATE dag_run SET state = ?, updated_at = NOW()
                     WHERE id = ? AND state = ?
                    RETURNING id
                )
                INSERT INTO transition_log (entity, run_id, from_state, to_state)
                SELECT 'RUN', id, ?, ? FROM upd
                RETURNING id
            """.trimIndent()
            val won = conn.prepareStatement(sql).use { ps ->
                ps.setString(1, to.name)
                ps.setObject(2, runId)
                ps.setString(3, from.name)
                ps.setString(4, from.name)
                ps.setString(5, to.name)
                ps.executeQuery().use { rs -> rs.next() }
            }
            if (!won) throw diagnoseRun(conn, runId, from)
        }
    }

    // --- S4 scaffolding: signatures only. Packet B implements them. ---

    /** QUEUED -> LEASED with the next token, only in a RUNNING run. Null if the task is not claimable. */
    fun claim(runId: UUID, taskName: String, owner: String, ttl: Duration): Lease? = null

    /** LEASED -> RUNNING. @throws StaleLeaseException */
    fun start(lease: Lease) {}

    /** Pushes expiry to NOW() + [ttl]. Refused once expired. @throws StaleLeaseException */
    fun renew(lease: Lease, ttl: Duration) {}

    /** RUNNING -> SUCCEEDED or FAILED. Accepted while the token is current. @throws StaleLeaseException */
    fun complete(lease: Lease, result: TaskState) {}

    /** LEASED or RUNNING tasks of RUNNING runs whose lease has expired. */
    fun expiredLeases(): List<TaskRef> = emptyList()

    /** Takes back one expired lease. Returns the new state, or null if it was not expired (any more). */
    fun reclaimExpired(task: TaskRef): TaskState? = null

    /** QUEUED tasks of RUNNING runs never published, or last published at least [republishAfter] ago. */
    fun dueForPublish(republishAfter: Duration): List<TaskRef> = emptyList()

    fun markPublished(task: TaskRef) {}

    fun getRun(runId: UUID): RunRecord? = dataSource.connection.use { conn ->
        conn.prepareStatement(
            "SELECT r.id, v.dag_name, r.version_id, r.state FROM dag_run r " +
                    "JOIN dag_version v ON v.id = r.version_id WHERE r.id = ?",
        ).use { ps ->
            ps.setObject(1, runId)
            ps.executeQuery().use { rs ->
                if (!rs.next()) {
                    null
                } else {
                    RunRecord(
                        rs.getObject(1, UUID::class.java),
                        rs.getString(2),
                        rs.getLong(3),
                        RunState.valueOf(rs.getString(4)),
                    )
                }
            }
        }
    }

    /** Runs the scheduler has work for (CREATED or RUNNING), oldest first. */
    fun activeRuns(): List<RunRecord> = dataSource.connection.use { conn ->
        conn.prepareStatement(
            "SELECT r.id, v.dag_name, r.version_id, r.state FROM dag_run r " +
                    "JOIN dag_version v ON v.id = r.version_id " +
                    "WHERE r.state IN ('CREATED', 'RUNNING') ORDER BY r.created_at, r.id",
        ).use { ps ->
            ps.executeQuery().use { rs ->
                buildList {
                    while (rs.next()) {
                        add(
                            RunRecord(
                                rs.getObject(1, UUID::class.java),
                                rs.getString(2),
                                rs.getLong(3),
                                RunState.valueOf(rs.getString(4)),
                            ),
                        )
                    }
                }
            }
        }
    }

    /**
     * The next task a worker should execute, or null. Only tasks of RUNNING runs. A LEASED task (claimed but
     * never started) comes before any QUEUED one; then oldest run, then declaration order.
     *
     * This is only a read. The claim itself is the guarded QUEUED -> LEASED transition.
     */
    fun claimableTask(): WorkItem? = workItems(
        "t.state IN ('LEASED', 'QUEUED')",
        "(t.state = 'LEASED') DESC, r.created_at, r.id, d.ordinal LIMIT 1",
    ).firstOrNull()

    /** Every RUNNING task of a RUNNING run, in the same deterministic order. */
    fun runningTasks(): List<WorkItem> = workItems("t.state = 'RUNNING'", "r.created_at, r.id, d.ordinal")

    /** [filter] and [order] are constants from this class, never input. */
    private fun workItems(filter: String, order: String): List<WorkItem> = dataSource.connection.use { conn ->
        conn.prepareStatement(
            "SELECT t.run_id, v.dag_name, t.task_name, t.state FROM task_run t " +
                    "JOIN dag_run r ON r.id = t.run_id " +
                    "JOIN dag_version v ON v.id = t.version_id " +
                    "JOIN dag_version_task d ON d.version_id = t.version_id AND d.name = t.task_name " +
                    "WHERE r.state = 'RUNNING' AND $filter ORDER BY $order",
        ).use { ps ->
            ps.executeQuery().use { rs ->
                buildList {
                    while (rs.next()) {
                        add(
                            WorkItem(
                                rs.getObject(1, UUID::class.java),
                                rs.getString(2),
                                rs.getString(3),
                                TaskState.valueOf(rs.getString(4)),
                            ),
                        )
                    }
                }
            }
        }
    }

    fun getTask(runId: UUID, taskName: String): TaskRunRecord? =
        tasks(runId).firstOrNull { it.taskName == taskName }

    /** Every task row of the run, in the declaration order of the run's pinned version. */
    fun tasks(runId: UUID): List<TaskRunRecord> = dataSource.connection.use { conn ->
        conn.prepareStatement(
            "SELECT t.task_name, t.state, t.attempt FROM task_run t " +
                    "JOIN dag_version_task d ON d.version_id = t.version_id AND d.name = t.task_name " +
                    "WHERE t.run_id = ? ORDER BY d.ordinal",
        ).use { ps ->
            ps.setObject(1, runId)
            ps.executeQuery().use { rs ->
                buildList {
                    while (rs.next()) {
                        add(TaskRunRecord(runId, rs.getString(1), TaskState.valueOf(rs.getString(2)), rs.getInt(3)))
                    }
                }
            }
        }
    }

    /** Task name -> state: the map shape `readyTasks` and `RunOutcome` take. */
    fun taskStates(runId: UUID): Map<String, TaskState> = tasks(runId).associate { it.taskName to it.state }

    /** The run's accepted transitions, oldest first. */
    fun transitionLog(runId: UUID): List<TransitionLogEntry> = dataSource.connection.use { conn ->
        conn.prepareStatement(
            "SELECT id, entity, run_id, task_name, from_state, to_state, attempt, occurred_at " +
                    "FROM transition_log WHERE run_id = ? ORDER BY id",
        ).use { ps ->
            ps.setObject(1, runId)
            ps.executeQuery().use { rs -> buildList { while (rs.next()) add(readLogEntry(rs)) } }
        }
    }

    private fun readLogEntry(rs: ResultSet): TransitionLogEntry {
        val taskName = rs.getString(4)
        val attempt = rs.getInt(7).takeUnless { rs.wasNull() }
        return TransitionLogEntry(
            id = rs.getLong(1),
            entity = TransitionEntity.valueOf(rs.getString(2)),
            runId = rs.getObject(3, UUID::class.java),
            taskName = taskName,
            from = rs.getString(5),
            to = rs.getString(6),
            attempt = attempt,
            at = rs.getObject(8, OffsetDateTime::class.java),
        )
    }

    /** Called only after the guarded UPDATE matched no row: re-read and say why. */
    private fun diagnoseTask(
        conn: Connection,
        runId: UUID,
        taskName: String,
        from: TaskState,
        to: TaskState,
    ): Throwable {
        data class Seen(val state: TaskState, val attempt: Int, val maxRetries: Int)

        val seen = conn.prepareStatement(
            "SELECT t.state, t.attempt, d.max_retries FROM task_run t " +
                    "JOIN dag_version_task d ON d.version_id = t.version_id AND d.name = t.task_name " +
                    "WHERE t.run_id = ? AND t.task_name = ?",
        ).use { ps ->
            ps.setObject(1, runId)
            ps.setString(2, taskName)
            ps.executeQuery().use { rs ->
                if (rs.next()) Seen(TaskState.valueOf(rs.getString(1)), rs.getInt(2), rs.getInt(3)) else null
            }
        } ?: return NotFoundException("task '$taskName' of run $runId not found (no such run or task)")

        if (seen.state != from) {
            return StaleTransitionException(
                from,
                seen.state,
                "task '$taskName' of run $runId is ${seen.state}, not $from; $from -> $to was not applied",
            )
        }
        // Still in `from`, so the retry guard must have refused it.
        return runCatching { TaskTransitions.requireRetryGuard(from, to, seen.attempt, seen.maxRetries) }
            .exceptionOrNull()
            ?: StaleTransitionException(
                from,
                seen.state,
                "task '$taskName' of run $runId changed concurrently while $from -> $to was being applied; retry",
            )
    }

    private fun diagnoseRun(conn: Connection, runId: UUID, from: RunState): Throwable {
        val actual = conn.prepareStatement("SELECT state FROM dag_run WHERE id = ?").use { ps ->
            ps.setObject(1, runId)
            ps.executeQuery().use { rs -> if (rs.next()) RunState.valueOf(rs.getString(1)) else null }
        } ?: return NotFoundException("run $runId not found")
        return StaleTransitionException(
            from,
            actual,
            "run $runId is $actual, not $from; the transition was not applied",
        )
    }
}
