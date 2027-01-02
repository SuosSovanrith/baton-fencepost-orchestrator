package dev.baton.core.persistence

import dev.baton.core.dag.LeaseRequiredException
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

    companion object {
        /** Longest failure cause stored; the rest is cut off. */
        const val MAX_CAUSE_LENGTH = 2000

        /** The cause logged when the reaper takes a task back. */
        const val LEASE_EXPIRED_CAUSE = "lease expired"
    }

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
     * FAILED -> QUEUED increments `attempt` in the same statement and, if [retryDelay] is not zero, sets
     * `not_before` to NOW() + [retryDelay]: until then the task can be neither claimed nor published.
     * Returns the row after the move.
     * Only for moves without a lease: PENDING -> QUEUED and the two edges out of FAILED.
     *
     * @throws dev.baton.core.dag.IllegalTransitionException the edge is not in the state machine (no DB call)
     * @throws dev.baton.core.dag.RetryGuardException the edge exists but the task has no retry left / still has one
     * @throws dev.baton.core.dag.LeaseRequiredException the edge belongs to a lease holder or the reaper (no DB call)
     * @throws StaleTransitionException another writer moved the task first
     * @throws NotFoundException no such run or task
     */
    fun transitionTask(
        runId: UUID,
        taskName: String,
        from: TaskState,
        to: TaskState,
        retryDelay: Duration = Duration.ZERO,
    ): TaskRunRecord {
        TaskTransitions.requireLegal(from, to)
        if (TaskTransitions.needsLease(from)) {
            throw LeaseRequiredException("$from -> $to needs a lease: use claim, start, complete or reclaimExpired")
        }
        val isRetry = from == TaskState.FAILED && to == TaskState.QUEUED
        require(!retryDelay.isNegative && (isRetry || retryDelay.isZero)) {
            "a retry delay must be non-negative and applies to FAILED -> QUEUED only, got $retryDelay for $from -> $to"
        }
        val delayed = !retryDelay.isZero
        return dataSource.transaction { conn ->
            val guard = when {
                from == TaskState.FAILED && to == TaskState.QUEUED -> " AND t.attempt <= d.max_retries"
                from == TaskState.FAILED && to == TaskState.DEAD_LETTERED -> " AND t.attempt > d.max_retries"
                else -> ""
            }
            val attemptDelta = TaskTransitions.attemptAfter(from, to, 0)
            val unpublish = if (to == TaskState.QUEUED) ", published_at = NULL" else ""
            val backoff = if (delayed) ", not_before = NOW() + ? * interval '1 millisecond'" else ""
            val sql = """
                WITH upd AS (
                    UPDATE task_run t
                       SET state = ?, attempt = t.attempt + ?, updated_at = NOW()$unpublish$backoff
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
                var i = 0
                ps.setString(++i, to.name)
                ps.setInt(++i, attemptDelta)
                if (delayed) ps.setLong(++i, retryDelay.toMillis())
                ps.setObject(++i, runId)
                ps.setString(++i, taskName)
                ps.setString(++i, from.name)
                ps.setString(++i, from.name)
                ps.setString(++i, to.name)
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

    // --- Leases (S4). The lease is columns on task_run, so state and token are checked on one locked row. ---

    /**
     * QUEUED -> LEASED with the next fencing token, only in a RUNNING run and not before a retry's `not_before`.
     * Null if the task is not claimable (a duplicate, early or stale wake-up), and then nothing is written. The run's state is read but not locked.
     */
    fun claim(runId: UUID, taskName: String, owner: String, ttl: Duration): Lease? = dataSource.transaction { conn ->
        val sql = """
            WITH upd AS (
                UPDATE task_run t
                   SET state = 'LEASED', fencing_token = t.fencing_token + 1, lease_owner = ?,
                       lease_expires_at = NOW() + ? * interval '1 millisecond', updated_at = NOW()
                  FROM dag_run r JOIN dag_version v ON v.id = r.version_id
                 WHERE t.run_id = ? AND t.task_name = ? AND t.state = 'QUEUED'
                   AND r.id = t.run_id AND r.state = 'RUNNING'
                   AND (t.not_before IS NULL OR t.not_before <= NOW())
                RETURNING t.run_id, t.task_name, t.attempt, t.fencing_token, v.dag_name
            ), logged AS (
                INSERT INTO transition_log (entity, run_id, task_name, from_state, to_state, attempt, fencing_token)
                SELECT 'TASK', run_id, task_name, 'QUEUED', 'LEASED', attempt, fencing_token FROM upd
            )
            SELECT dag_name, attempt, fencing_token FROM upd
        """.trimIndent()
        conn.prepareStatement(sql).use { ps ->
            ps.setString(1, owner)
            ps.setLong(2, ttl.toMillis())
            ps.setObject(3, runId)
            ps.setString(4, taskName)
            ps.executeQuery().use { rs ->
                if (rs.next()) {
                    Lease(runId, rs.getString(1), taskName, rs.getInt(2), rs.getLong(3), owner)
                } else {
                    null
                }
            }
        }
    }

    /** LEASED -> RUNNING under [lease]. @throws StaleLeaseException */
    fun start(lease: Lease) = moveUnderLease(lease, TaskState.LEASED, TaskState.RUNNING)

    /**
     * RUNNING -> SUCCEEDED or FAILED under [lease]. Accepted while the token is current, even after the TTL:
     * until the reaper takes the task back, nobody else has been granted it. @throws StaleLeaseException
     *
     * [cause] is logged with a FAILED result, in the same statement, cut to [MAX_CAUSE_LENGTH]. It is
     * ignored for SUCCEEDED.
     */
    fun complete(
        lease: Lease,
        result: TaskState,
        cause: String? = null,
    ) {
        require(result == TaskState.SUCCEEDED || result == TaskState.FAILED) {
            "a task can only complete as SUCCEEDED or FAILED, not $result"
        }
        val stored = if (result == TaskState.FAILED) cause?.let(::storable) else null
        moveUnderLease(lease, TaskState.RUNNING, result, stored)
    }

    /** Postgres text cannot hold NUL, and the cut must not leave half of a surrogate pair. */
    private fun storable(cause: String): String {
        val cut = cause.replace("\u0000", "").take(MAX_CAUSE_LENGTH)
        return if (cut.isNotEmpty() && cut.last().isHighSurrogate()) cut.dropLast(1) else cut
    }

    /** One statement: token check, transition and log row. */
    private fun moveUnderLease(lease: Lease, from: TaskState, to: TaskState, cause: String? = null) {
        TaskTransitions.requireLegal(from, to)
        val release = if (to == TaskState.RUNNING) "" else ", lease_owner = NULL, lease_expires_at = NULL"
        dataSource.transaction { conn ->
            val sql = """
                WITH upd AS (
                    UPDATE task_run SET state = ?, updated_at = NOW()$release
                     WHERE run_id = ? AND task_name = ? AND state = ? AND fencing_token = ?
                    RETURNING run_id, task_name, attempt, fencing_token
                )
                INSERT INTO transition_log
                    (entity, run_id, task_name, from_state, to_state, attempt, fencing_token, cause)
                SELECT 'TASK', run_id, task_name, ?, ?, attempt, fencing_token, ? FROM upd
                RETURNING id
            """.trimIndent()
            val won = conn.prepareStatement(sql).use { ps ->
                ps.setString(1, to.name)
                ps.setObject(2, lease.runId)
                ps.setString(3, lease.taskName)
                ps.setString(4, from.name)
                ps.setLong(5, lease.fencingToken)
                ps.setString(6, from.name)
                ps.setString(7, to.name)
                ps.setString(8, cause)
                ps.executeQuery().use { rs -> rs.next() }
            }
            if (!won) throw diagnoseLease(conn, lease, "$from -> $to")
        }
    }

    /** Pushes expiry to NOW() + [ttl]. Needs the current token and an unexpired lease. @throws StaleLeaseException */
    fun renew(lease: Lease, ttl: Duration) {
        dataSource.transaction { conn ->
            val sql = """
                UPDATE task_run SET lease_expires_at = NOW() + ? * interval '1 millisecond'
                 WHERE run_id = ? AND task_name = ? AND fencing_token = ?
                   AND state IN ('LEASED', 'RUNNING') AND lease_expires_at > NOW()
            """.trimIndent()
            val renewed = conn.prepareStatement(sql).use { ps ->
                ps.setLong(1, ttl.toMillis())
                ps.setObject(2, lease.runId)
                ps.setString(3, lease.taskName)
                ps.setLong(4, lease.fencingToken)
                ps.executeUpdate() == 1
            }
            if (!renewed) throw diagnoseLease(conn, lease, "renewal")
        }
    }

    /** LEASED or RUNNING tasks of RUNNING runs whose lease has expired (a missing expiry counts as expired). */
    fun expiredLeases(): List<TaskRef> = taskRefs(
        "t.state IN ('LEASED', 'RUNNING') AND (t.lease_expires_at IS NULL OR t.lease_expires_at <= NOW())",
    )

    /**
     * Takes back one expired lease in one statement and returns the new state, or null if there was nothing
     * to take back (for example a renewal got there first).
     *
     * LEASED -> QUEUED spends no attempt. RUNNING -> QUEUED spends one; with none left it is RUNNING -> FAILED
     * and the normal dead-letter rule applies. The token is not changed: the next claim increments it.
     * A reclaimed task is claimable at once (no backoff), and the log row's cause is [LEASE_EXPIRED_CAUSE].
     */
    fun reclaimExpired(task: TaskRef): TaskState? = dataSource.transaction { conn ->
        val sql = """
            WITH old AS (
                SELECT t.run_id, t.task_name, t.state, t.attempt, d.max_retries
                  FROM task_run t
                  JOIN dag_run r ON r.id = t.run_id
                  JOIN dag_version_task d ON d.version_id = t.version_id AND d.name = t.task_name
                 WHERE t.run_id = ? AND t.task_name = ? AND r.state = 'RUNNING'
                   AND t.state IN ('LEASED', 'RUNNING')
                   AND (t.lease_expires_at IS NULL OR t.lease_expires_at <= NOW())
                   FOR UPDATE OF t
            ), upd AS (
                UPDATE task_run t
                   SET state = CASE WHEN old.state = 'RUNNING' AND old.attempt > old.max_retries
                                    THEN 'FAILED' ELSE 'QUEUED' END,
                       attempt = old.attempt + CASE WHEN old.state = 'RUNNING' AND old.attempt <= old.max_retries
                                                    THEN 1 ELSE 0 END,
                       lease_owner = NULL, lease_expires_at = NULL, published_at = NULL, not_before = NULL,
                       updated_at = NOW()
                  FROM old
                 WHERE t.run_id = old.run_id AND t.task_name = old.task_name
                RETURNING t.run_id, t.task_name, old.state AS from_state, t.state AS to_state,
                          t.attempt, t.fencing_token
            ), logged AS (
                INSERT INTO transition_log
                    (entity, run_id, task_name, from_state, to_state, attempt, fencing_token, cause)
                SELECT 'TASK', run_id, task_name, from_state, to_state, attempt, fencing_token, ? FROM upd
            )
            SELECT to_state FROM upd
        """.trimIndent()
        conn.prepareStatement(sql).use { ps ->
            ps.setObject(1, task.runId)
            ps.setString(2, task.taskName)
            ps.setString(3, LEASE_EXPIRED_CAUSE)
            ps.executeQuery().use { rs -> if (rs.next()) TaskState.valueOf(rs.getString(1)) else null }
        }
    }

    /**
     * QUEUED tasks of RUNNING runs never published, or last published at least [republishAfter] ago.
     * A retry still inside its backoff is not due.
     */
    fun dueForPublish(republishAfter: Duration): List<TaskRef> = taskRefs(
        "t.state = 'QUEUED' AND (t.not_before IS NULL OR t.not_before <= NOW()) AND " +
                "(t.published_at IS NULL OR t.published_at <= NOW() - ? * interval '1 millisecond')",
        republishAfter.toMillis(),
    )

    /** Records a publish. Does nothing unless the task is still QUEUED. */
    fun markPublished(task: TaskRef) {
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                "UPDATE task_run SET published_at = NOW() WHERE run_id = ? AND task_name = ? AND state = 'QUEUED'",
            ).use { ps ->
                ps.setObject(1, task.runId)
                ps.setString(2, task.taskName)
                ps.executeUpdate()
            }
        }
    }

    /** Tasks of RUNNING runs, oldest run first, then declaration order. [filter] is a constant, never input. */
    private fun taskRefs(filter: String, vararg params: Long): List<TaskRef> = dataSource.connection.use { conn ->
        conn.prepareStatement(
            "SELECT t.run_id, t.task_name FROM task_run t " +
                    "JOIN dag_run r ON r.id = t.run_id " +
                    "JOIN dag_version_task d ON d.version_id = t.version_id AND d.name = t.task_name " +
                    "WHERE r.state = 'RUNNING' AND $filter ORDER BY r.created_at, r.id, d.ordinal",
        ).use { ps ->
            params.forEachIndexed { i, value -> ps.setLong(i + 1, value) }
            ps.executeQuery().use { rs ->
                buildList { while (rs.next()) add(TaskRef(rs.getObject(1, UUID::class.java), rs.getString(2))) }
            }
        }
    }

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
            "SELECT id, entity, run_id, task_name, from_state, to_state, attempt, occurred_at, fencing_token, cause " +
                    "FROM transition_log WHERE run_id = ? ORDER BY id",
        ).use { ps ->
            ps.setObject(1, runId)
            ps.executeQuery().use { rs -> buildList { while (rs.next()) add(readLogEntry(rs)) } }
        }
    }

    private fun readLogEntry(rs: ResultSet): TransitionLogEntry {
        val taskName = rs.getString(4)
        val attempt = rs.getInt(7).takeUnless { rs.wasNull() }
        val fencingToken = rs.getLong(9).takeUnless { rs.wasNull() }
        return TransitionLogEntry(
            id = rs.getLong(1),
            entity = TransitionEntity.valueOf(rs.getString(2)),
            runId = rs.getObject(3, UUID::class.java),
            taskName = taskName,
            from = rs.getString(5),
            to = rs.getString(6),
            attempt = attempt,
            at = rs.getObject(8, OffsetDateTime::class.java),
            fencingToken = fencingToken,
            cause = rs.getString(10),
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

    /** Called only after a lease-guarded UPDATE matched no row. */
    private fun diagnoseLease(conn: Connection, lease: Lease, write: String): Throwable {
        val sql = "SELECT state, fencing_token FROM task_run WHERE run_id = ? AND task_name = ?"
        return conn.prepareStatement(sql).use { ps ->
            ps.setObject(1, lease.runId)
            ps.setString(2, lease.taskName)
            ps.executeQuery().use { rs ->
                if (!rs.next()) {
                    NotFoundException("task '${lease.taskName}' of run ${lease.runId} not found")
                } else {
                    val state = TaskState.valueOf(rs.getString(1))
                    val current = rs.getLong(2)
                    StaleLeaseException(
                        lease.task,
                        lease.fencingToken,
                        current,
                        state,
                        "$write of task '${lease.taskName}' of run ${lease.runId} refused: " +
                                "token ${lease.fencingToken}, current token $current, state $state",
                    )
                }
            }
        }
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
