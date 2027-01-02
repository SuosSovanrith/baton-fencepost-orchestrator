package dev.baton.e2e

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.Pipeline
import dev.baton.core.dag.TaskDefinition
import dev.baton.core.dag.TaskHandler
import dev.baton.core.queue.RedisTaskQueue
import dev.baton.worker.WorkerLoop
import dev.baton.worker.WorkerSettings
import java.time.Duration

internal val chaosDag = DagDefinition("chaos", listOf(TaskDefinition("write", maxRetries = 1)))

internal val chaosLeaseTtl: Duration = Duration.ofSeconds(5)
private val chaosHeartbeat: Duration = Duration.ofSeconds(1)

private const val ATTEMPT_WRITE =
    "INSERT INTO chaos_attempt (dag_name, task_name, pid, attempt, fencing_token) VALUES (?, ?, ?, ?, ?)"

// The natural-key upsert under test.
private const val ON_CONFLICT =
    " ON CONFLICT (dag_name, task_name) DO UPDATE SET pid = EXCLUDED.pid, fencing_token = EXCLUDED.fencing_token"

private const val SINK_WRITE =
    "INSERT INTO chaos_sink (dag_name, task_name, pid, fencing_token) VALUES (?, ?, ?, ?)" + ON_CONFLICT

/**
 * A worker in its own JVM, so a test can really kill it. Arguments: JDBC URL, user, password, Redis host,
 * Redis port, and "hang" (write, then never finish) or "finish". Runs until killed, or until its parent exits.
 */
fun main(args: Array<String>) {
    val (url, user, password, redisHost, redisPort) = args
    val hang = args[5] == "hang"
    ProcessHandle.current().parent().ifPresent { parent -> parent.onExit().thenRun { Runtime.getRuntime().halt(2) } }

    val pool = HikariDataSource(
        HikariConfig().apply {
            jdbcUrl = url
            username = user
            this.password = password
            maximumPoolSize = 4
        },
    )
    val pid = ProcessHandle.current().pid()

    val handler = TaskHandler { context ->
        // Both rows commit together, before the task can be completed.
        pool.connection.use { conn ->
            conn.autoCommit = false
            conn.prepareStatement(ATTEMPT_WRITE).use { ps ->
                ps.setString(1, context.dagName)
                ps.setString(2, context.taskName)
                ps.setLong(3, pid)
                ps.setInt(4, context.attempt)
                ps.setLong(5, context.fencingToken)
                ps.executeUpdate()
            }
            conn.prepareStatement(SINK_WRITE).use { ps ->
                ps.setString(1, context.dagName)
                ps.setString(2, context.taskName)
                ps.setLong(3, pid)
                ps.setLong(4, context.fencingToken)
                ps.executeUpdate()
            }
            conn.commit()
        }
        if (hang) Thread.sleep(Long.MAX_VALUE)
    }

    val worker = WorkerLoop(
        pool,
        listOf(Pipeline(chaosDag, mapOf("write" to handler))),
        RedisTaskQueue(redisHost, redisPort.toInt()),
        WorkerSettings(
            "chaos-$pid",
            leaseTtl = chaosLeaseTtl,
            heartbeatInterval = chaosHeartbeat,
            receiveBlock = Duration.ofMillis(200),
        ),
    )
    while (true) {
        if (!worker.runOnce()) Thread.sleep(50)
    }
}
