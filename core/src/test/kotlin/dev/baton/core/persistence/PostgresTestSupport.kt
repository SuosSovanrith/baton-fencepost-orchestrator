package dev.baton.core.persistence

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import dev.baton.core.ComposeImages
import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import java.sql.ResultSet
import java.util.concurrent.Callable
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import javax.sql.DataSource

/** Shared plumbing for the Postgres-backed specs. Each spec still starts and stops its own single container. */
internal object TestPostgres {
    /** The same TimescaleDB image docker-compose.yml runs (see ComposeImages). */
    fun newContainer(): PostgreSQLContainer =
        PostgreSQLContainer(
            DockerImageName.parse(ComposeImages.of("postgres")).asCompatibleSubstituteFor("postgres"),
        )

    fun pool(container: PostgreSQLContainer, maxPoolSize: Int = 10): HikariDataSource =
        HikariDataSource(
            HikariConfig().apply {
                jdbcUrl = container.jdbcUrl
                username = container.username
                password = container.password
                maximumPoolSize = maxPoolSize
            },
        )

    /** Runs [task] on [threads] threads released together by a barrier; returns results in thread order. */
    fun <T> concurrently(threads: Int, task: (Int) -> T): List<T> {
        val barrier = CyclicBarrier(threads)
        val executor = Executors.newFixedThreadPool(threads)
        try {
            val futures = (0 until threads).map { i ->
                executor.submit(
                    Callable<T> {
                        barrier.await()
                        task(i)
                    },
                )
            }
            return futures.map { it.get() }
        } finally {
            executor.shutdownNow()
        }
    }
}

/** Tiny raw-SQL helper for assertions and seeding. One pooled connection per call. */
internal class Sql(private val dataSource: DataSource) {
    fun update(sql: String, vararg params: Any): Int =
        dataSource.connection.use { conn ->
            conn.prepareStatement(sql).use { ps ->
                params.forEachIndexed { i, p -> ps.setObject(i + 1, p) }
                ps.executeUpdate()
            }
        }

    fun <T> query(sql: String, vararg params: Any, read: (ResultSet) -> T): List<T> =
        dataSource.connection.use { conn ->
            conn.prepareStatement(sql).use { ps ->
                params.forEachIndexed { i, p -> ps.setObject(i + 1, p) }
                ps.executeQuery().use { rs -> buildList { while (rs.next()) add(read(rs)) } }
            }
        }

    fun long(sql: String, vararg params: Any): Long = query(sql, *params) { it.getLong(1) }.single()

    fun count(table: String): Long = long("SELECT count(*) FROM $table")

    /** Empties every Baton table (one statement, so the circular dag <-> dag_version FKs are fine). */
    fun truncateAll() {
        update(
            "TRUNCATE transition_log, task_run, dag_run, dag_version_dependency, " +
                    "dag_version_task, dag_version, dag RESTART IDENTITY",
        )
    }
}