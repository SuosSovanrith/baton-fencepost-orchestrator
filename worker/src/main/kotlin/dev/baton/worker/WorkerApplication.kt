package dev.baton.worker

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import dev.baton.core.dag.Pipeline
import dev.baton.core.runtime.PollingLoop
import dev.baton.definitions.Dags
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import java.time.Duration

@SpringBootApplication
class WorkerApplication {

    /** Binding runs before the database is touched, so a handler mismatch fails startup at once. */
    @Bean
    fun pipelines(@Value("\${baton.toy.delay:0s}") delay: Duration): WorkerPipelineSet =
        WorkerPipelineSet(WorkerPipelines.bind(Dags.all, ToyHandlers.all(delay)))

    @Bean
    fun dataSource(
        @Value("\${baton.db.url}") url: String,
        @Value("\${baton.db.user}") user: String,
        @Value("\${baton.db.password}") password: String,
    ): HikariDataSource = HikariDataSource(
        HikariConfig().apply {
            jdbcUrl = url
            username = user
            this.password = password
            maximumPoolSize = 4 // one of these is held by the worker lock
            connectionTimeout = 5_000
            initializationFailTimeout = -1 // let the lock's retry window cover a database that is still starting
        },
    )

    @Bean
    fun workerLock(
        dataSource: HikariDataSource,
        @Value("\${baton.worker.lock-window:30s}") window: Duration,
    ): WorkerLock = WorkerLock(dataSource, window).also { it.acquire() }

    /** On shutdown Spring closes this first (waiting for the task in flight), then the lock, then the pool. */
    @Bean
    fun workerLoop(
        dataSource: HikariDataSource,
        pipelines: WorkerPipelineSet,
        lock: WorkerLock,
        @Value("\${baton.worker.interval:500ms}") interval: Duration,
        @Value("\${baton.worker.shutdown-timeout:30s}") shutdownTimeout: Duration,
    ): PollingLoop {
        val worker = WorkerLoop(dataSource, pipelines.pipelines, lock)
        return PollingLoop(
            name = "worker",
            idleWait = interval,
            shutdownTimeout = shutdownTimeout,
            onFatal = { Runtime.getRuntime().halt(1) },
            step = worker::runOnce,
        ).also { it.start() }
    }
}

/** A named holder, so Spring does not treat the list as a collection of beans to autowire. */
class WorkerPipelineSet(val pipelines: List<Pipeline>)

fun main(args: Array<String>) {
    runApplication<WorkerApplication>(*args)
}
