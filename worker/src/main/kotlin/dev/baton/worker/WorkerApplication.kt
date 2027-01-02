package dev.baton.worker

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import dev.baton.core.dag.Pipeline
import dev.baton.core.queue.RedisTaskQueue
import dev.baton.core.runtime.PollingLoop
import dev.baton.definitions.Dags
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import java.net.InetAddress
import java.time.Duration
import java.util.UUID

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
            maximumPoolSize = 4
            connectionTimeout = 5_000
            initializationFailTimeout = -1 // a database that is still starting is retried by the polling loop
        },
    )

    @Bean
    fun taskQueue(
        @Value("\${baton.redis.host}") host: String,
        @Value("\${baton.redis.port}") port: Int,
    ): RedisTaskQueue = RedisTaskQueue(host, port)

    /** On shutdown Spring closes this first (waiting for the task in flight), then the queue and the pool. */
    @Bean
    fun workerLoop(
        dataSource: HikariDataSource,
        pipelines: WorkerPipelineSet,
        queue: RedisTaskQueue,
        @Value("\${baton.worker.interval:500ms}") interval: Duration,
        @Value("\${baton.worker.shutdown-timeout:30s}") shutdownTimeout: Duration,
        @Value("\${baton.worker.lease-ttl:30s}") leaseTtl: Duration,
        @Value("\${baton.worker.heartbeat-interval:10s}") heartbeatInterval: Duration,
    ): PollingLoop {
        require(heartbeatInterval > Duration.ZERO && heartbeatInterval < leaseTtl) {
            "baton.worker.heartbeat-interval ($heartbeatInterval) must be positive and below lease-ttl ($leaseTtl)"
        }
        val host = InetAddress.getLocalHost().hostName
        val id = "$host-${ProcessHandle.current().pid()}-${UUID.randomUUID().toString().take(8)}"
        val settings = WorkerSettings(id, leaseTtl = leaseTtl, heartbeatInterval = heartbeatInterval)
        val worker = WorkerLoop(dataSource, pipelines.pipelines, queue, settings)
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
