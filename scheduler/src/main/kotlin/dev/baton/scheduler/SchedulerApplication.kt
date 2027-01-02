package dev.baton.scheduler

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import dev.baton.core.queue.RedisTaskQueue
import dev.baton.core.runtime.PollingLoop
import dev.baton.core.runtime.RetryDelay
import dev.baton.definitions.Dags
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import java.time.Duration

@SpringBootApplication
class SchedulerApplication {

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
        },
    )

    @Bean
    fun taskQueue(
        @Value("\${baton.redis.host}") host: String,
        @Value("\${baton.redis.port}") port: Int,
    ): RedisTaskQueue = RedisTaskQueue(host, port)

    /** Spring calls close() on shutdown, before it closes the pool this bean depends on. */
    @Bean
    fun schedulerLoop(
        dataSource: HikariDataSource,
        @Value("\${baton.scheduler.interval:1s}") interval: Duration,
        @Value("\${baton.trigger:}") trigger: String,
        queue: RedisTaskQueue,
        @Value("\${baton.scheduler.republish-after:30s}") republishAfter: Duration,
        @Value("\${baton.scheduler.retry-initial:5s}") retryInitial: Duration,
        @Value("\${baton.scheduler.retry-max:60s}") retryMax: Duration,
    ): PollingLoop {
        val retryDelay = RetryDelay(retryInitial, retryMax) // a bad setting fails startup before anything runs
        SchedulerStartup.run(dataSource, Dags.all, trigger)
        val tick = SchedulerTick(dataSource, queue, republishAfter, retryDelay)
        return PollingLoop(
            name = "scheduler",
            idleWait = interval,
            shutdownTimeout = Duration.ofSeconds(10),
            onFatal = { Runtime.getRuntime().halt(1) },
        ) {
            tick.tick()
            false
        }.also { it.start() }
    }
}

fun main(args: Array<String>) {
    runApplication<SchedulerApplication>(*args)
}
