package dev.baton.scheduler

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import dev.baton.core.runtime.PollingLoop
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

    /** Spring calls close() on shutdown, before it closes the pool this bean depends on. */
    @Bean
    fun schedulerLoop(
        dataSource: HikariDataSource,
        @Value("\${baton.scheduler.interval:1s}") interval: Duration,
        @Value("\${baton.trigger:}") trigger: String,
    ): PollingLoop {
        SchedulerStartup.run(dataSource, Dags.all, trigger)
        val tick = SchedulerTick(dataSource)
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
