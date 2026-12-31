package dev.baton.worker

import dev.baton.core.dag.TaskHandler
import dev.baton.definitions.Dags
import org.slf4j.LoggerFactory
import java.time.Duration

/** Phase 1 stand-ins: log, wait [delay] (to leave time to kill the worker), log. They write no data. */
object ToyHandlers {
    private val log = LoggerFactory.getLogger(ToyHandlers::class.java)

    fun all(delay: Duration): Map<String, Map<String, TaskHandler>> =
        mapOf(Dags.toyEtl.name to Dags.toyEtl.tasks.associate { it.name to handler(delay) })

    private fun handler(delay: Duration) = TaskHandler { context ->
        log.info("{}/{} started", context.dagName, context.taskName)
        Thread.sleep(delay.toMillis())
        log.info("{}/{} finished", context.dagName, context.taskName)
    }
}
