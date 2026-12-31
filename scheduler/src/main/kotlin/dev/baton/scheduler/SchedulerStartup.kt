package dev.baton.scheduler

import dev.baton.core.dag.DagDefinition
import dev.baton.core.persistence.DagRepository
import dev.baton.core.persistence.Migrations
import dev.baton.core.persistence.RunRecord
import dev.baton.core.persistence.RunRepository
import org.slf4j.LoggerFactory
import javax.sql.DataSource

/** What the scheduler, the sole migration and sync owner, does before its first tick. */
object SchedulerStartup {
    private val log = LoggerFactory.getLogger(SchedulerStartup::class.java)

    /**
     * Migrates, syncs [definitions], and creates one run of [trigger] if it is not blank.
     * The trigger is a stand-in until the API can start runs (S7). Returns the created run, if any.
     */
    fun run(dataSource: DataSource, definitions: List<DagDefinition>, trigger: String): RunRecord? {
        log.info("applied {} migration(s)", Migrations.migrate(dataSource))
        DagRepository(dataSource).syncAll(definitions).forEach { log.info("DAG '{}': {}", it.dagName, it.outcome) }
        if (trigger.isBlank()) return null
        return RunRepository(dataSource).createRun(trigger).also { log.info("created run {} of '{}'", it.id, trigger) }
    }
}
