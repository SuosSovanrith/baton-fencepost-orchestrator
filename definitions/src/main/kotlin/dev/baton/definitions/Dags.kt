package dev.baton.definitions

import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.TaskDefinition

/** Every pipeline's structure. Handlers live in the worker. */
object Dags {
    /** Toy Phase 1 pipeline. `maxRetries = 1` lets a task orphaned by a dead worker run again. */
    val toyEtl: DagDefinition = DagDefinition(
        "toy-etl",
        listOf(
            TaskDefinition("ingest", maxRetries = 1),
            TaskDefinition("transform", dependsOn = listOf("ingest"), maxRetries = 1),
            TaskDefinition("store", dependsOn = listOf("transform"), maxRetries = 1),
        ),
    )

    val all: List<DagDefinition> = listOf(toyEtl)
}
