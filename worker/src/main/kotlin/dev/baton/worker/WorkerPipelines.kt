package dev.baton.worker

import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.InvalidDagException
import dev.baton.core.dag.Pipeline
import dev.baton.core.dag.TaskHandler

/** Joins the shared definitions to this process's handlers. Any mismatch fails startup. */
object WorkerPipelines {
    /**
     * [handlers] is DAG name -> task name -> handler. It must cover exactly the DAGs of [definitions],
     * and each DAG exactly its tasks ([Pipeline] checks the latter).
     */
    fun bind(definitions: List<DagDefinition>, handlers: Map<String, Map<String, TaskHandler>>): List<Pipeline> {
        val expected = definitions.mapTo(LinkedHashSet()) { it.name }
        if (handlers.keys != expected) {
            throw InvalidDagException(
                "handlers must match the DAG definitions exactly; " +
                        "missing: ${expected - handlers.keys}, unexpected: ${handlers.keys - expected}",
            )
        }
        return definitions.map { Pipeline(it, handlers.getValue(it.name)) }
    }
}
