package dev.baton.core.dag

import java.util.Collections

@DslMarker
annotation class BatonDsl

/**
 * What a handler is told about the attempt it is running.
 * [attempt] is 1-based. A handler that writes data should pass [fencingToken] on to its storage.
 */
data class TaskContext(val dagName: String, val taskName: String, val attempt: Int, val fencingToken: Long)

/** The executable part of a task. Lives in the process, never in Postgres. */
fun interface TaskHandler {
    fun handle(context: TaskContext)
}

/**
 * A DSL result: the persistable [definition] plus in-process [handlers], one per task.
 *
 * The scheduler and the API only need [definition]. A worker looks the handler up by task name
 * after it claims a task.
 */
class Pipeline(val definition: DagDefinition, handlers: Map<String, TaskHandler>) {
    val handlers: Map<String, TaskHandler>

    init {
        val expected = definition.tasks.mapTo(LinkedHashSet()) { it.name }
        if (handlers.keys != expected) {
            throw InvalidDagException(
                "handlers of DAG '${definition.name}' must match its tasks exactly; " +
                        "missing: ${expected - handlers.keys}, unexpected: ${handlers.keys - expected}",
            )
        }
        this.handlers = Collections.unmodifiableMap(LinkedHashMap(handlers))
    }

    fun handlerFor(taskName: String): TaskHandler =
        handlers[taskName]
            ?: throw IllegalArgumentException("DAG '${definition.name}' has no handler for task '$taskName'")
}

/**
 * Builds a [Pipeline]. Structure is validated when this returns (so at startup, not at
 * compile time): duplicate task, unknown dependency, cycle, or a task without `execute`
 * all throw [InvalidDagException].
 */
fun dag(name: String, block: DagBuilder.() -> Unit): Pipeline {
    val builder = DagBuilder(name)
    builder.block()
    return builder.build()
}

@BatonDsl
class DagBuilder internal constructor(private val name: String) {
    private val tasks = ArrayList<TaskBuilder>()

    fun task(name: String, configure: TaskBuilder.() -> Unit) {
        val builder = TaskBuilder(name)
        builder.configure()
        tasks.add(builder)
    }

    internal fun build(): Pipeline {
        val definition = DagDefinition(name, tasks.map { it.toDefinition() })
        val handlers = LinkedHashMap<String, TaskHandler>()
        for (task in tasks) {
            handlers[task.taskName] = task.handlerOrThrow(name)
        }
        return Pipeline(definition, handlers)
    }
}

@BatonDsl
class TaskBuilder internal constructor(internal val taskName: String) {
    /** Retries after the first attempt (total attempts = 1 + maxRetries). Default 0. */
    var maxRetries: Int = 0

    private val dependencies = LinkedHashSet<String>()
    private var handler: TaskHandler? = null

    fun dependsOn(vararg names: String) {
        dependencies.addAll(names)
    }

    fun execute(handler: TaskHandler) {
        if (this.handler != null) {
            throw InvalidDagException("task '$taskName' declares execute more than once")
        }
        this.handler = handler
    }

    internal fun toDefinition(): TaskDefinition = TaskDefinition(taskName, dependencies, maxRetries)

    internal fun handlerOrThrow(dagName: String): TaskHandler =
        handler ?: throw InvalidDagException("task '$taskName' in DAG '$dagName' has no execute { } handler")
}