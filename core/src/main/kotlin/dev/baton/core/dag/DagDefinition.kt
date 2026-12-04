package dev.baton.core.dag

import java.util.Collections

/** Base type for every structural problem found while building a DAG definition. */
open class InvalidDagException(message: String) : RuntimeException(message)

/**
 * A dependency cycle. [path] is closed (first == last) and each task depends on the next one,
 * so `[a, b, a]` means "a depends on b, and b depends on a".
 */
class CycleDetectedException(val dagName: String, path: List<String>) :
    InvalidDagException(
        "DAG '$dagName' contains a dependency cycle (each task depends on the next): ${path.joinToString(" -> ")}",
    ) {
    val path: List<String> = Collections.unmodifiableList(ArrayList(path))
}

private fun requireValidName(kind: String, value: String) {
    if (value.isBlank() || value != value.trim()) {
        throw InvalidDagException(
            "$kind name must be non-blank with no leading or trailing whitespace, got '$value'",
        )
    }
}

/**
 * The persistable structure of one task: no lambdas, only data.
 *
 * - [dependsOn] is a set of task names. It is stored de-duplicated and sorted by name,
 *   because the order a developer lists dependencies in has no meaning.
 * - [maxRetries] is the number of retries after the first attempt, so total attempts are
 *   `1 + maxRetries`. Zero means one attempt and no retry.
 *
 * Deeply immutable: the constructor copies its input and the exposed list is unmodifiable.
 */
class TaskDefinition(
    val name: String,
    dependsOn: Collection<String> = emptyList(),
    val maxRetries: Int = 0,
) {
    val dependsOn: List<String>

    init {
        requireValidName("task", name)
        if (maxRetries < 0) {
            throw InvalidDagException("task '$name' has negative maxRetries ($maxRetries)")
        }
        this.dependsOn = Collections.unmodifiableList(ArrayList(dependsOn.toSortedSet()))
    }

    override fun equals(other: Any?): Boolean =
        other is TaskDefinition &&
                name == other.name &&
                maxRetries == other.maxRetries &&
                dependsOn == other.dependsOn

    override fun hashCode(): Int = 31 * (31 * name.hashCode() + maxRetries) + dependsOn.hashCode()

    override fun toString(): String = "TaskDefinition(name=$name, dependsOn=$dependsOn, maxRetries=$maxRetries)"
}

/**
 * The persistable structure of one DAG: a name and its tasks, in declaration order.
 *
 * Validated on construction: non-empty, valid names, unique task names, no unknown dependencies,
 * no cycles (a self-dependency is a cycle). Invalid input throws [InvalidDagException].
 * Dependencies may refer to tasks declared later in the list.
 *
 * Deeply immutable. Declaration order is kept because it breaks ties when resolving order,
 * but it is not part of [canonicalForm].
 */
class DagDefinition(val name: String, tasks: List<TaskDefinition>) {
    val tasks: List<TaskDefinition>
    private val byName: Map<String, TaskDefinition>
    private val dependents: Map<String, List<String>>

    init {
        requireValidName("DAG", name)
        if (tasks.isEmpty()) {
            throw InvalidDagException("DAG '$name' must declare at least one task")
        }

        val ordered = ArrayList(tasks)

        val index = LinkedHashMap<String, TaskDefinition>()
        for (task in ordered) {
            if (index.put(task.name, task) != null) {
                throw InvalidDagException("DAG '$name' declares task '${task.name}' more than once")
            }
        }

        for (task in ordered) {
            for (dependency in task.dependsOn) {
                if (dependency !in index) {
                    throw InvalidDagException(
                        "task '${task.name}' in DAG '$name' depends on unknown task '$dependency'",
                    )
                }
            }
        }

        val cycle = CycleDetection.findCycle(ordered.associate { it.name to it.dependsOn })
        if (cycle != null) {
            throw CycleDetectedException(name, cycle)
        }

        val reverse = LinkedHashMap<String, MutableList<String>>()
        for (task in ordered) {
            reverse[task.name] = ArrayList()
        }
        for (task in ordered) {
            for (dependency in task.dependsOn) {
                reverse.getValue(dependency).add(task.name)
            }
        }

        this.tasks = Collections.unmodifiableList(ordered)
        this.byName = Collections.unmodifiableMap(index)
        this.dependents = Collections.unmodifiableMap(
            reverse.mapValues { Collections.unmodifiableList(it.value) },
        )
    }

    /** The task with this name, or null. */
    fun taskNamed(taskName: String): TaskDefinition? = byName[taskName]

    /** Names this task depends on, sorted by name. */
    fun dependenciesOf(taskName: String): List<String> = requireTask(taskName).dependsOn

    /** Names of tasks that depend directly on this one, in declaration order. */
    fun dependentsOf(taskName: String): List<String> {
        requireTask(taskName)
        return dependents.getValue(taskName)
    }

    /**
     * A stable text form of this definition, meant as the input for S2's per-run version hash.
     *
     * Independent of declaration order and dependency order. Every string is length-prefixed
     * (`3:abc`), so no task name can make two different definitions produce the same text.
     * The leading `baton-dag/v1` line is the format version.
     */
    fun canonicalForm(): String = buildString {
        append("baton-dag/v1\n")
        append("dag=").append(encode(name)).append('\n')
        for (task in tasks.sortedBy { it.name }) {
            append("task=").append(encode(task.name))
            append(" retries=").append(task.maxRetries)
            append(" deps=").append(task.dependsOn.joinToString(",") { encode(it) })
            append('\n')
        }
    }

    private fun encode(value: String): String = "${value.length}:$value"

    private fun requireTask(taskName: String): TaskDefinition =
        byName[taskName] ?: throw IllegalArgumentException("DAG '$name' has no task '$taskName'")

    override fun equals(other: Any?): Boolean =
        other is DagDefinition && name == other.name && tasks == other.tasks

    override fun hashCode(): Int = 31 * name.hashCode() + tasks.hashCode()

    override fun toString(): String = "DagDefinition(name=$name, tasks=$tasks)"
}