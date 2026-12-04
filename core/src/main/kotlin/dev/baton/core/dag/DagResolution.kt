package dev.baton.core.dag

import java.util.PriorityQueue

/**
 * Every task exactly once, each after all of its dependencies.
 *
 * Deterministic: among tasks that are ready at the same moment, the one declared first wins.
 */
fun DagDefinition.topologicalOrder(): List<TaskDefinition> {
    val position = HashMap<String, Int>(tasks.size * 2)
    tasks.forEachIndexed { i, task -> position[task.name] = i }

    val remaining = IntArray(tasks.size) { tasks[it].dependsOn.size }
    val ready = PriorityQueue<Int>()
    for (i in remaining.indices) {
        if (remaining[i] == 0) ready.add(i)
    }

    val order = ArrayList<TaskDefinition>(tasks.size)
    while (true) {
        val i = ready.poll() ?: break
        val task = tasks[i]
        order.add(task)
        for (dependent in dependentsOf(task.name)) {
            val j = position.getValue(dependent)
            remaining[j]--
            if (remaining[j] == 0) ready.add(j)
        }
    }

    // Cycles are rejected when a DagDefinition is built, so this cannot happen.
    check(order.size == tasks.size) { "DAG '$name' could not be fully ordered" }
    return order
}

/**
 * Tasks that can be queued now: state PENDING and every dependency SUCCEEDED,
 * in declaration order.
 *
 * A dependency that is FAILED or DEAD_LETTERED never releases its dependents.
 * [states] must contain every task of this DAG; a missing entry throws
 * [IllegalArgumentException] rather than being guessed.
 */
fun DagDefinition.readyTasks(states: Map<String, TaskState>): List<TaskDefinition> {
    val missing = tasks.filter { it.name !in states }
    require(missing.isEmpty()) {
        "state map for DAG '$name' is missing tasks: ${missing.joinToString { "'${it.name}'" }}"
    }
    return tasks.filter { task ->
        states.getValue(task.name) == TaskState.PENDING &&
                task.dependsOn.all { states.getValue(it) == TaskState.SUCCEEDED }
    }
}