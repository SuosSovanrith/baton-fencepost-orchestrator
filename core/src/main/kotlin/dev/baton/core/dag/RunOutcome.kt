package dev.baton.core.dag

/**
 * Decides when a DAG run is finished and how, from the states of its tasks. Pure.
 *
 * - A task is *blocked* when it is PENDING and has a DEAD_LETTERED task anywhere upstream
 *   (transitively). It can never run, so it must not hold the run open.
 * - The run is *settled* when every task is SUCCEEDED, DEAD_LETTERED or blocked. Until then [of] is null.
 * - Settled with every task SUCCEEDED: [RunState.SUCCEEDED].
 * - Settled with at least one dead-lettered task, and some SUCCEEDED task that is not upstream of any
 *   dead-lettered task (an independent branch finished): [RunState.PARTIALLY_FAILED].
 * - Otherwise: [RunState.FAILED].
 *
 * Example: A -> B -> C with B dead-lettered is FAILED (A only led to the failure); add an independent
 * task D that succeeded and the run is PARTIALLY_FAILED.
 *
 * This only classifies. Persisting blocked tasks or moving the run is the caller's job (S3/S5).
 * Like `readyTasks`, [states] must contain every task of the DAG; a missing entry throws
 * [IllegalArgumentException] naming it.
 */
object RunOutcome {

    /** Names of blocked tasks, in declaration order. */
    fun blockedTasks(definition: DagDefinition, states: Map<String, TaskState>): Set<String> {
        requireComplete(definition, states)
        val deadLettered = deadLetteredNames(definition, states)
        if (deadLettered.isEmpty()) return emptySet()
        val downstream = reach(deadLettered) { definition.dependentsOf(it) }
        return definition.tasks
            .map { it.name }
            .filterTo(LinkedHashSet()) { it in downstream && states.getValue(it) == TaskState.PENDING }
    }

    /** The terminal state the run should move to, or null while the run is not settled. */
    fun of(definition: DagDefinition, states: Map<String, TaskState>): RunState? {
        requireComplete(definition, states)
        val blocked = blockedTasks(definition, states)
        val settled = definition.tasks.all {
            val state = states.getValue(it.name)
            state == TaskState.SUCCEEDED || state == TaskState.DEAD_LETTERED || it.name in blocked
        }
        if (!settled) return null

        val deadLettered = deadLetteredNames(definition, states)
        if (deadLettered.isEmpty()) return RunState.SUCCEEDED

        val upstreamOfFailure = reach(deadLettered) { definition.dependenciesOf(it) }
        val independentSuccess = definition.tasks.any {
            states.getValue(it.name) == TaskState.SUCCEEDED && it.name !in upstreamOfFailure
        }
        return if (independentSuccess) RunState.PARTIALLY_FAILED else RunState.FAILED
    }

    private fun deadLetteredNames(definition: DagDefinition, states: Map<String, TaskState>): List<String> =
        definition.tasks.map { it.name }.filter { states.getValue(it) == TaskState.DEAD_LETTERED }

    /** Everything reachable from [start] by [next], excluding the start nodes unless they are reached again. */
    private fun reach(start: Collection<String>, next: (String) -> List<String>): Set<String> {
        val seen = HashSet<String>()
        val queue = ArrayDeque<String>()
        for (name in start) {
            for (n in next(name)) if (seen.add(n)) queue.addLast(n)
        }
        while (queue.isNotEmpty()) {
            val current = queue.removeFirst()
            for (n in next(current)) if (seen.add(n)) queue.addLast(n)
        }
        return seen
    }

    private fun requireComplete(definition: DagDefinition, states: Map<String, TaskState>) {
        val missing = definition.tasks.filter { it.name !in states }
        require(missing.isEmpty()) {
            "state map for DAG '${definition.name}' is missing tasks: ${missing.joinToString { "'${it.name}'" }}"
        }
    }
}