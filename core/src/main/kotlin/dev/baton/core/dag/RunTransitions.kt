package dev.baton.core.dag

/**
 * The DAG-run state machine of design section 6.2 as data. Pure: no DB, no clock.
 *
 * Six legal edges:
 * ```
 * CREATED -> RUNNING
 * CREATED -> CANCELLED                      (not drawn in 6.2; cancelling before the first task starts)
 * RUNNING -> SUCCEEDED | FAILED | PARTIALLY_FAILED | CANCELLED
 * ```
 * SUCCEEDED, FAILED, PARTIALLY_FAILED and CANCELLED are terminal. Which of the first three a
 * settled run moves to is decided by [RunOutcome].
 */
object RunTransitions {
    private val edges: Map<RunState, Set<RunState>> = mapOf(
        RunState.CREATED to setOf(RunState.RUNNING, RunState.CANCELLED),
        RunState.RUNNING to setOf(
            RunState.SUCCEEDED,
            RunState.FAILED,
            RunState.PARTIALLY_FAILED,
            RunState.CANCELLED,
        ),
        RunState.SUCCEEDED to emptySet<RunState>(),
        RunState.FAILED to emptySet<RunState>(),
        RunState.PARTIALLY_FAILED to emptySet<RunState>(),
        RunState.CANCELLED to emptySet<RunState>(),
    )

    /** States reachable from [from] in one step. */
    fun legalTargets(from: RunState): Set<RunState> = edges.getValue(from)

    fun isLegal(from: RunState, to: RunState): Boolean = to in legalTargets(from)

    /** A state with no exits. */
    fun isTerminal(state: RunState): Boolean = legalTargets(state).isEmpty()

    /** Throws [IllegalTransitionException] when the edge is not allowed. */
    fun requireLegal(from: RunState, to: RunState) {
        if (!isLegal(from, to)) {
            throw IllegalTransitionException("run transition $from -> $to is not allowed")
        }
    }
}