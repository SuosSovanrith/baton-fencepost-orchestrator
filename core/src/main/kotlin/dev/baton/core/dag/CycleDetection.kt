package dev.baton.core.dag

internal object CycleDetection {
    private const val ON_PATH = 1
    private const val DONE = 2

    /**
     * Finds a cycle in a graph given as `task -> tasks it depends on`.
     *
     * Returns a closed path (first == last) where every step is an edge, for example
     * `[a, b, a]`, or null if the graph is acyclic. Iterative on purpose: a long chain
     * must not overflow the stack. Deterministic: starts are tried in map order and
     * edges in list order.
     */
    fun findCycle(graph: Map<String, List<String>>): List<String>? {
        val state = HashMap<String, Int>()

        for (start in graph.keys) {
            if (state.containsKey(start)) continue

            val path = ArrayList<String>()
            val nextEdge = ArrayList<Int>()
            path.add(start)
            nextEdge.add(0)
            state[start] = ON_PATH

            while (path.isNotEmpty()) {
                val top = path.size - 1
                val node = path[top]
                val edges = graph[node].orEmpty()
                val i = nextEdge[top]

                if (i < edges.size) {
                    nextEdge[top] = i + 1
                    val next = edges[i]
                    when (state[next]) {
                        null -> {
                            state[next] = ON_PATH
                            path.add(next)
                            nextEdge.add(0)
                        }
                        ON_PATH -> return path.subList(path.indexOf(next), path.size) + next
                        else -> Unit
                    }
                } else {
                    state[node] = DONE
                    path.removeAt(top)
                    nextEdge.removeAt(top)
                }
            }
        }
        return null
    }
}