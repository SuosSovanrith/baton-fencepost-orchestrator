package dev.baton.core.runtime

import java.time.Duration

/**
 * Doubling delay from [initial] up to [max]. [next] advances and returns the delay to wait now;
 * [current] is the last one returned, zero after [reset]. Not thread-safe.
 */
class Backoff(private val initial: Duration, private val max: Duration) {
    init {
        require(initial > Duration.ZERO && max >= initial) { "need 0 < initial <= max, got $initial and $max" }
    }

    var current: Duration = Duration.ZERO
        private set

    fun next(): Duration {
        current = if (current.isZero) initial else minOf(current.multipliedBy(2), max)
        return current
    }

    fun reset() {
        current = Duration.ZERO
    }
}
