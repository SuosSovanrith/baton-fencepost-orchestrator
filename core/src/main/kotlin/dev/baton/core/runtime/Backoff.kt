package dev.baton.core.runtime

import java.time.Duration

/**
 * Doubling delay from [initial] up to [max]. [next] advances and returns the delay to wait now;
 * [current] is the last one returned, zero after [reset]. Not thread-safe.
 *
 * S4 scaffolding: does nothing yet.
 */
class Backoff(private val initial: Duration, private val max: Duration) {
    val current: Duration = Duration.ZERO

    fun next(): Duration = Duration.ZERO

    fun reset() {}
}
