package dev.baton.core.runtime

import java.time.Duration

/** How long a retry waits: [initial] after the first failed attempt, doubling up to [max]. */
class RetryDelay(val initial: Duration, val max: Duration) {
    init {
        require(initial >= Duration.ZERO && max >= initial) { "need 0 <= initial <= max, got $initial and $max" }
    }

    /** The wait after the failed attempt [failedAttempt] (1-based). */
    fun after(failedAttempt: Int): Duration {
        require(failedAttempt >= 1) { "attempt is 1-based, got $failedAttempt" }
        var delay = initial
        var attempt = 1
        while (attempt < failedAttempt && delay > Duration.ZERO && delay < max) {
            delay = delay.multipliedBy(2)
            attempt++
        }
        return minOf(delay, max)
    }

    companion object {
        val DEFAULT = RetryDelay(Duration.ofSeconds(5), Duration.ofSeconds(60))
    }
}
