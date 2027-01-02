package dev.baton.core.runtime

import java.time.Duration

/** How long a retry waits: [initial] after the first failed attempt, doubling up to [max]. */
@Suppress("UNUSED_PARAMETER")
class RetryDelay(val initial: Duration, val max: Duration) {

    /** The wait after the failed attempt [failedAttempt] (1-based). Stub until packet B. */
    fun after(failedAttempt: Int): Duration = Duration.ZERO

    companion object {
        val DEFAULT = RetryDelay(Duration.ofSeconds(5), Duration.ofSeconds(60))
    }
}
