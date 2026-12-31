package dev.baton.core.runtime

import org.slf4j.LoggerFactory
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/**
 * Calls [step] repeatedly on its own non-daemon thread until [close]. Shared by the scheduler and the worker.
 *
 * [step] returns true when it did work (poll again at once) and false when idle (wait [idleWait]).
 * An [Exception] (for example a transient database error) is logged and polling continues.
 * An [Error] is not caught: it ends the thread and is handed to [onFatal].
 *
 * [close] stops further steps and waits up to [shutdownTimeout] for the one in progress. It never interrupts it.
 */
class PollingLoop(
    name: String,
    private val idleWait: Duration,
    private val shutdownTimeout: Duration,
    private val onFatal: (Throwable) -> Unit = {},
    private val step: () -> Boolean,
) : AutoCloseable {
    private val log = LoggerFactory.getLogger(PollingLoop::class.java)
    private val stopRequested = CountDownLatch(1)
    private val thread = Thread({ poll() }, name)

    init {
        require(idleWait > Duration.ZERO) { "idleWait must be positive" }
        require(shutdownTimeout > Duration.ZERO) { "shutdownTimeout must be positive" }
        thread.isDaemon = false
        thread.setUncaughtExceptionHandler { _, error ->
            log.error("{} stopped on a fatal error", name, error)
            onFatal(error)
        }
    }

    val isAlive: Boolean get() = thread.isAlive

    fun start() = thread.start()

    private fun poll() {
        while (stopRequested.count > 0) {
            val worked = try {
                step()
            } catch (e: Exception) {
                log.error("{}: poll failed, will try again", thread.name, e)
                false
            }
            if (!worked) stopRequested.await(idleWait.toMillis(), TimeUnit.MILLISECONDS)
        }
    }

    override fun close() {
        stopRequested.countDown()
        thread.join(shutdownTimeout.toMillis())
        if (thread.isAlive) log.warn("{}: still busy after {}; giving up waiting", thread.name, shutdownTimeout)
    }
}
