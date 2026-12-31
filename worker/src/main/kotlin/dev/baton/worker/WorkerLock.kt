package dev.baton.worker

import org.slf4j.LoggerFactory
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import javax.sql.DataSource

/**
 * Keeps S3 to one worker: a session-level Postgres advisory lock held on a connection taken from the pool
 * and kept. Postgres drops it when that session ends, including when the process is killed.
 *
 * S3 only; S4's leases replace it.
 */
class WorkerLock(
    private val dataSource: DataSource,
    private val retryWindow: Duration = Duration.ofSeconds(30),
    private val retryInterval: Duration = Duration.ofMillis(500),
) : AutoCloseable {
    private val log = LoggerFactory.getLogger(WorkerLock::class.java)
    private var held: Connection? = null

    /**
     * Retries for the whole window, so a restart straight after a hard kill can wait for Postgres to notice
     * the old session is gone.
     *
     * @throws IllegalStateException the lock was not obtained in time
     */
    @Synchronized
    fun acquire() {
        val deadline = System.nanoTime() + retryWindow.toNanos()
        var lastError: SQLException? = null
        while (true) {
            try {
                if (tryAcquire()) return
            } catch (e: SQLException) {
                lastError = e
            }
            if (System.nanoTime() >= deadline) break
            log.info("worker lock not available yet, retrying")
            Thread.sleep(retryInterval.toMillis())
        }
        throw IllegalStateException(
            "could not get the worker lock within $retryWindow; is another worker running?",
            lastError,
        )
    }

    /**
     * Checks the lock session is still alive and takes the lock again if it is not (for example after a
     * Postgres restart). Makes one attempt.
     *
     * @throws IllegalStateException another worker now holds the lock
     */
    @Synchronized
    fun ensureHeld() {
        val current = held
        if (current != null && current.isValid(VALIDATION_SECONDS)) return
        if (current != null) {
            log.warn("lost the worker lock session, taking the lock again")
            held = null
            runCatching { current.close() }
        }
        check(tryAcquire()) { "the worker lock is held by another process" }
    }

    private fun tryAcquire(): Boolean {
        if (held != null) return true
        val connection = dataSource.connection
        var locked = false
        try {
            connection.autoCommit = true
            connection.prepareStatement("SELECT pg_try_advisory_lock(hashtextextended(?, 0))").use { ps ->
                ps.setString(1, KEY)
                ps.executeQuery().use { rs -> locked = rs.next() && rs.getBoolean(1) }
            }
        } finally {
            if (!locked) connection.close()
        }
        if (locked) held = connection
        return locked
    }

    /** Unlocks explicitly: returning a pooled connection would otherwise keep the session, and the lock, alive. */
    @Synchronized
    override fun close() {
        val connection = held ?: return
        held = null
        try {
            connection.prepareStatement("SELECT pg_advisory_unlock(hashtextextended(?, 0))").use { ps ->
                ps.setString(1, KEY)
                ps.executeQuery().use { it.next() }
            }
        } catch (e: SQLException) {
            log.warn("could not unlock explicitly; the lock goes when the session ends", e)
        } finally {
            runCatching { connection.close() }
        }
    }

    private companion object {
        const val KEY = "baton.worker.exclusive"
        const val VALIDATION_SECONDS = 2
    }
}
