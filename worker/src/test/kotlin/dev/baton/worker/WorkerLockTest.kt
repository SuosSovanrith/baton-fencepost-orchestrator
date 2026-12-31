package dev.baton.worker

import dev.baton.core.persistence.Sql
import dev.baton.core.persistence.TestPostgres
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import java.time.Duration

class WorkerLockTest : FunSpec({
    val container = TestPostgres.newContainer().apply { start() }
    val pool = TestPostgres.pool(container)
    val short = Duration.ofSeconds(1)

    afterSpec {
        pool.close()
        container.stop()
    }

    test("a second worker gives up while the first holds the lock") {
        WorkerLock(pool, short).use { first ->
            first.acquire()
            shouldThrow<IllegalStateException> { WorkerLock(pool, short).acquire() }
        }
    }

    test("close releases the lock although the pooled session lives on") {
        WorkerLock(pool, short).use { it.acquire() }
        WorkerLock(pool, short).use { it.acquire() }
    }

    test("closing the pool releases the lock") {
        val dying = TestPostgres.pool(container)
        WorkerLock(dying, short).acquire() // never closed, like a killed process

        dying.close()

        WorkerLock(pool, Duration.ofSeconds(15)).use { it.acquire() }
    }

    test("a waiting worker gets the lock as soon as the holder releases it") {
        val first = WorkerLock(pool, short).apply { acquire() }
        val releaser = Thread {
            Thread.sleep(700)
            first.close()
        }.apply { start() }

        WorkerLock(pool, Duration.ofSeconds(15)).use { it.acquire() }
        releaser.join()
    }

    test("takes the lock again after its session is terminated, as by a Postgres restart") {
        WorkerLock(pool, short).use { lock ->
            lock.acquire()
            Sql(pool).query(
                "SELECT pg_terminate_backend(pid, 5000) FROM pg_locks WHERE locktype = 'advisory' " +
                    "AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
            ) { it.getBoolean(1) }

            lock.ensureHeld()

            shouldThrow<IllegalStateException> { WorkerLock(pool, short).acquire() }
        }
    }
})
