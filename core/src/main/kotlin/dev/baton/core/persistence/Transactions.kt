package dev.baton.core.persistence

import java.sql.Connection
import java.sql.SQLException
import javax.sql.DataSource

/**
 * Runs [block] in one READ COMMITTED transaction: commit on success, rollback on any failure.
 * The connection goes back to the pool afterwards (the pool resets auto-commit).
 */
internal fun <T> DataSource.transaction(block: (Connection) -> T): T =
    connection.use { conn ->
        conn.autoCommit = false
        conn.transactionIsolation = Connection.TRANSACTION_READ_COMMITTED
        try {
            val result = block(conn)
            conn.commit()
            result
        } catch (t: Throwable) {
            try {
                conn.rollback()
            } catch (rollbackFailure: SQLException) {
                t.addSuppressed(rollbackFailure)
            }
            throw t
        }
    }