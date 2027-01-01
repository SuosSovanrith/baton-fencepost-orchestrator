package dev.baton.core.persistence

import java.time.OffsetDateTime
import java.util.UUID

// Tests control time by moving stored timestamps relative to Postgres NOW(), never by sleeping out a TTL.

private const val ONE_TASK = "WHERE run_id = ? AND task_name = ?"

fun Sql.expireLease(runId: UUID, task: String) {
    update("UPDATE task_run SET lease_expires_at = NOW() - interval '1 second' $ONE_TASK", runId, task)
}

fun Sql.leaseExpiry(runId: UUID, task: String): OffsetDateTime? =
    query("SELECT lease_expires_at FROM task_run $ONE_TASK", runId, task) {
        it.getObject(1, OffsetDateTime::class.java)
    }.single()

fun Sql.fencingToken(runId: UUID, task: String): Long =
    long("SELECT fencing_token FROM task_run $ONE_TASK", runId, task)

fun Sql.setPublished(runId: UUID, task: String) {
    update("UPDATE task_run SET published_at = NOW() $ONE_TASK", runId, task)
}

fun Sql.backdatePublished(runId: UUID, task: String) {
    update("UPDATE task_run SET published_at = NOW() - interval '1 hour' $ONE_TASK", runId, task)
}

fun Sql.isPublished(runId: UUID, task: String): Boolean =
    long("SELECT count(published_at) FROM task_run $ONE_TASK", runId, task) == 1L
