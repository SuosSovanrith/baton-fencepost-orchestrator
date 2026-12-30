package dev.baton.core.persistence

import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.TaskDefinition
import java.sql.Connection
import javax.sql.DataSource

/**
 * Stores code-defined DAG structure in Postgres (plain JDBC, DD-5) and reads it back.
 *
 * Versions are insert-only and identified by the SHA-256 of `canonicalForm()`. [sync] never modifies or
 * deletes an existing version, so a run pinned to a version keeps exactly the structure it started with.
 */
class DagRepository(private val dataSource: DataSource) {

    /**
     * Syncs several definitions, each in its own transaction. Names must be unique within the call.
     * A stored DAG that is absent from [definitions] is left alone.
     */
    fun syncAll(definitions: Collection<DagDefinition>): List<SyncResult> {
        val duplicates = definitions.groupingBy { it.name }.eachCount().filterValues { it > 1 }.keys
        require(duplicates.isEmpty()) { "definitions contain duplicate DAG names: ${duplicates.joinToString { "'$it'" }}" }
        return definitions.map { sync(it) }
    }

    /**
     * Makes [definition] the current version of its DAG, in one transaction.
     *
     * Serialized per DAG name with a transaction-scoped advisory lock, so concurrent syncs of the same
     * name queue up and the first one inserts the version.
     * - Unknown name: insert the DAG, its version, tasks and dependencies -> [SyncOutcome.REGISTERED].
     * - Same hash as the current version: no write -> [SyncOutcome.UNCHANGED].
     * - Hash matches an older stored version: repoint to it -> [SyncOutcome.REVERTED].
     * - New hash: insert a new version and repoint -> [SyncOutcome.UPDATED].
     *
     * Insert order (required by the nullable-pointer resolution of the dag <-> dag_version cycle):
     * dag row with NULL pointer, version, tasks, dependencies, and only then the pointer UPDATE.
     *
     * Runs in flight are untouched: they reference their own version row. Declaration order is not part
     * of the hash, so a reorder-only change is UNCHANGED and the first stored order stays.
     */
    fun sync(definition: DagDefinition): SyncResult {
        val canonical = definition.canonicalForm()
        val hash = DefinitionHash.sha256Hex(canonical)
        return dataSource.transaction { conn -> syncInTransaction(conn, definition, canonical, hash) }
    }

    /** The current version of [dagName], or null if the DAG is not stored. */
    fun currentVersion(dagName: String): StoredDagVersion? =
        dataSource.connection.use { conn ->
            val id = currentVersionId(conn, dagName).second ?: return@use null
            loadVersion(conn, id)
        }

    /** A specific stored version, or null if there is no such id. */
    fun version(versionId: Long): StoredDagVersion? =
        dataSource.connection.use { conn -> loadVersion(conn, versionId) }

    /** Every stored version of [dagName], oldest first. */
    fun versions(dagName: String): List<StoredDagVersion> =
        dataSource.connection.use { conn ->
            val ids = conn.prepareStatement("SELECT id FROM dag_version WHERE dag_name = ? ORDER BY id").use { ps ->
                ps.setString(1, dagName)
                ps.executeQuery().use { rs ->
                    buildList { while (rs.next()) add(rs.getLong(1)) }
                }
            }
            ids.map { id -> checkNotNull(loadVersion(conn, id)) { "version $id vanished while loading" } }
        }

    private fun syncInTransaction(
        conn: Connection,
        definition: DagDefinition,
        canonical: String,
        hash: String,
    ): SyncResult {
        val name = definition.name

        conn.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))").use { ps ->
            ps.setString(1, LOCK_NAMESPACE + name)
            ps.executeQuery().use { it.next() }
        }
        // READ COMMITTED: every statement after the lock sees what the previous holder committed.

        val (dagExists, currentId) = currentVersionId(conn, name)
        if (!dagExists) {
            conn.prepareStatement("INSERT INTO dag (name) VALUES (?)").use { ps ->
                ps.setString(1, name)
                ps.executeUpdate()
            }
        }

        val existingId = findVersionId(conn, name, hash)
        if (existingId != null) {
            if (existingId == currentId) return SyncResult(name, SyncOutcome.UNCHANGED, existingId, hash)
            repoint(conn, name, existingId)
            return SyncResult(name, SyncOutcome.REVERTED, existingId, hash)
        }

        val versionId = insertVersion(conn, definition, canonical, hash)
        repoint(conn, name, versionId)
        return SyncResult(name, if (dagExists) SyncOutcome.UPDATED else SyncOutcome.REGISTERED, versionId, hash)
    }

    /** (does the DAG row exist, its current version id or null). */
    private fun currentVersionId(conn: Connection, dagName: String): Pair<Boolean, Long?> =
        conn.prepareStatement("SELECT current_version_id FROM dag WHERE name = ?").use { ps ->
            ps.setString(1, dagName)
            ps.executeQuery().use { rs ->
                if (!rs.next()) return@use false to null
                val id = rs.getLong(1)
                true to (if (rs.wasNull()) null else id)
            }
        }

    private fun findVersionId(conn: Connection, dagName: String, hash: String): Long? =
        conn.prepareStatement("SELECT id FROM dag_version WHERE dag_name = ? AND hash = ?").use { ps ->
            ps.setString(1, dagName)
            ps.setString(2, hash)
            ps.executeQuery().use { rs -> if (rs.next()) rs.getLong(1) else null }
        }

    private fun insertVersion(conn: Connection, definition: DagDefinition, canonical: String, hash: String): Long {
        val versionId = conn.prepareStatement(
            "INSERT INTO dag_version (dag_name, hash, canonical_form) VALUES (?, ?, ?) RETURNING id",
        ).use { ps ->
            ps.setString(1, definition.name)
            ps.setString(2, hash)
            ps.setString(3, canonical)
            ps.executeQuery().use { rs ->
                check(rs.next()) { "INSERT INTO dag_version returned no id" }
                rs.getLong(1)
            }
        }

        conn.prepareStatement(
            "INSERT INTO dag_version_task (version_id, name, ordinal, max_retries) VALUES (?, ?, ?, ?)",
        ).use { ps ->
            definition.tasks.forEachIndexed { index, task ->
                ps.setLong(1, versionId)
                ps.setString(2, task.name)
                ps.setInt(3, index)
                ps.setInt(4, task.maxRetries)
                ps.addBatch()
            }
            ps.executeBatch()
        }

        val dependencies = definition.tasks.flatMap { task -> task.dependsOn.map { task.name to it } }
        if (dependencies.isNotEmpty()) {
            conn.prepareStatement(
                "INSERT INTO dag_version_dependency (version_id, task_name, depends_on) VALUES (?, ?, ?)",
            ).use { ps ->
                for ((taskName, dependsOn) in dependencies) {
                    ps.setLong(1, versionId)
                    ps.setString(2, taskName)
                    ps.setString(3, dependsOn)
                    ps.addBatch()
                }
                ps.executeBatch()
            }
        }
        return versionId
    }

    private fun repoint(conn: Connection, dagName: String, versionId: Long) {
        val updated = conn.prepareStatement(
            "UPDATE dag SET current_version_id = ?, updated_at = NOW() WHERE name = ?",
        ).use { ps ->
            ps.setLong(1, versionId)
            ps.setString(2, dagName)
            ps.executeUpdate()
        }
        check(updated == 1) { "expected to repoint exactly one DAG row for '$dagName', updated $updated" }
    }

    /**
     * Rebuilds a version from its rows and verifies it against the stored canonical text and hash.
     * Plain reads are enough: a version's rows are written in one transaction and never modified,
     * so once the version row is visible so are its tasks and dependencies.
     */
    private fun loadVersion(conn: Connection, versionId: Long): StoredDagVersion? {
        var dagName = ""
        var hash = ""
        var canonical = ""
        val found = conn.prepareStatement("SELECT dag_name, hash, canonical_form FROM dag_version WHERE id = ?").use { ps ->
            ps.setLong(1, versionId)
            ps.executeQuery().use { rs ->
                if (!rs.next()) {
                    false
                } else {
                    dagName = rs.getString(1)
                    hash = rs.getString(2)
                    canonical = rs.getString(3)
                    true
                }
            }
        }
        if (!found) return null

        val dependencies = HashMap<String, MutableList<String>>()
        conn.prepareStatement("SELECT task_name, depends_on FROM dag_version_dependency WHERE version_id = ?").use { ps ->
            ps.setLong(1, versionId)
            ps.executeQuery().use { rs ->
                while (rs.next()) dependencies.getOrPut(rs.getString(1)) { ArrayList() }.add(rs.getString(2))
            }
        }

        val tasks = conn.prepareStatement(
            "SELECT name, max_retries FROM dag_version_task WHERE version_id = ? ORDER BY ordinal",
        ).use { ps ->
            ps.setLong(1, versionId)
            ps.executeQuery().use { rs ->
                buildList {
                    while (rs.next()) {
                        val name = rs.getString(1)
                        add(TaskDefinition(name, dependencies[name].orEmpty(), rs.getInt(2)))
                    }
                }
            }
        }

        val definition = DagDefinition(dagName, tasks)
        check(definition.canonicalForm() == canonical) {
            "stored version $versionId of DAG '$dagName' does not match its canonical text (rows were altered?)"
        }
        check(DefinitionHash.sha256Hex(canonical) == hash) {
            "stored version $versionId of DAG '$dagName' does not match its stored hash"
        }
        return StoredDagVersion(versionId, dagName, hash, canonical, definition)
    }

    private companion object {
        /** Keeps this lock family apart from any other advisory locks Baton takes later. */
        const val LOCK_NAMESPACE = "baton.dag.sync:"
    }
}