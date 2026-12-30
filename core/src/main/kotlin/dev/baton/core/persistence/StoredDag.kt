package dev.baton.core.persistence

import dev.baton.core.dag.DagDefinition

/** What [DagRepository.sync] did for one DAG. */
enum class SyncOutcome {
    /** The DAG was not stored before; version and DAG row created. */
    REGISTERED,

    /** The stored current version already has this definition's hash; nothing written. */
    UNCHANGED,

    /** A new definition: a new version was stored and made current. */
    UPDATED,

    /** The definition matches an older stored version (a code rollback); that version became current again. */
    REVERTED,
}

data class SyncResult(
    val dagName: String,
    val outcome: SyncOutcome,
    val versionId: Long,
    val hash: String,
)

/** One immutable stored version of a DAG, rebuilt from rows and checked against its stored canonical text. */
data class StoredDagVersion(
    val id: Long,
    val dagName: String,
    val hash: String,
    val canonicalForm: String,
    val definition: DagDefinition,
)