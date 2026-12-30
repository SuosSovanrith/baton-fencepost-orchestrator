package dev.baton.core.persistence

import com.zaxxer.hikari.HikariDataSource
import dev.baton.core.dag.DagDefinition
import dev.baton.core.dag.TaskDefinition
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.nulls.shouldBeNull
import io.kotest.matchers.nulls.shouldNotBeNull
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import java.security.MessageDigest
import java.sql.SQLException

class DagSyncTest : FunSpec({
    val postgres = TestPostgres.newContainer()
    lateinit var pool: HikariDataSource
    lateinit var sql: Sql
    lateinit var repo: DagRepository

    beforeSpec {
        postgres.start()
        pool = TestPostgres.pool(postgres, maxPoolSize = 12)
        Migrations.migrate(pool)
        sql = Sql(pool)
        repo = DagRepository(pool)
    }
    afterSpec {
        pool.close()
        postgres.stop()
    }

    // Declared out of dependency order on purpose: dependencies may point at tasks declared later.
    fun pipeline(name: String = "weather", storeRetries: Int = 0) = DagDefinition(
        name,
        listOf(
            TaskDefinition("store", dependsOn = listOf("transform"), maxRetries = storeRetries),
            TaskDefinition("ingest", maxRetries = 2),
            TaskDefinition("transform", dependsOn = listOf("ingest"), maxRetries = 1),
        ),
    )

    fun sha256(text: String) =
        MessageDigest.getInstance("SHA-256").digest(text.toByteArray(Charsets.UTF_8))
            .joinToString("") { "%02x".format(it) }

    test("a synced definition loads back equal to the original, declaration order included") {
        sql.truncateAll()
        val original = pipeline()
        val result = repo.sync(original)
        result.outcome shouldBe SyncOutcome.REGISTERED

        val stored = repo.currentVersion("weather").shouldNotBeNull()
        stored.id shouldBe result.versionId
        stored.dagName shouldBe "weather"
        stored.definition shouldBe original
        stored.definition.tasks.map { it.name } shouldBe listOf("store", "ingest", "transform")
        stored.definition.taskNamed("store")!!.dependsOn shouldBe listOf("transform")
        stored.definition.taskNamed("ingest")!!.maxRetries shouldBe 2
    }

    test("the stored hash and canonical text match what is recomputed from the definition") {
        sql.truncateAll()
        val original = pipeline()
        val result = repo.sync(original)

        val (hash, canonical) = sql.query("SELECT hash, canonical_form FROM dag_version") {
            it.getString(1) to it.getString(2)
        }.single()
        canonical shouldBe original.canonicalForm()
        hash shouldBe sha256(original.canonicalForm())
        result.hash shouldBe hash
        repo.currentVersion("weather").shouldNotBeNull().hash shouldBe hash
    }

    test("syncing an unchanged definition adds no rows") {
        sql.truncateAll()
        val first = repo.sync(pipeline())
        val tasks = sql.count("dag_version_task")
        val deps = sql.count("dag_version_dependency")
        tasks shouldBe 3
        deps shouldBe 2

        val second = repo.sync(pipeline())
        second.outcome shouldBe SyncOutcome.UNCHANGED
        second.versionId shouldBe first.versionId
        sql.count("dag") shouldBe 1
        sql.count("dag_version") shouldBe 1
        sql.count("dag_version_task") shouldBe tasks
        sql.count("dag_version_dependency") shouldBe deps
    }

    test("a reorder-only change has the same hash: UNCHANGED, and the first stored order stays") {
        sql.truncateAll()
        repo.sync(pipeline())
        val reordered = DagDefinition(
            "weather",
            listOf(
                TaskDefinition("ingest", maxRetries = 2),
                TaskDefinition("transform", dependsOn = listOf("ingest"), maxRetries = 1),
                TaskDefinition("store", dependsOn = listOf("transform")),
            ),
        )
        repo.sync(reordered).outcome shouldBe SyncOutcome.UNCHANGED
        sql.count("dag_version") shouldBe 1
        repo.currentVersion("weather").shouldNotBeNull().definition.tasks.map { it.name } shouldBe
                listOf("store", "ingest", "transform")
    }

    test("an edit adds a version and repoints; the old version stays loadable") {
        sql.truncateAll()
        val v1 = pipeline(storeRetries = 0)
        val v2 = pipeline(storeRetries = 3)
        val first = repo.sync(v1)
        val second = repo.sync(v2)

        second.outcome shouldBe SyncOutcome.UPDATED
        (second.versionId == first.versionId) shouldBe false
        second.hash shouldBe sha256(v2.canonicalForm())
        sql.count("dag") shouldBe 1
        sql.count("dag_version") shouldBe 2

        repo.currentVersion("weather").shouldNotBeNull().definition shouldBe v2
        repo.version(first.versionId).shouldNotBeNull().definition shouldBe v1
        repo.versions("weather").map { it.definition } shouldBe listOf(v1, v2)
    }

    test("going back to an earlier definition reuses the old version") {
        sql.truncateAll()
        val v1 = pipeline(storeRetries = 0)
        val v2 = pipeline(storeRetries = 3)
        val first = repo.sync(v1)
        repo.sync(v2)
        val back = repo.sync(v1)

        back.outcome shouldBe SyncOutcome.REVERTED
        back.versionId shouldBe first.versionId
        sql.count("dag_version") shouldBe 2
        repo.currentVersion("weather").shouldNotBeNull().id shouldBe first.versionId
    }

    test("a run pinned to a version keeps its structure when the DAG is edited") {
        sql.truncateAll()
        val v1 = pipeline(storeRetries = 0)
        val first = repo.sync(v1)
        sql.update("INSERT INTO dag_run (version_id) VALUES (?)", first.versionId)

        repo.sync(pipeline(storeRetries = 3))

        val pinned = sql.long("SELECT version_id FROM dag_run")
        pinned shouldBe first.versionId
        repo.version(pinned).shouldNotBeNull().definition shouldBe v1
    }

    test("syncAll handles several DAGs and leaves a stored DAG that is absent from the call alone") {
        sql.truncateAll()
        val keep = repo.sync(pipeline("old-dag"))

        val results = repo.syncAll(listOf(pipeline("a"), pipeline("b")))
        results.map { it.dagName to it.outcome } shouldBe
                listOf("a" to SyncOutcome.REGISTERED, "b" to SyncOutcome.REGISTERED)

        sql.count("dag") shouldBe 3
        repo.currentVersion("old-dag").shouldNotBeNull().id shouldBe keep.versionId
    }

    test("syncAll rejects duplicate DAG names") {
        sql.truncateAll()
        val ex = shouldThrow<IllegalArgumentException> {
            repo.syncAll(listOf(pipeline("a"), pipeline("a", storeRetries = 1)))
        }
        ex.message!! shouldContain "'a'"
        sql.count("dag") shouldBe 0
    }

    test("unknown DAGs and versions load as null") {
        sql.truncateAll()
        repo.currentVersion("nope").shouldBeNull()
        repo.version(999_999).shouldBeNull()
        repo.versions("nope") shouldBe emptyList()
    }

    test("a version whose rows no longer match its canonical text is reported, not silently loaded") {
        sql.truncateAll()
        val result = repo.sync(pipeline())
        sql.update("UPDATE dag_version_task SET max_retries = 9 WHERE version_id = ? AND name = ?", result.versionId, "ingest")
        val ex = shouldThrow<IllegalStateException> { repo.version(result.versionId) }
        ex.message!! shouldContain "canonical"
    }

    test("concurrent first syncs of the same DAG produce exactly one version") {
        sql.truncateAll()
        val results = TestPostgres.concurrently(8) { repo.sync(pipeline()) }

        results.count { it.outcome == SyncOutcome.REGISTERED } shouldBe 1
        results.count { it.outcome == SyncOutcome.UNCHANGED } shouldBe 7
        results.map { it.versionId }.toSet().size shouldBe 1
        sql.count("dag") shouldBe 1
        sql.count("dag_version") shouldBe 1
        sql.count("dag_version_task") shouldBe 3
        sql.count("dag_version_dependency") shouldBe 2
    }

    test("concurrent syncs of two competing definitions end with two versions and a consistent pointer") {
        sql.truncateAll()
        val a = pipeline(storeRetries = 0)
        val b = pipeline(storeRetries = 3)
        val results = TestPostgres.concurrently(8) { i -> repo.sync(if (i % 2 == 0) a else b) }

        sql.count("dag_version") shouldBe 2
        results.count { it.outcome == SyncOutcome.REGISTERED } shouldBe 1
        results.count { it.outcome == SyncOutcome.UPDATED } shouldBe 1
        val current = repo.currentVersion("weather").shouldNotBeNull()
        (current.id in results.map { it.versionId }) shouldBe true
        (current.definition == a || current.definition == b) shouldBe true
    }

    test("a failed sync leaves nothing behind") {
        sql.truncateAll()
        // Postgres text cannot hold NUL, so the version insert fails after the dag row was inserted.
        val poisoned = DagDefinition("poisoned", listOf(TaskDefinition("bad\u0000name")))
        shouldThrow<SQLException> { repo.sync(poisoned) }
        sql.count("dag") shouldBe 0
        sql.count("dag_version") shouldBe 0
        sql.count("dag_version_task") shouldBe 0
    }
})