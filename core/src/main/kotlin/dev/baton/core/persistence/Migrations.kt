package dev.baton.core.persistence

import org.flywaydb.core.Flyway
import javax.sql.DataSource

/**
 * Applies the versioned SQL migrations in `db/migration` (Flyway).
 *
 * The scheduler is the only process that calls this (S3). The apps do not depend on Spring Boot's Flyway
 * auto-configuration, which would otherwise migrate from every service that has a DataSource.
 */
object Migrations {
    const val LOCATION = "classpath:db/migration"

    /** Migrates [dataSource] to the latest version and returns how many migrations were applied (0 when up to date). */
    fun migrate(dataSource: DataSource): Int =
        Flyway.configure(Migrations::class.java.classLoader)
            .dataSource(dataSource)
            .locations(LOCATION)
            .load()
            .migrate()
            .migrationsExecuted
}
