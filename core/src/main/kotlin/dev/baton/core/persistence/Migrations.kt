package dev.baton.core.persistence

import org.flywaydb.core.Flyway
import javax.sql.DataSource

/**
 * Applies the versioned SQL migrations in `db/migration` (Flyway).
 *
 * Which process runs this in production is decided in S3. Spring Boot's Flyway auto-configuration
 * would also run it in any service that has a DataSource, so there must be exactly one owner.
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