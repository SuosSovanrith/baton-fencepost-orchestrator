import org.springframework.boot.gradle.plugin.SpringBootPlugin

plugins {
    `java-library`
    `java-test-fixtures`
}

dependencies {
    // Persistence (S2): plain JDBC plus Flyway. No Spring, JPA or jOOQ in :core (DD-5 narrowing).
    // Versions come from the Spring Boot BOM applied by the root build.
    implementation("org.flywaydb:flyway-core")
    runtimeOnly("org.flywaydb:flyway-database-postgresql") // Flyway 10+ ships Postgres support as a separate module
    implementation("org.slf4j:slf4j-api") // PollingLoop logging
    implementation("redis.clients:jedis") // RedisTaskQueue (S4)

    // Test fixtures shared with :scheduler, :worker and :e2e (Postgres container, pool, raw SQL helper).
    // testFixtures configurations do not inherit the root build's BOM, so it is repeated here.
    testFixturesImplementation(platform(SpringBootPlugin.BOM_COORDINATES))
    testFixturesApi(platform(SpringBootPlugin.BOM_COORDINATES))
    testFixturesApi("org.testcontainers:testcontainers-postgresql")
    testFixturesApi("com.zaxxer:HikariCP")
    testFixturesApi("redis.clients:jedis")
    testFixturesRuntimeOnly("org.postgresql:postgresql")

    // Kotest
    testImplementation(platform("io.kotest:kotest-bom:6.2.3"))
    testImplementation("io.kotest:kotest-runner-junit5")
    testImplementation("io.kotest:kotest-assertions-core")
    testImplementation("io.kotest:kotest-extensions-testcontainers")

    // Testcontainers 2.x (versions managed by the Spring Boot BOM from the root build).
    // Core artifact keeps its name; module artifacts are prefixed "testcontainers-".
    testImplementation("org.testcontainers:testcontainers")
    testImplementation("org.testcontainers:testcontainers-postgresql")

    // Clients used by the integration tests (versions from the Boot BOM).
    testRuntimeOnly("org.postgresql:postgresql")
    testImplementation("redis.clients:jedis")
    testImplementation("com.zaxxer:HikariCP") // connection pools for the persistence specs

    // Gradle 9 requires the JUnit Platform launcher to be declared explicitly.
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
