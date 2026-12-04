plugins {
    `java-library`
}

dependencies {
    // Kotest
    testImplementation(platform("io.kotest:kotest-bom:6.2.3"))
    testImplementation("io.kotest:kotest-runner-junit5")
    testImplementation("io.kotest:kotest-assertions-core")
    testImplementation("io.kotest:kotest-extensions-testcontainers")

    // Testcontainers 2.x (versions managed by the Spring Boot BOM from the root build).
    // Core artifact keeps its name; module artifacts are prefixed "testcontainers-".
    testImplementation("org.testcontainers:testcontainers")
    testImplementation("org.testcontainers:testcontainers-postgresql")

    // Clients used only by the infrastructure smoke tests (versions from the Boot BOM).
    testRuntimeOnly("org.postgresql:postgresql")
    testImplementation("redis.clients:jedis")

    // Gradle 9 requires the JUnit Platform launcher to be declared explicitly.
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
