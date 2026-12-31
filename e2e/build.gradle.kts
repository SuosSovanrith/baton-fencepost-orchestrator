// Tests only: the one place that sees both apps. A project dependency on a Spring Boot module resolves to
// its plain classes (not the bootJar), so no extra configuration is needed.
dependencies {
    testImplementation(project(":core"))
    testImplementation(project(":definitions"))
    testImplementation(project(":scheduler"))
    testImplementation(project(":worker"))
    testImplementation(testFixtures(project(":core")))

    testImplementation(platform("io.kotest:kotest-bom:6.2.3"))
    testImplementation("io.kotest:kotest-runner-junit5")
    testImplementation("io.kotest:kotest-assertions-core")
    testRuntimeOnly("org.postgresql:postgresql")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
