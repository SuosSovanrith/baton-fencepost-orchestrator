plugins {
    kotlin("plugin.spring")
    id("org.springframework.boot")
}

// Entry point convention: dev.baton.scheduler.SchedulerApplicationKt.
springBoot {
    mainClass.set("dev.baton.scheduler.SchedulerApplicationKt")
}

// No web, JDBC or Flyway starter on purpose: the app builds its own pool and calls Migrations itself.
dependencies {
    implementation(project(":core"))
    implementation(project(":definitions"))
    implementation("org.springframework.boot:spring-boot-starter")
    implementation(kotlin("reflect"))
    implementation("com.zaxxer:HikariCP")
    runtimeOnly("org.postgresql:postgresql")

    testImplementation(testFixtures(project(":core")))
    testImplementation(platform("io.kotest:kotest-bom:6.2.3"))
    testImplementation("io.kotest:kotest-runner-junit5")
    testImplementation("io.kotest:kotest-assertions-core")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}
