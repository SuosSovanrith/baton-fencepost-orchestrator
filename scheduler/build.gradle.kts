plugins {
    kotlin("plugin.spring")
    id("org.springframework.boot")
}

// Entry point convention: dev.baton.scheduler.SchedulerApplicationKt (added in a later slice).
// Configured now so `./gradlew build` can package the jar before the class exists.
springBoot {
    mainClass.set("dev.baton.scheduler.SchedulerApplicationKt")
}

dependencies {
    implementation(project(":core"))
    implementation("org.springframework.boot:spring-boot-starter")
}
