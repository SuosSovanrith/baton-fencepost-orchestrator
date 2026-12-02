import org.gradle.api.tasks.testing.logging.TestExceptionFormat
import org.jetbrains.kotlin.gradle.dsl.KotlinJvmProjectExtension
import org.springframework.boot.gradle.plugin.SpringBootPlugin

plugins {
    kotlin("jvm") version "2.3.10" apply false
    kotlin("plugin.spring") version "2.3.10" apply false
    id("org.springframework.boot") version "4.1.2" apply false
}

allprojects {
    group = "dev.baton"
    version = "0.1.0-SNAPSHOT"

    repositories {
        mavenCentral()
    }
}

subprojects {
    apply(plugin = "org.jetbrains.kotlin.jvm")

    // Requires a JDK 21 on the machine (JAVA_HOME or PATH).
    extensions.configure<KotlinJvmProjectExtension> {
        jvmToolchain(21)
    }

    // Spring Boot's BOM is the single source of dependency versions for every
    // module (Spring, Testcontainers, JUnit, jOOQ, ...). Kotest has its own BOM in :core.
    dependencies {
        add("implementation", platform(SpringBootPlugin.BOM_COORDINATES))
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        testLogging {
            events("passed", "skipped", "failed")
            exceptionFormat = TestExceptionFormat.FULL
        }
    }
}
