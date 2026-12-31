plugins {
    `java-library`
}

// Persistable DAG structure only: no handlers, no Spring. Used by :scheduler and :worker.
dependencies {
    api(project(":core"))
}
