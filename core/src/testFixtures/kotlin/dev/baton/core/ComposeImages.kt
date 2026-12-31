package dev.baton.core

import java.io.File

/**
 * Reads image references from the repo's docker-compose.yml so integration tests always
 * run against exactly the images the local stack uses (no copy that can drift).
 *
 * Gradle runs each module's tests with the module directory as the working directory,
 * hence the "..". Expects the compose file's current layout: top-level `services:`,
 * service names indented 2 spaces, `image:` indented 4 spaces.
 */
object ComposeImages {
    private val composeFile = File("..", "docker-compose.yml")
    private val serviceLine = Regex("""^ {2}([A-Za-z0-9_-]+):\s*$""")
    private val imageLine = Regex("""^ {4}image:\s*(\S+)\s*$""")

    fun of(service: String): String {
        require(composeFile.isFile) { "docker-compose.yml not found at ${composeFile.canonicalPath}" }
        var inServices = false
        var current: String? = null
        for (line in composeFile.readLines()) {
            if (line.isBlank() || line.trimStart().startsWith("#")) continue
            if (!line[0].isWhitespace()) {
                inServices = line.trimEnd() == "services:"
                current = null
                continue
            }
            if (!inServices) continue
            serviceLine.matchEntire(line)?.let { current = it.groupValues[1] }
            imageLine.matchEntire(line)?.let { if (current == service) return it.groupValues[1] }
        }
        error("No `image:` found for service '$service' in ${composeFile.canonicalPath}")
    }
}
