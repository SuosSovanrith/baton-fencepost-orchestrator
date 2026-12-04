package dev.baton.core

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldNotBeBlank
import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import java.sql.Connection
import java.sql.DriverManager

/**
 * Proves Testcontainers 2 can run the same TimescaleDB image as docker-compose.yml
 * and that the timescaledb extension is usable. One container is shared by every test in this spec.
 */
class TimescaleDbSmokeTest : FunSpec({
    val image = DockerImageName.parse(ComposeImages.of("postgres"))
        .asCompatibleSubstituteFor("postgres")
    val timescale = PostgreSQLContainer(image)

    beforeSpec { timescale.start() }
    afterSpec { timescale.stop() }

    fun <T> withConnection(block: (Connection) -> T): T =
        DriverManager.getConnection(timescale.jdbcUrl, timescale.username, timescale.password).use(block)

    test("SELECT 1 over JDBC") {
        withConnection { conn ->
            conn.createStatement().use { st ->
                st.executeQuery("SELECT 1").use { rs ->
                    rs.next() shouldBe true
                    rs.getInt(1) shouldBe 1
                }
            }
        }
    }

    test("CREATE EXTENSION timescaledb succeeds and the extension is registered") {
        withConnection { conn ->
            conn.createStatement().use { it.execute("CREATE EXTENSION IF NOT EXISTS timescaledb") }
            conn.createStatement().use { st ->
                st.executeQuery("SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'").use { rs ->
                    rs.next() shouldBe true
                    rs.getString(1).shouldNotBeBlank()
                }
            }
        }
    }
})
