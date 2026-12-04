    package dev.baton.core

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import org.testcontainers.containers.GenericContainer
import org.testcontainers.utility.DockerImageName
import redis.clients.jedis.Jedis

/** Concrete subtype so Kotlin can satisfy GenericContainer's self-referential type parameter. */
private class RedisContainer(image: DockerImageName) : GenericContainer<RedisContainer>(image)

/**
 * Proves Testcontainers 2 can run the same Redis image as docker-compose.yml
 * and that a SET/GET round trip works. One container is shared by every test in this spec.
 */
class RedisSmokeTest : FunSpec({
    val redis = RedisContainer(DockerImageName.parse(ComposeImages.of("redis")))
        .withExposedPorts(6379)

    beforeSpec { redis.start() }
    afterSpec { redis.stop() }

    test("SET/GET round trip") {
        Jedis(redis.host, redis.getMappedPort(6379)).use { jedis ->
            jedis.set("baton:smoke", "ok") shouldBe "OK"
            jedis.get("baton:smoke") shouldBe "ok"
        }
    }
})
