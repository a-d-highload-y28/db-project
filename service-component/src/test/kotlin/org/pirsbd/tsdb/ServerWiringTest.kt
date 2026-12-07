package org.pirsbd.tsdb

import db.provider.DbInstanceProvider
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.io.TempDir
import org.pirsbd.tsdb.wal.Wal
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.ApplicationContext
import org.springframework.grpc.server.lifecycle.GrpcServerLifecycle
import org.springframework.test.annotation.DirtiesContext
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Path
import java.time.Duration
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = ["spring.grpc.server.port=0", "tsdb.replication.role=primary"],
)
@DirtiesContext
class ServerWiringTest {
    @Autowired
    private lateinit var context: ApplicationContext

    @Autowired
    private lateinit var grpcServer: GrpcServerLifecycle

    @Value("\${local.server.port}")
    private var httpPort = 0

    @Test
    fun `both listeners start and a write without an attached follower is rejected before the WAL`() = runBlocking {
        assertEquals(1, context.getBeansOfType(DbInstanceProvider::class.java).size)
        val wal = context.getBeansOfType(Wal::class.java).values.single()
        assertTrue(grpcServer.port > 0)

        HttpClient.newHttpClient().use { http ->
            val base = "http://localhost:$httpPort"
            val health = HttpRequest.newBuilder(URI.create("$base/")).timeout(Duration.ofSeconds(5)).GET().build()
            assertEquals(200, http.send(health, HttpResponse.BodyHandlers.discarding()).statusCode())

            val insert = HttpRequest.newBuilder(URI.create("$base/cpu"))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("""{"at":10,"value":1.5}"""))
                .build()
            assertEquals(503, http.send(insert, HttpResponse.BodyHandlers.discarding()).statusCode())
        }
        assertNull(wal.getAt(0L))
    }

    companion object {
        @TempDir
        private lateinit var directory: Path

        @JvmStatic
        @DynamicPropertySource
        fun databaseDirectory(registry: DynamicPropertyRegistry) {
            registry.add("tsdb.config.directory") { directory.resolve("db").toString() }
        }
    }
}
