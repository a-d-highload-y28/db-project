package org.pirsbd.tsdb

import db.provider.DbInstanceProvider
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.io.TempDir
import org.pirsbd.tsdb.wal.Wal
import org.pirsbd.tsdb.wal.mem.SamplePayload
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
import kotlin.test.assertIs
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
    fun `both listeners start and a write without an attached follower is applied locally`() = runBlocking {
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
            assertEquals(200, http.send(insert, HttpResponse.BodyHandlers.discarding()).statusCode())

            val query = HttpRequest.newBuilder(URI.create("$base/cpu/query"))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("""{"from":0,"to":20}"""))
                .build()
            val response = http.send(query, HttpResponse.BodyHandlers.ofString())
            assertEquals(200, response.statusCode())
            assertTrue(response.body().contains("\"timestamp\":10"))
        }
        assertEquals(10L, assertIs<SamplePayload>(wal.getAt(0L)).entries.single().timeStamp)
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
