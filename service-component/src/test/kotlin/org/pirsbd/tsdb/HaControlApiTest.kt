package org.pirsbd.tsdb

import org.junit.jupiter.api.io.TempDir
import org.springframework.boot.builder.SpringApplicationBuilder
import tools.jackson.module.kotlin.jacksonObjectMapper
import tools.jackson.module.kotlin.readValue
import org.pirsbd.tsdb.wal.*
import replication.coordination.*
import java.net.URI
import java.net.http.*
import java.nio.file.Path
import java.time.Duration
import java.util.UUID
import kotlin.test.*

internal fun haHttp(base: String, method: String, path: String, body: String? = null, secret: String? = null): Pair<Int, String> {
    val builder = HttpRequest.newBuilder(URI("$base$path")).timeout(Duration.ofSeconds(5))
        .header("Content-Type", "application/json")
    secret?.let { builder.header("X-TSDB-HA-Token", it) }
    val request = builder.method(method, body?.let(HttpRequest.BodyPublishers::ofString) ?: HttpRequest.BodyPublishers.noBody()).build()
    return HttpClient.newHttpClient().use { client ->
        client.send(request, HttpResponse.BodyHandlers.ofString()).let { it.statusCode() to it.body() }
    }
}

class HaControlApiTest {
    @TempDir lateinit var directory: Path
    @Test fun `controls authenticate boot sequence retry and promotion while startup is fenced`() {
        SpringApplicationBuilder(TsdbServerApplication::class.java).run("--server.port=0", "--spring.grpc.server.port=0",
            "--tsdb.ha.enabled=true", "--tsdb.ha.control-token=test-secret", "--tsdb.config.directory=$directory").use { context ->
            val base = "http://localhost:${context.environment.getProperty("local.server.port")}"
            val mapper = jacksonObjectMapper()
            assertEquals(401, haHttp(base, "GET", "/internal/ha/status").first)
            assertEquals(401, haHttp(base, "GET", "/internal/ha/status", secret = "wrong").first)
            val initial: ManagedNodeStatus = mapper.readValue(haHttp(base, "GET", "/internal/ha/status", secret = "test-secret").second)
            assertEquals(NodeMode.FENCED, initial.mode)
            assertEquals(503, haHttp(base, "PUT", "/cpu", """{"at":10,"value":1}""").first)
            val freeze = FreezeRequest(initial.bootId, 1)
            val frozen: FrozenNode = mapper.readValue(haHttp(base, "POST", "/internal/ha/freeze", mapper.writeValueAsString(freeze), "test-secret").second)
            val cluster = UUID.randomUUID().toString()
            val timeline = TimelineDefinition(UUID.randomUUID().toString(), null, -1)
            val request = PromoteRequest(initial.bootId, 2, frozen.generation, cluster, timeline,
                LeadershipToken(UUID.randomUUID().toString(), timeline.id, 1, 1), 10000)
            assertEquals(409, haHttp(base, "POST", "/internal/ha/promote", mapper.writeValueAsString(request.copy(bootId = "stale")), "test-secret").first)
            val first = haHttp(base, "POST", "/internal/ha/promote", mapper.writeValueAsString(request), "test-secret")
            assertEquals(200, first.first, first.second)
            assertEquals(first, haHttp(base, "POST", "/internal/ha/promote", mapper.writeValueAsString(request), "test-secret"))
            assertEquals(409, haHttp(base, "POST", "/internal/ha/promote", mapper.writeValueAsString(request.copy(grantMillis = 5000)), "test-secret").first)
            assertEquals(200, haHttp(base, "PUT", "/cpu", """{"at":10,"value":1}""").first)
            val diverge = DivergeRequest(initial.bootId, 3, "test quarantine")
            assertEquals(200, haHttp(base, "POST", "/internal/ha/diverge", mapper.writeValueAsString(diverge), "test-secret").first)
            assertEquals(503, haHttp(base, "POST", "/cpu/query", """{"from":0,"to":20}""").first)
        }
    }
}
