package org.pirsbd.tsdb

import org.junit.jupiter.api.io.TempDir
import org.springframework.boot.builder.SpringApplicationBuilder
import primary.PrimaryReplicationService
import follower.client.ReplicationClientManager
import org.pirsbd.tsdb.ha.HaControlService
import java.nio.file.Path
import kotlin.test.*

class StandaloneModeTest {
    @TempDir lateinit var directory: Path
    @Test fun `HA disabled ignores old roles and provides disconnected local operations`() {
        for (role in listOf("primary", "follower")) {
            SpringApplicationBuilder(TsdbServerApplication::class.java).run("--server.port=0", "--spring.grpc.server.port=0",
                "--tsdb.ha.enabled=false", "--tsdb.replication.role=$role", "--tsdb.config.directory=${directory.resolve(role)}").use { context ->
                assertTrue(context.getBeansOfType(PrimaryReplicationService::class.java).isEmpty())
                assertTrue(context.getBeansOfType(ReplicationClientManager::class.java).isEmpty())
                assertTrue(context.getBeansOfType(HaControlService::class.java).isEmpty())
                val base = "http://localhost:${context.environment.getProperty("local.server.port")}"
                assertEquals(200, haHttp(base, "PUT", "/cpu", """{"at":10,"value":1}""").first)
                assertEquals(200, haHttp(base, "POST", "/debug/flush").first)
                assertTrue(haHttp(base, "POST", "/cpu/query", """{"from":0,"to":20}""").second.contains("\"timestamp\":10"))
                assertEquals(200, haHttp(base, "DELETE", "/cpu", """{"from":0,"to":20}""").first)
                assertTrue(haHttp(base, "GET", "/replication/status").second.contains("DISCONNECTED"))
            }
        }
    }
}
