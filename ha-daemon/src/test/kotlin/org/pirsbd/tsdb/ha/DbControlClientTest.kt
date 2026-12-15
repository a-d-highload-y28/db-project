package org.pirsbd.tsdb.ha

import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.runBlocking
import replication.coordination.*
import tools.jackson.module.kotlin.jacksonObjectMapper
import java.net.InetSocketAddress
import java.util.UUID
import kotlin.test.*

class DbControlClientTest {
    @Test fun `client uses pair authentication and reports ambiguous command failure without guessing sequence`(): Unit = runBlocking {
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        val boot = UUID.randomUUID().toString()
        // Cold Jackson/Kotlin class loading on mounted filesystems is fixture setup,
        // not server response latency. Keep it outside the client's real RPC deadline.
        val bytes = jacksonObjectMapper().writeValueAsBytes(
            ManagedNodeStatus(NodeMode.FENCED, boot, 7, 2, null, null, null, 0, null, "startup"))
        server.createContext("/internal/ha/status") { exchange ->
            assertEquals("test-token", exchange.requestHeaders.getFirst("X-TSDB-HA-Token"))
            exchange.sendResponseHeaders(200, bytes.size.toLong()); exchange.responseBody.use { it.write(bytes) }
        }
        server.createContext("/internal/ha/freeze") { exchange -> exchange.sendResponseHeaders(409, -1); exchange.close() }
        server.start()
        try {
            DbControlClient(settings().copy(dbHttpAddress = "http://127.0.0.1:${server.address.port}")).use { client ->
                assertEquals(7, client.status().controlSequence)
                assertFailsWith<IllegalStateException> { client.freeze(FreezeRequest(boot, 8)) }
                assertEquals(7, client.status().controlSequence)
            }
        } finally { server.stop(0) }
    }
}
