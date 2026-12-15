package org.pirsbd.tsdb

import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.io.TempDir
import org.springframework.boot.builder.SpringApplicationBuilder
import org.springframework.context.ConfigurableApplicationContext
import org.springframework.grpc.server.lifecycle.GrpcServerLifecycle
import primary.PrimaryClientBus
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Path
import java.time.Duration
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class ReplicationKeepaliveTest {
    @TempDir
    private lateinit var directory: Path

    @Test
    fun `both sides detect a silent break on the idle replication stream`() = runBlocking {
        start("primary").use { primary ->
            val grpcPort = primary.getBean(GrpcServerLifecycle::class.java).port
            TcpForwarder(grpcPort).use { forwarder ->
                start("follower", "--tsdb.replication.primary-host=127.0.0.1",
                    "--tsdb.replication.primary-port=${forwarder.port}",
                    "--tsdb.replication.startup.initial-backoff=100ms").use { follower ->
                    HttpClient.newHttpClient().use { http ->
                        awaitCondition {
                            request(http, follower, "GET", "/replication/status").body().contains("\"state\":\"FOLLOWING\"")
                        }
                        assertEquals(200, request(http, primary, "PUT", "/cpu", """{"at":10,"value":1.5}""").statusCode())
                        awaitCondition {
                            request(http, follower, "POST", "/cpu/query", """{"from":0,"to":30}""")
                                .body().contains("\"timestamp\":10")
                        }
                        assertEquals(1, forwarder.connections.get())

                        val bus = primary.getBean(PrimaryClientBus::class.java)
                        forwarder.dropTraffic = true
                        awaitCondition(timeoutMillis = 30_000) {
                            val status = request(http, follower, "GET", "/replication/status")
                            !bus.hasFollower && status.statusCode() == 200 &&
                                status.body().contains("\"reason\":\"TRANSPORT_LOST\"")
                        }
                        assertEquals(503, request(http, follower, "POST", "/cpu/query", """{"from":0,"to":30}""").statusCode())
                        assertEquals(200, request(http, primary, "PUT", "/cpu", """{"at":20,"value":2.5}""").statusCode())
                        val samples = request(http, primary, "POST", "/cpu/query", """{"from":0,"to":30}""")
                        assertEquals(200, samples.statusCode())
                        assertTrue(samples.body().contains("\"timestamp\":20"))

                        forwarder.dropTraffic = false
                        delay(500) // Observe longer than the configured startup retry backoff.
                        assertEquals(1, forwarder.connections.get())
                    }
                }
            }
        }
    }

    private fun start(role: String, vararg args: String): ConfigurableApplicationContext =
        SpringApplicationBuilder(TsdbServerApplication::class.java, LegacyTransportTestConfiguration::class.java).run(
            "--server.port=0",
            "--spring.grpc.server.port=0",
            "--tsdb.config.directory=${directory.resolve(role)}",
            "--tsdb.replication.role=$role",
            "--tsdb.replication.keepalive.interval=10s",
            "--tsdb.replication.keepalive.timeout=2s",
            *args,
        )

    private suspend fun awaitCondition(timeoutMillis: Long = 5_000, matches: () -> Boolean) {
        withTimeout(timeoutMillis) {
            while (!matches()) delay(100)
        }
    }

    private fun request(
        http: HttpClient,
        node: ConfigurableApplicationContext,
        method: String,
        path: String,
        body: String = "",
    ): HttpResponse<String> {
        val port = node.environment.getRequiredProperty("local.server.port", Int::class.javaObjectType)
        val request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:$port$path"))
            .timeout(Duration.ofSeconds(5))
            .header("Content-Type", "application/json")
            .method(method, HttpRequest.BodyPublishers.ofString(body))
            .build()
        return http.send(request, HttpResponse.BodyHandlers.ofString())
    }

    private class TcpForwarder(private val targetPort: Int) : AutoCloseable {
        private val loopback = InetAddress.getByName("127.0.0.1")
        private val listener = ServerSocket(0, 8, loopback)
        private val workers = Executors.newVirtualThreadPerTaskExecutor()
        private val sockets = ConcurrentLinkedQueue<Socket>()

        val port: Int get() = listener.localPort
        val connections = AtomicInteger()

        @Volatile
        var dropTraffic = false

        init {
            workers.execute {
                try {
                    while (!listener.isClosed) {
                        val follower = listener.accept()
                        sockets.add(follower)
                        val primary = Socket(loopback, targetPort)
                        sockets.add(primary)
                        connections.incrementAndGet()
                        workers.execute { forward(follower, primary) }
                        workers.execute { forward(primary, follower) }
                    }
                } catch (closure: SocketException) {
                    if (!listener.isClosed) throw closure
                }
            }
        }

        private fun forward(from: Socket, to: Socket) {
            val bytes = ByteArray(8_192)
            try {
                val input = from.getInputStream()
                val output = to.getOutputStream()
                while (true) {
                    val count = input.read(bytes)
                    if (count < 0) return
                    if (!dropTraffic) output.write(bytes, 0, count)
                }
            } catch (_: SocketException) {
                // Each endpoint detects closure independently; do not mirror the FIN/RST.
            }
        }

        override fun close() {
            listener.close()
            workers.shutdownNow()
            sockets.forEach(Socket::close)
            workers.awaitTermination(5, TimeUnit.SECONDS)
        }
    }
}
