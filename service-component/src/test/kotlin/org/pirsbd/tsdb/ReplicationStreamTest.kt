package org.pirsbd.tsdb

import follower.ReplicationClientHandler
import follower.client.ReplicationClientManager
import io.grpc.ManagedChannelBuilder
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.io.TempDir
import org.pirsbd.tsdb.api.Label
import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.replication.ReplicationServiceGrpcKt
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.LsnNotification
import org.pirsbd.tsdb.replication_component.contract.toDto
import org.pirsbd.tsdb.wal.Wal
import org.pirsbd.tsdb.wal.mem.SampleEntry
import org.pirsbd.tsdb.wal.mem.SamplePayload
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.boot.builder.SpringApplicationBuilder
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.context.ConfigurableApplicationContext
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Primary
import org.springframework.grpc.server.lifecycle.GrpcServerLifecycle
import primary.PrimaryClientBus
import primary.PrimaryReplicationService
import replication.handlers.primary.PrimaryHandler
import replication.coordination.FollowerNode
import replication.handlers.replica.ReplicaHandler
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Path
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class ReplicationStreamTest {
    @TempDir
    private lateinit var directory: Path

    @Test
    fun `live follower ACKs before applying and rejects direct HTTP mutations`() = runBlocking {
        start("primary").use { primary ->
            start("follower", "--tsdb.replication.primary-host=localhost",
                "--tsdb.replication.primary-port=${grpcPort(primary)}").use { follower ->
                assertEquals(1, primary.getBeansOfType(PrimaryHandler::class.java).size)
                assertEquals(1, primary.getBeansOfType(PrimaryReplicationService::class.java).size)
                assertTrue(primary.getBeansOfType(ReplicaHandler::class.java).isEmpty())
                assertTrue(primary.getBeansOfType(ReplicationClientManager::class.java).isEmpty())
                assertTrue(follower.getBeansOfType(PrimaryHandler::class.java).isEmpty())
                assertTrue(follower.getBeansOfType(PrimaryReplicationService::class.java).isEmpty())
                assertTrue(follower.getBeansOfType(PrimaryClientBus::class.java).isEmpty())
                assertEquals(1, follower.getBeansOfType(ReplicationClientHandler::class.java).size)
                assertEquals(1, follower.getBeansOfType(ReplicationClientManager::class.java).size)
                HttpClient.newHttpClient().use { http ->
                    awaitFollower(primary)
                    val gate = follower.getBean(ApplyGate::class.java)
                    val followerWal = follower.getBean(Wal::class.java)
                    val primaryWal = primary.getBean(Wal::class.java)

                    assertEquals(405, request(http, follower, "PUT", "/cpu", """{"at":10,"value":1.5}""").statusCode())
                    assertEquals(405, request(http, follower, "DELETE", "/cpu", """{"from":0,"to":20}""").statusCode())
                    assertEquals(405, request(http, follower, "POST", "/debug/flush", "").statusCode())
                    assertNull(followerWal.getAt(0L))

                    val response = request(http, primary, "PUT", "/cpu", """{"at":10,"value":1.5}""")
                    assertEquals(200, response.statusCode())
                    withTimeout(5_000) { gate.received.await() }
                    assertFalse(query(http, follower).contains("\"timestamp\":10"))
                    assertNull(followerWal.getAt(0L))

                    gate.allowApply.complete(Unit)
                    withTimeout(5_000) {
                        while (!query(http, follower).contains("\"timestamp\":10")) delay(10)
                    }
                    val sample = SamplePayload(listOf(SampleEntry(Labels.of(Label("__name__", "cpu")), 10L, 1.5)))
                    assertEquals(sample, primaryWal.getAt(0L))
                    assertEquals(sample, followerWal.getAt(0L))
                    assertNull(primaryWal.getAt(1L))
                    assertNull(followerWal.getAt(1L))
                }
            }
        }
    }

    @Test
    fun `unexpected stream termination fails the pending primary write`() = runBlocking {
        start("primary").use { primary ->
            val channel = ManagedChannelBuilder.forAddress("localhost", grpcPort(primary)).usePlaintext().build()
            try {
                val stub = ReplicationServiceGrpcKt.ReplicationServiceCoroutineStub(channel)
                    .withDeadlineAfter(15, TimeUnit.SECONDS)
                val notification = CompletableDeferred<LsnNotification>()
                val stream = launch {
                    stub.stream(flow { awaitCancellation() }).collect {
                        notification.complete(it.toDto() as LsnNotification)
                    }
                }
                awaitFollower(primary)
                HttpClient.newHttpClient().use { http ->
                    val write = http.sendAsync(
                        httpRequest(primary, "PUT", "/cpu", """{"at":10,"value":1.5}"""),
                        HttpResponse.BodyHandlers.ofString(),
                    )
                    assertEquals(LsnNotification(0L), withTimeout(5_000) { notification.await() })
                    assertFalse(write.isDone)
                    stream.cancelAndJoin()
                    assertEquals(500, write.get(5, TimeUnit.SECONDS).statusCode())
                    assertTrue(query(http, primary).contains("\"timestamp\":10"))
                }
            } finally {
                channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS)
            }
        }
    }

    private fun start(role: String, vararg args: String): ConfigurableApplicationContext =
        SpringApplicationBuilder(TsdbServerApplication::class.java, TestBeans::class.java).run(
            "--server.port=0",
            "--spring.grpc.server.port=0",
            "--tsdb.config.directory=${directory.resolve(role)}",
            "--tsdb.replication.role=$role",
            *args,
        )

    private fun grpcPort(context: ConfigurableApplicationContext): Int =
        context.getBean(GrpcServerLifecycle::class.java).port

    private suspend fun awaitFollower(primary: ConfigurableApplicationContext) {
        val bus = primary.getBean(PrimaryClientBus::class.java)
        withTimeout(10_000) { while (!bus.hasFollower) delay(10) }
    }

    private fun httpRequest(context: ConfigurableApplicationContext, method: String, path: String, body: String): HttpRequest {
        val port = context.environment.getRequiredProperty("local.server.port", Int::class.javaObjectType)
        return HttpRequest.newBuilder(URI.create("http://localhost:$port$path"))
            .timeout(Duration.ofSeconds(15))
            .header("Content-Type", "application/json")
            .method(method, HttpRequest.BodyPublishers.ofString(body))
            .build()
    }

    private fun request(
        http: HttpClient,
        context: ConfigurableApplicationContext,
        method: String,
        path: String,
        body: String,
    ): HttpResponse<String> = http.send(httpRequest(context, method, path, body), HttpResponse.BodyHandlers.ofString())

    private fun query(http: HttpClient, context: ConfigurableApplicationContext): String {
        val response = request(http, context, "POST", "/cpu/query", """{"from":0,"to":20}""")
        assertEquals(200, response.statusCode())
        return response.body()
    }

    class ApplyGate {
        val received = CompletableDeferred<Unit>()
        val allowApply = CompletableDeferred<Unit>()
    }

    @TestConfiguration(proxyBeanMethods = false)
    class TestBeans {
        @Bean
        @FollowerNode
        fun applyGate(): ApplyGate = ApplyGate()

        @Bean
        @Primary
        @FollowerNode
        fun gatedReplica(@Qualifier("defaultReplicaHandler") replica: ReplicaHandler, gate: ApplyGate): ReplicaHandler {
            return ReplicaHandler {
                gate.received.complete(Unit)
                gate.allowApply.await()
                replica.apply(it)
            }
        }
    }
}
