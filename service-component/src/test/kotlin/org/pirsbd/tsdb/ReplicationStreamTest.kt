package org.pirsbd.tsdb

import follower.ReplicationClientHandler
import follower.client.ReplicationClientManager
import io.grpc.ManagedChannelBuilder
import io.grpc.Server
import io.grpc.ServerBuilder
import io.grpc.Status
import io.grpc.StatusException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.FlowCollector
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.io.TempDir
import org.pirsbd.tsdb.api.Label
import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.api.impl.DefaultTSDB
import org.pirsbd.tsdb.replication.ReplicationRequest
import org.pirsbd.tsdb.replication.ReplicationResponse
import org.pirsbd.tsdb.replication.ReplicationServiceGrpcKt
import org.pirsbd.tsdb.replication_component.contract.ReplicationRequestDto.Ack
import org.pirsbd.tsdb.replication_component.contract.ReplicationRequestDto.EntryRequest
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.LsnNotification
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.SessionAccepted
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.Wal as WalResponse
import org.pirsbd.tsdb.replication_component.contract.WalEntryDto
import org.pirsbd.tsdb.replication_component.contract.toDto
import org.pirsbd.tsdb.replication_component.contract.toProto
import org.pirsbd.tsdb.wal.PersistentWal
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
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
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
                    awaitStatus(http, follower, "\"state\":\"FOLLOWING\"")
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
    fun `unexpected stream termination releases the pending write and leaves the primary writable`() = runBlocking {
        start("primary").use { primary ->
            val channel = ManagedChannelBuilder.forAddress("localhost", grpcPort(primary)).usePlaintext().build()
            try {
                val stub = ReplicationServiceGrpcKt.ReplicationServiceCoroutineStub(channel)
                    .withDeadlineAfter(15, TimeUnit.SECONDS)
                val notification = CompletableDeferred<LsnNotification>()
                val accepted = CompletableDeferred<Unit>()
                val stream = launch {
                    stub.stream(flow { awaitCancellation() }).collect {
                        when (val response = it.toDto()) {
                            SessionAccepted -> accepted.complete(Unit)
                            is LsnNotification -> {
                                assertTrue(accepted.isCompleted)
                                notification.complete(response)
                            }
                            else -> error("Unexpected replication frame: $response")
                        }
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
                    assertEquals(200, write.get(5, TimeUnit.SECONDS).statusCode())
                    assertFalse(primary.getBean(PrimaryClientBus::class.java).hasFollower)
                    assertEquals(200, request(http, primary, "PUT", "/cpu", """{"at":15,"value":2.5}""").statusCode())
                    val samples = query(http, primary)
                    assertTrue(samples.contains("\"timestamp\":10"))
                    assertTrue(samples.contains("\"timestamp\":15"))
                }
            } finally {
                channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS)
            }
        }
    }

    @Test
    fun `fresh primary confirms idle first attachment and refuses subsequent sessions`() = runBlocking {
        start("primary").use { primary ->
            withStub(primary) { stub ->
                val accepted = CompletableDeferred<Unit>()
                val stream = launch {
                    stub.stream(flow { awaitCancellation() }).collect {
                        assertEquals(SessionAccepted, it.toDto())
                        accepted.complete(Unit)
                    }
                }
                try {
                    withTimeout(5_000) { accepted.await() }
                    assertEquals(Status.Code.ALREADY_EXISTS, rejection(stub).code)
                } finally {
                    stream.cancelAndJoin()
                }
                val bus = primary.getBean(PrimaryClientBus::class.java)
                withTimeout(5_000) { while (bus.hasFollower) delay(10) }
                assertRebuildRequired(stub)
            }
            HttpClient.newHttpClient().use { http ->
                assertEquals(200, request(http, primary, "PUT", "/cpu", """{"at":10,"value":1.5}""").statusCode())
            }
        }
    }

    @Test
    fun `primary replays samples and exposes their WAL entries after restart`() = runBlocking {
        HttpClient.newHttpClient().use { http ->
            start("primary").use { primary ->
                assertEquals(200, request(http, primary, "PUT", "/cpu", """{"at":10,"value":1.5}""").statusCode())
                withStub(primary) { assertRebuildRequired(it) }
                assertEquals(200, request(http, primary, "PUT", "/cpu", """{"at":11,"value":1.5}""").statusCode())
                assertEquals(200, request(http, primary, "POST", "/debug/flush", "").statusCode())
            }
            start("primary").use { primary ->
                val recovered = assertIs<SamplePayload>(primary.getBean(Wal::class.java).getAt(0L))
                assertEquals(10L, recovered.entries.single().timeStamp)
                assertTrue(query(http, primary).contains("\"timestamp\":10"))
                withStub(primary) { stub ->
                    val replayed = stub.stream(flow {
                        emit(EntryRequest(0L).toProto())
                        awaitCancellation()
                    }).map { it.toDto() }.first { it != SessionAccepted }
                    assertEquals(
                        WalResponse(0L, WalEntryDto.Sample(listOf(
                            WalEntryDto.SampleItem(listOf(Label("__name__", "cpu")), 10L, 1.5),
                        ))),
                        replayed,
                    )
                }
            }
        }
    }

    @Test
    fun `data routes close with a buffered WAL response behind suspended replay`() = runBlocking {
        val allowAcceptance = CompletableDeferred<Unit>()
        val loseTransport = CompletableDeferred<Unit>()
        val upstream = scriptedPrimary {
            allowAcceptance.await()
            emit(SessionAccepted.toProto())
            emit(LsnNotification(1L).toProto())
            emit(WalResponse(0L, WalEntryDto.Flush(1L)).toProto())
            loseTransport.await()
            emit(WalResponse(1L, WalEntryDto.Flush(2L)).toProto())
        }
        try {
            start("follower", "--tsdb.replication.primary-host=localhost",
                "--tsdb.replication.primary-port=${upstream.port}").use { follower ->
                HttpClient.newHttpClient().use { http ->
                    awaitStatus(http, follower, "\"reason\":\"CONNECTING\"")
                    assertFollowerRoutes(http, follower, reads = 503, mutations = 503)

                    allowAcceptance.complete(Unit)
                    withTimeout(5_000) { follower.getBean(ApplyGate::class.java).received.await() }
                    awaitStatus(http, follower, "\"state\":\"FOLLOWING\"")
                    assertFollowerRoutes(http, follower, reads = 200, mutations = 405)

                    loseTransport.complete(Unit)
                    awaitStatus(http, follower, "\"reason\":\"TRANSPORT_LOST\"")
                    assertFollowerRoutes(http, follower, reads = 503, mutations = 503)
                    assertFalse(follower.getBean(ApplyGate::class.java).allowApply.isCompleted)
                }
            }
        } finally {
            upstream.shutdownNow().awaitTermination(5, TimeUnit.SECONDS)
        }
    }

    @Test
    fun `recovered follower WAL cannot be resumed without a proven source history`() = runBlocking {
        val calls = AtomicInteger()
        val upstream = scriptedPrimary {
            calls.incrementAndGet()
            emit(SessionAccepted.toProto())
            awaitCancellation()
        }
        try {
            val followerDirectory = directory.resolve("follower")
            DefaultTSDB(followerDirectory, wal = PersistentWal(followerDirectory)).use { db ->
                db.appender().use {
                    it.add(Labels.of(Label("__name__", "cpu")), 10L, 1.5)
                    it.commit()
                }
            }
            start("follower", "--tsdb.replication.primary-host=localhost",
                "--tsdb.replication.primary-port=${upstream.port}").use { follower ->
                HttpClient.newHttpClient().use { http ->
                    awaitStatus(http, follower, "\"reason\":\"REBUILD_REQUIRED\"")
                    assertFollowerRoutes(http, follower, reads = 503, mutations = 503)
                    assertEquals(0, calls.get())
                }
            }
        } finally {
            upstream.shutdownNow().awaitTermination(5, TimeUnit.SECONDS)
        }
    }

    @Test
    fun `failed replay closes follower access at the last successful LSN and leaves primary writable`() = runBlocking {
        start("primary").use { primary ->
            start("follower", "--tsdb.replication.primary-host=localhost",
                "--tsdb.replication.primary-port=${grpcPort(primary)}").use { follower ->
                HttpClient.newHttpClient().use { http ->
                    val gate = follower.getBean(ApplyGate::class.java)
                    gate.failOnCall = 1
                    gate.allowApply.complete(Unit)
                    awaitStatus(http, follower, "\"state\":\"FOLLOWING\"")

                    assertEquals(200, request(http, primary, "PUT", "/cpu", """{"at":10,"value":1.5}""").statusCode())
                    awaitStatus(http, follower, "\"appliedLsn\":0")
                    assertEquals(200, request(http, primary, "PUT", "/cpu", """{"at":11,"value":2.5}""").statusCode())

                    awaitStatus(http, follower, "\"state\":\"DISCONNECTED\"", "\"reason\":\"APPLY_FAILED\"", "\"appliedLsn\":0")
                    assertFollowerRoutes(http, follower, reads = 503, mutations = 503)
                    val bus = primary.getBean(PrimaryClientBus::class.java)
                    withTimeout(5_000) { while (bus.hasFollower) delay(10) }
                    assertEquals(200, request(http, primary, "PUT", "/cpu", """{"at":12,"value":3.5}""").statusCode())
                    assertTrue(query(http, primary).contains("\"timestamp\":12"))
                    assertFalse(bus.hasFollower)
                    assertEquals(2, gate.calls.get())
                }
            }
        }
    }

    @Test
    fun `a missing required upstream entry means the follower must be rebuilt`() = runBlocking {
        val removeEntry = CompletableDeferred<Unit>()
        val upstream = scriptedPrimary { requests ->
            emit(SessionAccepted.toProto())
            removeEntry.await()
            emit(LsnNotification(0L).toProto())
            requests.first { it.toDto() == EntryRequest(0L) }
            throw Status.NOT_FOUND.withDescription("No WAL entry at LSN 0").asException()
        }
        try {
            start("follower", "--tsdb.replication.primary-host=localhost",
                "--tsdb.replication.primary-port=${upstream.port}").use { follower ->
                HttpClient.newHttpClient().use { http ->
                    awaitStatus(http, follower, "\"state\":\"FOLLOWING\"")
                    removeEntry.complete(Unit)
                    awaitStatus(http, follower, "\"reason\":\"REBUILD_REQUIRED\"", "\"appliedLsn\":-1")
                    assertFollowerRoutes(http, follower, reads = 503, mutations = 503)
                }
            }
        } finally {
            upstream.shutdownNow().awaitTermination(5, TimeUnit.SECONDS)
        }
    }

    @Test
    fun `a connected session keeps a write pending until a late ACK arrives`() = runBlocking {
        start("primary").use { primary ->
            withStub(primary) { stub ->
                val requests = Channel<ReplicationRequest>(1)
                val accepted = CompletableDeferred<Unit>()
                val notification = CompletableDeferred<Long>()
                val stream = launch {
                    stub.withDeadlineAfter(15, TimeUnit.SECONDS).stream(requests.receiveAsFlow()).collect {
                        when (val message = it.toDto()) {
                            SessionAccepted -> accepted.complete(Unit)
                            is LsnNotification -> notification.complete(message.maxLsn)
                            else -> error("Unexpected replication frame: $message")
                        }
                    }
                }
                try {
                    withTimeout(5_000) { accepted.await() }
                    HttpClient.newHttpClient().use { http ->
                        val write = http.sendAsync(
                            httpRequest(primary, "PUT", "/cpu", """{"at":10,"value":1.5}"""),
                            HttpResponse.BodyHandlers.ofString(),
                        )
                        assertEquals(0L, withTimeout(5_000) { notification.await() })
                        assertTrue(query(http, primary).contains("\"timestamp\":10"))
                        assertFalse(write.isDone)
                        assertTrue(primary.getBean(PrimaryClientBus::class.java).hasFollower)
                        requests.send(Ack(0L).toProto())
                        assertEquals(200, withContext(Dispatchers.IO) { write.get(5, TimeUnit.SECONDS).statusCode() })
                    }
                    requests.close()
                    withTimeout(5_000) { stream.join() }
                    assertFalse(primary.getBean(PrimaryClientBus::class.java).hasFollower)
                } finally {
                    requests.cancel()
                    stream.cancelAndJoin()
                }
            }
        }
    }

    @Test
    fun `deliberate follower shutdown detaches the session`() = runBlocking {
        start("primary").use { primary ->
            start("follower", "--tsdb.replication.primary-host=localhost",
                "--tsdb.replication.primary-port=${grpcPort(primary)}").use { follower ->
                HttpClient.newHttpClient().use { http ->
                    awaitStatus(http, follower, "\"state\":\"FOLLOWING\"")
                    val manager = follower.getBean(ReplicationClientManager::class.java)
                    manager.stop()
                    awaitStatus(http, follower, "\"reason\":\"STOPPED\"")
                    assertFalse(manager.isRunning)
                    val bus = primary.getBean(PrimaryClientBus::class.java)
                    withTimeout(5_000) { while (bus.hasFollower) delay(10) }
                    assertEquals(200, request(http, primary, "PUT", "/cpu", """{"at":10,"value":1.5}""").statusCode())
                    assertFollowerRoutes(http, follower, reads = 503, mutations = 503)
                }
            }
        }
    }

    private fun scriptedPrimary(
        responses: suspend FlowCollector<ReplicationResponse>.(Flow<ReplicationRequest>) -> Unit,
    ): Server =
        ServerBuilder.forPort(0).addService(object : ReplicationServiceGrpcKt.ReplicationServiceCoroutineImplBase() {
            override fun stream(requests: Flow<ReplicationRequest>): Flow<ReplicationResponse> = flow { responses(requests) }
        }).build().start()

    private suspend fun awaitStatus(
        http: HttpClient,
        follower: ConfigurableApplicationContext,
        vararg fields: String,
    ): String = withTimeout(5_000) {
        var response = request(http, follower, "GET", "/replication/status", "")
        assertEquals(200, response.statusCode())
        while (!fields.all { response.body().contains(it) }) {
            delay(10)
            response = request(http, follower, "GET", "/replication/status", "")
            assertEquals(200, response.statusCode())
        }
        response.body()
    }

    private fun assertFollowerRoutes(
        http: HttpClient,
        follower: ConfigurableApplicationContext,
        reads: Int,
        mutations: Int,
    ) {
        assertEquals(reads, request(http, follower, "POST", "/cpu/query", """{"from":0,"to":20}""").statusCode())
        assertEquals(mutations, request(http, follower, "PUT", "/cpu", """{"at":10,"value":1.5}""").statusCode())
        assertEquals(mutations, request(http, follower, "DELETE", "/cpu", """{"from":0,"to":20}""").statusCode())
        assertEquals(mutations, request(http, follower, "POST", "/debug/flush", "").statusCode())
    }

    private suspend fun withStub(
        primary: ConfigurableApplicationContext,
        checkStream: suspend (ReplicationServiceGrpcKt.ReplicationServiceCoroutineStub) -> Unit,
    ) {
        val channel = ManagedChannelBuilder.forAddress("localhost", grpcPort(primary)).usePlaintext().build()
        try {
            checkStream(ReplicationServiceGrpcKt.ReplicationServiceCoroutineStub(channel).withDeadlineAfter(6, TimeUnit.SECONDS))
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS)
        }
    }

    private suspend fun rejection(stub: ReplicationServiceGrpcKt.ReplicationServiceCoroutineStub): Status =
        assertFailsWith<StatusException> { stub.stream(flow { awaitCancellation() }).first() }.status

    private suspend fun assertRebuildRequired(stub: ReplicationServiceGrpcKt.ReplicationServiceCoroutineStub) {
        val status = rejection(stub)
        assertEquals(Status.Code.FAILED_PRECONDITION, status.code)
        assertEquals("REBUILD_REQUIRED", status.description)
    }

    private fun start(role: String, vararg args: String): ConfigurableApplicationContext =
        SpringApplicationBuilder(TsdbServerApplication::class.java, LegacyTransportTestConfiguration::class.java, TestBeans::class.java).run(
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
        val calls = AtomicInteger()
        @Volatile
        var failOnCall = -1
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
                val call = gate.calls.getAndIncrement()
                gate.received.complete(Unit)
                gate.allowApply.await()
                check(call != gate.failOnCall) { "Injected replica apply failure" }
                replica.apply(it)
            }
        }
    }
}
