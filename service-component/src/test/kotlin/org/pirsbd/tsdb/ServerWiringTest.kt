package org.pirsbd.tsdb

import db.provider.DbInstanceProvider
import io.grpc.ManagedChannelBuilder
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.io.TempDir
import org.pirsbd.tsdb.api.Label
import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.replication.ReplicationServiceGrpcKt
import org.pirsbd.tsdb.replication_component.contract.ReplicationRequestDto
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto
import org.pirsbd.tsdb.replication_component.contract.WalEntryDto
import org.pirsbd.tsdb.replication_component.contract.toDto
import org.pirsbd.tsdb.replication_component.contract.toProto
import org.pirsbd.tsdb.wal.Wal
import org.pirsbd.tsdb.wal.mem.FlushEntry
import org.pirsbd.tsdb.wal.mem.SampleEntry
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
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = ["spring.grpc.server.port=0"],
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
    fun `HTTP writes and gRPC lookups use the same WAL`() = runBlocking {
        assertEquals(1, context.getBeansOfType(DbInstanceProvider::class.java).size)
        val wal = context.getBeansOfType(Wal::class.java).values.single()

        val base = "http://localhost:$httpPort"
        HttpClient.newHttpClient().use { http ->
            val health = HttpRequest.newBuilder(URI.create("$base/")).timeout(Duration.ofSeconds(5)).GET().build()
            assertEquals(200, http.send(health, HttpResponse.BodyHandlers.discarding()).statusCode())

            val insert = HttpRequest.newBuilder(URI.create("$base/cpu"))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("""{"at":10,"value":1.5}"""))
                .build()
            assertEquals(200, http.send(insert, HttpResponse.BodyHandlers.discarding()).statusCode())
        }

        val labels = listOf(Label("__name__", "cpu"))
        assertEquals(SamplePayload(listOf(SampleEntry(Labels(labels), 10L, 1.5))), wal.getAt(1L))
        wal.enqueue(FlushEntry(20L)) { _, _ -> }

        val channel = ManagedChannelBuilder.forAddress("localhost", grpcServer.port).usePlaintext().build()
        try {
            val stub = ReplicationServiceGrpcKt.ReplicationServiceCoroutineStub(channel)
                .withDeadlineAfter(5, TimeUnit.SECONDS)
            val requests = flow {
                emit(ReplicationRequestDto.Ack(0L).toProto())
                emit(ReplicationRequestDto.EntryRequest(2L).toProto())
                emit(ReplicationRequestDto.EntryRequest(1L).toProto())
                awaitCancellation()
            }
            val replies = stub.stream(requests).map { it.toDto() }.take(2).toList()
            assertEquals(
                listOf(
                    ReplicationResponseDto.Wal(2L, WalEntryDto.Flush(20L)),
                    ReplicationResponseDto.Wal(1L, WalEntryDto.Sample(listOf(WalEntryDto.SampleItem(labels, 10L, 1.5)))),
                ),
                replies,
            )
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS)
        }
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
