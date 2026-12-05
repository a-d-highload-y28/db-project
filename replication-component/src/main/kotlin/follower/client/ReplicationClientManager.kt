package follower.client

import config.ReplicationConfig
import follower.ReplicationClientHandler
import io.grpc.ManagedChannel
import io.grpc.ManagedChannelBuilder
import jakarta.annotation.PostConstruct
import jdk.internal.net.http.common.Log.channel
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import org.pirsbd.tsdb.replication.ReplicationServiceGrpcKt
import org.pirsbd.tsdb.replication_component.contract.toDto
import org.springframework.stereotype.Component
import java.util.concurrent.TimeUnit

@Component
class ReplicationClientManager(
    val config: ReplicationConfig,
    val handler: ReplicationClientHandler,
    val bus: ReplicationClientBus
): AutoCloseable {

    private val stub: ReplicationServiceGrpcKt.ReplicationServiceCoroutineStub

    private val coroutineScope = CoroutineScope(
        SupervisorJob() + Dispatchers.Default
    )
    private lateinit var connectionJob: Job
    private val channel: ManagedChannel


    @PostConstruct
    suspend fun handshake() {
        connectionJob = coroutineScope.launch {
            stub.stream(bus.messageFlow)
                .collect { response -> handler.handle(response.toDto()) }
        }
    }

    override fun close() {
        coroutineScope.cancel()

        if (!channel.shutdown().awaitTermination(30, TimeUnit.SECONDS))
            channel.shutdownNow()
    }

    init {
        val builder = ManagedChannelBuilder.forAddress(config.masterHost, config.masterPort)

        channel = builder.build()
        stub = ReplicationServiceGrpcKt.ReplicationServiceCoroutineStub(channel)
    }
}