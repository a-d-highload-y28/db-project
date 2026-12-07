package follower.client

import config.ReplicationConfig
import follower.ReplicationClientHandler
import io.grpc.ManagedChannelBuilder
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.apache.commons.logging.LogFactory
import org.pirsbd.tsdb.replication.ReplicationServiceGrpcKt
import org.pirsbd.tsdb.replication_component.contract.toDto
import org.springframework.context.SmartLifecycle
import org.springframework.stereotype.Service
import replication.coordination.FollowerNode
import java.util.concurrent.TimeUnit

@Service
@FollowerNode
class ReplicationClientManager(
    config: ReplicationConfig,
    private val handler: ReplicationClientHandler,
    private val bus: ReplicationClientBus,
) : SmartLifecycle, AutoCloseable {
    private val logger = LogFactory.getLog(javaClass)
    private val channel = ManagedChannelBuilder.forAddress(config.primaryHost, config.primaryPort)
        .usePlaintext()
        .build()
    private val stub = ReplicationServiceGrpcKt.ReplicationServiceCoroutineStub(channel)
    private var connection: Job? = null

    @Volatile
    private var running = false

    override fun isRunning(): Boolean = running

    override fun start() {
        if (running) return
        running = true
        connection = CoroutineScope(Dispatchers.Default).launch {
            try {
                stub.stream(bus.messageFlow).collect { response -> handler.handle(response.toDto()) }
                error("Primary stream closed")
            } catch (cause: Throwable) {
                if (running) logger.error("Follower replication stream stopped", cause)
            }
        }
    }

    override fun stop() {
        running = false
        connection?.cancel()
        channel.shutdownNow()
        runBlocking { connection?.join() }
        channel.awaitTermination(5, TimeUnit.SECONDS)
    }

    override fun close() = stop()
}
