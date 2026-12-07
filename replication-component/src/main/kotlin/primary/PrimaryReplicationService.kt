package primary

import io.grpc.Status
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.launch
import org.pirsbd.tsdb.replication.ReplicationRequest
import org.pirsbd.tsdb.replication.ReplicationResponse
import org.pirsbd.tsdb.replication.ReplicationServiceGrpcKt
import org.pirsbd.tsdb.replication_component.contract.toDto
import org.pirsbd.tsdb.replication_component.contract.toProto
import org.springframework.context.ApplicationListener
import org.springframework.context.event.ContextClosedEvent
import org.springframework.stereotype.Service
import replication.coordination.NotificationAwaiter
import replication.coordination.PrimaryNode

@Service
@PrimaryNode
class PrimaryReplicationService(
    private val bus: PrimaryClientBus,
    private val handler: PrimaryReplicationHandler,
    private val awaiter: NotificationAwaiter,
) : ReplicationServiceGrpcKt.ReplicationServiceCoroutineImplBase(), ApplicationListener<ContextClosedEvent> {
    @Volatile
    private var stopping = false

    override fun onApplicationEvent(event: ContextClosedEvent) {
        stopping = true
    }

    override fun stream(requests: Flow<ReplicationRequest>): Flow<ReplicationResponse> = channelFlow {
        val stream = bus.attach()
            ?: throw Status.ALREADY_EXISTS.withDescription("A follower is already attached").asException()

        val notifications = launch {
            for (message in stream) send(message)
        }
        try {
            requests.collect { request ->
                handler.handle(request.toDto())?.let { response -> send(response.toProto()) }
            }

            error("Follower stream closed")
        } catch (cause: Throwable) {
            bus.detach(stream)

            if (!stopping) {
                awaiter.failPending(IllegalStateException("Follower stream disconnected before ACK", cause))
            }

            throw cause
        } finally {
            notifications.cancel()
        }
    }
}
