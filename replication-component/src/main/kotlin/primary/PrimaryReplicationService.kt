package primary

import io.grpc.Status
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.launch
import org.pirsbd.tsdb.replication.ReplicationRequest
import org.pirsbd.tsdb.replication.ReplicationResponse
import org.pirsbd.tsdb.replication.ReplicationServiceGrpcKt
import org.pirsbd.tsdb.replication_component.contract.ReplicationRequestDto
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.SessionAccepted
import org.pirsbd.tsdb.replication_component.contract.toDto
import org.pirsbd.tsdb.replication_component.contract.toProto
import org.springframework.stereotype.Service
import replication.coordination.PrimaryNode

@Service
@PrimaryNode
class PrimaryReplicationService(
    private val bus: PrimaryClientBus? = null,
    private val handler: PrimaryReplicationHandler? = null,
    private val managed: coordination.ManagedReplicationLifecycle? = null,
) : ReplicationServiceGrpcKt.ReplicationServiceCoroutineImplBase() {
    override fun stream(requests: Flow<ReplicationRequest>): Flow<ReplicationResponse> =
        managed?.stream(requests) ?: legacyStream(requests)
    private fun legacyStream(requests: Flow<ReplicationRequest>): Flow<ReplicationResponse> = channelFlow {
        val bus = checkNotNull(bus)
        val handler = checkNotNull(handler)
        val session = bus.attach()
        try {
            // A concurrent write may already have queued a notification for this session.
            send(SessionAccepted.toProto())
            val notifications = launch {
                for (notification in session.notifications) send(notification.toProto())
            }
            requests.collect { request ->
                when (val message = request.toDto()) {
                    is ReplicationRequestDto.EntryRequest -> send(handler.handle(message).toProto())
                    is ReplicationRequestDto.Ack -> try {
                        session.onAck(message.ackedLsn)
                    } catch (failure: IllegalStateException) {
                        throw Status.INVALID_ARGUMENT.withDescription(failure.message).withCause(failure).asException()
                    }
                    else ->
                        throw Status.INVALID_ARGUMENT.withDescription("Unspecified replication request").asException()
                }
            }
            notifications.cancel()
        } finally {
            bus.detach(session)
        }
    }
}
