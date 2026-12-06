package primary

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.launch
import org.pirsbd.tsdb.replication.ReplicationRequest
import org.pirsbd.tsdb.replication.ReplicationResponse
import org.pirsbd.tsdb.replication.ReplicationServiceGrpcKt
import org.pirsbd.tsdb.replication_component.contract.toDto
import org.pirsbd.tsdb.replication_component.contract.toProto
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext

class PrimaryReplicationService(
    coroutineContext: CoroutineContext = EmptyCoroutineContext,
    val bus: PrimaryClientBus,
    val handler: PrimaryReplicationHandler
) : ReplicationServiceGrpcKt.ReplicationServiceCoroutineImplBase(coroutineContext) {
    override fun stream(requests: Flow<ReplicationRequest>): Flow<ReplicationResponse> = channelFlow {
        launch {
            requests.collect { request ->
                handler.handle(request.toDto())?.let { response ->
                    send(response.toProto())
                }
            }
        }

        launch {
            bus.messageFlow.collect { message -> send(message) }
        }
    }
}
