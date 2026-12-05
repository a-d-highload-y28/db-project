package primary

import follower.client.ReplicationClientBus
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.launch
import org.pirsbd.tsdb.replication.ReplicationRequest
import org.pirsbd.tsdb.replication.ReplicationResponse
import org.pirsbd.tsdb.replication.ReplicationServiceGrpcKt
import org.pirsbd.tsdb.replication_component.contract.toDto
import org.pirsbd.tsdb.replication_component.contract.toProto
import org.springframework.context.MessageSource
import org.springframework.stereotype.Component
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext

@Component
class PrimaryReplicationService(
    coroutineContext: CoroutineContext = EmptyCoroutineContext,
    val bus: PrimaryClientBus,
    val handler: PrimaryReplicationHandler
) : ReplicationServiceGrpcKt.ReplicationServiceCoroutineImplBase(coroutineContext) {
    override fun stream(requests: Flow<ReplicationRequest>): Flow<ReplicationResponse> = channelFlow {
        launch {
            requests.collect { request ->
                run {
                    val response = handler.handle(request.toDto())
                    send(response.toProto())
                }
            }
        }

        launch {
            bus.messageFlow.collect { message -> send(message) }
        }
    }
}