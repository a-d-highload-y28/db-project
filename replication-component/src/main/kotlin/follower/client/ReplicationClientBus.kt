package follower.client

import follower.ReplicationRequestSender
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.receiveAsFlow
import org.pirsbd.tsdb.replication.ReplicationRequest
import org.pirsbd.tsdb.replication_component.contract.ReplicationRequestDto
import org.pirsbd.tsdb.replication_component.contract.toProto
import org.springframework.stereotype.Component
import replication.coordination.FollowerNode

@Component
@FollowerNode
class ReplicationClientBus : ReplicationRequestSender {
    private val outgoing: Channel<ReplicationRequest> =
        Channel(Channel.BUFFERED)

    val messageFlow: Flow<ReplicationRequest> =
        outgoing.receiveAsFlow()

    override suspend fun send(request: ReplicationRequestDto) {
        outgoing.send(request.toProto())
    }
}
