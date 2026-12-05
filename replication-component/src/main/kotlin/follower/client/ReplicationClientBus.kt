package follower.client

import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.receiveAsFlow
import org.pirsbd.tsdb.replication.ReplicationRequest
import org.springframework.stereotype.Component

@Component
class ReplicationClientBus {
    private val outgoing: Channel<ReplicationRequest> =
        Channel(Channel.BUFFERED)

    val messageFlow: Flow<ReplicationRequest> =
        outgoing.receiveAsFlow()

    suspend fun send(message: ReplicationRequest) {
        outgoing.send(message)
    }
}