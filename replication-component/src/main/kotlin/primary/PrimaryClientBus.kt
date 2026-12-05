package primary

import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.receiveAsFlow
import org.pirsbd.tsdb.replication.ReplicationRequest
import org.pirsbd.tsdb.replication.ReplicationResponse
import org.springframework.stereotype.Component

@Component
class PrimaryClientBus {
    private val outgoing: Channel<ReplicationResponse> =
        Channel(Channel.BUFFERED)

    val messageFlow: Flow<ReplicationResponse> =
        outgoing.receiveAsFlow()

    suspend fun send(message: ReplicationResponse) {
        outgoing.send(message)
    }
}