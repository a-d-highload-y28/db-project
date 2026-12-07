package primary

import kotlinx.coroutines.channels.Channel
import org.apache.commons.logging.LogFactory
import org.pirsbd.tsdb.replication.ReplicationResponse
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.LsnNotification
import org.pirsbd.tsdb.replication_component.contract.toProto
import org.springframework.stereotype.Component
import replication.coordination.PrimaryNode
import replication.coordination.PrimaryNotificationSender
import java.util.concurrent.atomic.AtomicReference

@Component
@PrimaryNode
class PrimaryClientBus : PrimaryNotificationSender {
    private val logger = LogFactory.getLog(javaClass)
    private val follower = AtomicReference<Channel<ReplicationResponse>?>()

    val hasFollower: Boolean
        get() = follower.get() != null

    internal fun attach(): Channel<ReplicationResponse>? {
        val stream = Channel<ReplicationResponse>(Channel.BUFFERED)
        if (!follower.compareAndSet(null, stream)) return null
        logger.info("follower stream attached")
        return stream
    }

    internal fun detach(stream: Channel<ReplicationResponse>) {
        follower.compareAndSet(stream, null)
        stream.close()
    }

    override suspend fun send(notification: LsnNotification) {
        val stream = checkNotNull(follower.get()) { "No follower stream is attached" }
        stream.send(notification.toProto())
    }
}
