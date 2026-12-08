package primary

import io.grpc.Status
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ReceiveChannel
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.LsnNotification
import org.springframework.stereotype.Component
import replication.coordination.PostApplyHook
import replication.coordination.PrimaryNode

@Component
@PrimaryNode
class PrimaryClientBus : PostApplyHook {
    private sealed interface Mode {
        data class Standalone(val canAttach: Boolean) : Mode
        data class Replicating(val session: PrimarySession) : Mode
    }

    private val lock = Any()
    private var mode: Mode = Mode.Standalone(canAttach = true)

    val hasFollower: Boolean
        get() = synchronized(lock) { mode is Mode.Replicating }

    internal fun attach(): PrimarySession = synchronized(lock) {
        when (val current = mode) {
            is Mode.Replicating ->
                throw Status.ALREADY_EXISTS.withDescription("A follower is already attached").asException()
            is Mode.Standalone -> {
                if (!current.canAttach) {
                    throw Status.FAILED_PRECONDITION.withDescription("REBUILD_REQUIRED").asException()
                }
                PrimarySession().also { mode = Mode.Replicating(it) }
            }
        }
    }

    internal fun detach(session: PrimarySession) {
        synchronized(lock) {
            if ((mode as? Mode.Replicating)?.session !== session) return
            mode = Mode.Standalone(canAttach = false)
        }
        session.detach()
    }

    override suspend fun afterApply(lsn: Long) {
        val session = synchronized(lock) {
            when (val current = mode) {
                is Mode.Replicating -> current.session
                is Mode.Standalone -> {
                    if (current.canAttach) mode = Mode.Standalone(canAttach = false)
                    null
                }
            }
        }
        session?.notifyAndWait(lsn)
    }
}

internal class PrimarySession {
    // Each announcement covers all earlier LSNs, so only the newest needs to stay queued.
    private val outgoing = Channel<LsnNotification>(Channel.CONFLATED)
    private val awaiter = NotificationAwaiter()

    val notifications: ReceiveChannel<LsnNotification>
        get() = outgoing

    suspend fun notifyAndWait(lsn: Long) = awaiter.notifyAndWait(lsn) {
        // If the channel is closed, detach has already released the waiter.
        outgoing.trySend(LsnNotification(lsn))
    }

    fun onAck(lsn: Long) = awaiter.onAck(lsn)

    fun detach() {
        awaiter.detach()
        outgoing.close()
    }
}
