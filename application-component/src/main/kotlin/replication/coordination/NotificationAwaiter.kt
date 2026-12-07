package replication.coordination

import kotlinx.coroutines.CompletableDeferred
import org.springframework.stereotype.Component
import java.util.concurrent.atomic.AtomicReference

@Component
@PrimaryNode
class NotificationAwaiter {
    private class Pending(val lsn: Long, val ack: CompletableDeferred<Unit>)

    private val pending = AtomicReference<Pending?>()

    suspend fun notifyAndWait(lsn: Long, publish: suspend (Long) -> Unit) {
        val notification = Pending(lsn, CompletableDeferred())
        check(pending.compareAndSet(null, notification)) { "Another notification is already awaiting ACK" }
        try {
            publish(lsn)
            notification.ack.await()
        } finally {
            pending.compareAndSet(notification, null)
        }
    }

    fun onAck(lsn: Long) {
        val notification = checkNotNull(pending.get()) { "Unexpected ACK at LSN $lsn" }
        check(lsn == notification.lsn) { "Expected ACK at LSN ${notification.lsn}, received $lsn" }
        check(notification.ack.complete(Unit)) { "Duplicate ACK at LSN $lsn" }
    }

    fun failPending(cause: Throwable) {
        pending.get()?.ack?.completeExceptionally(cause)
    }
}
