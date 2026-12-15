package primary

import kotlinx.coroutines.CompletableDeferred

internal enum class NotificationResult { ACKED, DETACHED }

internal class NotificationAwaiter {
    private class Pending(val lsn: Long, val result: CompletableDeferred<NotificationResult>)

    private val lock = Any()
    private var detached = false
    private var pending: Pending? = null

    suspend fun notifyAndWait(lsn: Long, publish: () -> Unit): NotificationResult {
        val notification = synchronized(lock) {
            if (detached) return NotificationResult.DETACHED
            check(pending == null) { "Another notification is already awaiting ACK" }
            Pending(lsn, CompletableDeferred()).also { pending = it }
        }
        try {
            publish()
            return notification.result.await()
        } finally {
            synchronized(lock) {
                if (pending === notification) pending = null
            }
        }
    }

    fun onAck(lsn: Long) {
        val notification = synchronized(lock) {
            if (detached) return
            val current = checkNotNull(pending) { "Unexpected ACK at LSN $lsn" }
            check(lsn == current.lsn) { "Expected ACK at LSN ${current.lsn}, received $lsn" }
            pending = null
            current
        }
        notification.result.complete(NotificationResult.ACKED)
    }

    fun detach() {
        val notification = synchronized(lock) {
            detached = true
            pending.also { pending = null }
        }
        notification?.result?.complete(NotificationResult.DETACHED)
    }
}
