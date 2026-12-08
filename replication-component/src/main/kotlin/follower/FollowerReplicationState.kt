package follower

import org.springframework.stereotype.Component
import replication.coordination.FollowerNode
import replication.coordination.ReplicaAccess
import replication.coordination.ReplicaState
import replication.coordination.ReplicaStatus
import replication.coordination.ReplicaStopReason
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

@Component
@FollowerNode
class FollowerReplicationState : ReplicaAccess {
    private val advertisedLsn = AtomicLong(-1L)
    private val lastRequestedLsn = AtomicLong(-1L)
    private val snapshot = AtomicReference(ReplicaStatus(ReplicaState.DISCONNECTED, ReplicaStopReason.CONNECTING, -1L))

    val maxLsn: Long
        get() = advertisedLsn.get()

    val appliedLsn: Long
        get() = snapshot.get().appliedLsn

    val highestRequestedLsn: Long
        get() = lastRequestedLsn.get()

    fun advanceMaxLsn(lsn: Long): Boolean = advance(advertisedLsn, lsn)

    override fun status(): ReplicaStatus = snapshot.get()

    internal fun follow(): Boolean = updateStatus { current ->
        if (current.reason != ReplicaStopReason.CONNECTING) return@updateStatus null
        current.copy(state = ReplicaState.FOLLOWING, reason = null)
    }

    internal fun disconnect(reason: ReplicaStopReason) {
        updateStatus { current ->
            if (current.state == ReplicaState.FOLLOWING || current.reason == ReplicaStopReason.CONNECTING) {
                current.copy(state = ReplicaState.DISCONNECTED, reason = reason)
            } else null
        }
    }

    fun advanceAppliedLsn(lsn: Long): Boolean = updateStatus { current ->
        if (current.reason != null && current.reason != ReplicaStopReason.CONNECTING) return@updateStatus null
        if (lsn <= current.appliedLsn) return@updateStatus null
        current.copy(appliedLsn = lsn)
    }

    internal fun advanceRequestedLsn(lsn: Long): Boolean = advance(lastRequestedLsn, lsn)

    private inline fun updateStatus(transform: (ReplicaStatus) -> ReplicaStatus?): Boolean {
        while (true) {
            val current = snapshot.get()
            val next = transform(current) ?: return false
            if (snapshot.compareAndSet(current, next)) return true
        }
    }

    private fun advance(counter: AtomicLong, lsn: Long): Boolean {
        while (true) {
            val current = counter.get()
            if (lsn <= current) return false
            if (counter.compareAndSet(current, lsn)) return true
        }
    }
}
