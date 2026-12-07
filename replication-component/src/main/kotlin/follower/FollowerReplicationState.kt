package follower

import org.springframework.stereotype.Component
import replication.coordination.FollowerNode
import java.util.concurrent.atomic.AtomicLong

@Component
@FollowerNode
class FollowerReplicationState {
    private val advertisedLsn = AtomicLong(-1L)
    private val lastAppliedLsn = AtomicLong(-1L)
    private val lastRequestedLsn = AtomicLong(-1L)

    val maxLsn: Long
        get() = advertisedLsn.get()

    val appliedLsn: Long
        get() = lastAppliedLsn.get()

    val highestRequestedLsn: Long
        get() = lastRequestedLsn.get()

    fun advanceMaxLsn(lsn: Long): Boolean = advance(advertisedLsn, lsn)

    fun advanceAppliedLsn(lsn: Long): Boolean = advance(lastAppliedLsn, lsn)

    internal fun advanceRequestedLsn(lsn: Long): Boolean = advance(lastRequestedLsn, lsn)

    private fun advance(counter: AtomicLong, lsn: Long): Boolean {
        while (true) {
            val current = counter.get()
            if (lsn <= current) return false
            if (counter.compareAndSet(current, lsn)) return true
        }
    }
}
