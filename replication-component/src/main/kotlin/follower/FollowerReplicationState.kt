package follower

import org.springframework.stereotype.Component
import java.util.concurrent.atomic.AtomicLong

@Component
class FollowerReplicationState {
    private val maxLsn: AtomicLong = AtomicLong(0)
    private val readLsn: AtomicLong = AtomicLong(0)

    fun setMaxLsn(value: Long) = setLsn(maxLsn, value)

    fun setReadLsn(value: Long) = setLsn(readLsn, value)

    fun readLsn() = readLsn.get()

    fun maxLsn() = maxLsn.get()

    private fun setLsn(lsn: AtomicLong, value: Long){
        while (true) {
            val current = lsn.get()

            if (current >= value) {
                return
            }

            if (lsn.compareAndSet(current, value)) { return }
        }
    }
}