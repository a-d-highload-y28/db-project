package primary

import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.LsnNotification
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse

class PrimaryClientBusTest {
    @Test
    fun `the newest announcement replaces a notification still waiting to be sent`() = runBlocking {
        withTimeout(5_000) {
            val bus = PrimaryClientBus()
            val session = bus.attach()
            try {
                val first = async(start = CoroutineStart.UNDISPATCHED) { bus.afterApply(0L) }
                session.onAck(0L)
                first.await()

                val second = async(start = CoroutineStart.UNDISPATCHED) { bus.afterApply(1L) }
                assertFalse(second.isCompleted)
                assertEquals(LsnNotification(1L), session.notifications.receive())
                session.onAck(1L)
                second.await()
            } finally {
                bus.detach(session)
            }
        }
    }
}
