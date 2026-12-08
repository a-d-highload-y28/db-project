package primary

import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.fail

class NotificationAwaiterTest {
    @Test
    fun `inline ACK before await completes the notification`() = runBlocking {
        withTimeout(5_000) {
            val awaiter = NotificationAwaiter()
            val result = awaiter.notifyAndWait(0L) { awaiter.onAck(0L) }
            assertEquals(NotificationResult.ACKED, result)
        }
    }

    @Test
    fun `wrong ACK does not release the write`() = runBlocking {
        withTimeout(5_000) {
            val awaiter = NotificationAwaiter()
            val pending = async(start = CoroutineStart.UNDISPATCHED) { awaiter.notifyAndWait(0L) {} }
            assertFailsWith<IllegalStateException> { awaiter.onAck(1L) }
            assertFalse(pending.isCompleted)
            awaiter.onAck(0L)
            assertEquals(NotificationResult.ACKED, pending.await())
        }
    }

    @Test
    fun `detach before registration prevents publication`() = runBlocking {
        withTimeout(5_000) {
            val awaiter = NotificationAwaiter()
            awaiter.detach()
            assertEquals(NotificationResult.DETACHED, awaiter.notifyAndWait(0L) { fail("Published after detach") })
        }
    }

    @Test
    fun `detach releases only its own waiter and late ACKs cannot affect another session`() = runBlocking {
        withTimeout(5_000) {
            val first = NotificationAwaiter()
            val second = NotificationAwaiter()
            val firstWrite = async(start = CoroutineStart.UNDISPATCHED) { first.notifyAndWait(0L) {} }
            val secondWrite = async(start = CoroutineStart.UNDISPATCHED) { second.notifyAndWait(0L) {} }

            first.detach()
            first.onAck(0L)
            assertEquals(NotificationResult.DETACHED, firstWrite.await())
            assertFalse(secondWrite.isCompleted)
            second.onAck(0L)
            second.detach()
            assertEquals(NotificationResult.ACKED, secondWrite.await())
        }
    }
}
