package org.pirsbd.tsdb

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.pirsbd.tsdb.wal.mem.FlushEntry
import org.pirsbd.tsdb.wal.mem.MemoryWal
import java.util.concurrent.ConcurrentLinkedQueue
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull

class MutationProcessorTest {
    @Test
    fun `enqueue and lookup stay available while the first write waits for ACK`() = runBlocking {
        withTimeout(5_000) {
            val waitingForAck = CompletableDeferred<Unit>()
            val ack = CompletableDeferred<Unit>()
            val applied = ConcurrentLinkedQueue<Long>()
            MemoryWal(afterApply = { lsn ->
                if (lsn == 0L) {
                    waitingForAck.complete(Unit)
                    ack.await()
                }
            }).use { wal ->
                val writes = listOf(10L, 20L, 30L).map { bound ->
                    wal.submit { writer ->
                        val record = writer.record(FlushEntry(bound))
                        applied.add(record.lsn)
                        record.lsn
                    }
                }
                waitingForAck.await()

                assertEquals(listOf(0L), applied.toList())
                assertEquals(FlushEntry(10L), wal.getAt(0L))
                assertNull(wal.getAt(1L))
                assertNull(wal.getAt(2L))
                assertFalse(writes[1].isCompleted)

                ack.complete(Unit)
                assertEquals(listOf(0L, 1L, 2L), writes.awaitAll())
                assertEquals(listOf(0L, 1L, 2L), applied.toList())
                assertEquals(FlushEntry(10L), wal.getAt(0L))
                assertEquals(FlushEntry(30L), wal.getAt(2L))
            }
        }
    }

    @Test
    fun `concurrent producers publish distinct LSNs and the worker applies them in order`() = runBlocking {
        withTimeout(5_000) {
            val applied = ConcurrentLinkedQueue<Long>()
            MemoryWal().use { wal ->
                val submissions = (1L..128L).map { bound ->
                    async(Dispatchers.Default) {
                        val entry = FlushEntry(bound)
                        val lsn = wal.submit(entry) { _, sequence ->
                            applied.add(sequence)
                        }.await()
                        assertEquals(entry, wal.getAt(lsn))
                    }
                }
                submissions.awaitAll()
                assertEquals((0L..127L).toList(), applied.toList())
            }
        }
    }

    @Test
    fun `cancelling the caller does not abandon an accepted write`() = runBlocking {
        withTimeout(5_000) {
            val applied = CompletableDeferred<Unit>()
            val ack = CompletableDeferred<Unit>()
            MemoryWal(afterApply = { if (it == 0L) ack.await() }).use { wal ->
                val first = wal.submit(FlushEntry(10L)) { _, _ -> }
                val accepted = CompletableDeferred<Unit>()
                val caller = launch {
                    val second = wal.submit(FlushEntry(20L)) { _, _ ->
                        applied.complete(Unit)
                    }
                    accepted.complete(Unit)
                    second.await()
                }
                accepted.await()
                caller.cancelAndJoin()
                ack.complete(Unit)
                first.await()
                applied.await()
            }
        }
    }

    @Test
    fun `hook failure fails pending work and rejects later writes`() = runBlocking {
        withTimeout(5_000) {
            val waitingForAck = CompletableDeferred<Unit>()
            val fail = CompletableDeferred<Unit>()
            val cause = IllegalStateException("ACK failed")
            MemoryWal(
                afterApply = {
                    waitingForAck.complete(Unit)
                    fail.await()
                    throw cause
                },
            ).use { wal ->
                val first = wal.submit(FlushEntry(10L)) { _, _ -> }
                waitingForAck.await()
                val pending = wal.submit(FlushEntry(20L)) { _, _ -> error("Pending write applied") }
                fail.complete(Unit)

                assertEquals(cause.message, assertFailsWith<IllegalStateException> { first.await() }.message)
                assertEquals(cause.message, assertFailsWith<IllegalStateException> { pending.await() }.message)
                val late = wal.submit(FlushEntry(30L)) { _, _ -> error("Late write applied") }
                assertEquals(cause.message, assertFailsWith<IllegalStateException> { late.await() }.message)
            }
        }
    }
}
