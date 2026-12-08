package org.pirsbd.tsdb.wal.mem

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.pirsbd.tsdb.head.LongSequence
import org.pirsbd.tsdb.wal.Wal
import org.pirsbd.tsdb.wal.WalRecord
import org.pirsbd.tsdb.wal.WalWrite
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicReference

class MemoryWal(
    private val afterApply: suspend (Long) -> Unit = {},
    private val onFatalFailure: (Throwable) -> Unit = {},
) : Wal {
    private class Pending(
        val write: WalWrite,
        val completion: CompletableDeferred<Long>,
    )

    private val lsnSequence = LongSequence(start = 0L, step = 1L)
    private val log = ConcurrentHashMap<Long, WalRecord>()
    private val failure = AtomicReference<Throwable?>()
    private val queue = Channel<Pending>(Channel.UNLIMITED, onUndeliveredElement = {
        it.completion.completeExceptionally(failure.get() ?: CancellationException("WAL worker stopped"))
    })
    private val worker = CoroutineScope(Dispatchers.IO).launch { drain() }

    override fun submit(write: WalWrite): Deferred<Long> {
        val completion = CompletableDeferred<Long>()
        val stopped = failure.get()
        if (stopped != null) {
            completion.completeExceptionally(stopped)
        } else if (queue.trySend(Pending(write, completion)).isFailure) {
            completion.completeExceptionally(checkNotNull(failure.get()))
        }
        return completion
    }

    override fun submit(entry: WalEntry, apply: (WalEntry, Long) -> Unit): Deferred<Long> =
        submit { wal ->
            val record = wal.record(entry)
            apply(record.entry, record.lsn)
            record.lsn
        }

    override fun record(entry: WalEntry): WalRecord {
        val record = WalRecord(lsnSequence.getId(), entry)
        log[record.lsn] = record
        return record
    }

    override suspend fun getAt(lsn: Long): WalEntry? = log[lsn]?.entry

    private suspend fun drain() {
        for (pending in queue) {
            try {
                failure.get()?.let { throw it }
                val appliedLsn = pending.write.execute(this)
                afterApply(appliedLsn)
                pending.completion.complete(appliedLsn)
            } catch (cause: Throwable) {
                val cancelled = cause is CancellationException &&
                    (failure.get() === cause || !currentCoroutineContext().isActive)
                stop(cause, fatal = !cancelled)
                pending.completion.completeExceptionally(cause)
                return
            }
        }
    }

    private fun stop(cause: Throwable, fatal: Boolean = false) {
        val firstStop = failure.compareAndSet(null, cause)
        // Completing a write may run callbacks on this worker, so panic first.
        if (fatal) onFatalFailure(cause)
        if (!firstStop) return
        queue.close()
        failQueued(cause)
    }

    override fun close() {
        stop(CancellationException("WAL closed"))
        worker.cancel()
        runBlocking { worker.join() }
    }

    private fun failQueued(cause: Throwable) {
        while (true) {
            val pending = queue.tryReceive().getOrNull() ?: return
            pending.completion.completeExceptionally(cause)
        }
    }
}
