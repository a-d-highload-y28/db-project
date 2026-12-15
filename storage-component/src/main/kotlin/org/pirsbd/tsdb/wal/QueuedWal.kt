package org.pirsbd.tsdb.wal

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
import org.pirsbd.tsdb.wal.mem.WalEntry
import replication.coordination.AuthorityRejected
import replication.coordination.MutationAuthority
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

internal interface WalBatchStore : AutoCloseable {
    fun append(batch: List<WalEntry>): Long
    suspend fun getAt(lsn: Long): WalEntry?
}

internal class QueuedWal(
    private val store: WalBatchStore,
    private val afterApply: suspend (Long) -> Unit,
    private val onFatalFailure: (Throwable) -> Unit,
) : Wal {
    private class Pending(val execute: suspend () -> Unit, val fail: (Throwable) -> Unit)

    private val failure = AtomicReference<Throwable?>()
    @Volatile private var authority: Pair<MutationAuthority, () -> Long>? = null
    fun bindAuthority(authority: MutationAuthority, generation: () -> Long) {
        this.authority = authority to generation
    }
    private val storeClosed = AtomicBoolean()
    private val queue = Channel<Pending>(Channel.UNLIMITED, onUndeliveredElement = {
        it.fail(failure.get() ?: CancellationException("WAL worker stopped"))
    })
    private val worker = CoroutineScope(Dispatchers.IO).launch { drain() }

    override fun submit(prepare: () -> List<WalEntry>, apply: (WalEntry, Long) -> Unit): Deferred<Long> {
        val guard = authority
        val generation = guard?.second?.invoke()
        return serialized {
            fun checkAuthority() { if (guard != null) guard.first.check(checkNotNull(generation)) }
            checkAuthority()
            val batch = prepare()
            check(batch.isNotEmpty()) { "Cannot submit an empty WAL batch" }
            checkAuthority()
            val lastLsn = store.append(batch)
            val firstLsn = lastLsn - batch.lastIndex
            batch.forEachIndexed { index, entry -> apply(entry, firstLsn + index) }
            afterApply(lastLsn)
            checkAuthority()
            lastLsn
        }
    }

    fun <T> serialized(action: suspend () -> T): Deferred<T> {
        val completion = CompletableDeferred<T>()
        val pending = Pending({ completion.complete(action()); Unit }, { completion.completeExceptionally(it); Unit })
        val stopped = failure.get()
        if (stopped != null) {
            completion.completeExceptionally(stopped)
        } else if (queue.trySend(pending).isFailure) {
            completion.completeExceptionally(checkNotNull(failure.get()))
        }
        return completion
    }

    override suspend fun getAt(lsn: Long): WalEntry? = store.getAt(lsn)

    private suspend fun drain() {
        for (pending in queue) {
            try {
                failure.get()?.let { throw it }
                pending.execute()
            } catch (cause: Throwable) {
                if (cause is AuthorityRejected || cause is IllegalArgumentException) {
                    pending.fail(cause)
                    continue
                }
                val cancelled = cause is CancellationException &&
                    (failure.get() === cause || !currentCoroutineContext().isActive)
                stop(cause, fatal = !cancelled)
                pending.fail(cause)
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
        while (true) {
            val pending = queue.tryReceive().getOrNull() ?: return
            pending.fail(cause)
        }
    }

    override fun close() {
        stop(CancellationException("WAL closed"))
        worker.cancel()
        runBlocking { worker.join() }
        if (storeClosed.compareAndSet(false, true)) store.close()
    }
}
