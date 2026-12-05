package org.pirsbd.tsdb.wal.mem

import java.util.concurrent.ConcurrentLinkedDeque
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.sync.Mutex
import kotlin.concurrent.atomics.AtomicLong
import kotlin.concurrent.atomics.fetchAndIncrement


class MemoryWal( ) {
    private val queue: ConcurrentLinkedDeque<WalDefferable> = ConcurrentLinkedDeque()

    @OptIn(ExperimentalAtomicApi::class)
    private val lock = Mutex(false)

    @OptIn(ExperimentalAtomicApi::class)
    private val lsnSequence: AtomicLong = AtomicLong(0)

    @OptIn(ExperimentalAtomicApi::class)
    suspend fun enqueue(entry: WalEntry, onProcess: suspend (entry: WalEntry, lsn: Long) -> Unit) {
        val deferrable = WalDefferable(
            entry,
            CompletableDeferred()
        )

        queue.add(deferrable)

        lock.lock()
        try {
            if (deferrable.defferable.isCompleted) {
                return
            }

            while (true) {
                val deferred = queue.poll() ?: break
                val sequentialNumber = lsnSequence.fetchAndIncrement()
                onProcess(deferred.entry, sequentialNumber)
                deferred.defferable.complete(sequentialNumber)

                if (deferred == deferrable) {
                    break
                }
            }
        } finally {
            lock.unlock()
        }
    }
}

data class WalDefferable(val entry: WalEntry, val defferable: CompletableDeferred<Long>);