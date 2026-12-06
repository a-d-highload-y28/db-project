package org.pirsbd.tsdb.wal.mem

import java.util.concurrent.ConcurrentLinkedDeque
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.sync.Mutex
import kotlin.concurrent.atomics.AtomicLong
import kotlin.concurrent.atomics.fetchAndIncrement
import org.pirsbd.tsdb.wal.Wal



class MemoryWal : Wal {
    private val queue: ConcurrentLinkedDeque<WalDefferable> = ConcurrentLinkedDeque()
    private val log: ArrayDeque<WalLogEntry> = ArrayDeque()

    @OptIn(ExperimentalAtomicApi::class)
    private val lock = Mutex(false)

    @OptIn(ExperimentalAtomicApi::class)
    private val lsnSequence: AtomicLong = AtomicLong(0)

    @OptIn(ExperimentalAtomicApi::class)
    override suspend fun enqueue(entry: WalEntry, onProcess: suspend (entry: WalEntry, lsn: Long) -> Unit) {
        val sequentialNumber = lsnSequence.fetchAndIncrement()

        val logEntry = WalLogEntry(
            entry,
            sequentialNumber
        )

        val deferrable = WalDefferable(
            entry,
            CompletableDeferred(),
            onProcess
        )


        log.add(logEntry)
        queue.add(deferrable)

        lock.lock()
        try {
            if (deferrable.defferable.isCompleted) {
                return
            }

            while (true) {
                val deferred = queue.poll() ?: break
                //panic! on fail.
                deferred.onProcess(deferred.entry, sequentialNumber)
                deferred.defferable.complete(sequentialNumber)

                if (deferred == deferrable) {
                    break
                }
            }
        } finally {
            lock.unlock()
        }
    }

    override suspend fun getAt(lsn: Long) : WalEntry? {
        if (log.isEmpty())
            return null;

        return log.firstOrNull({x -> x.lsn == lsn})?.entry;
    }
}

data class WalLogEntry(
    val entry: WalEntry,
    val lsn: Long
)

data class WalDefferable(
    val entry: WalEntry,
    val defferable: CompletableDeferred<Long>,
    val onProcess: suspend (entry: WalEntry, lsn: Long) -> Unit
)
