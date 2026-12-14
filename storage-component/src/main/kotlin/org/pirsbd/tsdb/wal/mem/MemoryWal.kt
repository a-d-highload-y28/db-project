package org.pirsbd.tsdb.wal.mem

import org.pirsbd.tsdb.wal.QueuedWal
import org.pirsbd.tsdb.wal.Wal
import org.pirsbd.tsdb.wal.WalBatchStore
import java.util.concurrent.ConcurrentHashMap

class MemoryWal(
    afterApply: suspend (Long) -> Unit = {},
    onFatalFailure: (Throwable) -> Unit = {},
) : Wal by QueuedWal(MemoryWalStore(), afterApply, onFatalFailure)

private class MemoryWalStore : WalBatchStore {
    private val entries = ConcurrentHashMap<Long, WalEntry>()
    private var nextLsn = 0L

    override fun append(batch: List<WalEntry>): Long {
        for (entry in batch) {
            entries[nextLsn++] = entry
        }
        return nextLsn - 1
    }

    override suspend fun getAt(lsn: Long): WalEntry? = entries[lsn]
    override fun close() = Unit
}
