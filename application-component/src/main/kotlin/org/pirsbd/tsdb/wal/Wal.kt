package org.pirsbd.tsdb.wal

import kotlinx.coroutines.Deferred
import org.pirsbd.tsdb.wal.mem.WalEntry

data class WalRecord(val lsn: Long, val entry: WalEntry)

interface Wal : AutoCloseable {
    /** Prepares and records a whole batch before applying any entry, returning its final LSN. */
    fun submit(prepare: () -> List<WalEntry>, apply: (WalEntry, Long) -> Unit): Deferred<Long>

    fun submit(entry: WalEntry, apply: (WalEntry, Long) -> Unit): Deferred<Long> =
        submit(prepare = { listOf(entry) }, apply = apply)

    suspend fun getAt(lsn: Long): WalEntry?
}
