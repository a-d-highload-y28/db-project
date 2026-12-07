package org.pirsbd.tsdb.wal

import kotlinx.coroutines.Deferred
import org.pirsbd.tsdb.wal.mem.WalEntry

data class WalRecord(val lsn: Long, val entry: WalEntry)

fun interface WalWrite {
    /** Records and applies a logical write, returning its final LSN. */
    fun execute(wal: Wal): Long
}

interface Wal : AutoCloseable {
    fun submit(write: WalWrite): Deferred<Long>

    fun submit(entry: WalEntry, apply: (WalEntry, Long) -> Unit): Deferred<Long>

    /** Appends an entry during execution of a submitted write. */
    fun record(entry: WalEntry): WalRecord

    suspend fun getAt(lsn: Long): WalEntry?
}
