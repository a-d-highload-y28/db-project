package org.pirsbd.tsdb.wal

import org.pirsbd.tsdb.wal.mem.WalEntry

interface Wal {
    suspend fun enqueue(entry: WalEntry, onProcess: suspend (entry: WalEntry, lsn: Long) -> Unit)

    suspend fun getAt(lsn: Long): WalEntry?
}
