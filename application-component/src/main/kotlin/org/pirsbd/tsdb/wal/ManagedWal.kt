package org.pirsbd.tsdb.wal

import kotlinx.coroutines.Deferred
import org.pirsbd.tsdb.wal.mem.WalEntry

interface ManagedWal : Wal {
    fun history(): HistorySnapshot?
    fun appliedPosition(): WalPosition?
    suspend fun getRecord(lsn: Long): ReplicatedWalRecord?
    suspend fun barrier(): WalPosition?
    suspend fun installTimeline(clusterId: String, definition: TimelineDefinition, joined: Boolean)
    fun submitReplica(record: ReplicatedWalRecord, apply: (WalEntry, Long) -> Unit): Deferred<Long>
    suspend fun quarantine(reason: String)
}
