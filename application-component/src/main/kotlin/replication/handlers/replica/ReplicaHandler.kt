package replication.handlers.replica

import org.pirsbd.tsdb.replication_component.contract.WalEntryDto

interface ReplicaHandler {
    suspend fun handleSample(entry: WalEntryDto.Sample)

    fun handleSeries(entry: WalEntryDto.Series)

    fun handleTombstone(entry: WalEntryDto.Tombstone)

    fun handleFlush(entry: WalEntryDto.Flush)
}
