package replication.handlers.replica

import org.pirsbd.tsdb.replication_component.contract.WalEntryDto

interface ReplicaHandler {
    fun handleSample(entry: WalEntryDto.Sample)

    fun handleSeries(entry: WalEntryDto.Series)

    fun handleTombstone(entry: WalEntryDto.Tombstone)
}