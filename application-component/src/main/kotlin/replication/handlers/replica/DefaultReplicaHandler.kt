package replication.handlers.replica

import org.pirsbd.tsdb.api.Label
import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.api.TSDB
import org.pirsbd.tsdb.index.SeriesRef
import org.pirsbd.tsdb.replication_component.contract.WalEntryDto

class DefaultReplicaHandler(val tsdb: TSDB) : ReplicaHandler {
    override fun handleSample(entry: WalEntryDto.Sample) {
        tsdb.appender().add(SeriesRef(entry.seriesRef), entry.timestamp, entry.value)
    }

    override fun handleSeries(entry: WalEntryDto.Series) {
        tsdb.appender().add(SeriesRef(entry.ref), Labels(entry.labels.map { x -> Label(x) })) //TODO: fix label
    }

    override fun handleTombstone(entry: WalEntryDto.Tombstone) {
        tsdb.delete()
    }
}