package replication.handlers.replica

import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.api.TSDB
import org.pirsbd.tsdb.api.TimeRange
import org.pirsbd.tsdb.replication_component.contract.WalEntryDto

class DefaultReplicaHandler(private val tsdb: TSDB) : ReplicaHandler {
    override suspend fun handleSample(entry: WalEntryDto.Sample) {
        tsdb.appender().use { appender ->
            for (sample in entry.entries) {
                appender.add(Labels(sample.labels), sample.timestamp, sample.value)
            }
            appender.commit()
        }
    }

    override fun handleSeries(entry: WalEntryDto.Series) {
        tsdb.appender().use { appender ->
            for (series in entry.entries) {
                appender.add(Labels(series.labels))
            }
        }
    }

    override fun handleTombstone(entry: WalEntryDto.Tombstone) {
        tsdb.delete(Labels(entry.labels), TimeRange(entry.from, entry.to))
    }

    override fun handleFlush(entry: WalEntryDto.Flush) {
        tsdb.flush(entry.upTo)
    }
}
