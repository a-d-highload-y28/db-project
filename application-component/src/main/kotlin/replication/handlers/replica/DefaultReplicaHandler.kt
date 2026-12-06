package replication.handlers.replica

import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.api.TSDB
import org.pirsbd.tsdb.api.TimeRange
import org.pirsbd.tsdb.replication_component.contract.WalEntryDto

class DefaultReplicaHandler(private val db: TSDB) : ReplicaHandler {
    override suspend fun apply(entry: WalEntryDto) {
        when (entry) {
            is WalEntryDto.Series -> db.appender().use { appender ->
                for (series in entry.entries) {
                    appender.add(Labels(series.labels))
                }
            }

            is WalEntryDto.Sample -> db.appender().use { appender ->
                for (sample in entry.entries) {
                    appender.add(Labels(sample.labels), sample.timestamp, sample.value)
                }
                appender.commit()
            }

            is WalEntryDto.Tombstone -> db.delete(Labels(entry.labels), TimeRange(entry.from, entry.to))
            is WalEntryDto.Flush -> db.flush(entry.upTo)
            WalEntryDto.Unspecified -> throw IllegalArgumentException("Unspecified WAL entry")
        }
    }
}
