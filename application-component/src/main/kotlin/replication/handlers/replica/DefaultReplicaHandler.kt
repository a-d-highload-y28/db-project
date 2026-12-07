package replication.handlers.replica

import db.provider.DbInstanceProvider
import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.api.TSDB
import org.pirsbd.tsdb.replication_component.contract.WalEntryDto
import org.pirsbd.tsdb.wal.mem.FlushEntry
import org.pirsbd.tsdb.wal.mem.SampleEntry
import org.pirsbd.tsdb.wal.mem.SamplePayload
import org.pirsbd.tsdb.wal.mem.SeriesEntry
import org.pirsbd.tsdb.wal.mem.SeriesPayload
import org.pirsbd.tsdb.wal.mem.TombstonePayload
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.stereotype.Service
import replication.coordination.FollowerNode

@Service
@FollowerNode
class DefaultReplicaHandler(private val db: TSDB) : ReplicaHandler {
    @Autowired
    constructor(provider: DbInstanceProvider) : this(provider.db)

    override suspend fun apply(entry: WalEntryDto) {
        val record = when (entry) {
            is WalEntryDto.Series -> SeriesPayload(entry.entries.map { SeriesEntry(Labels(it.labels.sorted())) })
            is WalEntryDto.Sample -> SamplePayload(
                entries = entry.entries.map { SampleEntry(Labels(it.labels.sorted()), it.timestamp, it.value) },
            )
            is WalEntryDto.Tombstone -> TombstonePayload(Labels(entry.labels.sorted()), entry.from, entry.to)
            is WalEntryDto.Flush -> FlushEntry(entry.upTo)
            WalEntryDto.Unspecified -> throw IllegalArgumentException("Unspecified WAL entry")
        }
        db.appender().use { it.append(record) }
    }
}
