package org.pirsbd.tsdb.replication_component.contract

import org.pirsbd.tsdb.wal.mem.FlushEntry
import org.pirsbd.tsdb.wal.mem.SamplePayload
import org.pirsbd.tsdb.wal.mem.SeriesPayload
import org.pirsbd.tsdb.wal.mem.TombstonePayload
import org.pirsbd.tsdb.wal.mem.WalEntry

fun WalEntry.toDto(): WalEntryDto = when (this) {
    is SeriesPayload -> WalEntryDto.Series(entries.map { WalEntryDto.SeriesItem(it.labels.toList()) })
    is SamplePayload -> WalEntryDto.Sample(
        entries = entries.map { WalEntryDto.SampleItem(it.labels.toList(), it.timeStamp, it.value) },
    )
    is TombstonePayload -> WalEntryDto.Tombstone(labels.toList(), from, to)
    is FlushEntry -> WalEntryDto.Flush(upTo)
}

fun WalEntryDto.toEntry(): WalEntry = when (this) {
    is WalEntryDto.Series -> SeriesPayload(entries.map { org.pirsbd.tsdb.wal.mem.SeriesEntry(org.pirsbd.tsdb.api.Labels(it.labels)) })
    is WalEntryDto.Sample -> SamplePayload(entries.map { org.pirsbd.tsdb.wal.mem.SampleEntry(org.pirsbd.tsdb.api.Labels(it.labels), it.timestamp, it.value) })
    is WalEntryDto.Tombstone -> TombstonePayload(org.pirsbd.tsdb.api.Labels(labels), from, to)
    is WalEntryDto.Flush -> FlushEntry(upTo)
    WalEntryDto.Unspecified -> throw IllegalArgumentException("Unspecified WAL entry")
}
