package org.pirsbd.tsdb.replication_component.contract

import org.pirsbd.tsdb.api.Label

sealed interface ReplicationRequestDto {
    data class EntryRequest(val requestLsn: Long) : ReplicationRequestDto

    data class Ack(val ackedLsn: Long) : ReplicationRequestDto

    data object Unspecified : ReplicationRequestDto
}

sealed interface ReplicationResponseDto {
    data object SessionAccepted : ReplicationResponseDto

    data class Wal(val lsn: Long, val entry: WalEntryDto) : ReplicationResponseDto

    data class LsnNotification(val maxLsn: Long) : ReplicationResponseDto

    data object Unspecified : ReplicationResponseDto
}

sealed interface WalEntryDto {
    data class Series(val entries: List<SeriesItem>) : WalEntryDto

    data class SeriesItem(val labels: List<Label>)

    data class Sample(val entries: List<SampleItem>) : WalEntryDto

    data class SampleItem(val labels: List<Label>, val timestamp: Long, val value: Double)

    data class Tombstone(val labels: List<Label>, val from: Long, val to: Long) : WalEntryDto

    data class Flush(val upTo: Long) : WalEntryDto

    data object Unspecified : WalEntryDto
}
