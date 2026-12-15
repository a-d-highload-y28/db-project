package org.pirsbd.tsdb.replication_component.contract

import org.pirsbd.tsdb.replication.ReplicaAck
import org.pirsbd.tsdb.replication.ReplicaEntryRequest
import org.pirsbd.tsdb.replication.PrimaryLsnNotify
import org.pirsbd.tsdb.replication.ReplicationRequest
import org.pirsbd.tsdb.replication.ReplicationResponse
import org.pirsbd.tsdb.replication.SessionAccepted
import org.pirsbd.tsdb.replication.WalEntry
import org.pirsbd.tsdb.replication.*
import org.pirsbd.tsdb.wal.*
import org.pirsbd.tsdb.api.Label as ApiLabel
import org.pirsbd.tsdb.replication.Label as ProtoLabel

fun ReplicationRequest.toDto(): ReplicationRequestDto = when (requestCase) {
    ReplicationRequest.RequestCase.HELLO -> ReplicationRequestDto.Hello(hello.clusterId,
        if (hello.hasHistory()) hello.history.toHistory() else null, hello.protocolVersion)
    ReplicationRequest.RequestCase.PROGRESS -> ReplicationRequestDto.Progress(
        if (progress.hasDurablePosition()) progress.durablePosition.toPosition() else null,
        if (progress.hasAppliedPosition()) progress.appliedPosition.toPosition() else null)
    ReplicationRequest.RequestCase.ENTRY -> ReplicationRequestDto.EntryRequest(entry.requestLsn)
    ReplicationRequest.RequestCase.ACK -> ReplicationRequestDto.Ack(ack.ackedLsn)
    ReplicationRequest.RequestCase.REQUEST_NOT_SET -> ReplicationRequestDto.Unspecified
    null -> ReplicationRequestDto.Unspecified
}

fun ReplicationRequestDto.toProto(): ReplicationRequest = when (this) {
    is ReplicationRequestDto.Hello -> ReplicationRequest.newBuilder().setHello(ManagedHello.newBuilder()
        .setClusterId(clusterId).setProtocolVersion(protocolVersion).also { builder -> history?.let { builder.setHistory(it.toProto()) } }).build()
    is ReplicationRequestDto.Progress -> ReplicationRequest.newBuilder().setProgress(ReplicaProgress.newBuilder().also { b ->
        durablePosition?.let { b.setDurablePosition(it.toProto()) }; appliedPosition?.let { b.setAppliedPosition(it.toProto()) }
    }).build()
    is ReplicationRequestDto.EntryRequest -> ReplicationRequest.newBuilder()
        .setEntry(ReplicaEntryRequest.newBuilder().setRequestLsn(requestLsn).build())
        .build()

    is ReplicationRequestDto.Ack -> ReplicationRequest.newBuilder()
        .setAck(ReplicaAck.newBuilder().setAckedLsn(ackedLsn).build())
        .build()

    ReplicationRequestDto.Unspecified -> ReplicationRequest.getDefaultInstance()
}

fun ReplicationResponse.toDto(): ReplicationResponseDto = when (responseCase) {
    ReplicationResponse.ResponseCase.ENTRY -> ReplicationResponseDto.Wal(entry.lsn, entry.toDto(),
        if (entry.clusterId.isEmpty()) null else WalIdentity(entry.clusterId, entry.timelineId))
    ReplicationResponse.ResponseCase.ACCEPTED -> ReplicationResponseDto.Accepted(accepted.history.toHistory(), accepted.protocolVersion)
    ReplicationResponse.ResponseCase.LSN_NOTIFY -> ReplicationResponseDto.LsnNotification(lsnNotify.maxLsn)
    ReplicationResponse.ResponseCase.SESSION_ACCEPTED -> ReplicationResponseDto.SessionAccepted
    ReplicationResponse.ResponseCase.RESPONSE_NOT_SET -> ReplicationResponseDto.Unspecified
    null -> ReplicationResponseDto.Unspecified
}

fun ReplicationResponseDto.toProto(): ReplicationResponse = when (this) {
    is ReplicationResponseDto.Accepted -> ReplicationResponse.newBuilder().setAccepted(ManagedAccepted.newBuilder()
        .setHistory(history.toProto()).setProtocolVersion(protocolVersion)).build()
    is ReplicationResponseDto.Wal -> ReplicationResponse.newBuilder()
        .setEntry(entry.toProto(lsn).toBuilder().also { b -> identity?.let {
            b.setClusterId(it.clusterId).setTimelineId(it.timelineId)
        } })
        .build()

    is ReplicationResponseDto.LsnNotification -> ReplicationResponse.newBuilder()
        .setLsnNotify(PrimaryLsnNotify.newBuilder().setMaxLsn(maxLsn).build())
        .build()
    ReplicationResponseDto.SessionAccepted -> ReplicationResponse.newBuilder()
        .setSessionAccepted(SessionAccepted.getDefaultInstance())
        .build()

    ReplicationResponseDto.Unspecified -> ReplicationResponse.getDefaultInstance()
}

fun WalPosition.toProto(): Position = Position.newBuilder().setTimelineId(timelineId).setLsn(lsn).build()
fun Position.toPosition() = WalPosition(timelineId, lsn)
fun HistorySnapshot.toProto(): History = History.newBuilder().setClusterId(clusterId)
    .setActiveTimelineId(activeTimelineId).setJoined(joined).setQuarantined(quarantined)
    .addAllTimelines(timelines.map { d -> Timeline.newBuilder().setId(d.id).setForkAfterLsn(d.forkAfterLsn)
        .also { b -> d.parentId?.let { b.setParentId(it) } }.build() })
    .also { b -> durablePosition?.let { b.setDurablePosition(it.toProto()) } }.build()
fun History.toHistory() = HistorySnapshot(clusterId, activeTimelineId,
    timelinesList.map { TimelineDefinition(it.id, if (it.hasParentId()) it.parentId else null, it.forkAfterLsn) },
    if (hasDurablePosition()) durablePosition.toPosition() else null, joined, quarantined).also(::validateHistory)

private fun ProtoLabel.toDto(): ApiLabel = ApiLabel(name, value)

private fun ApiLabel.toProto(): ProtoLabel = ProtoLabel.newBuilder()
    .setName(name)
    .setValue(value)
    .build()

fun WalEntry.toDto(): WalEntryDto = when (entryCase) {
    WalEntry.EntryCase.SERIES -> WalEntryDto.Series(series.entriesList.map {
        WalEntryDto.SeriesItem(it.labelsList.map { label -> label.toDto() })
    })
    WalEntry.EntryCase.SAMPLE -> WalEntryDto.Sample(
        entries = sample.entriesList.map {
            WalEntryDto.SampleItem(it.labelsList.map { label -> label.toDto() }, it.timestamp, it.value)
        },
    )
    WalEntry.EntryCase.TOMBSTONE -> WalEntryDto.Tombstone(tombstone.labelsList.map { it.toDto() }, tombstone.from, tombstone.to)
    WalEntry.EntryCase.FLUSH -> WalEntryDto.Flush(flush.upTo)
    WalEntry.EntryCase.ENTRY_NOT_SET -> WalEntryDto.Unspecified
    null -> WalEntryDto.Unspecified
}

fun WalEntryDto.toProto(lsn: Long): WalEntry = when (this) {
    is WalEntryDto.Series -> WalEntry.newBuilder()
        .setLsn(lsn)
        .setSeries(
            WalEntry.SeriesEntry.newBuilder()
                .addAllEntries(entries.map { item ->
                    WalEntry.SeriesItem.newBuilder()
                        .addAllLabels(item.labels.map { it.toProto() })
                        .build()
                })
                .build(),
        )
        .build()

    is WalEntryDto.Sample -> WalEntry.newBuilder()
        .setLsn(lsn)
        .setSample(
            WalEntry.SampleEntry.newBuilder()
                .addAllEntries(entries.map { item ->
                    WalEntry.SampleItem.newBuilder()
                        .addAllLabels(item.labels.map { it.toProto() })
                        .setTimestamp(item.timestamp)
                        .setValue(item.value)
                        .build()
                })
                .build(),
        )
        .build()

    is WalEntryDto.Tombstone -> WalEntry.newBuilder()
        .setLsn(lsn)
        .setTombstone(
            WalEntry.TombstoneEntry.newBuilder()
                .addAllLabels(labels.map { it.toProto() })
                .setFrom(from)
                .setTo(to)
                .build(),
        )
        .build()

    is WalEntryDto.Flush -> WalEntry.newBuilder()
        .setLsn(lsn)
        .setFlush(WalEntry.FlushEntry.newBuilder().setUpTo(upTo).build())
        .build()

    WalEntryDto.Unspecified -> WalEntry.newBuilder().setLsn(lsn).build()
}
