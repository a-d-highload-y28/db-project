package org.pirsbd.tsdb.replication_component.contract

import org.pirsbd.tsdb.api.Label
import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.replication.ReplicationResponse
import org.pirsbd.tsdb.wal.mem.FlushEntry
import org.pirsbd.tsdb.wal.mem.SampleEntry
import org.pirsbd.tsdb.wal.mem.SamplePayload
import org.pirsbd.tsdb.wal.mem.SeriesEntry
import org.pirsbd.tsdb.wal.mem.SeriesPayload
import org.pirsbd.tsdb.wal.mem.TombstonePayload
import kotlin.test.Test
import kotlin.test.assertEquals

class ReplicationGrpcMapperTest {
    private val labels = listOf(Label("__name__", "cpu"), Label("host", "a"))

    @Test
    fun `request variants round trip through protobuf`() {
        val requests = listOf(
            ReplicationRequestDto.EntryRequest(0L),
            ReplicationRequestDto.Ack(0L),
            ReplicationRequestDto.Unspecified,
        )

        requests.forEach { request ->
            assertEquals(request, request.toProto().toDto())
        }
    }

    @Test
    fun `response variants round trip through protobuf`() {
        val responses = listOf(
            ReplicationResponseDto.Wal(0L, WalEntryDto.Series(listOf(WalEntryDto.SeriesItem(labels)))),
            ReplicationResponseDto.Wal(1L, WalEntryDto.Sample(listOf(WalEntryDto.SampleItem(labels, 10L, 1.5)))),
            ReplicationResponseDto.Wal(2L, WalEntryDto.Tombstone(labels, 10L, 20L)),
            ReplicationResponseDto.Wal(3L, WalEntryDto.Flush(20L)),
            ReplicationResponseDto.Wal(4L, WalEntryDto.Unspecified),
            ReplicationResponseDto.LsnNotification(0L),
            ReplicationResponseDto.SessionAccepted,
            ReplicationResponseDto.Unspecified,
        )

        responses.forEach { response ->
            assertEquals(response, response.toProto().toDto())
        }
    }

    @Test
    fun `session acceptance has its own response field`() {
        assertEquals("session_accepted", ReplicationResponse.getDescriptor().findFieldByNumber(3)?.name)
    }

    @Test
    fun `local WAL entries preserve their payload when mapped for lookup`() {
        val entries = listOf(
            SeriesPayload(listOf(SeriesEntry(Labels(labels)))) to
                WalEntryDto.Series(listOf(WalEntryDto.SeriesItem(labels))),
            SamplePayload(listOf(SampleEntry(Labels(labels), 10L, 1.5))) to
                WalEntryDto.Sample(listOf(WalEntryDto.SampleItem(labels, 10L, 1.5))),
            TombstonePayload(Labels(labels), 10L, 20L) to WalEntryDto.Tombstone(labels, 10L, 20L),
            TombstonePayload(Labels(emptyList()), 10L, 20L) to WalEntryDto.Tombstone(emptyList(), 10L, 20L),
            FlushEntry(20L) to WalEntryDto.Flush(20L),
        )

        entries.forEach { (entry, dto) ->
            assertEquals(dto, entry.toDto())
        }
    }
}
