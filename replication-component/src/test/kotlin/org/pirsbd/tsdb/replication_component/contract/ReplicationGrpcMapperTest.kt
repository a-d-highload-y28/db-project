package org.pirsbd.tsdb.replication_component.contract

import kotlin.test.Test
import kotlin.test.assertEquals

class ReplicationGrpcMapperTest {
    @Test
    fun `request variants round trip through protobuf`() {
        val requests = listOf(
            ReplicationRequestDto.EntryRequest(42),
            ReplicationRequestDto.Ack(99),
            ReplicationRequestDto.Unspecified,
        )

        requests.forEach { request ->
            assertEquals(request, request.toProto().toDto())
        }
    }

    @Test
    fun `response variants round trip through protobuf`() {
        val responses = listOf(
            ReplicationResponseDto.Wal(10, WalEntryDto.Series(7, listOf("job", "api"))),
            ReplicationResponseDto.Wal(11, WalEntryDto.Sample(7, 1_700_000_000_000, 42.5)),
            ReplicationResponseDto.Wal(12, WalEntryDto.Tombstone(7, 10, 20)),
            ReplicationResponseDto.Wal(13, WalEntryDto.Unspecified),
            ReplicationResponseDto.LsnNotification(99),
            ReplicationResponseDto.Unspecified,
        )

        responses.forEach { response ->
            assertEquals(response, response.toProto().toDto())
        }
    }
}
