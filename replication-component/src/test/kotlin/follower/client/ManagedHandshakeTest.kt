package follower.client

import org.pirsbd.tsdb.replication_component.contract.*
import org.pirsbd.tsdb.wal.*
import java.util.UUID
import kotlin.test.*

class ManagedHandshakeTest {
    @Test fun `hello acceptance identity and durable progress survive protobuf mapping`() {
        val cluster = UUID.randomUUID().toString()
        val timeline = UUID.randomUUID().toString()
        val h = HistorySnapshot(cluster, timeline, listOf(TimelineDefinition(timeline, null, -1)),
            WalPosition(timeline, 9), true, false)
        val hello = ReplicationRequestDto.Hello(cluster, h, 2)
        assertEquals(hello, hello.toProto().toDto())
        val accepted = ReplicationResponseDto.Accepted(h, 2)
        assertEquals(accepted, accepted.toProto().toDto())
        val record = ReplicationResponseDto.Wal(9, WalEntryDto.Flush(3), WalIdentity(cluster, timeline))
        assertEquals(record, record.toProto().toDto())
        val progress = ReplicationRequestDto.Progress(WalPosition(timeline, 9), WalPosition(timeline, 8))
        assertEquals(progress, progress.toProto().toDto())
    }
}
