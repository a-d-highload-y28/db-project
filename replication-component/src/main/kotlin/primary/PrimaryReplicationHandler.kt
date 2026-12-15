package primary

import io.grpc.Status
import org.pirsbd.tsdb.replication_component.contract.ReplicationRequestDto.EntryRequest
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.Wal
import org.springframework.stereotype.Service
import replication.coordination.PrimaryNode
import replication.handlers.primary.PrimaryHandler

@Service
@PrimaryNode
class PrimaryReplicationHandler(
    private val handler: PrimaryHandler,
) {
    suspend fun handle(dto: EntryRequest): Wal {
        val entry = handler.getEntry(dto.requestLsn)
            ?: throw Status.NOT_FOUND.withDescription("No WAL entry at LSN ${dto.requestLsn}").asException()
        return Wal(dto.requestLsn, entry)
    }
}

