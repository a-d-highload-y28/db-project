package primary

import io.grpc.Status
import org.pirsbd.tsdb.replication_component.contract.ReplicationRequestDto
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto
import org.springframework.stereotype.Service
import replication.coordination.PrimaryNode
import replication.handlers.primary.PrimaryHandler

@Service
@PrimaryNode
class PrimaryReplicationHandler(
    private val handler: PrimaryHandler,
) {
    suspend fun handle(dto: ReplicationRequestDto): ReplicationResponseDto? = when (dto) {
        is ReplicationRequestDto.Ack -> {
            handler.ack(dto.ackedLsn)
            null
        }
        is ReplicationRequestDto.EntryRequest -> {
            val entry = handler.getEntry(dto.requestLsn) ?: throw Status.NOT_FOUND.withDescription("No WAL entry at LSN ${dto.requestLsn}").asException()
            ReplicationResponseDto.Wal(dto.requestLsn, entry)
        }
        ReplicationRequestDto.Unspecified ->
            throw Status.INVALID_ARGUMENT.withDescription("Unspecified replication request").asException()
    }
}

