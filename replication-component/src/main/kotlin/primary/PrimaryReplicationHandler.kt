package primary

import org.pirsbd.tsdb.replication_component.contract.ReplicationRequestDto
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto
import org.springframework.stereotype.Component
import replication.handlers.primary.PrimaryHandler
@Component
class PrimaryReplicationHandler(
   val handler: PrimaryHandler
) {
    suspend fun handle(dto: ReplicationRequestDto) : ReplicationResponseDto {
        when (dto) {
            is ReplicationRequestDto.Ack -> Unit //TODO: free up a thread.;
            is ReplicationRequestDto.EntryRequest -> return ReplicationResponseDto.Wal(dto.requestLsn, handler.getEntry(dto.requestLsn));
            else -> throw IllegalArgumentException("Unspecified replication request")
        }
    }
}

