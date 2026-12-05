package primary

import org.pirsbd.tsdb.replication_component.contract.ReplicationRequestDto
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto
import org.springframework.stereotype.Component

@Component
class PrimaryReplicationHandler {
    fun handle(dto: ReplicationRequestDto) : ReplicationResponseDto {
        when (dto) {
            is ReplicationRequestDto.Ack -> //db.releaseRequest()/;
            is ReplicationRequestDto.EntryRequest -> //db.getAtEntry.;
            is ReplicationRequestDto.Unspecified -> throw IllegalArgumentException("Unspecified replication request")
        }
    }
}