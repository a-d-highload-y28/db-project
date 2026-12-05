package follower

import follower.client.ReplicationClientBus
import org.pirsbd.tsdb.replication_component.contract.ReplicationRequestDto
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto
import org.pirsbd.tsdb.replication_component.contract.WalEntryDto
import org.pirsbd.tsdb.replication_component.contract.toProto
import org.springframework.stereotype.Component

interface ReplicationClientHandler {
    suspend fun handle(dto: ReplicationResponseDto)
}

@Component
class StreamingReplicationClientHandler(
    private val replicaState: FollowerReplicationState,
    private val replicationBus: ReplicationClientBus
) : ReplicationClientHandler {
    override suspend fun handle(dto: ReplicationResponseDto) {
        when (dto) {
            is ReplicationResponseDto.Wal -> {
                handleWal(dto.entry)
                replicaState.setReadLsn(dto.lsn)
                replicationBus.send(ReplicationRequestDto.Ack(dto.lsn).toProto())
            }
            is ReplicationResponseDto.LsnNotification -> {
                replicaState.setMaxLsn(dto.maxLsn)
            }
            ReplicationResponseDto.Unspecified -> throw IllegalArgumentException("Unknown Replication response type ${dto.javaClass.canonicalName}")
        }
    }


    private fun handleWal(wal: WalEntryDto) {
        when (wal) {
            is WalEntryDto.Sample -> TODO()
            is WalEntryDto.Series -> TODO()
            is WalEntryDto.Tombstone -> TODO()
            WalEntryDto.Unspecified -> TODO()
        }
    }
}
