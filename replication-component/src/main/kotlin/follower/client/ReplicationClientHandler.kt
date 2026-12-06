package follower

import follower.client.ReplicationClientBus
import org.pirsbd.tsdb.replication_component.contract.ReplicationRequestDto
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto
import org.pirsbd.tsdb.replication_component.contract.WalEntryDto
import org.pirsbd.tsdb.replication_component.contract.toProto
import org.springframework.stereotype.Component
import replication.handlers.replica.ReplicaHandler

interface ReplicationClientHandler {
    suspend fun handle(dto: ReplicationResponseDto)
}

@Component
class StreamingReplicationClientHandler(
    private val replicaState: FollowerReplicationState,
    private val replicationBus: ReplicationClientBus,
    private val handler: ReplicaHandler
) : ReplicationClientHandler {
    override suspend fun handle(dto: ReplicationResponseDto) {
        when (dto) {
            is ReplicationResponseDto.Wal -> {
                handleWal(dto.entry)

                if (replicaState.setReadLsn(dto.lsn))
                    replicationBus.send(ReplicationRequestDto.Ack(dto.lsn).toProto())
            }
            is ReplicationResponseDto.LsnNotification -> {
                replicaState.setMaxLsn(dto.maxLsn)
            }
            ReplicationResponseDto.Unspecified -> throw IllegalArgumentException("Unknown Replication response type ${dto.javaClass.canonicalName}")
        }
    }


    private suspend fun handleWal(wal: WalEntryDto) {
        when (wal) {
            is WalEntryDto.Sample -> handler.handleSample(wal)
            is WalEntryDto.Series -> handler.handleSeries(wal)
            is WalEntryDto.Tombstone -> handler.handleTombstone(wal)
            is WalEntryDto.Flush -> handler.handleFlush(wal)
            else-> throw IllegalArgumentException("Unknown WAL entry type: ${wal.javaClass.canonicalName}")
        }
    }
}
