package follower

import org.pirsbd.tsdb.replication_component.contract.ReplicationRequestDto
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto
import org.springframework.stereotype.Service
import replication.coordination.FollowerNode
import replication.handlers.replica.ReplicaHandler

private const val MAX_OUTSTANDING_WAL_REQUESTS = 16L

interface ReplicationClientHandler {
    suspend fun handle(dto: ReplicationResponseDto)
}

fun interface ReplicationRequestSender {
    suspend fun send(request: ReplicationRequestDto)
}

@Service
@FollowerNode
class StreamingReplicationClientHandler(
    private val replicaState: FollowerReplicationState,
    private val sender: ReplicationRequestSender,
    private val handler: ReplicaHandler,
) : ReplicationClientHandler {
    override suspend fun handle(dto: ReplicationResponseDto) {
        when (dto) {
            is ReplicationResponseDto.LsnNotification -> {
                if (!replicaState.advanceMaxLsn(dto.maxLsn)) return
                sender.send(ReplicationRequestDto.Ack(dto.maxLsn))
            }
            is ReplicationResponseDto.Wal -> {
                handler.apply(dto.entry)
                replicaState.advanceAppliedLsn(dto.lsn)
            }
            ReplicationResponseDto.Unspecified -> error("Unspecified replication response")
        }

        enqueueWalRequests()
    }

    private suspend fun enqueueWalRequests() {
        val appliedLsn = replicaState.appliedLsn
        val maxLsn = replicaState.maxLsn
        var requestedLsn = maxOf(replicaState.highestRequestedLsn, appliedLsn)
        while (requestedLsn < maxLsn && requestedLsn - appliedLsn < MAX_OUTSTANDING_WAL_REQUESTS) {
            val nextLsn = requestedLsn + 1
            sender.send(ReplicationRequestDto.EntryRequest(nextLsn))
            replicaState.advanceRequestedLsn(nextLsn)
            requestedLsn = nextLsn
        }
    }
}
