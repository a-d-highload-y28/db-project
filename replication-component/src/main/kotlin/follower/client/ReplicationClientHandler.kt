package follower

import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import org.pirsbd.tsdb.replication_component.contract.ReplicationRequestDto
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto
import org.pirsbd.tsdb.replication_component.contract.WalEntryDto
import org.springframework.stereotype.Service
import replication.coordination.FollowerNode
import replication.handlers.replica.ReplicaHandler

internal const val MAX_OUTSTANDING_WAL_REQUESTS = 16

internal class ReplicationProtocolException(message: String) : IllegalStateException(message)

internal class ReplicaApplyException(lsn: Long, cause: Throwable) : IllegalStateException("Could not apply WAL entry at LSN $lsn", cause)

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
            is ReplicationResponseDto.Wal -> applyWal(dto)
            is ReplicationResponseDto.Accepted,
            ReplicationResponseDto.SessionAccepted -> throw ReplicationProtocolException("Unexpected session acceptance")
            ReplicationResponseDto.Unspecified -> throw ReplicationProtocolException("Unspecified replication response")
        }

        enqueueWalRequests()
    }

    private suspend fun applyWal(response: ReplicationResponseDto.Wal) {
        val nextLsn = replicaState.appliedLsn + 1
        val requestedLsn = replicaState.highestRequestedLsn
        if (response.lsn != nextLsn || response.lsn > requestedLsn) {
            throw ReplicationProtocolException("Received WAL LSN ${response.lsn}; expected $nextLsn with requests through $requestedLsn")
        }
        val entry = response.entry
        if (entry == WalEntryDto.Unspecified) {
            throw ReplicationProtocolException("Unspecified WAL entry at LSN ${response.lsn}")
        }
        try {
            handler.apply(entry)
        } catch (failure: Throwable) {
            currentCoroutineContext().ensureActive()
            throw ReplicaApplyException(response.lsn, failure)
        }
        replicaState.advanceAppliedLsn(response.lsn)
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
