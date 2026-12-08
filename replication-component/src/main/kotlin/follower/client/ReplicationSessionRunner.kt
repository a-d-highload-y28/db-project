package follower.client

import config.ReplicationConfig
import follower.FollowerReplicationState
import follower.MAX_OUTSTANDING_WAL_REQUESTS
import follower.ReplicaApplyException
import follower.ReplicationProtocolException
import io.grpc.Status
import io.grpc.StatusException
import io.grpc.StatusRuntimeException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.launch
import org.apache.commons.logging.LogFactory
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.SessionAccepted
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto.Unspecified
import replication.coordination.ReplicaState
import replication.coordination.ReplicaStopReason
import kotlin.time.toKotlinDuration

internal class ReplicationSessionRunner(
    private val settings: ReplicationConfig.StartupRetry,
    private val state: FollowerReplicationState,
    private val handle: suspend (ReplicationResponseDto) -> Unit,
    private val open: ((Status) -> Unit) -> Flow<ReplicationResponseDto>,
) {
    private val logger = LogFactory.getLog(javaClass)

    suspend fun run() {
        var backoff = settings.initialBackoff.toKotlinDuration()
        val maxBackoff = settings.maxBackoff.toKotlinDuration()
        for (number in 1..settings.maxAttempts) {
            if (!runAttempt(last = number == settings.maxAttempts)) return
            delay(backoff)
            backoff = minOf(backoff * 2, maxBackoff)
        }
    }

    private suspend fun runAttempt(last: Boolean): Boolean = coroutineScope {
        val attempt = Attempt(last)
        // The primary can have one notification in flight in addition to the requested WAL window.
        // Keep gRPC reading independently of replay so flow control cannot hide a terminal status.
        val frames = Channel<ReplicationResponseDto>(MAX_OUTSTANDING_WAL_REQUESTS + 1)
        val timer = launch {
            delay(settings.attachTimeout.toKotlinDuration())
            attempt.timedOut()
        }
        val replay = launch {
            try {
                for (response in frames) {
                    if (state.status().state != ReplicaState.FOLLOWING) break
                    handle(response)
                }
            } catch (failure: Throwable) {
                currentCoroutineContext().ensureActive()
                attempt.localFailure(failure)
            }
        }
        val collector = launch {
            var accepted = false
            try {
                open(attempt::observeClose).collect { response ->
                    if (attempt.retryDecision.isCompleted) return@collect
                    when {
                        !accepted && response == SessionAccepted -> {
                            accepted = attempt.accept()
                            if (accepted) timer.cancel()
                        }
                        !accepted -> attempt.localFailure(
                            ReplicationProtocolException("Expected session acceptance as the first frame"),
                        )
                        response == SessionAccepted || response == Unspecified -> attempt.localFailure(
                            ReplicationProtocolException("Unexpected replication frame: $response"),
                        )
                        else -> {
                            if (frames.trySend(response).isFailure) {
                                attempt.localFailure(ReplicationProtocolException("Primary exceeded the replication request window"))
                            }
                        }
                    }
                }
                attempt.streamEnded(Status.OK)
            } catch (failure: Throwable) {
                currentCoroutineContext().ensureActive()
                when (failure) {
                    is StatusException -> attempt.streamEnded(failure.status)
                    is StatusRuntimeException -> attempt.streamEnded(failure.status)
                    else -> attempt.localFailure(failure)
                }
            }
        }
        try {
            attempt.retryDecision.await()
        } finally {
            timer.cancel()
            collector.cancel()
            replay.cancel()
            frames.cancel()
        }
    }

    private data class AttemptEnd(val reason: ReplicaStopReason?, val failure: Throwable? = null)

    private inner class Attempt(private val last: Boolean) {
        private val lock = Any()
        private var accepted = false
        private var finished = false
        private var closeStatus: Status? = null
        val retryDecision = CompletableDeferred<Boolean>()

        fun accept(): Boolean {
            val closed = synchronized(lock) {
                if (finished || !state.follow()) return false
                accepted = true
                closeStatus
            }
            closed?.let(::streamEnded)
            return true
        }

        fun timedOut() = finish {
            if (accepted) return@finish null
            closeStatus?.let(::endForStatus)
                ?: AttemptEnd(null, IllegalStateException("Primary did not confirm attachment within ${settings.attachTimeout}"))
        }

        fun localFailure(failure: Throwable) = finish {
            val reason = if (failure is ReplicaApplyException) ReplicaStopReason.APPLY_FAILED else ReplicaStopReason.PROTOCOL_ERROR
            AttemptEnd(reason, failure)
        }

        fun observeClose(status: Status) = finish {
            closeStatus = status
            // Before acceptance, let the collector see any first frame already delivered by gRPC.
            if (accepted) endForStatus(status) else null
        }

        fun streamEnded(status: Status) = finish { endForStatus(closeStatus ?: status) }

        private fun endForStatus(status: Status): AttemptEnd {
            val reason = when {
                status.code == Status.Code.ALREADY_EXISTS -> ReplicaStopReason.SESSION_REJECTED
                status.code == Status.Code.FAILED_PRECONDITION -> ReplicaStopReason.REBUILD_REQUIRED
                accepted && status.code == Status.Code.NOT_FOUND -> ReplicaStopReason.REBUILD_REQUIRED
                status.code == Status.Code.INVALID_ARGUMENT || status.code == Status.Code.DATA_LOSS ||
                    status.code == Status.Code.UNIMPLEMENTED -> ReplicaStopReason.PROTOCOL_ERROR
                !accepted && (status.isOk || status.code == Status.Code.UNAVAILABLE) -> null
                else -> ReplicaStopReason.TRANSPORT_LOST
            }
            return AttemptEnd(reason, if (status.isOk) null else status.asException())
        }

        private fun finish(resolve: () -> AttemptEnd?) {
            val end = synchronized(lock) {
                if (finished) return
                val resolved = resolve() ?: return
                finished = true
                val reason = resolved.reason ?: if (last) ReplicaStopReason.STARTUP_EXHAUSTED else null
                if (reason != null) state.disconnect(reason)
                resolved.copy(reason = reason)
            }
            retryDecision.complete(end.reason == null)
            if (end.reason != null) {
                logger.warn("Follower replication stopped: ${end.reason}", end.failure)
            }
        }
    }
}
