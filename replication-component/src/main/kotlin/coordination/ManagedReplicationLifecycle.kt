package coordination

import io.grpc.ManagedChannelBuilder
import io.grpc.Status
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.*
import org.pirsbd.tsdb.replication.ReplicationRequest
import org.pirsbd.tsdb.replication.ReplicationResponse
import org.pirsbd.tsdb.replication.ReplicationServiceGrpcKt
import org.pirsbd.tsdb.replication_component.contract.*
import org.pirsbd.tsdb.wal.*
import replication.coordination.*
import java.net.URI
import java.util.concurrent.TimeUnit

/** Uses the existing bidirectional gRPC/pull-WAL transport; sessions are scoped to a runtime tenure. */
class ManagedReplicationLifecycle(
    private val wal: ManagedWal,
    private val state: ManagedNodeState,
    private val apply: suspend (ReplicatedWalRecord) -> Unit,
    private val open: ((String, Flow<ReplicationRequest>) -> Flow<ReplicationResponse>)? = null,
) : AutoCloseable {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var follower: Job? = null

    suspend fun stopAndDrain(request: FreezeRequest): FrozenNode {
        val generation = state.freeze(request)
        stopFollower()
        wal.barrier()
        return FrozenNode(state.bootId, generation, wal.history())
    }

    suspend fun follow(request: FollowRequest) {
        endpoint(request.upstreamHttpAddress, "http")
        endpoint(request.upstreamReplicationAddress, "grpc")
        validateHistory(request.history)
        val local = wal.history()
        if (local != null) {
            val relation = classifyHistory(local, request.history)
            if (relation == HistoryRelation.DIVERGED) {
                wal.quarantine("abandoned history")
                state.quarantined("abandoned history")
                throw ControlConflict("Divergent history")
            }
            require(relation == HistoryRelation.MATCHED || relation == HistoryRelation.BEHIND) { "History cannot follow: $relation" }
        }
        stopFollower()
        state.follow(request)
        follower = scope.launch {
            var backoff = 3000L
            while (isActive) {
                try {
                    session(request)
                } catch (cancelled: CancellationException) { throw cancelled }
                catch (failure: Throwable) {
                    state.connection(request.upstreamReplicationAddress, false)
                    val code = Status.fromThrowable(failure).code
                    if (failure is IllegalArgumentException || failure is ControlConflict ||
                        code in listOf(Status.Code.FAILED_PRECONDITION, Status.Code.INVALID_ARGUMENT, Status.Code.DATA_LOSS)) break
                }
                delay(backoff); backoff = minOf(backoff * 2, 15000)
            }
        }
    }

    private suspend fun session(request: FollowRequest) {
        val endpoint = endpoint(request.upstreamReplicationAddress, "grpc")
        val channel = if (open == null) ManagedChannelBuilder.forAddress(endpoint.host, endpoint.port)
            .usePlaintext().disableRetry().keepAliveTime(10, TimeUnit.SECONDS).keepAliveTimeout(2, TimeUnit.SECONDS).build() else null
        val requests = Channel<ReplicationRequest>(Channel.UNLIMITED)
        try {
            requests.send(ReplicationRequestDto.Hello(request.history.clusterId, wal.history(), 2).toProto())
            val responses = open?.invoke(request.upstreamReplicationAddress, requests.receiveAsFlow())
                ?: ReplicationServiceGrpcKt.ReplicationServiceCoroutineStub(checkNotNull(channel)).stream(requests.receiveAsFlow())
            var authority: HistorySnapshot? = null
            var next = (wal.history()?.durablePosition?.lsn ?: -1) + 1
            var max = -1L
            var outstanding = false
            suspend fun pull() {
                if (!outstanding && next <= max) {
                    outstanding = true
                    requests.send(ReplicationRequestDto.EntryRequest(next).toProto())
                }
            }
            responses.collect { response ->
                when (val message = response.toDto()) {
                    is ReplicationResponseDto.Accepted -> {
                        require(authority == null && message.protocolVersion == 2) { "Unexpected acceptance" }
                        authority = message.history
                        val local = wal.history()
                        if (local != null) require(classifyHistory(local, message.history) in
                            listOf(HistoryRelation.BEHIND, HistoryRelation.MATCHED)) { "Incompatible acceptance" }
                        adopt(message.history)
                        max = message.history.durablePosition?.lsn ?: -1
                        state.connection(request.upstreamReplicationAddress, true)
                        pull()
                    }
                    is ReplicationResponseDto.LsnNotification -> {
                        require(authority != null) { "Notification before acceptance" }
                        max = maxOf(max, message.maxLsn); pull()
                    }
                    is ReplicationResponseDto.Wal -> {
                        val history = requireNotNull(authority) { "Record before acceptance" }
                        require(outstanding && message.lsn == next) { "Unrequested or out of order WAL" }
                        val identity = requireNotNull(message.identity) { "Missing source identity" }
                        // A tenure change closes the stream; all records use the accepted ancestry.
                        require(identity == WalIdentity(history.clusterId, timelineAt(history, next))) { "Wrong source identity" }
                        adopt(history)
                        apply(ReplicatedWalRecord(identity, next, message.entry.toEntry()))
                        next++; outstanding = false
                        adopt(history)
                        val tip = wal.history()?.durablePosition
                        requests.send(ReplicationRequestDto.Progress(tip, wal.appliedPosition()).toProto())
                        pull()
                    }
                    else -> throw IllegalArgumentException("Invalid managed response")
                }
            }
        } finally {
            requests.cancel(); channel?.shutdownNow()
            state.connection(request.upstreamReplicationAddress, false)
        }
    }

    private suspend fun adopt(history: HistorySnapshot) {
        val definitions = history.timelines.associateBy { it.id }
        val path = generateSequence(definitions.getValue(history.activeTimelineId)) { it.parentId?.let(definitions::get) }.toList().asReversed()
        val activeIndex = path.indexOfFirst { it.id == wal.history()?.activeTimelineId }
        for ((index, definition) in path.withIndex()) {
            if (index <= activeIndex) continue
            val local = wal.history()
            if (local == null || (local.timelines.any { it.id == definition.parentId } &&
                    (local.durablePosition?.lsn ?: -1) == definition.forkAfterLsn)) {
                wal.installTimeline(history.clusterId, definition, true)
            }
        }
    }

    fun servePrimary(token: LeadershipToken) {
        val status = state.status()
        require(status.token == token)
        state.check(status.generation)
    }

    fun stream(requests: Flow<ReplicationRequest>): Flow<ReplicationResponse> = channelFlow {
        val status = state.status()
        try { state.check(status.generation) } catch (_: AuthorityRejected) {
            throw Status.UNAVAILABLE.withDescription("Not a live primary").asException()
        }
        var accepted = false
        val notifications = launch {
            while (isActive) {
                state.check(status.generation)
                if (accepted) send(ReplicationResponseDto.LsnNotification(wal.history()?.durablePosition?.lsn ?: -1).toProto())
                delay(100)
            }
        }
        try {
            requests.collect { request ->
                state.check(status.generation)
                val dto = request.toDto()
                if (!accepted) {
                    if (dto !is ReplicationRequestDto.Hello || dto.protocolVersion != 2) {
                        throw Status.INVALID_ARGUMENT.withDescription("Managed Hello required").asException()
                    }
                    val history = checkNotNull(wal.history())
                    val relation = dto.history?.let { classifyHistory(it, history) }
                    if (dto.clusterId != history.clusterId || relation !in listOf(null, HistoryRelation.BEHIND, HistoryRelation.MATCHED)) {
                        throw Status.FAILED_PRECONDITION.withDescription("History refused: $relation").asException()
                    }
                    send(ReplicationResponseDto.Accepted(history, 2).toProto())
                    accepted = true
                } else when (dto) {
                    is ReplicationRequestDto.EntryRequest -> {
                        val record = wal.getRecord(dto.requestLsn)
                            ?: throw Status.NOT_FOUND.withDescription("WAL position unavailable").asException()
                        send(ReplicationResponseDto.Wal(record.lsn, record.entry.toDto(), record.identity).toProto())
                    }
                    is ReplicationRequestDto.Progress, is ReplicationRequestDto.Ack -> Unit // never grants local durability
                    else -> throw Status.INVALID_ARGUMENT.asException()
                }
            }
        } finally { notifications.cancel() }
    }

    private suspend fun stopFollower() { follower?.cancelAndJoin(); follower = null; wal.barrier() }
    suspend fun disconnect() = stopFollower()
    override fun close() { runBlocking { stopFollower() }; scope.cancel() }
}

fun endpoint(address: String, scheme: String): URI {
    val uri = URI(address)
    require(uri.scheme == scheme && uri.host != null && uri.userInfo == null && uri.fragment == null &&
        uri.query == null && (scheme != "grpc" || uri.port in 1..65535)) { "Invalid $scheme endpoint" }
    return uri
}
