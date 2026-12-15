package coordination

import org.pirsbd.tsdb.wal.*
import replication.coordination.*
import java.util.UUID

/** Volatile boot-scoped authority: persistence never restores a write grant. */
class ManagedNodeState(
    private val clock: MonotonicClock = MonotonicClock.SYSTEM,
    private val history: () -> HistorySnapshot? = { null },
    private val appliedPosition: () -> WalPosition? = { history()?.durablePosition },
) : MutationAuthority {
    val bootId: String = UUID.randomUUID().toString()
    private var mode = NodeMode.FENCED
    private var generation = 0L
    private var sequence = 0L
    private var token: LeadershipToken? = null
    private var deadline = 0L
    private var upstream: String? = null
    private var connected = false
    private var reason: String? = "startup"
    private val accepted = mutableMapOf<Long, Pair<Any, Any?>>()

    @Synchronized fun status(): ManagedNodeStatus {
        expire()
        if (history()?.quarantined == true) mode = NodeMode.DIVERGED
        val snapshot = history()
        return ManagedNodeStatus(mode, bootId, sequence, generation, snapshot, appliedPosition(),
            upstream, if (mode == NodeMode.PRIMARY) maxOf(0, (deadline - clock.nowNanos()) / 1_000_000) else 0,
            token, reason)
    }

    @Synchronized override fun check(generation: Long) {
        expire()
        if (mode != NodeMode.PRIMARY || generation != this.generation) throw AuthorityRejected("No live write grant")
    }

    @Synchronized fun freeze(request: FreezeRequest): Long = command(request.bootId, request.sequence, request) {
        requireControl(mode != NodeMode.DIVERGED, "Quarantined node")
        generation++
        mode = NodeMode.FENCED; deadline = 0; connected = false; upstream = null; reason = "frozen"
        generation
    }

    @Synchronized fun activate(request: PromoteRequest) = command(request.bootId, request.sequence, request) {
        expire()
        requireControl(mode == NodeMode.FENCED && reason == "frozen", "Must freeze before promotion")
        requireControl(request.frozenGeneration == generation, "Stale frozen generation")
        validateGrant(request.grantMillis)
        requireControl(request.token.timelineId == request.timeline.id, "Token timeline mismatch")
        mode = NodeMode.PRIMARY; token = request.token; reason = null
        deadline = clock.nowNanos() + request.grantMillis * 1_000_000
    }

    @Synchronized fun renew(request: RenewRequest) = command(request.bootId, request.sequence, request) {
        expire()
        requireControl(mode == NodeMode.PRIMARY && token == request.token, "Tenure is not renewable")
        validateGrant(request.grantMillis)
        deadline = clock.nowNanos() + request.grantMillis * 1_000_000
    }

    @Synchronized fun fence(request: FenceRequest) = command(request.bootId, request.sequence, request) {
        requireControl(request.expectedGeneration == generation && request.expectedToken == token, "Stale fencing token")
        requireControl(mode != NodeMode.DIVERGED, "Quarantined node")
        generation++; mode = NodeMode.FENCED; deadline = 0; reason = request.reason; connected = false
    }

    @Synchronized fun markDiverged(request: DivergeRequest) = command(request.bootId, request.sequence, request) {
        generation++; mode = NodeMode.DIVERGED; deadline = 0; connected = false; reason = request.reason
    }

    @Synchronized fun follow(request: FollowRequest) = command(request.bootId, request.sequence, request) {
        requireControl(mode != NodeMode.DIVERGED, "Quarantined node")
        generation++; mode = NodeMode.FOLLOWER; deadline = 0; token = null
        upstream = request.upstreamReplicationAddress; connected = false; reason = "connecting"
    }

    @Synchronized fun connection(upstream: String, healthy: Boolean) {
        if (mode == NodeMode.FOLLOWER && this.upstream == upstream) {
            connected = healthy; reason = if (healthy) null else "disconnected"
        }
    }
    @Synchronized fun followingConnected(): Boolean = mode == NodeMode.FOLLOWER && connected
    @Synchronized fun quarantined(reason: String) {
        generation++; mode = NodeMode.DIVERGED; deadline = 0; connected = false; this.reason = reason
    }
    @Synchronized fun forceFence(reason: String) {
        if (mode != NodeMode.DIVERGED) { generation++; mode = NodeMode.FENCED; deadline = 0; this.reason = reason }
        connected = false
    }

    private fun expire() {
        if (mode == NodeMode.PRIMARY && clock.nowNanos() - deadline >= 0) {
            generation++; mode = NodeMode.FENCED; reason = "grant expired"; deadline = 0
        }
    }
    private fun validateGrant(millis: Long) = requireControl(millis in 1..10000, "Invalid finite grant")
    private fun requireControl(condition: Boolean, message: String) { if (!condition) throw ControlConflict(message) }

    @Suppress("UNCHECKED_CAST")
    private fun <T> command(boot: String, seq: Long, payload: Any, action: () -> T): T {
        requireControl(boot == bootId, "Wrong boot")
        accepted[seq]?.let {
            requireControl(it.first == payload, "Sequence reused with different payload")
            return it.second as T
        }
        requireControl(seq > sequence, "Stale sequence")
        return action().also { sequence = seq; accepted[seq] = payload to it }
    }
}
