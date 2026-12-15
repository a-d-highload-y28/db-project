package replication.coordination

import org.pirsbd.tsdb.wal.*

enum class NodeMode { FENCED, FOLLOWER, PROMOTING, PRIMARY, DIVERGED }
data class LeadershipToken(val nodeId: String, val timelineId: String, val leaseId: Long, val leaderCreateRevision: Long)
fun interface MonotonicClock {
    fun nowNanos(): Long
    companion object { val SYSTEM = MonotonicClock(System::nanoTime) }
}
fun interface MutationAuthority { fun check(generation: Long) }
/** Expected admission rejection, not storage corruption or a WAL panic. */
class AuthorityRejected(message: String) : IllegalStateException(message)
class ControlConflict(message: String) : IllegalStateException(message)
data class FrozenNode(val bootId: String, val generation: Long, val history: HistorySnapshot?)
data class ManagedNodeStatus(
    val mode: NodeMode,
    val bootId: String,
    val controlSequence: Long,
    val generation: Long,
    val history: HistorySnapshot?,
    val appliedPosition: WalPosition?,
    val upstream: String?,
    val remainingGrantMillis: Long,
    val token: LeadershipToken?,
    val stopReason: String?,
    val storageId: String? = null,
)
data class FreezeRequest(val bootId: String, val sequence: Long)
data class PromoteRequest(
    val bootId: String, val sequence: Long, val frozenGeneration: Long, val clusterId: String,
    val timeline: TimelineDefinition, val token: LeadershipToken, val grantMillis: Long,
)
data class RenewRequest(val bootId: String, val sequence: Long, val token: LeadershipToken, val grantMillis: Long)
data class FollowRequest(
    val bootId: String, val sequence: Long, val upstreamHttpAddress: String,
    val upstreamReplicationAddress: String, val history: HistorySnapshot,
)
data class FenceRequest(
    val bootId: String, val sequence: Long, val expectedGeneration: Long,
    val expectedToken: LeadershipToken?, val reason: String,
)
data class DivergeRequest(val bootId: String, val sequence: Long, val reason: String)
