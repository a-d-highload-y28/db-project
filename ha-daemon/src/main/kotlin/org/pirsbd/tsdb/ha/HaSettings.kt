package org.pirsbd.tsdb.ha

import org.pirsbd.tsdb.wal.*
import replication.coordination.*
import java.net.URI

data class HaSettings(
    val clusterId: String,
    val nodeId: String,
    val bootstrapNodeId: String,
    val dbHttpAddress: String,
    val dbReplicationAddress: String,
    val controlToken: String,
    val endpoints: List<String>,
    val leaseTtlSeconds: Long = 30,
    val reconcileMillis: Long = 5000,
    val rpcTimeoutMillis: Long = 2000,
    val safetyMarginMillis: Long = 5000,
    val grantMaxMillis: Long = 10000,
) {
    init {
        listOf(clusterId, nodeId, bootstrapNodeId).forEach(::requireUuid)
        validateEndpoint(dbHttpAddress, "http")
        validateEndpoint(dbReplicationAddress, "grpc")
        require(controlToken.isNotBlank())
        require(endpoints.isNotEmpty())
        endpoints.forEach { validateEndpoint(it, "http") }
        require(rpcTimeoutMillis in 1..10000 && reconcileMillis > 0 && safetyMarginMillis > 0)
        require(grantMaxMillis in 1..10000 && reconcileMillis + rpcTimeoutMillis < grantMaxMillis)
        require(leaseTtlSeconds in 1..3600 && leaseTtlSeconds * 1000 >
            grantMaxMillis + safetyMarginMillis + 2 * rpcTimeoutMillis + reconcileMillis)
    }
}

internal fun validateEndpoint(address: String, scheme: String): URI = URI(address).also {
    require(it.scheme == scheme && it.host != null && it.userInfo == null && it.fragment == null &&
        it.query == null && (scheme != "grpc" || it.port in 1..65535)) { "Invalid $scheme endpoint" }
}

enum class LeaderPhase { PROMOTING, READY }
data class LeaderRecord(val nodeId: String, val httpAddress: String, val replicationAddress: String, val timelineId: String, val phase: LeaderPhase)
data class ClusterView(val clusterId: String, val initialized: Boolean, val head: String?, val headRevision: Long?,
    val timelines: List<TimelineDefinition>, val leader: LeaderRecord?, val bootstrapIntent: BootstrapIntent? = null)
data class BootstrapIntent(val storageId: String, val nodeId: String, val rootTimelineId: String, val completed: Boolean)
data class ClusterInitialization(val clusterId: String, val bootstrapIntent: BootstrapIntent)
data class LeadershipClaim(val token: LeadershipToken, val confirmationStartedNanos: Long, val confirmedTtlMillis: Long)
data class MemberStatus(val nodeId: String, val bootId: String, val mode: NodeMode, val history: HistorySnapshot?, val storageId: String? = null)

internal fun canRecoverBootstrap(member: MemberStatus, view: ClusterView, settings: HaSettings): Boolean {
    val intent = view.bootstrapIntent ?: return false
    return !intent.completed && view.initialized && view.head == intent.rootTimelineId &&
        member.history == null && member.mode != NodeMode.DIVERGED &&
        member.nodeId == settings.bootstrapNodeId && member.nodeId == intent.nodeId &&
        member.storageId != null && member.storageId == intent.storageId
}

interface Coordinator : AutoCloseable {
    suspend fun readView(): ClusterView
    suspend fun tryAcquire(member: MemberStatus, definition: TimelineDefinition, expectedHeadRevision: Long?, bootstrap: Boolean): LeadershipClaim?
    suspend fun confirm(token: LeadershipToken): LeadershipClaim?
    suspend fun publishReady(token: LeadershipToken): Boolean
    suspend fun release(token: LeadershipToken): Boolean
    suspend fun publishMember(member: MemberStatus)
}
