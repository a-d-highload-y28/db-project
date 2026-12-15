package org.pirsbd.tsdb.ha

import kotlinx.coroutines.*
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.pirsbd.tsdb.wal.*
import replication.coordination.*
import java.util.UUID

class HaLoop(
    private val coordinator: Coordinator,
    private val db: DbControls,
    private val settings: HaSettings,
    private val clock: MonotonicClock = MonotonicClock.SYSTEM,
) {
    private val mutex = Mutex()
    private var held: LeadershipToken? = null
    private var boot: String? = null
    private var followingTimeline: String? = null

    suspend fun reconcileOnce() = mutex.withLock {
        try {
            var status = db.status()
            if (boot != null && boot != status.bootId) abandon("DB restarted")
            boot = status.bootId
            val view = coordinator.readView()
            if (status.mode == NodeMode.DIVERGED || status.history?.quarantined == true) {
                abandon("quarantined"); return@withLock
            }
            val member = MemberStatus(settings.nodeId, status.bootId, status.mode, status.history, status.storageId)
            coordinator.publishMember(member)
            val token = held
            if (token != null) {
                if (status.mode != NodeMode.PRIMARY || status.token != token || view.leader?.timelineId != token.timelineId ||
                    view.leader.nodeId != settings.nodeId) {
                    abandon("ownership or local grant lost"); return@withLock
                }
                val confirmation = coordinator.confirm(token) ?: error("Ownership confirmation failed")
                db.renew(RenewRequest(status.bootId, status.controlSequence + 1, token, grant(confirmation)))
                if (!coordinator.publishReady(token)) error("Readiness ownership lost")
                return@withLock
            }
            // A restarted daemon must not revive the previous daemon's grant.
            if (status.mode == NodeMode.PRIMARY || view.leader?.nodeId == settings.nodeId) {
                fence("fresh daemon requires new tenure")
                status.token?.let { coordinator.release(it) }
                return@withLock
            }
            if (status.history != null && view.initialized) {
                when (relation(checkNotNull(status.history), view)) {
                    HistoryRelation.DIVERGED -> {
                        db.diverge(DivergeRequest(status.bootId, status.controlSequence + 1, "abandoned suffix"))
                        return@withLock
                    }
                    HistoryRelation.UNKNOWN, HistoryRelation.FOREIGN_CLUSTER, HistoryRelation.AHEAD -> {
                        fence("history ineligible"); return@withLock
                    }
                    else -> Unit
                }
            }
            val leader = view.leader
            if (leader != null) {
                if (leader.phase == LeaderPhase.READY && followingTimeline != leader.timelineId) {
                    val remote = db.remoteHistory(leader.httpAddress)
                    check(remote.clusterId == settings.clusterId && remote.activeTimelineId == leader.timelineId)
                    db.follow(FollowRequest(status.bootId, status.controlSequence + 1, leader.httpAddress, leader.replicationAddress, remote))
                    followingTimeline = leader.timelineId
                }
                return@withLock
            }
            followingTimeline = null
            val recoveringBootstrap = canRecoverBootstrap(member, view, settings)
            val bootstrap = !view.initialized || recoveringBootstrap
            if (bootstrap && (settings.nodeId != settings.bootstrapNodeId || status.history != null)) return@withLock
            if (!bootstrap && status.history?.joined != true) return@withLock
            val frozen = db.freeze(FreezeRequest(status.bootId, status.controlSequence + 1))
            val latest = coordinator.readView()
            if (latest.leader != null || latest.headRevision != view.headRevision || latest.initialized != view.initialized) return@withLock
            if (!bootstrap && (frozen.history == null || relation(checkNotNull(frozen.history), latest) !in
                    listOf(HistoryRelation.BEHIND, HistoryRelation.MATCHED))) return@withLock
            val parent = frozen.history?.let(::promotionParent)
            val definition = if (recoveringBootstrap) latest.timelines.single { it.id == latest.head }
                else TimelineDefinition(UUID.randomUUID().toString(), parent, frozen.history?.durablePosition?.lsn ?: -1)
            val claim = coordinator.tryAcquire(MemberStatus(settings.nodeId, status.bootId, NodeMode.FENCED, frozen.history, status.storageId),
                definition, latest.headRevision, bootstrap) ?: return@withLock
            held = claim.token
            db.promote(PromoteRequest(status.bootId, status.controlSequence + 2, frozen.generation,
                settings.clusterId, definition, claim.token, grant(claim)))
            // Acquisition/persistence are not READY. Reconfirm after the local install before publication.
            coordinator.confirm(claim.token) ?: error("Ownership lost during promotion")
            if (!coordinator.publishReady(claim.token)) error("Cannot publish READY")
        } catch (cancelled: CancellationException) { throw cancelled }
        catch (failure: Throwable) {
            System.err.println("HA reconcile fenced: ${failure.javaClass.simpleName}: ${failure.message}")
            abandon("coordination or DB uncertainty")
        }
    }

    private fun grant(claim: LeadershipClaim): Long {
        val elapsed = maxOf(0, (clock.nowNanos() - claim.confirmationStartedNanos + 999999) / 1_000_000)
        val available = claim.confirmedTtlMillis - elapsed - settings.safetyMarginMillis - settings.rpcTimeoutMillis
        check(available > 0) { "No conservative lease budget remains" }
        return minOf(settings.grantMaxMillis, available)
    }

    /** Compare paths at the actual local tip, not maximum numeric LSN among members. */
    private fun relation(local: HistorySnapshot, view: ClusterView): HistoryRelation {
        val head = view.head ?: return HistoryRelation.UNKNOWN
        val authoritative = HistorySnapshot(view.clusterId, head, view.timelines, null, true, false)
        val tip = local.durablePosition?.lsn
        return classifyHistory(local, authoritative.copy(durablePosition =
            tip?.let { WalPosition(timelineAt(authoritative, it), it) }))
    }
    private suspend fun fence(reason: String) {
        val status = db.status()
        if (status.mode != NodeMode.DIVERGED) db.fence(FenceRequest(status.bootId, status.controlSequence + 1, status.generation, status.token, reason))
    }
    private suspend fun abandon(reason: String) {
        val drained = runCatching { fence(reason) }.isSuccess
        // A control-path failure is not proof the old DB stopped writing. Leave its
        // lease in place (without renewal) until expiry instead of exposing an early vacancy.
        if (drained) held?.let { runCatching { coordinator.release(it) } }
        held = null; followingTimeline = null
    }
    suspend fun run(): Unit = coroutineScope {
        while (isActive) { reconcileOnce(); delay(settings.reconcileMillis) }
    }
    suspend fun close() = mutex.withLock { abandon("daemon stopped"); coordinator.close() }
}
