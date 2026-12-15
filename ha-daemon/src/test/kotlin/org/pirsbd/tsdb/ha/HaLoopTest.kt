package org.pirsbd.tsdb.ha

import kotlinx.coroutines.runBlocking
import org.pirsbd.tsdb.wal.*
import replication.coordination.*
import java.util.UUID
import kotlin.test.*

class HaLoopTest {
    private var now = 0L
    private val clock = MonotonicClock { now }
    private val config = settings()
    private val etcd = FakeCoordinator(config, clock)
    private val db = FakeDb()

    @Test fun `bootstrap renewal and reacquisition create a timeline per tenure not per heartbeat`() = runBlocking {
        val loop = HaLoop(etcd, db, config, clock)
        loop.reconcileOnce()
        assertEquals(NodeMode.PRIMARY, db.current.mode)
        assertEquals(LeaderPhase.READY, etcd.view.leader!!.phase)
        val first = db.current.history!!.activeTimelineId
        loop.reconcileOnce()
        assertEquals(first, db.current.history!!.activeTimelineId)
        assertEquals(1, etcd.acquisitions)
        etcd.view = etcd.view.copy(leader = null)
        loop.reconcileOnce()
        loop.reconcileOnce()
        assertEquals(2, etcd.acquisitions)
        assertNotEquals(first, db.current.history!!.activeTimelineId)
        loop.close()
        assertEquals(NodeMode.FENCED, db.current.mode)
    }

    @Test fun `unreachable control path cannot release ownership while old DB grant may remain writable`() = runBlocking {
        val loop = HaLoop(etcd, db, config, clock)
        loop.reconcileOnce()
        val confirmedBeforeFailure = etcd.confirmations
        db.unreachable = true
        loop.reconcileOnce()
        assertNotNull(etcd.view.leader)
        assertEquals(NodeMode.PRIMARY, db.current.mode)
        assertEquals(confirmedBeforeFailure, etcd.confirmations)
        val child = TimelineDefinition(UUID.randomUUID().toString(), etcd.view.head, -1)
        assertNull(etcd.tryAcquire(MemberStatus(config.nodeId, db.current.bootId, NodeMode.FENCED, db.current.history),
            child, etcd.view.headRevision, false))
        db.unreachable = false
        etcd.uncertain = true
        loop.reconcileOnce()
        assertEquals(NodeMode.FENCED, db.current.mode)
    }

    @Test fun `unjoined nonbootstrap and quarantined nodes never initialize or campaign`() = runBlocking {
        val other = config.copy(nodeId = UUID.randomUUID().toString())
        HaLoop(etcd, db, other, clock).reconcileOnce()
        assertEquals(0, etcd.acquisitions)
        db.current = db.current.copy(mode = NodeMode.DIVERGED)
        HaLoop(etcd, db, config, clock).reconcileOnce()
        assertEquals(0, etcd.acquisitions)
    }

    @Test fun `expired confirmation budget never reaches promote and install failures never become ready`() = runBlocking {
        etcd.confirmDelay = 30_000_000_000
        val loop = HaLoop(etcd, db, config, clock)
        loop.reconcileOnce()
        assertEquals(NodeMode.FENCED, db.current.mode)
        assertNull(etcd.view.leader)
        etcd.confirmDelay = 0
        db.failPromotion = true
        loop.reconcileOnce()
        assertEquals(NodeMode.FENCED, db.current.mode)
        assertTrue(etcd.view.initialized)
        assertNull(etcd.view.leader)
    }

    @Test fun `incomplete first bootstrap recovers after daemon and DB restart without admitting a different empty volume`() = runBlocking {
        db.failPromotion = true
        HaLoop(etcd, db, config, clock).reconcileOnce()
        assertTrue(etcd.view.initialized)
        assertNull(db.current.history)
        val root = etcd.view.head
        val otherEmptyVolume = FakeDb()
        HaLoop(etcd, otherEmptyVolume, config, clock).reconcileOnce()
        assertEquals(NodeMode.FENCED, otherEmptyVolume.current.mode)
        db.failPromotion = false
        db.current = db.current.copy(bootId = UUID.randomUUID().toString())
        val restarted = HaLoop(etcd, db, config, clock)
        repeat(3) { restarted.reconcileOnce() }
        assertEquals(NodeMode.PRIMARY, db.current.mode)
        assertEquals(root, db.current.history!!.activeTimelineId)
        val emptyAfterInitialization = FakeDb()
        HaLoop(etcd, emptyAfterInitialization, config, clock).reconcileOnce()
        assertEquals(NodeMode.FENCED, emptyAfterInitialization.current.mode)
    }

    @Test fun `ambiguous initial acquisition recovers original pending identity after lease expiry`() = runBlocking {
        etcd.loseAcquisitionResponse = true
        HaLoop(etcd, db, config, clock).reconcileOnce()
        assertNull(db.current.history)
        val root = etcd.view.head
        assertNotNull(etcd.view.leader)
        etcd.view = etcd.view.copy(leader = null) // expired unrecoverably acknowledged acquisition
        val restarted = HaLoop(etcd, db, config, clock)
        restarted.reconcileOnce()
        assertEquals(NodeMode.PRIMARY, db.current.mode)
        assertEquals(root, db.current.history!!.activeTimelineId)
    }

    private inner class FakeCoordinator(private val settings: HaSettings, private val clock: MonotonicClock) : Coordinator {
        var view = ClusterView(settings.clusterId, false, null, null, emptyList(), null)
        var acquisitions = 0
        var confirmations = 0
        var uncertain = false
        var confirmDelay = 0L
        var loseAcquisitionResponse = false
        private var token: LeadershipToken? = null
        override suspend fun readView(): ClusterView { check(!uncertain); return view }
        override suspend fun tryAcquire(member: MemberStatus, definition: TimelineDefinition, expectedHeadRevision: Long?, bootstrap: Boolean): LeadershipClaim? {
            if (view.leader != null || expectedHeadRevision != view.headRevision) return null
            val recovery = bootstrap && view.initialized
            if (recovery && !canRecoverBootstrap(member, view, settings)) return null
            acquisitions++
            token = LeadershipToken(settings.nodeId, definition.id, acquisitions.toLong(), acquisitions.toLong())
            view = view.copy(initialized = true, head = definition.id, headRevision = if (recovery) view.headRevision else acquisitions.toLong(),
                timelines = (view.timelines + definition).distinct(),
                bootstrapIntent = view.bootstrapIntent ?: BootstrapIntent(member.storageId!!, member.nodeId, definition.id, false),
                leader = LeaderRecord(settings.nodeId, settings.dbHttpAddress, settings.dbReplicationAddress, definition.id, LeaderPhase.PROMOTING))
            val start = clock.nowNanos()
            now += confirmDelay
            if (loseAcquisitionResponse) { loseAcquisitionResponse = false; error("lost acquisition response") }
            return LeadershipClaim(token!!, start, 30000)
        }
        override suspend fun confirm(token: LeadershipToken): LeadershipClaim? {
            confirmations++
            return if (this.token == token && view.leader != null) LeadershipClaim(token, clock.nowNanos(), 30000) else null
        }
        override suspend fun publishReady(token: LeadershipToken): Boolean {
            view = view.copy(leader = view.leader?.copy(phase = LeaderPhase.READY), bootstrapIntent = view.bootstrapIntent?.copy(completed = true))
            return view.leader != null
        }
        override suspend fun release(token: LeadershipToken): Boolean { if (this.token != token) return false; view = view.copy(leader = null); return true }
        override suspend fun publishMember(member: MemberStatus) = Unit
        override fun close() = Unit
    }

    private class FakeDb : DbControls {
        var current = ManagedNodeStatus(NodeMode.FENCED, UUID.randomUUID().toString(), 0, 0, null, null, null, 0, null, "startup", UUID.randomUUID().toString())
        var unreachable = false
        var failPromotion = false
        override suspend fun status(): ManagedNodeStatus { check(!unreachable); return current }
        override suspend fun freeze(request: FreezeRequest): FrozenNode {
            current = current.copy(mode = NodeMode.FENCED, generation = current.generation + 1, controlSequence = request.sequence)
            return FrozenNode(current.bootId, current.generation, current.history)
        }
        override suspend fun promote(request: PromoteRequest): ManagedNodeStatus {
            check(!failPromotion)
            current = current.copy(mode = NodeMode.PRIMARY, controlSequence = request.sequence, token = request.token,
                history = HistorySnapshot(request.clusterId, request.timeline.id, current.history?.timelines.orEmpty() + request.timeline, current.history?.durablePosition, true, false))
            return current
        }
        override suspend fun renew(request: RenewRequest): ManagedNodeStatus = current.copy(controlSequence = request.sequence).also { current = it }
        override suspend fun follow(request: FollowRequest): ManagedNodeStatus = current.copy(mode = NodeMode.FOLLOWER, controlSequence = request.sequence, upstream = request.upstreamReplicationAddress).also { current = it }
        override suspend fun fence(request: FenceRequest): ManagedNodeStatus = current.copy(mode = NodeMode.FENCED, controlSequence = request.sequence).also { current = it }
        override suspend fun diverge(request: DivergeRequest): ManagedNodeStatus = current.copy(mode = NodeMode.DIVERGED, controlSequence = request.sequence).also { current = it }
        override suspend fun remoteHistory(address: String) = error("No remote leader in this test")
    }
}
