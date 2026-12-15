package org.pirsbd.tsdb

import coordination.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.onCompletion
import kotlinx.coroutines.flow.transform
import org.pirsbd.tsdb.replication_component.contract.ReplicationResponseDto
import org.pirsbd.tsdb.replication_component.contract.toProto
import org.junit.jupiter.api.io.TempDir
import org.pirsbd.tsdb.ha.HaControlService
import org.pirsbd.tsdb.wal.*
import org.pirsbd.tsdb.wal.mem.FlushEntry
import replication.coordination.*
import java.nio.file.Path
import java.util.UUID
import kotlin.test.*

class ManagedRoleTransitionTest {
    @TempDir lateinit var directory: Path

    @Test fun `control freeze drains an applying old-session frame before promotion and discards buffered notifications`(): Unit = runBlocking {
        withTimeout(10000) {
            val cluster = UUID.randomUUID().toString()
            val root = TimelineDefinition(UUID.randomUUID().toString(), null, -1)
            PersistentWal(directory.resolve("source")).use { source ->
                source.installTimeline(cluster, root, true)
                source.submit(FlushEntry(1)) { _, _ -> }.await()
                source.submit(FlushEntry(2)) { _, _ -> }.await()
                val primaryState = ManagedNodeState(history = source::history)
                val generation = primaryState.freeze(FreezeRequest(primaryState.bootId, 1))
                primaryState.activate(PromoteRequest(primaryState.bootId, 2, generation, cluster, root,
                    LeadershipToken(UUID.randomUUID().toString(), root.id, 1, 1), 10000))
                val primary = ManagedReplicationLifecycle(source, primaryState, {})
                PersistentWal(directory.resolve("follower")).use { disk ->
                    val state = ManagedNodeState(history = disk::history, appliedPosition = disk::appliedPosition)
                    disk.bindAuthority(state) { state.status().generation }
                    val entered = java.util.concurrent.CountDownLatch(1)
                    val release = java.util.concurrent.CountDownLatch(1)
                    val closed = CompletableDeferred<Unit>()
                    val buffered = CompletableDeferred<Unit>()
                    val oldApplied = java.util.concurrent.CopyOnWriteArrayList<Long>()
                    val lifecycle = ManagedReplicationLifecycle(disk, state, { record ->
                        disk.submitReplica(record) { _, lsn ->
                            entered.countDown()
                            check(release.await(5, java.util.concurrent.TimeUnit.SECONDS))
                            oldApplied.add(lsn)
                        }.await()
                    }) { _, requests ->
                        primary.stream(requests).transform { response ->
                            emit(response)
                            if (response.hasEntry()) {
                                emit(ReplicationResponseDto.LsnNotification(1).toProto())
                                buffered.complete(Unit)
                            }
                        }.onCompletion { closed.complete(Unit) }.buffer(16)
                    }
                    val controls = HaControlService(disk, state, lifecycle)
                    try {
                        controls.follow(FollowRequest(state.bootId, 1, "http://source:8080", "grpc://source:9090", source.history()!!))
                        assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS))
                        buffered.await()
                        assertEquals(WalPosition(root.id, 0), disk.history()!!.durablePosition)
                        assertNull(disk.appliedPosition())
                        val freezing = async(Dispatchers.IO) { controls.freeze(FreezeRequest(state.bootId, 2)) }
                        while (state.status().mode != NodeMode.FENCED) delay(1)
                        closed.await()
                        assertFalse(freezing.isCompleted)
                        val child = TimelineDefinition(UUID.randomUUID().toString(), root.id, 0)
                        val promotion = async(Dispatchers.IO) {
                            controls.promote(PromoteRequest(state.bootId, 3, state.status().generation, cluster, child,
                                LeadershipToken(UUID.randomUUID().toString(), child.id, 2, 2), 10000))
                        }
                        assertFalse(promotion.isCompleted)
                        release.countDown()
                        val frozen = freezing.await()
                        assertEquals(WalPosition(root.id, 0), frozen.history!!.durablePosition)
                        promotion.await()
                        assertEquals(1L, disk.submit(FlushEntry(99)) { _, _ -> }.await())
                        assertEquals(listOf(0L), oldApplied.toList())
                        assertEquals(ReplicatedWalRecord(WalIdentity(cluster, child.id), 1, FlushEntry(99)), disk.getRecord(1))
                        assertNull(disk.getRecord(2))
                    } finally { release.countDown(); lifecycle.close(); primary.close() }
                }
            }
        }
    }


    @Test fun `slow promotion installation consumes the original grant instead of starting a fresh one`(): Unit = runBlocking {
        for (elapsedMillis in listOf(9500L, 31000L)) {
            PersistentWal(directory.resolve("$elapsedMillis")).use { disk ->
                var now = 0L
                val clock = MonotonicClock { now }
                val state = ManagedNodeState(clock, disk::history)
                disk.bindAuthority(state) { state.status().generation }
                val slow = object : ManagedWal by disk {
                    override suspend fun installTimeline(clusterId: String, definition: TimelineDefinition, joined: Boolean) {
                        disk.installTimeline(clusterId, definition, joined)
                        now += elapsedMillis * 1_000_000
                    }
                }
                val lifecycle = ManagedReplicationLifecycle(disk, state, {})
                val controls = HaControlService(slow, state, lifecycle, clock)
                try {
                    val frozen = controls.freeze(FreezeRequest(state.bootId, 1))
                    val root = TimelineDefinition(UUID.randomUUID().toString(), null, -1)
                    val request = PromoteRequest(state.bootId, 2, frozen.generation, UUID.randomUUID().toString(), root,
                        LeadershipToken(UUID.randomUUID().toString(), root.id, 1, 1), 10000)
                    if (elapsedMillis > 10000) {
                        assertFailsWith<ControlConflict> { controls.promote(request) }
                        assertEquals(NodeMode.FENCED, state.status().mode)
                        assertFailsWith<AuthorityRejected> { disk.submit(FlushEntry(1)) { _, _ -> }.await() }
                    } else {
                        controls.promote(request)
                        assertEquals(500, state.status().remainingGrantMillis)
                    }
                } finally { lifecycle.close() }
            }
        }
    }

    @Test fun `follower at empty sibling tenure switches without falsely diverging`(): Unit = runBlocking {
        withTimeout(5000) {
            val cluster = UUID.randomUUID().toString()
            val root = TimelineDefinition(UUID.randomUUID().toString(), null, -1)
            PersistentWal(directory.resolve("a")).use { a ->
                a.installTimeline(cluster, root, true)
                a.submit(FlushEntry(1)) { _, _ -> }.await()
                val old = TimelineDefinition(UUID.randomUUID().toString(), root.id, 0)
                a.installTimeline(cluster, old, true) // tenure without new writes
                PersistentWal(directory.resolve("b")).use { b ->
                    b.installTimeline(cluster, root, true)
                    b.submitReplica(a.getRecord(0)!!) { _, _ -> }.await()
                    val successor = TimelineDefinition(UUID.randomUUID().toString(), root.id, 0)
                    b.installTimeline(cluster, successor, true)
                    b.submit(FlushEntry(2)) { _, _ -> }.await()
                    val sb = ManagedNodeState(history = b::history)
                    val gen = sb.freeze(FreezeRequest(sb.bootId, 1))
                    sb.activate(PromoteRequest(sb.bootId, 2, gen, cluster, successor, LeadershipToken(UUID.randomUUID().toString(), successor.id, 1, 1), 10000))
                    val primary = ManagedReplicationLifecycle(b, sb, {})
                    val sa = ManagedNodeState(history = a::history)
                    val follower = ManagedReplicationLifecycle(a, sa, { record -> a.submitReplica(record) { _, _ -> }.await() }) { _, requests -> primary.stream(requests) }
                    try {
                        follower.follow(FollowRequest(sa.bootId, 1, "http://b:8080", "grpc://b:9090", b.history()!!))
                        while (a.history()!!.durablePosition?.lsn != 1L) delay(10)
                        assertEquals(b.getRecord(1), a.getRecord(1))
                    } finally { follower.close(); primary.close() }
                }
            }
        }
    }

    @Test fun `failed install leaves frozen node nonwritable and grant expiry cannot be renewed`(): Unit = runBlocking {
        PersistentWal(directory).use { wal ->
            var now = 0L
            val state = ManagedNodeState(MonotonicClock { now }, wal::history)
            wal.bindAuthority(state) { state.status().generation }
            val lifecycle = ManagedReplicationLifecycle(wal, state, {})
            val controls = HaControlService(wal, state, lifecycle)
            try {
                var frozen = controls.freeze(FreezeRequest(state.bootId, 1))
                val cluster = UUID.randomUUID().toString()
                val invalid = TimelineDefinition(UUID.randomUUID().toString(), UUID.randomUUID().toString(), -1)
                val bad = PromoteRequest(state.bootId, 2, frozen.generation, cluster, invalid,
                    LeadershipToken(UUID.randomUUID().toString(), invalid.id, 1, 1), 10000)
                assertFailsWith<ControlConflict> { controls.promote(bad) }
                assertFailsWith<AuthorityRejected> { wal.submit(FlushEntry(1)) { _, _ -> }.await() }
                frozen = controls.freeze(FreezeRequest(state.bootId, 3))
                val root = TimelineDefinition(UUID.randomUUID().toString(), null, -1)
                val request = bad.copy(sequence = 4, frozenGeneration = frozen.generation, timeline = root, token = bad.token.copy(timelineId = root.id))
                controls.promote(request)
                now = 10_000_000_000
                assertFailsWith<AuthorityRejected> { wal.submit(FlushEntry(1)) { _, _ -> }.await() }
                assertFailsWith<ControlConflict> { controls.renew(RenewRequest(state.bootId, 5, request.token, 10000)) }
            } finally { lifecycle.close() }
        }
    }
}
