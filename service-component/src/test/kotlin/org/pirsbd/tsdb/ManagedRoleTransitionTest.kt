package org.pirsbd.tsdb

import coordination.*
import kotlinx.coroutines.*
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
