package org.pirsbd.tsdb

import coordination.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.flow
import org.junit.jupiter.api.io.TempDir
import org.pirsbd.tsdb.api.impl.DefaultTSDB
import org.pirsbd.tsdb.wal.*
import org.pirsbd.tsdb.wal.mem.FlushEntry
import replication.coordination.*
import java.nio.file.Path
import java.util.UUID
import kotlin.test.*

class ManagedReplicationStreamTest {
    @TempDir lateinit var directory: Path
    private val cluster = UUID.randomUUID().toString()
    private val root = TimelineDefinition(UUID.randomUUID().toString(), null, -1)

    @Test fun `compatible nonempty session reconnects and resumes without another leader write`(): Unit = runBlocking {
        withTimeout(10000) {
            PersistentWal(directory.resolve("a")).use { a ->
                a.installTimeline(cluster, root, true)
                repeat(3) { a.submit(FlushEntry(it.toLong())) { _, _ -> }.await() }
                val sa = ManagedNodeState(history = a::history)
                val gen = sa.freeze(FreezeRequest(sa.bootId, 1))
                sa.activate(PromoteRequest(sa.bootId, 2, gen, cluster, root, LeadershipToken(java.util.UUID.randomUUID().toString(), root.id, 1, 1), 10000))
                val primary = ManagedReplicationLifecycle(a, sa, {})
                PersistentWal(directory.resolve("b")).use { b ->
                    val sb = ManagedNodeState(history = b::history)
                    val connections = java.util.concurrent.atomic.AtomicInteger()
                    val follower = ManagedReplicationLifecycle(b, sb, { record -> b.submitReplica(record) { _, _ -> }.await() }) { _, requests ->
                        val attempt = connections.incrementAndGet()
                        flow {
                            primary.stream(requests).collect { response ->
                                emit(response)
                                if (attempt == 1 && response.hasEntry()) throw io.grpc.Status.UNAVAILABLE.asException()
                            }
                        }
                    }
                    try {
                        follower.follow(FollowRequest(sb.bootId, 1, "http://a:8080", "grpc://a:9090", a.history()!!))
                        while (b.history()?.durablePosition?.lsn != 2L) delay(10)
                        assertEquals(2, connections.get())
                        assertEquals(a.getRecord(2), b.getRecord(2))
                    } finally { follower.close(); primary.close() }
                }
            }
        }
    }

    @Test fun `durable WAL tip is not applied progress while replica application is blocked`(): Unit = runBlocking {
        val entered = java.util.concurrent.CountDownLatch(1)
        val release = java.util.concurrent.CountDownLatch(1)
        PersistentWal(directory).use { wal ->
            wal.installTimeline(cluster, root, true)
            val write = wal.submitReplica(ReplicatedWalRecord(WalIdentity(cluster, root.id), 0, FlushEntry(1))) { _, _ ->
                entered.countDown()
                check(release.await(5, java.util.concurrent.TimeUnit.SECONDS))
            }
            try {
                assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS))
                assertEquals(WalPosition(root.id, 0), wal.history()!!.durablePosition)
                assertNull(wal.appliedPosition())
                assertFalse(write.isCompleted)
            } finally { release.countDown() }
            write.await()
            assertEquals(WalPosition(root.id, 0), wal.appliedPosition())
        }
    }

    @Test fun `managed follower resumes recovered history catches idle leader and crosses flushed timeline`(): Unit = runBlocking {
        withTimeout(10000) {
            PersistentWal(directory.resolve("a")).use { a ->
                a.installTimeline(cluster, root, true)
                a.submit(FlushEntry(1)) { _, _ -> }.await()
                PersistentWal(directory.resolve("b")).use { b ->
                    b.installTimeline(cluster, root, true)
                    b.submitReplica(a.getRecord(0)!!) { _, _ -> }.await()
                }
                a.submit(FlushEntry(2)) { _, _ -> }.await()
                val child = TimelineDefinition(UUID.randomUUID().toString(), root.id, 1)
                a.installTimeline(cluster, child, true)
                a.submit(FlushEntry(3)) { _, _ -> }.await()
                val sa = ManagedNodeState(history = a::history)
                val generation = sa.freeze(FreezeRequest(sa.bootId, 1))
                val token = LeadershipToken(UUID.randomUUID().toString(), child.id, 1, 1)
                sa.activate(PromoteRequest(sa.bootId, 2, generation, cluster, child, token, 10000))
                val primary = ManagedReplicationLifecycle(a, sa, {})
                PersistentWal(directory.resolve("b")).use { b ->
                    DefaultTSDB(directory.resolve("b"), wal = b).use { db ->
                        val sb = ManagedNodeState(history = b::history)
                        val follower = ManagedReplicationLifecycle(b, sb, db::applyReplica) { _, requests -> primary.stream(requests) }
                        try {
                            follower.follow(FollowRequest(sb.bootId, 1, "http://a:8080", "grpc://a:9090", a.history()!!))
                            while (b.history()!!.durablePosition?.lsn != 2L) delay(10)
                            assertEquals(a.getRecord(2), b.getRecord(2))
                            follower.stopAndDrain(FreezeRequest(sb.bootId, 2))
                            assertEquals(NodeMode.FENCED, sb.status().mode)
                        } finally { follower.close() }
                    }
                }
                primary.close()
            }
        }
    }
}
