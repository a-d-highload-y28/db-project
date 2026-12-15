package org.pirsbd.tsdb.ha

import kotlinx.coroutines.*
import org.junit.jupiter.api.Tag
import org.pirsbd.tsdb.wal.TimelineDefinition
import replication.coordination.NodeMode
import java.util.UUID
import kotlin.test.*

@Tag("etcd-integration")
class EtcdCoordinatorIntegrationTest {
    @Test fun `unfinished bootstrap is recoverable only by original storage identity before first READY`(): Unit = runBlocking {
        val config = settings(endpoints = System.getenv("ETCD_ENDPOINTS")!!.split(","))
        EtcdCoordinator(config).use { coordinator ->
            val root = TimelineDefinition(UUID.randomUUID().toString(), null, -1)
            val member = MemberStatus(config.nodeId, UUID.randomUUID().toString(), NodeMode.FENCED, null, UUID.randomUUID().toString())
            val first = coordinator.tryAcquire(member, root, null, true)!!
            assertTrue(coordinator.release(first.token))
            val pending = coordinator.readView()
            assertFalse(pending.bootstrapIntent!!.completed)
            assertNull(coordinator.tryAcquire(member.copy(storageId = UUID.randomUUID().toString()), root, pending.headRevision, true))
            val recovered = coordinator.tryAcquire(member.copy(bootId = UUID.randomUUID().toString()), root, pending.headRevision, true)!!
            assertEquals(pending.headRevision, coordinator.readView().headRevision)
            assertEquals(1, coordinator.readView().timelines.size)
            assertTrue(coordinator.publishReady(recovered.token))
            assertTrue(coordinator.readView().bootstrapIntent!!.completed)
            assertTrue(coordinator.release(recovered.token))
            assertNull(coordinator.tryAcquire(member, root, pending.headRevision, true))
        }
    }

    @Test fun `atomic initialization concurrent ownership and stale tokens preserve permanent history`(): Unit = runBlocking {
        val endpoints = System.getenv("ETCD_ENDPOINTS")?.split(",") ?: error("ETCD_ENDPOINTS required")
        val config = settings(endpoints = endpoints)
        val other = config.copy(nodeId = UUID.randomUUID().toString())
        EtcdCoordinator(config).use { a ->
            EtcdCoordinator(other).use { b ->
                val root = TimelineDefinition(UUID.randomUUID().toString(), null, -1)
                val ma = MemberStatus(config.nodeId, UUID.randomUUID().toString(), NodeMode.FENCED, null, UUID.randomUUID().toString())
                val mb = ma.copy(nodeId = other.nodeId)
                assertNull(b.tryAcquire(mb, root, null, true))
                val results = coroutineScope { listOf(
                    async { a.tryAcquire(ma, root, null, true) },
                    async { a.tryAcquire(ma, root.copy(id = UUID.randomUUID().toString()), null, true) },
                ).awaitAll() }
                val first = results.filterNotNull().single()
                assertNotNull(a.confirm(first.token))
                assertTrue(a.publishReady(first.token))
                assertNull(b.tryAcquire(mb, root.copy(id = UUID.randomUUID().toString()), a.readView().headRevision, false))
                assertTrue(a.release(first.token))
                val view = a.readView()
                assertTrue(view.initialized)
                assertEquals(first.token.timelineId, view.head)
                val child = TimelineDefinition(UUID.randomUUID().toString(), view.head, -1)
                val joined = mb.copy(history = org.pirsbd.tsdb.wal.HistorySnapshot(config.clusterId, view.head!!, view.timelines, null, true, false))
                val successor = b.tryAcquire(joined, child, view.headRevision, false)!!
                assertFalse(a.release(first.token))
                assertFalse(a.publishReady(first.token))
                assertEquals(successor.token.nodeId, a.readView().leader!!.nodeId)
                assertTrue(b.release(successor.token))
                assertEquals(2, b.readView().timelines.size)
                assertNull(a.tryAcquire(ma, root, null, true))
            }
        }
    }
}
