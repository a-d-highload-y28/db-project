package org.pirsbd.tsdb

import kotlinx.coroutines.*
import org.junit.jupiter.api.io.TempDir
import org.pirsbd.tsdb.wal.*
import org.pirsbd.tsdb.wal.disk.WalHistoryStore
import org.pirsbd.tsdb.wal.mem.FlushEntry
import java.io.IOException
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.test.*

class WalTimelineBoundaryTest {
    @TempDir lateinit var directory: Path
    private val cluster = UUID.randomUUID().toString()
    private val root = TimelineDefinition(UUID.randomUUID().toString(), null, -1)

    @Test fun `empty volume identity survives reopen without joining or restoring write authority`() {
        val first = PersistentWal(directory).use { wal -> assertNull(wal.history()); wal.storageId() }
        PersistentWal(directory).use { wal ->
            assertEquals(first, wal.storageId())
            assertNull(wal.history())
        }
        PersistentWal(directory.resolve("other")).use { wal -> assertNotEquals(first, wal.storageId()) }
    }

    @Test fun `crash boundary before first child batch recovers the inherited durable tip`(): Unit = runBlocking {
        val child = TimelineDefinition(UUID.randomUUID().toString(), root.id, 0)
        PersistentWal(directory).use { wal ->
            wal.installTimeline(cluster, root, true)
            wal.submit(FlushEntry(1)) { _, _ -> }.await()
            wal.installTimeline(cluster, child, true)
        }
        PersistentWal(directory).use { wal ->
            assertEquals(child.id, wal.history()!!.activeTimelineId)
            assertEquals(WalPosition(root.id, 0), wal.history()!!.durablePosition)
            assertEquals(1, wal.submit(FlushEntry(2)) { _, _ -> }.await())
            assertEquals(child.id, wal.getRecord(1)!!.identity.timelineId)
        }
    }

    @Test fun `timeline install is serialized after a complete batch`() = runBlocking {
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        PersistentWal(directory).use { wal ->
            wal.installTimeline(cluster, root, true)
            val write = wal.submit({ entered.countDown(); check(release.await(5, TimeUnit.SECONDS)); listOf(FlushEntry(1), FlushEntry(2)) }) { _, _ -> }
            assertTrue(entered.await(5, TimeUnit.SECONDS))
            val child = TimelineDefinition(UUID.randomUUID().toString(), root.id, 1)
            val install = async(Dispatchers.IO) { wal.installTimeline(cluster, child, true) }
            release.countDown()
            assertEquals(1, write.await())
            install.await()
            wal.submit(FlushEntry(3)) { _, _ -> }.await()
            assertEquals(root.id, wal.getRecord(1)!!.identity.timelineId)
            assertEquals(child.id, wal.getRecord(2)!!.identity.timelineId)
        }
        PersistentWal(directory).use { wal -> assertEquals(2, wal.history()!!.durablePosition!!.lsn) }
    }

    @Test fun `manifest failures reopen with complete old or new identity never partial JSON`() {
        listOf("before-rename", "after-rename", "file-sync", "directory-sync").forEach { phase ->
            val path = directory.resolve(phase)
            WalHistoryStore(path).install(cluster, root, true)
            val child = TimelineDefinition(UUID.randomUUID().toString(), root.id, -1)
            val store = WalHistoryStore(path) { at -> if (at == phase) throw IOException("injected $phase") }
            assertFailsWith<IOException> { store.install(cluster, child, true) }
            val recovered = WalHistoryStore(path).load()!!
            assertTrue(recovered.activeTimelineId in listOf(root.id, child.id))
        }
    }
}
