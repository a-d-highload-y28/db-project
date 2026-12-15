package org.pirsbd.tsdb

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.io.TempDir
import org.pirsbd.tsdb.wal.*
import org.pirsbd.tsdb.wal.mem.*
import org.pirsbd.tsdb.api.Label
import org.pirsbd.tsdb.api.Labels
import java.nio.file.Path
import java.util.UUID
import kotlin.test.*

class ManagedWalRecoveryTest {
    @TempDir lateinit var directory: Path
    private val cluster = UUID.randomUUID().toString()
    private val root = TimelineDefinition(UUID.randomUUID().toString(), null, -1)

    @Test fun `managed typed records retain original identity through restart and quarantine`(): Unit = runBlocking {
        val labels = Labels.of(Label("__name__", "cpu"))
        val entries = listOf(SeriesPayload(listOf(SeriesEntry(labels))),
            SamplePayload(listOf(SampleEntry(labels, 10, 4.0))), TombstonePayload(labels, 0, 5), FlushEntry(20))
        PersistentWal(directory).use { wal ->
            wal.installTimeline(cluster, root, true)
            entries.forEachIndexed { index, entry ->
                wal.submitReplica(ReplicatedWalRecord(WalIdentity(cluster, root.id), index.toLong(), entry)) { _, _ -> }.await()
            }
            assertEquals(WalPosition(root.id, 3), wal.barrier())
            wal.quarantine("abandoned suffix")
        }
        PersistentWal(directory).use { wal ->
            assertTrue(wal.history()!!.quarantined)
            entries.forEachIndexed { index, entry ->
                assertEquals(ReplicatedWalRecord(WalIdentity(cluster, root.id), index.toLong(), entry), wal.getRecord(index.toLong()))
            }
            assertFailsWith<IllegalStateException> { wal.submit(FlushEntry(50)) { _, _ -> }.await() }
        }
    }

    @Test fun `gaps duplicates foreign clusters and wrong timelines leave writer usable`() = runBlocking {
        PersistentWal(directory).use { wal ->
            wal.installTimeline(cluster, root, true)
            val valid = ReplicatedWalRecord(WalIdentity(cluster, root.id), 0, FlushEntry(1))
            for (record in listOf(valid.copy(lsn = 1), valid.copy(identity = WalIdentity(UUID.randomUUID().toString(), root.id)),
                valid.copy(identity = WalIdentity(cluster, UUID.randomUUID().toString())))) {
                assertFailsWith<IllegalArgumentException> { wal.submitReplica(record) { _, _ -> }.await() }
                assertNull(wal.getAt(0))
            }
            wal.submitReplica(valid) { _, _ -> }.await()
            assertFailsWith<IllegalArgumentException> { wal.submitReplica(valid) { _, _ -> }.await() }
            assertEquals(1L, wal.submit(FlushEntry(2)) { _, _ -> }.await())
        }
    }

    @Test fun `legacy records cannot be adopted into managed history`() = runBlocking {
        PersistentWal(directory).use { it.submit(FlushEntry(1)) { _, _ -> }.await() }
        PersistentWal(directory).use { wal ->
            assertFailsWith<IllegalArgumentException> { wal.installTimeline(cluster, root, true) }
            assertNull(wal.history())
            assertEquals(FlushEntry(1), wal.getAt(0))
        }
    }
}
