package org.pirsbd.tsdb

import kotlinx.coroutines.*
import org.junit.jupiter.api.io.TempDir
import org.pirsbd.tsdb.api.Label
import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.wal.PersistentWal
import org.pirsbd.tsdb.wal.mem.*
import replication.coordination.*
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.test.*

class ManagedMutationAuthorityTest {
    @TempDir lateinit var directory: Path

    @Test fun `queued inserts deletes flushes and automatic flush batch reject invalidated generation`(): Unit = runBlocking {
        val labels = Labels.of(Label("__name__", "cpu"))
        val operations = listOf(listOf(SamplePayload(listOf(SampleEntry(labels, 1, 2.0)))),
            listOf(TombstonePayload(labels, 0, 3)), listOf(FlushEntry(2)),
            listOf(SamplePayload(listOf(SampleEntry(labels, 1, 2.0))), FlushEntry(2)))
        operations.forEachIndexed { index, batch ->
            val entered = CountDownLatch(1)
            val release = CountDownLatch(1)
            var generation = 1L
            PersistentWal(directory.resolve("$index")).use { wal ->
                wal.bindAuthority(MutationAuthority { captured ->
                    if (captured != generation) throw AuthorityRejected("stale generation")
                }) { generation }
                val first = wal.submit({ entered.countDown(); check(release.await(5, TimeUnit.SECONDS)); batch }) { _, _ -> }
                assertTrue(entered.await(5, TimeUnit.SECONDS))
                val queued = wal.submit(batch.first()) { _, _ -> }
                generation = 2
                release.countDown()
                assertFailsWith<AuthorityRejected> { first.await() }
                assertFailsWith<AuthorityRejected> { queued.await() }
                assertNull(wal.getAt(0))
                assertEquals(0, wal.submit(FlushEntry(3)) { _, _ -> }.await())
            }
        }
    }

    @Test fun `expiry during apply cannot report success but does not erase durable suffix`(): Unit = runBlocking {
        var live = true
        PersistentWal(directory).use { wal ->
            wal.bindAuthority(MutationAuthority { if (!live) throw AuthorityRejected("expired") }) { 1 }
            assertFailsWith<AuthorityRejected> { wal.submit(FlushEntry(1)) { _, _ -> live = false }.await() }
            assertEquals(FlushEntry(1), wal.getAt(0))
        }
    }

    @Test fun `standalone works without any managed authority`() = runBlocking {
        PersistentWal(directory).use { wal -> assertEquals(0, wal.submit(FlushEntry(1)) { _, _ -> }.await()) }
    }
}
