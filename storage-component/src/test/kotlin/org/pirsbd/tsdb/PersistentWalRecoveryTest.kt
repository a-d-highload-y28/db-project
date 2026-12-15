package org.pirsbd.tsdb

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.io.TempDir
import org.pirsbd.tsdb.TestLabels.drain
import org.pirsbd.tsdb.TestLabels.metric
import org.pirsbd.tsdb.api.Label
import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.api.Sample
import org.pirsbd.tsdb.api.TSDBConfig
import org.pirsbd.tsdb.api.TimeRange
import org.pirsbd.tsdb.api.impl.DefaultTSDB
import org.pirsbd.tsdb.wal.PersistentWal
import org.pirsbd.tsdb.wal.mem.FlushEntry
import org.pirsbd.tsdb.wal.mem.SampleEntry
import org.pirsbd.tsdb.wal.mem.SamplePayload
import org.pirsbd.tsdb.wal.mem.TombstonePayload
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class PersistentWalRecoveryTest {
    @TempDir
    private lateinit var directory: Path
    private val cpu = metric("cpu")

    @Test
    fun `restart replays flushes and deletes and recovers a batch that was not applied`() = runBlocking {
        open().use { db ->
            db.appender().use {
                it.add(cpu, 10L, 1.0)
                it.add(cpu, 25L, 2.0)
                it.commit()
            }
            db.flush(30L)
            db.delete(cpu, TimeRange(10L, 10L))
        }

        val notApplied = SamplePayload(listOf(SampleEntry(cpu, 40L, 3.0)))
        PersistentWal(directory).use { wal ->
            assertFailsWith<IllegalStateException> {
                wal.submit(notApplied) { _, _ -> error("stopped after sync, before apply") }.await()
            }
        }

        val expected = listOf(Sample(25L, 2.0), Sample(40L, 3.0))
        repeat(2) { open().use { db -> assertEquals(expected, samples(db)) } }
        PersistentWal(directory).use { wal ->
            assertEquals(notApplied, wal.getAt(4L))
            assertEquals(5L, wal.submit(FlushEntry(50L)) { _, _ -> }.await())
        }
        open().use { db -> assertEquals(expected, samples(db)) }
    }

    @Test
    fun `a failed sync does not apply or expose the batch`() = runBlocking {
        val enteredSync = CountDownLatch(1)
        val releaseSync = CountDownLatch(1)
        val notifications = mutableListOf<Long>()
        val applied = mutableListOf<Long>()
        PersistentWal(
            directory = directory,
            afterApply = { notifications.add(it) },
            force = {
                enteredSync.countDown()
                check(releaseSync.await(5, TimeUnit.SECONDS))
                throw IOException("injected WAL sync failure")
            },
        ).use { wal ->
            val write = wal.submit(
                prepare = { listOf(FlushEntry(10L), FlushEntry(20L)) },
                apply = { _, lsn -> applied.add(lsn) },
            )
            try {
                assertTrue(enteredSync.await(5, TimeUnit.SECONDS))
                assertFalse(write.isCompleted)
                assertNull(wal.getAt(0L))
                assertTrue(applied.isEmpty())
                assertTrue(notifications.isEmpty())
            } finally {
                releaseSync.countDown()
            }
            assertFailsWith<IOException> { write.await() }
            assertTrue(applied.isEmpty())
            assertTrue(notifications.isEmpty())
        }
    }

    @Test
    fun `one WAL sync precedes every apply and the batch notification`() = runBlocking {
        val events = mutableListOf<String>()
        PersistentWal(
            directory = directory,
            afterApply = { events.add("notify $it") },
            force = { channel ->
                channel.force(true)
                events.add("sync")
            },
        ).use { wal ->
            val lastLsn = wal.submit(
                prepare = { listOf(FlushEntry(10L), FlushEntry(20L)) },
                apply = { _, lsn -> events.add("apply $lsn") },
            ).await()

            assertEquals(1L, lastLsn)
            assertEquals(listOf("sync", "apply 0", "apply 1", "notify 1"), events)
        }
    }

    @Test
    fun `opening a persistent WAL leaves legacy blocks untouched`() = runBlocking {
        DefaultTSDB(directory).use { db ->
            db.appender().use {
                it.add(cpu, 10L, 1.0)
                it.commit()
            }
        }

        assertFailsWith<IllegalStateException> { PersistentWal(directory) }
        assertFalse(Files.exists(directory.resolve("wal")))
        DefaultTSDB(directory).use { db -> assertEquals(listOf(Sample(10L, 1.0)), samples(db)) }
    }

    @Test
    fun `missing WAL history does not replace surviving flushed blocks`() = runBlocking {
        open().use { db ->
            db.appender().use {
                it.add(cpu, 10L, 1.0)
                it.commit()
            }
            db.flush()
        }
        val metadata = Files.walk(directory.resolve("wal-blocks")).use { paths ->
            paths.filter { it.fileName.toString() == "meta.json" }.findFirst().orElseThrow()
        }
        Files.delete(directory.resolve("wal/000000"))

        assertFailsWith<IllegalStateException> { open().close() }
        assertTrue(Files.isRegularFile(metadata))
    }

    @Test
    fun `a reversed tombstone is rejected before recording and the writer stays usable`() = runBlocking {
        val wal = PersistentWal(directory)
        DefaultTSDB(directory, wal = wal).use { db ->
            db.appender().use {
                assertFailsWith<IllegalArgumentException> { it.append(TombstonePayload(cpu, 20L, 10L)) }
            }
            assertNull(wal.getAt(0L))
            db.appender().use {
                it.add(cpu, 10L, 1.0)
                it.commit()
            }
        }
        open().use { db -> assertEquals(listOf(Sample(10L, 1.0)), samples(db)) }
    }

    @Test
    fun `direct samples identify the same series before and after replay regardless of label order`() = runBlocking {
        val labels = Labels.of(Label("__name__", "cpu"), Label("zone", "west"))
        val reversed = Labels(labels.reversed())
        val expected = listOf(labels to listOf(Sample(10L, 1.0), Sample(20L, 2.0)))
        open().use { db ->
            db.appender().use {
                it.append(SamplePayload(listOf(SampleEntry(labels, 10L, 1.0), SampleEntry(reversed, 20L, 2.0))))
            }
            db.querier(TimeRange(0L, 100L)).use { assertEquals(expected, drain(it.select(emptyList()))) }
        }
        open().use { db ->
            db.querier(TimeRange(0L, 100L)).use { assertEquals(expected, drain(it.select(emptyList()))) }
        }
    }

    private fun open(): DefaultTSDB = DefaultTSDB(directory, TSDBConfig(headWindow = 10L), PersistentWal(directory))

    private fun samples(db: DefaultTSDB): List<Sample> =
        db.querier(TimeRange(0L, 100L)).use { query -> drain(query.select(emptyList())).flatMap { it.second } }
}
