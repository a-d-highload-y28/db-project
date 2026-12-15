package org.pirsbd.tsdb

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.io.TempDir
import org.pirsbd.tsdb.TestLabels.drain
import org.pirsbd.tsdb.TestLabels.metric
import org.pirsbd.tsdb.api.Sample
import org.pirsbd.tsdb.api.TSDBConfig
import org.pirsbd.tsdb.api.TimeRange
import org.pirsbd.tsdb.api.impl.DefaultTSDB
import org.pirsbd.tsdb.wal.mem.FlushEntry
import org.pirsbd.tsdb.wal.mem.MemoryWal
import org.pirsbd.tsdb.wal.mem.SampleEntry
import org.pirsbd.tsdb.wal.mem.SamplePayload
import org.pirsbd.tsdb.wal.mem.SeriesEntry
import org.pirsbd.tsdb.wal.mem.SeriesPayload
import org.pirsbd.tsdb.wal.mem.TombstonePayload
import java.nio.file.Path
import kotlin.io.path.listDirectoryEntries
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class MutationReplayTest {
    @TempDir
    private lateinit var directory: Path
    private val cpu = metric("cpu")

    @Test
    fun `received entries are logged once and only recorded flushes run`() = runBlocking {
        val wal = MemoryWal()
        DefaultTSDB(directory, TSDBConfig(headWindow = 5L), wal).use { db ->
            val entries = listOf(
                SeriesPayload(listOf(SeriesEntry(cpu))),
                SamplePayload(listOf(SampleEntry(cpu, 10L, 1.0), SampleEntry(cpu, 20L, 2.0))),
                FlushEntry(20L),
                FlushEntry(20L),
                SamplePayload(listOf(SampleEntry(cpu, 15L, 1.5))),
                FlushEntry(20L),
                TombstonePayload(cpu, 10L, 10L),
            )
            db.appender().use { appender ->
                appender.append(entries[0])
                appender.append(entries[1])
                assertEquals(0, directory.listDirectoryEntries().size)

                appender.append(entries[2])
                appender.append(entries[3])
                assertEquals(1, directory.listDirectoryEntries().size)

                appender.append(entries[4])
                appender.append(entries[5])
                assertEquals(2, directory.listDirectoryEntries().size)
                assertEquals(listOf(Sample(10L, 1.0), Sample(15L, 1.5), Sample(20L, 2.0)), read(db))

                appender.append(entries[6])
                assertEquals(listOf(Sample(15L, 1.5), Sample(20L, 2.0)), read(db))
            }
            assertEquals(entries, entries.indices.map { wal.getAt(it.toLong()) })
            assertNull(wal.getAt(entries.size.toLong()))
        }
    }

    @Test
    fun `a batch records explicit series samples and auto flush separately and notifies once`() = runBlocking {
        val notifications = mutableListOf<Long>()
        val wal = MemoryWal(afterApply = { notifications.add(it) })
        val idle = metric("idle")
        DefaultTSDB(directory, TSDBConfig(headWindow = 5L), wal).use { db ->
            db.appender().use { appender ->
                appender.add(metric("abandoned"))
                appender.rollback()
                appender.commit()
                assertNull(wal.getAt(0L))

                appender.add(idle)
                appender.add(cpu, 10L, 1.0)
                appender.add(cpu, 20L, 2.0)
                appender.commit()
            }
            assertEquals(listOf(2L), notifications)
            assertEquals(SeriesPayload(listOf(SeriesEntry(idle))), wal.getAt(0L))
            assertEquals(
                SamplePayload(listOf(SampleEntry(cpu, 10L, 1.0), SampleEntry(cpu, 20L, 2.0))),
                wal.getAt(1L),
            )
            assertEquals(FlushEntry(15L), wal.getAt(2L))
            assertEquals(1, directory.listDirectoryEntries().size)

            db.delete(cpu, TimeRange(10L, 10L))
            db.flush()
            assertEquals(TombstonePayload(cpu, 10L, 10L), wal.getAt(3L))
            assertEquals(FlushEntry(Long.MAX_VALUE), wal.getAt(4L))
            assertEquals(listOf(2L, 3L, 4L), notifications)
            assertEquals(listOf(Sample(20L, 2.0)), read(db))
        }
    }

    private fun read(db: DefaultTSDB): List<Sample> = db.querier(TimeRange(0L, 30L)).use {
        drain(it.select(emptyList())).flatMap { series -> series.second }
    }
}
