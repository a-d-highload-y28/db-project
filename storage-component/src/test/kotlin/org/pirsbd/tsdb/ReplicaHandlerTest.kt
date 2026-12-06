package org.pirsbd.tsdb

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.io.TempDir
import org.pirsbd.tsdb.TestLabels.drain
import org.pirsbd.tsdb.api.Label
import org.pirsbd.tsdb.api.Sample
import org.pirsbd.tsdb.api.TSDB
import org.pirsbd.tsdb.api.TimeRange
import org.pirsbd.tsdb.api.impl.DefaultTSDB
import org.pirsbd.tsdb.replication_component.contract.WalEntryDto
import replication.handlers.replica.DefaultReplicaHandler
import java.nio.file.Path
import kotlin.io.path.listDirectoryEntries
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class ReplicaHandlerTest {
    @TempDir
    private lateinit var dir: Path

    @Test
    fun `replica handler translates entries using the TSDB API`() = runBlocking {
        val labels = listOf(Label("__name__", "cpu"), Label("host", "a"))
        val database: TSDB = DefaultTSDB(dir)
        database.use { db ->
            val replica = DefaultReplicaHandler(db)
            fun readSamples(): List<Sample> = db.querier(TimeRange(0L, 30L)).use { querier ->
                drain(querier.select(emptyList())).flatMap { it.second }
            }

            replica.apply(WalEntryDto.Series(listOf(WalEntryDto.SeriesItem(labels))))
            replica.apply(
                WalEntryDto.Sample(
                    listOf(WalEntryDto.SampleItem(labels, 10L, 1.5), WalEntryDto.SampleItem(labels, 20L, 2.5)),
                ),
            )
            assertEquals(listOf(Sample(10L, 1.5), Sample(20L, 2.5)), readSamples())
            assertEquals(0, dir.listDirectoryEntries().size)

            replica.apply(WalEntryDto.Flush(20L))
            assertEquals(1, dir.listDirectoryEntries().size)
            replica.apply(WalEntryDto.Tombstone(listOf(Label("host", "a")), 10L, 10L))
            assertEquals(listOf(Sample(20L, 2.5)), readSamples())

            replica.apply(WalEntryDto.Tombstone(emptyList(), 20L, 20L))
            assertEquals(emptyList(), readSamples())
        }
    }

    @Test
    fun `replica handler rejects an unspecified entry`() {
        runBlocking {
            val database: TSDB = DefaultTSDB(dir)
            database.use { db ->
                assertFailsWith<IllegalArgumentException> {
                    DefaultReplicaHandler(db).apply(WalEntryDto.Unspecified)
                }
            }
        }
    }
}
