package org.pirsbd.tsdb.wal.disk

import org.junit.jupiter.api.Assumptions.assumeFalse
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.io.TempDir
import org.pirsbd.tsdb.api.Label
import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.wal.WalRecord
import org.pirsbd.tsdb.wal.mem.FlushEntry
import org.pirsbd.tsdb.wal.mem.SampleEntry
import org.pirsbd.tsdb.wal.mem.SamplePayload
import org.pirsbd.tsdb.wal.mem.SeriesEntry
import org.pirsbd.tsdb.wal.mem.SeriesPayload
import org.pirsbd.tsdb.wal.mem.TombstonePayload
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption.WRITE
import java.nio.file.attribute.PosixFilePermissions
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS
import java.util.zip.CRC32C
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class SegmentedWalLogTest {
    @TempDir
    private lateinit var directory: Path

    @Test
    fun `reopens all typed entries with their LSNs and reuses a durable series ID`() {
        val cpu = Labels.of(Label("__name__", "cpu"), Label("zone", "日本\u0000"))
        val ram = Labels.of(Label("__name__", "ram"))
        val selector = Labels(listOf(Label("zone", "日本\u0000"), Label("__name__", "cpu")))
        val nanBits = 0x7ff8_0000_0000_1234L
        val samples = SamplePayload(listOf(
            SampleEntry(cpu, Long.MAX_VALUE, Double.fromBits(nanBits)),
            SampleEntry(ram, Long.MIN_VALUE, -0.0),
        ))
        val entries = listOf(
            SeriesPayload(listOf(SeriesEntry(cpu))),
            samples,
            TombstonePayload(selector, -5, 400),
            FlushEntry(Long.MAX_VALUE),
            SeriesPayload(listOf(SeriesEntry(cpu), SeriesEntry(ram))),
            SamplePayload(emptyList()),
        )

        SegmentedWalLog(directory).use { wal ->
            assertEquals(0L, wal.nextLsn)
            assertEquals(3L, wal.append(entries.take(4)))
        }
        SegmentedWalLog(directory).use { wal ->
            assertEquals(4L, wal.nextLsn)
            assertEquals(5L, wal.append(entries.drop(4)))
        }
        SegmentedWalLog(directory).use { wal ->
            val replayed = mutableListOf<WalRecord>()
            wal.replay { replayed.add(it) }
            assertEquals(entries.mapIndexed { i, entry -> WalRecord(i.toLong(), entry) }, replayed)
            assertEquals(nanBits, (wal.getAt(1) as SamplePayload).entries.first().value.toRawBits())
            assertEquals(6L, wal.nextLsn)
            assertNull(wal.getAt(-1))
            assertNull(wal.getAt(6))
        }
        val file = ByteBuffer.wrap(Files.readAllBytes(segment(0)))
        val firstLength = file.getShort(1).toInt() and 0xffff
        assertEquals(2, file.getInt(7 + 13))
        assertEquals(0, file.getInt(7 + firstLength + 7 + 13))
    }

    @Test
    fun `writes checksummed full first middle and last fragments and pads a short page tail`() {
        val first = TombstonePayload(Labels.of(Label("a", "x".repeat(32_704))), 0, 1)
        val next = TombstonePayload(Labels.of(Label("b", "y".repeat(2 * PAGE))), 2, 3)
        SegmentedWalLog(directory).use { wal ->
            wal.append(listOf(first))
            wal.append(listOf(next))
        }
        val bytes = Files.readAllBytes(segment(0))
        assertEquals(32_762, readFragment(bytes, 0, 1))
        assertTrue(bytes.copyOfRange(32_762, PAGE).all { it == 0.toByte() })
        assertEquals(2 * PAGE, readFragment(bytes, PAGE, 2))
        assertEquals(3 * PAGE, readFragment(bytes, 2 * PAGE, 3))
        assertEquals(bytes.size, readFragment(bytes, 3 * PAGE, 4))

        SegmentedWalLog(directory).use { wal ->
            assertEquals(first, wal.getAt(0))
            assertEquals(next, wal.getAt(1))
        }
    }

    @Test
    fun `rotates before writing the batch and reserves an oversized segment for one batch`() {
        val regular = TombstonePayload(Labels.of(Label("a", "x".repeat(PAGE - 160))), 0, 1)
        val oversized = TombstonePayload(Labels.of(Label("b", "y".repeat(2 * PAGE))), 2, 3)
        SegmentedWalLog(directory, PAGE).use { wal ->
            wal.append(listOf(regular))
            assertEquals(2L, wal.append(listOf(regular, FlushEntry(33))))
            assertEquals(4L, wal.append(listOf(oversized, FlushEntry(44))))
            assertEquals(5L, wal.append(listOf(FlushEntry(55))))
        }
        assertEquals(PAGE.toLong(), Files.size(segment(0)))
        assertEquals(PAGE.toLong(), Files.size(segment(1)))
        assertTrue(Files.size(segment(2)) > 2L * PAGE)
        assertTrue(Files.size(segment(3)) < PAGE)
        SegmentedWalLog(directory, PAGE).use { wal ->
            assertEquals(listOf(regular, regular, FlushEntry(33), oversized, FlushEntry(44), FlushEntry(55)),
                (0L..5L).map(wal::getAt))
            assertEquals(6L, wal.append(listOf(FlushEntry(66))))
        }
    }

    @Test
    fun `lookup after reopening reads only the batch covering that LSN`() {
        val regular = TombstonePayload(Labels.of(Label("a", "x".repeat(PAGE - 160))), 0, 1)
        val cpu = Labels.of(Label("__name__", "cpu"))
        val samples = SamplePayload(listOf(SampleEntry(cpu, 5, 9.0)))
        SegmentedWalLog(directory, PAGE).use { wal ->
            wal.append(listOf(SeriesPayload(listOf(SeriesEntry(cpu))), regular))
            wal.append(listOf(regular, samples))
            wal.append(listOf(FlushEntry(9), FlushEntry(10)))
        }
        SegmentedWalLog(directory, PAGE).use { wal ->
            overwriteByte(segment(0), 7, 0)
            assertEquals(samples, wal.getAt(3))
            val second = Files.readAllBytes(segment(1))
            val firstBatchEnd = 7 + (ByteBuffer.wrap(second).getShort(1).toInt() and 0xffff)
            overwriteByte(segment(1), firstBatchEnd.toLong() + 7, 0)
            assertEquals(samples, wal.getAt(3))
            assertFailsWith<IOException> { wal.getAt(4) }
        }
    }

    @Test
    fun `incomplete final headers payloads and fragment sequences truncate the whole batch`() {
        val large = TombstonePayload(Labels.of(Label("a", "x".repeat(2 * PAGE))), 0, 1)
        for ((i, bytesRetained) in listOf(1L, 3L, 8L, PAGE.toLong(), 2L * PAGE + 9).withIndex()) {
            val child = directory.resolve("case-$i")
            val file = child.resolve("000000")
            var prefixSize = 0L
            SegmentedWalLog(child).use { wal ->
                wal.append(listOf(FlushEntry(10)))
                prefixSize = Files.size(file)
                wal.append(listOf(large, FlushEntry(20)))
            }
            val tail = if (bytesRetained == PAGE.toLong()) bytesRetained else prefixSize + bytesRetained
            FileChannel.open(file, WRITE).use { it.truncate(tail) }
            SegmentedWalLog(child).use { wal ->
                assertEquals(prefixSize, Files.size(file))
                assertEquals(1L, wal.nextLsn)
                assertEquals(FlushEntry(10), wal.getAt(0))
                assertNull(wal.getAt(1))
                assertEquals(1L, wal.append(listOf(FlushEntry(30))))
            }
            SegmentedWalLog(child).use { wal -> assertEquals(FlushEntry(30), wal.getAt(1)) }
        }
    }

    @Test
    fun `rejects checksum mismatch without truncating even in the final segment`() {
        SegmentedWalLog(directory).use { it.append(listOf(FlushEntry(10))) }
        val size = Files.size(segment(0))
        overwriteByte(segment(0), 7, 0)
        assertFailsWith<IOException> { SegmentedWalLog(directory).close() }
        assertEquals(size, Files.size(segment(0)))
    }

    @Test
    fun `rejects segment and LSN gaps`() {
        writeFullBatch(minimalBatch(firstLsn = 1))
        assertFailsWith<IOException> { SegmentedWalLog(directory).close() }
        writeFullBatch(minimalBatch())
        Files.move(segment(0), segment(1))
        assertFailsWith<IOException> { SegmentedWalLog(directory).close() }
    }

    @Test
    fun `rejects malformed complete payloads with valid fragment CRCs`() {
        val invalidBatches = listOf(
            minimalBatch().apply { put(4, 2) },
            minimalBatch().apply { putInt(13, -1) },
            minimalBatch().apply { putInt(13, Int.MAX_VALUE) },
            minimalBatch().apply { putInt(17, 0) },
            minimalBatch().apply { putInt(17, Int.MAX_VALUE) },
            minimalBatch().apply { put(21, 99) },
            minimalBatch().apply { put(21, 3); putInt(22, 1); putInt(26, Int.MAX_VALUE) },
            minimalBatch(capacity = 42).apply { put(21, 3); putInt(22, 0); putLong(26, 2); putLong(34, 1) },
            minimalBatch(capacity = 34).apply { put(21, 1); putInt(22, 1); putLong(26, 0) },
            minimalBatch(capacity = 50).apply { put(21, 2); putInt(22, 1); putLong(26, 0) },
            minimalBatch(capacity = 31),
        )
        for (invalid in invalidBatches) {
            writeFullBatch(invalid)
            assertFailsWith<IOException> { SegmentedWalLog(directory).close() }
            assertEquals(7L + invalid.capacity(), Files.size(segment(0)))
        }
    }

    @Test
    fun `encoding a reversed tombstone writes no segment`() {
        SegmentedWalLog(directory).use { wal ->
            val invalid = TombstonePayload(Labels.of(Label("__name__", "cpu")), 2, 1)
            assertFailsWith<IllegalArgumentException> { wal.append(listOf(FlushEntry(10), invalid)) }
            assertEquals(0L, wal.nextLsn)
            assertFalse(Files.exists(segment(0)))
        }
    }

    @Test
    fun `WAL reopens under a traversable ancestor that cannot be read`() {
        assumeTrue(Files.getFileStore(directory).supportsFileAttributeView("posix"))
        val ancestor = Files.createDirectory(directory.resolve("ancestor"))
        val walDirectory = ancestor.resolve("data/wal")
        val permissions = Files.getPosixFilePermissions(ancestor)
        SegmentedWalLog(walDirectory).use { it.append(listOf(FlushEntry(10))) }
        try {
            Files.setPosixFilePermissions(ancestor, PosixFilePermissions.fromString("--x------"))
            assumeFalse(Files.isReadable(ancestor))
            SegmentedWalLog(walDirectory).use { assertEquals(FlushEntry(10), it.getAt(0L)) }
        } finally {
            Files.setPosixFilePermissions(ancestor, permissions)
        }
    }

    @Test
    fun `rejects structurally invalid fragments rather than repairing them`() {
        val payload = minimalBatch()
        writeFullBatch(payload, type = 4)
        assertFailsWith<IOException> { SegmentedWalLog(directory).close() }
        writeFullBatch(payload, type = 2)
        assertFailsWith<IOException> { SegmentedWalLog(directory).close() }
        writeFullBatch(payload)
        overwriteByte(segment(0), 1, 0x80.toByte())
        assertFailsWith<IOException> { SegmentedWalLog(directory).close() }
        Files.write(segment(0), byteArrayOf(99))
        assertFailsWith<IOException> { SegmentedWalLog(directory).close() }
    }

    @Test
    fun `rejects a torn header whose length prefix cannot fit the page`() {
        Files.write(segment(0), byteArrayOf(1, 0x80.toByte()))
        assertFailsWith<IOException> { SegmentedWalLog(directory).close() }
        assertEquals(2L, Files.size(segment(0)))
    }

    @Test
    fun `does not truncate an incomplete nonfinal segment`() {
        writeFullBatch(minimalBatch())
        FileChannel.open(segment(0), WRITE).use { it.truncate(8) }
        Files.createFile(segment(1))
        assertFailsWith<IOException> { SegmentedWalLog(directory).close() }
        assertEquals(8L, Files.size(segment(0)))
    }

    @Test
    fun `failed sync never publishes a new readable entry and stops appends`() {
        var fail = false
        SegmentedWalLog(directory, force = {
            if (fail) throw IOException("injected sync failure")
            it.force(true)
        }).use { wal ->
            wal.append(listOf(FlushEntry(10)))
            fail = true
            assertFailsWith<IOException> { wal.append(listOf(FlushEntry(20))) }
            assertEquals(1L, wal.nextLsn)
            assertEquals(FlushEntry(10), wal.getAt(0))
            assertNull(wal.getAt(1))
            assertFailsWith<IllegalStateException> { wal.append(listOf(FlushEntry(30))) }
        }
        SegmentedWalLog(directory).use { wal ->
            assertEquals(2L, wal.nextLsn)
            assertEquals(FlushEntry(20), wal.getAt(1))
        }
    }

    @Test
    fun `existing lookups remain available while a batch is syncing`() {
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        var block = false
        val workers = Executors.newFixedThreadPool(2)
        try {
            SegmentedWalLog(directory, force = {
                if (block) {
                    entered.countDown()
                    assertTrue(release.await(10, SECONDS))
                }
                it.force(true)
            }).use { wal ->
                wal.append(listOf(FlushEntry(10)))
                block = true
                val append = workers.submit<Long> { wal.append(listOf(FlushEntry(20))) }
                try {
                    assertTrue(entered.await(10, SECONDS))
                    workers.submit {
                        assertEquals(FlushEntry(10), wal.getAt(0))
                        assertNull(wal.getAt(1))
                        assertEquals(1L, wal.nextLsn)
                    }.get(5, SECONDS)
                    assertFalse(append.isDone)
                } finally {
                    release.countDown()
                }
                assertEquals(1L, append.get(10, SECONDS))
                assertEquals(FlushEntry(20), wal.getAt(1))
            }
        } finally {
            workers.shutdownNow()
        }
    }

    @Test
    fun `a second writer is rejected until the lock holder closes`() {
        SegmentedWalLog(directory).use {
            assertFailsWith<IOException> { SegmentedWalLog(directory).close() }
        }
        SegmentedWalLog(directory).use { assertEquals(0L, it.append(listOf(FlushEntry(10)))) }
    }

    private fun segment(number: Int): Path = directory.resolve(number.toString().padStart(6, '0'))

    private fun readFragment(bytes: ByteArray, offset: Int, expectedType: Int): Int {
        val buffer = ByteBuffer.wrap(bytes).position(offset)
        assertEquals(expectedType, buffer.get().toInt())
        val length = buffer.short.toInt() and 0xffff
        val checksum = buffer.int
        val crc = CRC32C().apply { update(bytes, offset + 7, length) }
        assertEquals(crc.value.toInt(), checksum)
        return offset + 7 + length
    }

    private fun minimalBatch(firstLsn: Long = 0, capacity: Int = 30): ByteBuffer =
        ByteBuffer.allocate(capacity).apply {
            putInt(0x5453574c)
            put(1)
            putLong(firstLsn)
            putInt(0)
            putInt(1)
            put(4)
            putLong(10)
        }

    private fun writeFullBatch(payload: ByteBuffer, type: Int = 1) {
        val bytes = payload.array()
        val checksum = CRC32C().apply { update(bytes) }.value.toInt()
        val frame = ByteBuffer.allocate(7 + bytes.size)
        frame.put(type.toByte()).putShort(bytes.size.toShort()).putInt(checksum).put(bytes)
        Files.write(segment(0), frame.array())
    }

    private fun overwriteByte(path: Path, offset: Long, byte: Byte) {
        FileChannel.open(path, WRITE).use { it.write(ByteBuffer.wrap(byteArrayOf(byte)), offset) }
    }

    private companion object {
        const val PAGE = 32 * 1024
    }
}
