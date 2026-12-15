package org.pirsbd.tsdb.wal.disk

import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.wal.WalRecord
import org.pirsbd.tsdb.wal.WalIdentity
import org.pirsbd.tsdb.wal.ReplicatedWalRecord
import org.pirsbd.tsdb.wal.disk.WalFrames.readAt
import org.pirsbd.tsdb.wal.mem.WalEntry
import java.io.IOException
import java.nio.channels.FileChannel
import java.nio.file.AccessDeniedException
import java.nio.file.Files
import java.nio.file.LinkOption.NOFOLLOW_LINKS
import java.nio.file.Path
import java.nio.file.StandardOpenOption.CREATE
import java.nio.file.StandardOpenOption.CREATE_NEW
import java.nio.file.StandardOpenOption.READ
import java.nio.file.StandardOpenOption.WRITE
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.locks.ReentrantLock
import java.util.concurrent.locks.ReentrantReadWriteLock
import kotlin.concurrent.read
import kotlin.concurrent.withLock
import kotlin.concurrent.write

internal class SegmentedWalLog(
    directory: Path,
    private val segmentSize: Int = 128 * 1024 * 1024,
    private val force: (FileChannel) -> Unit = { it.force(true) },
) : AutoCloseable {
    private data class Location(
        val firstLsn: Long,
        val lastLsn: Long,
        val segment: Long,
        val offset: Long,
        val endOffset: Long,
        val firstSeriesId: Int,
        val identity: WalIdentity? = null,
    )

    private data class SegmentTail(val number: Long, val offset: Long, val sealed: Boolean = false)

    private val directoryLock: WalDirectoryLock
    // Disk writes are serialized separately so lookups of acknowledged data can proceed during sync.
    private val writer = ReentrantLock()
    private val state = ReentrantReadWriteLock()
    private val index = ArrayList<Location>()
    private val seriesIds = HashMap<Labels, Long>()
    private val series = ArrayList<Labels>()
    private var tail: SegmentTail? = null
    private var next = 0L
    private var appendFailure: Throwable? = null
    private var closed = false

    init {
        require(segmentSize > 0) { "WAL segment size must be positive" }
        directoryLock = WalDirectoryLock.open(directory)
        try {
            recover()
        } catch (failure: Throwable) {
            try {
                directoryLock.close()
            } catch (closeFailure: Throwable) {
                failure.addSuppressed(closeFailure)
            }
            throw failure
        }
    }

    val nextLsn: Long
        get() = state.read { next }

    fun append(entries: List<WalEntry>, identity: WalIdentity? = null): Long = writer.withLock {
        checkOpen()
        appendFailure?.let { throw IllegalStateException("WAL stopped after a failed append", it) }
        require(entries.isNotEmpty()) { "Cannot append an empty WAL batch" }
        val lastLsn = lastLsn(next, entries.size)
        val encoded = WalBatchCodec.encode(next, entries, seriesIds, identity)
        val current = tail
        val rotate = current != null && current.offset > 0 && (
            current.sealed || WalFrames.endOffset(WalFrames.firstOffset(current.offset), encoded.bytes.size) > segmentSize
        )
        val create = current == null || rotate
        val segment = when {
            current == null -> 0L
            rotate -> Math.incrementExact(current.number)
            else -> current.number
        }
        val offset = if (rotate) 0L else current?.offset ?: 0L
        val start = WalFrames.firstOffset(offset)

        try {
            if (rotate) seal(checkNotNull(current))
            val path = segmentPath(segment)
            val channel = if (create) FileChannel.open(path, CREATE_NEW, WRITE) else FileChannel.open(path, WRITE)
            val end = channel.use { output ->
                if (start != offset) WalFrames.padPage(output, offset)
                WalFrames.writeBatch(output, start, encoded.bytes).also { force(output) }
            }
            if (create) syncDirectory(directoryLock.path)
            state.write {
                publish(Location(next, lastLsn, segment, start, end, series.size, identity), encoded.definitions)
            }
            tail = SegmentTail(segment, end)
        } catch (failure: Throwable) {
            appendFailure = failure
            throw failure
        }
        lastLsn
    }

    fun getAt(lsn: Long): WalEntry? = state.read {
        checkOpen()
        val exact = index.binarySearchBy(lsn) { it.firstLsn }
        val candidate = if (exact < 0) -exact - 2 else exact
        val location = index.getOrNull(candidate) ?: return@read null
        if (lsn > location.lastLsn) return@read null
        FileChannel.open(segmentPath(location.segment), READ).use {
            readIndexed(it, location).entries[(lsn - location.firstLsn).toInt()]
        }
    }

    fun identityAt(lsn: Long): WalIdentity? = state.read {
        val exact = index.binarySearchBy(lsn) { it.firstLsn }
        val location = index.getOrNull(if (exact < 0) -exact - 2 else exact)
        location?.takeIf { lsn <= it.lastLsn }?.identity
    }

    fun getRecord(lsn: Long): ReplicatedWalRecord? =
        identityAt(lsn)?.let { identity -> getAt(lsn)?.let { ReplicatedWalRecord(identity, lsn, it) } }

    fun replay(apply: (WalRecord) -> Unit) {
        val count = state.read {
            checkOpen()
            index.size
        }
        var channel: FileChannel? = null
        var segment = -1L
        try {
            for (i in 0 until count) {
                val batch = state.read {
                    checkOpen()
                    val location = index[i]
                    if (segment != location.segment) {
                        channel?.close()
                        channel = FileChannel.open(segmentPath(location.segment), READ)
                        segment = location.segment
                    }
                    readIndexed(checkNotNull(channel), location)
                }
                batch.entries.forEachIndexed { index, entry -> apply(WalRecord(batch.firstLsn + index, entry)) }
            }
        } finally {
            channel?.close()
        }
    }

    override fun close() {
        writer.withLock {
            state.write {
                if (!closed) {
                    closed = true
                    directoryLock.close()
                }
            }
        }
    }

    private fun seal(segment: SegmentTail) {
        FileChannel.open(segmentPath(segment.number), WRITE).use {
            WalFrames.padPage(it, segment.offset)
            force(it)
        }
    }

    private fun checkOpen() = check(!closed) { "WAL is closed" }

    private fun readIndexed(channel: FileChannel, location: Location): WalBatchCodec.Decoded {
        val batch = WalFrames.readBatch(channel, location.offset, location.endOffset)
        val decoded = WalBatchCodec.decode(batch.bytes, series, location.firstSeriesId)
        if (batch.endOffset != location.endOffset || decoded.firstLsn != location.firstLsn ||
            lastLsn(decoded.firstLsn, decoded.entries.size) != location.lastLsn
        ) {
            throw IOException("WAL batch at LSN ${location.firstLsn} does not match the index")
        }
        return decoded
    }

    private fun recover() {
        val segments = Files.newDirectoryStream(directoryLock.path).use { paths ->
            paths.mapNotNull { path ->
                val name = path.fileName.toString()
                if (!name.all { it in '0'..'9' }) return@mapNotNull null
                val number = name.toLongOrNull() ?: throw IOException("Invalid WAL segment name: $name")
                if (name != segmentName(number) || !Files.isRegularFile(path, NOFOLLOW_LINKS)) {
                    throw IOException("Invalid WAL segment: $name")
                }
                number
            }.sorted()
        }
        // Check the whole directory before modifying even a recoverable tail.
        segments.forEachIndexed { index, number ->
            if (number != index.toLong()) throw IOException("WAL segment gap before ${segmentName(number)}")
        }
        segments.forEachIndexed { index, number ->
            val final = index == segments.lastIndex
            val path = segmentPath(number)
            try {
                val channel = if (final) FileChannel.open(path, READ, WRITE) else FileChannel.open(path, READ)
                channel.use { tail = recoverSegment(it, number, final) }
            } catch (e: IOException) {
                throw IOException("WAL segment ${path.fileName}: ${e.message}", e)
            }
        }
    }

    private fun recoverSegment(channel: FileChannel, segment: Long, final: Boolean): SegmentTail {
        val size = channel.size()
        if (!final && (size == 0L || size % WalFrames.PAGE_SIZE != 0L)) {
            throw IOException("Unsealed nonfinal WAL segment")
        }
        var offset = 0L
        while (offset < size) {
            try {
                if (channel.readAt(offset, 1).get() == 0.toByte()) {
                    val padding = WalFrames.pageRemaining(offset)
                    val available = minOf(padding.toLong(), size - offset).toInt()
                    if (padding == WalFrames.PAGE_SIZE ||
                        channel.readAt(offset, available).array().any { it != 0.toByte() }
                    ) {
                        throw IOException("Invalid WAL padding at offset $offset")
                    }
                    if (available < padding) throw WalFrames.IncompleteTail(offset)
                    offset += padding
                    if (padding > WalFrames.HEADER_SIZE) {
                        if (offset != size) throw IOException("WAL seal padding before end of segment")
                        return SegmentTail(segment, offset, sealed = true)
                    }
                    continue
                }
                val batch = WalFrames.readBatch(channel, offset, size)
                val decoded = WalBatchCodec.decode(batch.bytes, series, series.size)
                if (decoded.firstLsn != next) throw IOException("Expected WAL LSN $next, found ${decoded.firstLsn}")
                if (decoded.definitions.any { it in seriesIds } ||
                    decoded.definitions.toSet().size != decoded.definitions.size
                ) {
                    throw IOException("Duplicate WAL series definition at LSN $next")
                }
                val lastLsn = lastLsn(next, decoded.entries.size)
                publish(Location(next, lastLsn, segment, offset, batch.endOffset, series.size, decoded.identity), decoded.definitions)
                offset = batch.endOffset
            } catch (e: WalFrames.IncompleteTail) {
                if (!final) throw e
                channel.truncate(offset)
                force(channel)
                return SegmentTail(segment, offset)
            }
        }
        return SegmentTail(segment, offset)
    }

    private fun publish(location: Location, definitions: List<Labels>) {
        for (labels in definitions) {
            seriesIds[labels] = series.size.toLong()
            series.add(labels)
        }
        index.add(location)
        next = location.lastLsn + 1
    }

    private fun lastLsn(first: Long, count: Int): Long {
        if (first < 0 || first > Long.MAX_VALUE - count) throw IOException("WAL LSN overflow")
        return first + count - 1
    }

    private fun segmentPath(number: Long): Path = directoryLock.path.resolve(segmentName(number))

    private fun segmentName(number: Long): String = number.toString().padStart(6, '0')
}

private fun syncDirectory(path: Path) {
    FileChannel.open(path, READ).use { it.force(true) }
}

private class WalDirectoryLock private constructor(val path: Path, private val channel: FileChannel) : AutoCloseable {
    override fun close() {
        try {
            channel.close()
        } finally {
            heldDirectories.remove(path)
        }
    }

    companion object {
        // Avoid opening a second lock descriptor in the same process: on some platforms closing
        // any descriptor for the lock file releases that process's OS lock.
        private val heldDirectories = ConcurrentHashMap.newKeySet<Path>()

        fun open(directory: Path): WalDirectoryLock {
            val absolute = directory.toAbsolutePath().normalize()
            val createdDepth = generateSequence(absolute) { it.parent }.takeWhile(Files::notExists).count()
            val path = Files.createDirectories(absolute).toRealPath()
            if (!heldDirectories.add(path)) throw IOException("WAL directory is already locked: $path")
            try {
                val channel = FileChannel.open(path.resolve(".lock"), CREATE, WRITE)
                try {
                    if (channel.tryLock() == null) throw IOException("WAL directory is already locked: $path")
                    for ((depth, parent) in generateSequence(path) { it.parent }.withIndex()) {
                        try {
                            syncDirectory(parent)
                        } catch (failure: AccessDeniedException) {
                            // Sync newly created entries; higher existing ancestors may be traverse-only.
                            if (depth <= createdDepth) throw failure
                            break
                        }
                    }
                    return WalDirectoryLock(path, channel)
                } catch (failure: Throwable) {
                    try {
                        channel.close()
                    } catch (closeFailure: Throwable) {
                        failure.addSuppressed(closeFailure)
                    }
                    throw failure
                }
            } catch (failure: Throwable) {
                heldDirectories.remove(path)
                throw failure
            }
        }
    }
}
