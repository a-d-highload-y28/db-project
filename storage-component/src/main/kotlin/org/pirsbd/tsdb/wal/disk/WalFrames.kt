package org.pirsbd.tsdb.wal.disk

import java.io.ByteArrayOutputStream
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.util.zip.CRC32C

internal object WalFrames {
    const val PAGE_SIZE = 32 * 1024
    const val HEADER_SIZE = 7
    private const val FULL = 1
    private const val FIRST = 2
    private const val MIDDLE = 3
    private const val LAST = 4
    private const val PAGE_PAYLOAD = PAGE_SIZE - HEADER_SIZE
    private val zeros = ByteArray(PAGE_SIZE)

    class IncompleteTail(offset: Long) : IOException("Incomplete WAL frame at offset $offset")
    data class Batch(val bytes: ByteArray, val endOffset: Long)

    fun pageRemaining(offset: Long): Int = PAGE_SIZE - (offset % PAGE_SIZE).toInt()

    fun firstOffset(offset: Long): Long {
        val remaining = pageRemaining(offset)
        return if (remaining <= HEADER_SIZE) offset + remaining else offset
    }

    fun endOffset(start: Long, size: Int): Long {
        val firstCapacity = pageRemaining(start) - HEADER_SIZE
        val remaining = size - firstCapacity
        val extraFragments = if (remaining > 0) (remaining.toLong() + PAGE_PAYLOAD - 1) / PAGE_PAYLOAD else 0
        return start + size + HEADER_SIZE * (1 + extraFragments)
    }

    fun padPage(channel: FileChannel, offset: Long) {
        val remaining = pageRemaining(offset)
        if (remaining < PAGE_SIZE) channel.writeAt(offset, ByteBuffer.wrap(zeros, 0, remaining))
    }

    fun writeBatch(channel: FileChannel, start: Long, bytes: ByteArray): Long {
        var bufferOffset = 0
        var fileOffset = start
        while (bufferOffset < bytes.size) {
            val length = minOf(pageRemaining(fileOffset) - HEADER_SIZE, bytes.size - bufferOffset)
            val last = bufferOffset + length == bytes.size
            val type = when {
                bufferOffset == 0 && last -> FULL
                bufferOffset == 0 -> FIRST
                last -> LAST
                else -> MIDDLE
            }
            val header = ByteBuffer.allocate(HEADER_SIZE)
                .put(type.toByte()).putShort(length.toShort()).putInt(checksum(bytes, bufferOffset, length)).flip()
            channel.writeAt(fileOffset, header)
            channel.writeAt(fileOffset + HEADER_SIZE, ByteBuffer.wrap(bytes, bufferOffset, length))
            fileOffset += HEADER_SIZE + length
            bufferOffset += length
        }
        return fileOffset
    }

    fun readBatch(channel: FileChannel, start: Long, fileEnd: Long): Batch {
        var offset = start
        var assembled: ByteArrayOutputStream? = null
        while (true) {
            val available = fileEnd - offset
            if (available == 0L) throw IncompleteTail(offset)
            val page = pageRemaining(offset)
            if (page <= HEADER_SIZE) throw IOException("WAL fragment starts in page padding at offset $offset")
            val header = channel.readAt(offset, minOf(HEADER_SIZE.toLong(), available).toInt())
            val type = header.get().toInt()
            val validType = if (assembled == null) type == FULL || type == FIRST else type == MIDDLE || type == LAST
            if (!validType) throw IOException("Invalid WAL fragment type $type at offset $offset")
            val maxLength = page - HEADER_SIZE
            val minLength = if (type == FIRST || type == MIDDLE) maxLength else 1
            if (header.remaining() < Short.SIZE_BYTES) {
                if (header.hasRemaining() && (header.get().toInt() and 0xff) !in (minLength ushr 8)..(maxLength ushr 8)) {
                    throw IOException("Invalid WAL fragment length prefix at offset $offset")
                }
                throw IncompleteTail(offset)
            }
            val length = header.short.toInt() and 0xffff
            if (length !in minLength..maxLength) {
                throw IOException("Invalid WAL fragment length $length at offset $offset")
            }
            if (available < HEADER_SIZE + length) throw IncompleteTail(offset)

            val payload = channel.readAt(offset + HEADER_SIZE, length).array()
            if (header.int != checksum(payload, 0, length)) {
                throw IOException("WAL fragment checksum mismatch at offset $offset")
            }
            offset += HEADER_SIZE + length
            when (type) {
                FULL -> return Batch(payload, offset)
                FIRST -> assembled = ByteArrayOutputStream().apply { writeBytes(payload) }
                MIDDLE -> checkNotNull(assembled).writeBytes(payload)
                LAST -> {
                    val complete = checkNotNull(assembled)
                    complete.writeBytes(payload)
                    return Batch(complete.toByteArray(), offset)
                }
            }
        }
    }

    fun FileChannel.readAt(offset: Long, length: Int): ByteBuffer {
        val target = ByteBuffer.allocate(length)
        while (target.hasRemaining()) {
            if (read(target, offset + target.position()) < 0) throw IOException("Unexpected WAL EOF at offset $offset")
        }
        return target.flip()
    }

    private fun FileChannel.writeAt(offset: Long, source: ByteBuffer) {
        val start = source.position()
        while (source.hasRemaining()) write(source, offset + source.position() - start)
    }

    private fun checksum(bytes: ByteArray, offset: Int, length: Int): Int =
        CRC32C().apply { update(bytes, offset, length) }.value.toInt()
}
