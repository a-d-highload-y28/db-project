package org.pirsbd.tsdb.wal.disk

import org.pirsbd.tsdb.api.Label
import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.wal.WalIdentity
import org.pirsbd.tsdb.wal.requireUuid
import org.pirsbd.tsdb.wal.mem.FlushEntry
import org.pirsbd.tsdb.wal.mem.SampleEntry
import org.pirsbd.tsdb.wal.mem.SamplePayload
import org.pirsbd.tsdb.wal.mem.SeriesEntry
import org.pirsbd.tsdb.wal.mem.SeriesPayload
import org.pirsbd.tsdb.wal.mem.TombstonePayload
import org.pirsbd.tsdb.wal.mem.WalEntry
import java.io.ByteArrayOutputStream
import java.io.DataOutputStream
import java.io.IOException
import java.nio.BufferUnderflowException
import java.nio.ByteBuffer
import java.nio.CharBuffer
import java.nio.charset.CharacterCodingException

/**
 * Big-endian v1: magic (i32), version (u8), first LSN (i64), definition count,
 * definitions (i64 ID, labels), entry count, and ordered typed entries.
 * Counts and UTF-8 byte lengths are nonnegative i32s.
 */
internal object WalBatchCodec {
    private const val MAGIC = 0x5453574c
    private const val VERSION = 1
    private const val SERIES = 1
    private const val SAMPLES = 2
    private const val TOMBSTONE = 3
    private const val FLUSH = 4

    data class Encoded(val bytes: ByteArray, val definitions: List<Labels>)
    data class Decoded(val firstLsn: Long, val definitions: List<Labels>, val entries: List<WalEntry>, val identity: WalIdentity? = null)

    fun encode(firstLsn: Long, entries: List<WalEntry>, knownIds: Map<Labels, Long>, identity: WalIdentity? = null): Encoded {
        identity?.let { requireUuid(it.clusterId); requireUuid(it.timelineId) }
        val newIds = linkedMapOf<Labels, Long>()
        fun seriesId(labels: Labels): Long {
            (knownIds[labels] ?: newIds[labels])?.let { return it }
            val canonical = Labels(java.util.List.copyOf(labels.sorted()))
            return knownIds[canonical] ?: newIds.getOrPut(canonical) { knownIds.size.toLong() + newIds.size }
        }

        for (entry in entries) {
            when (entry) {
                is SeriesPayload -> entry.entries.forEach { seriesId(it.labels) }
                is SamplePayload -> entry.entries.forEach { seriesId(it.labels) }
                is TombstonePayload, is FlushEntry -> Unit
            }
        }

        val buffer = ByteArrayOutputStream()
        DataOutputStream(buffer).use { output ->
            output.writeInt(MAGIC)
            output.writeByte(if (identity == null) VERSION else 2)
            output.writeLong(firstLsn)
            identity?.let { output.writeText(it.clusterId); output.writeText(it.timelineId) }
            output.writeInt(newIds.size)
            for ((labels, id) in newIds) {
                output.writeLong(id)
                output.writeLabels(labels)
            }
            output.writeInt(entries.size)
            for (entry in entries) {
                when (entry) {
                    is SeriesPayload -> {
                        output.writeByte(SERIES)
                        output.writeInt(entry.entries.size)
                        for (series in entry.entries) output.writeLong(seriesId(series.labels))
                    }
                    is SamplePayload -> {
                        output.writeByte(SAMPLES)
                        output.writeInt(entry.entries.size)
                        for (sample in entry.entries) {
                            output.writeLong(seriesId(sample.labels))
                            output.writeLong(sample.timeStamp)
                            output.writeLong(sample.value.toRawBits())
                        }
                    }
                    is TombstonePayload -> {
                        require(entry.from <= entry.to) { "Invalid WAL tombstone range: ${entry.from}..${entry.to}" }
                        output.writeByte(TOMBSTONE)
                        output.writeLabels(entry.labels)
                        output.writeLong(entry.from)
                        output.writeLong(entry.to)
                    }
                    is FlushEntry -> {
                        output.writeByte(FLUSH)
                        output.writeLong(entry.upTo)
                    }
                }
            }
        }
        return Encoded(buffer.toByteArray(), newIds.keys.toList())
    }

    fun decode(bytes: ByteArray, knownSeries: List<Labels>, firstSeriesId: Int): Decoded {
        val input = ByteBuffer.wrap(bytes)
        try {
            if (input.int != MAGIC) {
                throw IOException("Invalid WAL batch magic or version")
            }
            val version = input.get().toInt()
            if (version !in 1..2) throw IOException("Invalid WAL batch version")
            val firstLsn = input.long
            val identity = if (version == 2) WalIdentity(input.readText(), input.readText()).also {
                try { requireUuid(it.clusterId); requireUuid(it.timelineId) }
                catch (e: IllegalArgumentException) { throw IOException("Invalid WAL identity", e) }
            } else null
            val definitions = List(input.readCount("series definitions", 12)) { index ->
                if (input.long != firstSeriesId.toLong() + index) throw IOException("Out-of-order WAL series ID")
                val labels = input.readLabels()
                if (labels.zipWithNext().any { (left, right) -> left > right }) {
                    throw IOException("Noncanonical WAL series labels")
                }
                labels
            }
            fun readSeries(): Labels {
                val id = input.long
                if (id >= 0 && id < firstSeriesId) return knownSeries[id.toInt()]
                if (id >= firstSeriesId && id < firstSeriesId.toLong() + definitions.size) {
                    return definitions[(id - firstSeriesId).toInt()]
                }
                throw IOException("Unknown WAL series ID: $id")
            }

            val count = input.readCount("entries", 5)
            if (count == 0) throw IOException("Empty WAL batch")
            val entries = List(count) {
                when (val type = input.get().toInt()) {
                    SERIES -> SeriesPayload(List(input.readCount("series entries", 8)) { SeriesEntry(readSeries()) })
                    SAMPLES -> SamplePayload(List(input.readCount("samples", 24)) {
                        SampleEntry(readSeries(), input.long, Double.fromBits(input.long))
                    })
                    TOMBSTONE -> {
                        val labels = input.readLabels()
                        val from = input.long
                        val to = input.long
                        if (from > to) throw IOException("Invalid WAL tombstone range: $from..$to")
                        TombstonePayload(labels, from, to)
                    }
                    FLUSH -> FlushEntry(input.long)
                    else -> throw IOException("Unknown WAL entry type: $type")
                }
            }
            if (input.hasRemaining()) throw IOException("Trailing bytes in WAL batch")
            return Decoded(firstLsn, definitions, entries, identity)
        } catch (e: BufferUnderflowException) {
            throw IOException("Short WAL batch payload", e)
        } catch (e: CharacterCodingException) {
            throw IOException("Invalid UTF-8 in WAL batch", e)
        }
    }

    private fun DataOutputStream.writeLabels(labels: Labels) {
        writeInt(labels.size)
        for (label in labels) {
            writeText(label.name)
            writeText(label.value)
        }
    }

    private fun DataOutputStream.writeText(text: String) {
        val encoded = Charsets.UTF_8.newEncoder().encode(CharBuffer.wrap(text))
        writeInt(encoded.remaining())
        write(encoded.array(), encoded.arrayOffset() + encoded.position(), encoded.remaining())
    }

    private fun ByteBuffer.readLabels(): Labels {
        val labels = List(readCount("labels", 8)) { Label(readText(), readText()) }
        return Labels(java.util.List.copyOf(labels))
    }

    private fun ByteBuffer.readText(): String {
        val length = readCount("UTF-8 bytes", 1)
        val encoded = slice(position(), length)
        position(position() + length)
        return Charsets.UTF_8.newDecoder().decode(encoded).toString()
    }

    private fun ByteBuffer.readCount(name: String, minBytes: Int): Int {
        val count = int
        if (count < 0 || count > remaining() / minBytes) throw IOException("Invalid WAL $name: $count")
        return count
    }
}
