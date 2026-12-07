package org.pirsbd.tsdb.api.impl

import org.pirsbd.tsdb.api.Appender
import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.head.Head
import org.pirsbd.tsdb.wal.Wal
import org.pirsbd.tsdb.wal.mem.FlushEntry
import org.pirsbd.tsdb.wal.mem.SampleEntry
import org.pirsbd.tsdb.wal.mem.SamplePayload
import org.pirsbd.tsdb.wal.mem.SeriesEntry
import org.pirsbd.tsdb.wal.mem.SeriesPayload
import org.pirsbd.tsdb.wal.mem.TombstonePayload
import org.pirsbd.tsdb.wal.mem.WalEntry

/** Buffers one client batch. Received WAL entries can be appended directly. */
internal class HeadAppender(
    private val head: Head,
    private val wal: Wal,
    private val delete: (TombstonePayload) -> Unit,
    private val flush: (Long) -> Unit,
    private val autoFlushBound: () -> Long?,
) : Appender {
    private sealed interface PendingAppend {
        data class Series(val labels: Labels) : PendingAppend
        data class Sample(val labels: Labels, val timestamp: Long, val value: Double) : PendingAppend
    }

    private val pending = ArrayList<PendingAppend>()

    override fun add(labels: Labels, timestamp: Long, value: Double) {
        require(labels.isNotEmpty()) { "labels must not be empty" }
        require(labels.get(Labels.METRIC_NAME) != null) {
            "labels must contain ${Labels.METRIC_NAME}: $labels"
        }
        pending.add(PendingAppend.Sample(Labels(labels.sorted()), timestamp, value))
    }

    override fun add(labels: Labels) {
        pending.add(PendingAppend.Series(Labels(labels.sorted())))
    }

    override suspend fun commit() {
        if (pending.isEmpty()) return

        val pendingSeries = ArrayList<SeriesEntry>()
        val pendingSamples = ArrayList<SampleEntry>()
        for (addition in pending) {
            when (addition) {
                is PendingAppend.Series -> pendingSeries.add(SeriesEntry(addition.labels))
                is PendingAppend.Sample -> pendingSamples.add(SampleEntry(addition.labels, addition.timestamp, addition.value))
            }
        }
        pending.clear()
        if (pendingSamples.isEmpty()) {
            append(SeriesPayload(pendingSeries))
            return
        }

        wal.submit { writer ->
            if (pendingSeries.isNotEmpty()) {
                recordAndApply(writer, SeriesPayload(pendingSeries))
            }
            val sampleLsn = recordAndApply(writer, SamplePayload(pendingSamples))
            val bound = autoFlushBound()
            if (bound == null) sampleLsn else recordAndApply(writer, FlushEntry(bound))
        }.await()
    }

    override suspend fun append(entry: WalEntry) {
        wal.submit(entry) { recorded, _ -> apply(recorded) }.await()
    }

    private fun recordAndApply(writer: Wal, entry: WalEntry): Long {
        val record = writer.record(entry)
        apply(record.entry)
        return record.lsn
    }

    private fun apply(entry: WalEntry) {
        when (entry) {
            is SeriesPayload -> entry.entries.forEach { head.append(it.labels) }
            is SamplePayload -> entry.entries.forEach { head.append(it.labels, it.timeStamp, it.value) }
            is TombstonePayload -> delete(entry)
            is FlushEntry -> flush(entry.upTo)
        }
    }

    override fun rollback() {
        pending.clear()
    }

    override fun close() = rollback()
}
