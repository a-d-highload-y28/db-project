package org.pirsbd.tsdb.api.impl

import org.pirsbd.tsdb.api.Appender
import org.pirsbd.tsdb.api.Labels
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
    private val wal: Wal,
    private val apply: (WalEntry) -> Unit,
    private val autoFlushBound: (Long, Long) -> Long?,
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
        wal.submit(
            prepare = {
                buildList {
                    if (pendingSeries.isNotEmpty()) add(SeriesPayload(pendingSeries))
                    if (pendingSamples.isNotEmpty()) {
                        add(SamplePayload(pendingSamples))
                        val min = pendingSamples.minOf { it.timeStamp }
                        val max = pendingSamples.maxOf { it.timeStamp }
                        autoFlushBound(min, max)?.let { add(FlushEntry(it)) }
                    }
                }
            },
            apply = { entry, _ -> apply(entry) },
        ).await()
    }

    override suspend fun append(entry: WalEntry) {
        val prepared = when (entry) {
            is SeriesPayload -> SeriesPayload(entry.entries.map { it.copy(labels = Labels(it.labels.sorted())) })
            is SamplePayload -> SamplePayload(entry.entries.map { it.copy(labels = Labels(it.labels.sorted())) })
            is TombstonePayload -> {
                require(entry.from <= entry.to) { "Invalid WAL tombstone range: ${entry.from}..${entry.to}" }
                entry
            }
            is FlushEntry -> entry
        }
        wal.submit(prepared) { recorded, _ -> apply(recorded) }.await()
    }

    override fun rollback() {
        pending.clear()
    }

    override fun close() = rollback()
}
