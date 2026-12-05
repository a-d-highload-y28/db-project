package org.pirsbd.tsdb.api.impl

import org.pirsbd.tsdb.api.Appender
import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.head.Head
import org.pirsbd.tsdb.index.SeriesRef
import org.pirsbd.tsdb.wal.mem.MemoryWal
import org.pirsbd.tsdb.wal.mem.SampleEntry
import org.pirsbd.tsdb.wal.mem.SamplePayload
import org.pirsbd.tsdb.wal.mem.SeriesPayload

/**
 * Буферизует батч и применяет его одним commit().
 *
 * Валидация идёт в add(), а не в commit(), чтобы исключение прилетело рядом
 * с вызовом, который его заслужил.
 */
internal class HeadAppender(
    private val head: Head,
    private val wal: MemoryWal,
    private val afterCommit: () -> Unit,
) : Appender {

    private class Pending(val labels: Labels, val timestamp: Long, val value: Double)

    private val pending = ArrayList<Pending>()

    override fun add(labels: Labels, timestamp: Long, value: Double) {
        require(labels.isNotEmpty()) { "labels must not be empty" }
        require(labels.get(Labels.METRIC_NAME) != null) {
            "labels must contain ${Labels.METRIC_NAME}: $labels"
        }
        pending.add(Pending(labels, timestamp, value))
    }

    //TODO: to replicating appender
    override fun add(ref: SeriesRef, timestamp: Long, value: Double) {
        head.append(ref, timestamp, value) //TODO: batching
    }

    //TODO: to replicating appender
    override fun add(ref: SeriesRef, labels: Labels) {
        head.append(ref, labels)
    }

    override suspend fun commit() {
        for (sample in pending) {
            val series = head.append(sample.labels)

            if (!series.existing)
                wal.enqueue(SeriesPayload(sample.labels, series.ref), onProcess = { entry, lsn -> })

            wal.enqueue(
                SamplePayload(
                    listOf(
                        SampleEntry(series.ref, sample.timestamp, sample.value)
                    )
                ),
                onProcess = { entry, lsn ->
                    head.append(sample.labels, sample.timestamp, sample.value)
                }
            )
        }

        pending.clear()
        afterCommit()
    }

    override fun rollback() {
        pending.clear()
    }

    /** Без commit() батч отбрасывается: close() это rollback. */
    override fun close() {
        pending.clear()
    }
}
