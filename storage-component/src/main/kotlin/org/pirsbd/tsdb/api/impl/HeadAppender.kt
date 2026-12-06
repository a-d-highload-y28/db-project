package org.pirsbd.tsdb.api.impl

import org.pirsbd.tsdb.api.Appender
import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.head.Head
import org.pirsbd.tsdb.wal.mem.FlushEntry
import org.pirsbd.tsdb.wal.Wal
import org.pirsbd.tsdb.wal.mem.SampleEntry
import org.pirsbd.tsdb.wal.mem.SamplePayload
import org.pirsbd.tsdb.wal.mem.SeriesEntry
import org.pirsbd.tsdb.wal.mem.SeriesPayload

/**
 * Буферизует батч и применяет его одним commit().
 *
 * Валидация идёт в add(), а не в commit(), чтобы исключение прилетело рядом
 * с вызовом, который его заслужил.
 */
internal class HeadAppender(
    private val head: Head,
    private val wal: Wal,
    private val afterCommit: () -> FlushDecision,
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
    override fun add(labels: Labels) {
        head.append(labels)
    }

    override suspend fun commit() {
        val newSeries = ArrayList<SeriesEntry>()
        val samples = ArrayList<SampleEntry>()

        val pendingSamples = pending.toList()

        for (sample in pendingSamples) {
            if (!head.isExists(sample.labels))
                newSeries.add(SeriesEntry(sample.labels))

            samples.add(SampleEntry(sample.labels, sample.timestamp, sample.value))
        }

        if (newSeries.isNotEmpty()) {
            wal.enqueue(SeriesPayload(newSeries), onProcess = { entry, lsn ->
                for (series in newSeries) {
                    head.append(series.labels)
                }
            })
        }

        if (samples.isNotEmpty()) {
            wal.enqueue(
                SamplePayload(samples),
                onProcess = { entry, lsn ->
                    for (sample in pendingSamples) {
                        head.append(sample.labels, sample.timestamp, sample.value)
                    }
                }
            )
        }

        pending.clear()

        when (val toFlush = afterCommit()) {
            is NoFlush -> return
            is Flush -> flush(toFlush)
        }
    }

    override fun rollback() {
        pending.clear()
    }

    /** Без commit() батч отбрасывается: close() это rollback. */
    override fun close() {
        pending.clear()
    }

    private suspend fun flush(payload: Flush) {
        wal.enqueue(
            FlushEntry(payload.upTo),
            onProcess = { entry, lsn ->
                payload.func()

            }
        )
    }
}
