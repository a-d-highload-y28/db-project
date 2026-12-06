package org.pirsbd.tsdb.wal.mem

import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.wal.operations.WalOperationType

data class SeriesPayload(val entries: List<SeriesEntry>): WalEntry(WalOperationType.SERIES)

data class SeriesEntry(val labels: Labels)

data class SamplePayload(val entries: List<SampleEntry>): WalEntry(WalOperationType.SAMPLE)

data class SampleEntry(val labels: Labels, val timeStamp: Long, val value: Double)

data class TombstonePayload(val entries: List<TombstoneEntry>): WalEntry(WalOperationType.TOMBSTONE)

data class TombstoneEntry(val labels: Labels, val from: Long, val to: Long)

data class FlushEntry(val upTo: Long) : WalEntry(WalOperationType.FLUSH)
