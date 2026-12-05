package org.pirsbd.tsdb.wal.mem

import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.index.SeriesRef
import org.pirsbd.tsdb.wal.operations.WalOperationType

data class SeriesPayload(val labels: Labels, val ref: SeriesRef): WalEntry(WalOperationType.SERIES)

data class SamplePayload(val entries: List<SampleEntry>): WalEntry(WalOperationType.SAMPLE)

data class SampleEntry(val ref: SeriesRef, val timeStamp: Long, val value: Double)

data class TombstonePayload(val entries: List<TombstoneEntry>): WalEntry(WalOperationType.TOMBSTONE)

data class TombstoneEntry(val ref: SeriesRef, val from: Long, val to: Long)
