package org.pirsbd.tsdb.api

import org.pirsbd.tsdb.wal.mem.WalEntry

data class WriteRequest(val labels: Labels, val sample: Sample)

interface Appender : AutoCloseable {
    fun add(labels: Labels, timestamp: Long, value: Double)
    fun add(labels: Labels)

    suspend fun commit()
    suspend fun append(entry: WalEntry)
    fun rollback()
}

interface Querier : AutoCloseable {
    val range: TimeRange
    fun select(matchers: List<Matcher>): SeriesSet
}

interface TSDB : AutoCloseable {
    suspend fun applyReplica(record: org.pirsbd.tsdb.wal.ReplicatedWalRecord) {
        error("Managed replication is not supported by this database")
    }
    fun appender(): Appender
    fun querier(range: TimeRange): Querier
    fun delete(range: TimeRange, matchers: List<Matcher>)
    fun delete(labels: Labels, range: TimeRange)


    /**
     * Сбрасывает Head в блок на диске.
     *
     * Публичный, потому что иначе «ручной флаш» из спеки недоступен снаружи,
     * а тестам и демо он нужен, чтобы флаш был детерминированным.
     */
    fun flush()

    /** Flush samples with timestamps strictly below [upTo]. */
    fun flush(upTo: Long)
}
