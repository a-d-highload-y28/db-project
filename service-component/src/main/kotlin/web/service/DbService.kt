package org.pirsbd.tsdb.web.service

import db.provider.DbInstanceProvider
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.pirsbd.tsdb.api.Labels
import org.pirsbd.tsdb.api.Matcher
import org.pirsbd.tsdb.api.TimeRange
import org.pirsbd.tsdb.wal.mem.TombstonePayload
import org.pirsbd.tsdb.web.models.Label
import org.pirsbd.tsdb.web.models.Sample
import org.pirsbd.tsdb.web.models.Series
import org.springframework.stereotype.Service

interface DbService {
    suspend fun insert(labels: List<Label>, timestamp: Long, value: Double)
    suspend fun delete(labels: List<Label>, from: Long, to: Long)
    suspend fun query(matchers: List<Label>, from: Long, to: Long): List<Series>
}

@Service
class TsdbDbService(
    private val dbProvider: DbInstanceProvider,
    private val access: DataAccess,
) : DbService {
    override suspend fun insert(
        labels: List<Label>,
        timestamp: Long,
        value: Double
    ) {
        access.requireWrite()
        val tsdbLabels = labels.map { label -> org.pirsbd.tsdb.api.Label(label.name, label.value) }.toList()

        return withContext(Dispatchers.IO) {
            dbProvider.db.appender().use { appender ->
                appender.add(Labels(tsdbLabels), timestamp, value)
                appender.commit()
            }
        }
    }

    override suspend fun delete(labels: List<Label>, from: Long, to: Long) {
        access.requireWrite()
        val range = TimeRange(from, to)
        val selector = Labels(labels.map { org.pirsbd.tsdb.api.Label(it.name, it.value) }.sorted())
        dbProvider.db.appender().use {
            it.append(TombstonePayload(selector, range.minTime, range.maxTime))
        }
    }

    override suspend fun query(
        matchers: List<Label>,
        from: Long,
        to: Long
    ): List<Series> {
        access.requireRead()
        val matchers = matchers.map { label -> Matcher.Equals(label.name, label.value) }.toList()
        val result = mutableListOf<Series>()

        return withContext(Dispatchers.IO) {
            dbProvider.db.querier(TimeRange(from, to)).use { querier ->
                querier.select(matchers).use { set ->
                    while (set.next()) {
                        val series = set.at()
                        val samples = mutableListOf<Sample>()

                        series.iterator().use { iterator ->
                            while (iterator.next()) {
                                val sample = iterator.at()
                                samples.add(Sample(sample.timestamp, sample.value))
                            }
                        }

                        val labels = series.labels.map { label -> Label(label.name, label.value) }.toTypedArray()
                        result.add(Series(labels, samples))
                    }
                }
            }

            return@withContext result
        }
    }
}
