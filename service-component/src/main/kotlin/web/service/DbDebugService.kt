package org.pirsbd.tsdb.web.service

import config.ReplicationConfig
import db.provider.DbInstanceProvider
import org.pirsbd.tsdb.wal.mem.FlushEntry
import org.springframework.stereotype.Service
import primary.PrimaryClientBus

@Service
class DbDebugService(
    private val dbProvider: DbInstanceProvider,
    private val config: ReplicationConfig,
    private val followers: PrimaryClientBus?,
) {
    suspend fun flush() {
        requirePrimaryWrite(config.role, followers)
        dbProvider.db.appender().use { it.append(FlushEntry(Long.MAX_VALUE)) }
    }
}
