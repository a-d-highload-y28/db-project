package org.pirsbd.tsdb.web.service

import db.provider.DbInstanceProvider
import org.pirsbd.tsdb.wal.mem.FlushEntry
import org.springframework.stereotype.Service

@Service
class DbDebugService(
    private val dbProvider: DbInstanceProvider,
    private val access: DataAccess,
) {
    suspend fun flush() {
        access.requireWrite()
        dbProvider.db.appender().use { it.append(FlushEntry(Long.MAX_VALUE)) }
    }
}
