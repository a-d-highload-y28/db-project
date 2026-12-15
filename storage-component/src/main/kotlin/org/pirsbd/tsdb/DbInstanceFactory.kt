package org.pirsbd.tsdb

import db.provider.DbInstanceFactory
import org.pirsbd.tsdb.api.TSDB
import org.pirsbd.tsdb.api.impl.DefaultTSDB
import org.pirsbd.tsdb.wal.Wal
import org.springframework.stereotype.Component
import java.nio.file.Path

@Component
class DefaultDbInstanceFactory(private val wal: Wal) : DbInstanceFactory {
    override fun get(dir: Path): TSDB {
        return DefaultTSDB(dir, wal = wal)
    }
}
