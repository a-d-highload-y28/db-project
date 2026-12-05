package org.pirsbd.tsdb

import db.provider.DbInstanceFactory
import org.pirsbd.tsdb.api.TSDB
import org.pirsbd.tsdb.api.impl.DefaultTSDB
import java.nio.file.Path

class DefaultDbInstanceFactory : DbInstanceFactory  {
    override fun get(dir: Path): TSDB {
        return DefaultTSDB(dir)
    }
}