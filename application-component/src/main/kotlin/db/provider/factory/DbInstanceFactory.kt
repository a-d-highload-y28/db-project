package db.provider

import org.pirsbd.tsdb.api.TSDB
import java.nio.file.Path

interface DbInstanceFactory {
    fun get(dir: Path): TSDB
}