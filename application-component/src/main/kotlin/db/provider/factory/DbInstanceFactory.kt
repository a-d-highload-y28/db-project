package db.provider

import org.pirsbd.tsdb.api.NodeDatabase
import java.nio.file.Path

interface DbInstanceFactory {
    fun get(dir: Path): NodeDatabase
}
