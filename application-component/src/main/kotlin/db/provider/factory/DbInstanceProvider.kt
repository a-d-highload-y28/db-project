package db.provider

import org.pirsbd.tsdb.api.NodeDatabase

interface DbInstanceProvider {
    val db: NodeDatabase
}
