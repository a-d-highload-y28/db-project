package db.provider

import org.pirsbd.tsdb.api.TSDB

interface DbInstanceProvider {
    val db: TSDB
}