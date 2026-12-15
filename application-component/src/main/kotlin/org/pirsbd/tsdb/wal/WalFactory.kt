package org.pirsbd.tsdb.wal

interface WalFactory {
    fun get(): Wal
}
