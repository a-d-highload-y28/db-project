package org.pirsbd.tsdb.wal.mem

import org.pirsbd.tsdb.wal.Wal
import org.pirsbd.tsdb.wal.WalFactory
import org.springframework.stereotype.Component

@Component
class DefaultWalFactory : WalFactory {
    override fun get(): Wal = MemoryWal()
}
