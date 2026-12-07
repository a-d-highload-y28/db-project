package org.pirsbd.tsdb.wal.mem

import org.pirsbd.tsdb.wal.Wal
import org.pirsbd.tsdb.wal.WalFactory

class DefaultWalFactory(
    private val afterApply: suspend (Long) -> Unit = {},
) : WalFactory {
    override fun get(): Wal = MemoryWal(afterApply)
}
