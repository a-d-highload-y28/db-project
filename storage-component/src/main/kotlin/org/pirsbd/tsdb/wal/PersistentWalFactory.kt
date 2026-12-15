package org.pirsbd.tsdb.wal

import java.nio.file.Path

class PersistentWalFactory(
    private val directory: Path,
    private val afterApply: suspend (Long) -> Unit = {},
    private val onFatalFailure: (Throwable) -> Unit = {},
) : WalFactory {
    override fun get(): Wal = PersistentWal(directory, afterApply, onFatalFailure)
}
