package org.pirsbd.tsdb.wal

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.pirsbd.tsdb.wal.disk.SegmentedWalLog
import org.pirsbd.tsdb.wal.mem.WalEntry
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path

class PersistentWal private constructor(
    private val store: DiskWalStore,
    afterApply: suspend (Long) -> Unit,
    onFatalFailure: (Throwable) -> Unit,
) : Wal by QueuedWal(store, afterApply, onFatalFailure) {
    constructor(
        directory: Path,
        afterApply: suspend (Long) -> Unit = {},
        onFatalFailure: (Throwable) -> Unit = {},
    ) : this(directory, afterApply, onFatalFailure, force = { it.force(true) })

    internal constructor(
        directory: Path,
        afterApply: suspend (Long) -> Unit = {},
        onFatalFailure: (Throwable) -> Unit = {},
        force: (FileChannel) -> Unit,
    ) : this(DiskWalStore(openLog(directory, force)), afterApply, onFatalFailure)

    internal fun replay(apply: (WalRecord) -> Unit) = store.log.replay(apply)
}

internal const val WAL_BLOCK_VIEWS = "wal-blocks"

private fun openLog(directory: Path, force: (FileChannel) -> Unit): SegmentedWalLog {
    if (!Files.notExists(directory)) {
        Files.list(directory).use { contents ->
            check(contents.noneMatch { Files.isDirectory(it) && Files.exists(it.resolve("meta.json")) }) {
                "Legacy blocks in $directory have no WAL history; use a fresh data directory for the persistent WAL"
            }
        }
    }

    val walDirectory = directory.resolve("wal")
    val blockViews = directory.resolve(WAL_BLOCK_VIEWS)
    check(!Files.exists(blockViews) || Files.isDirectory(walDirectory)) {
        "Missing WAL directory for the block views in $directory"
    }
    val log = SegmentedWalLog(walDirectory, force = force)
    try {
        if (log.nextLsn == 0L && Files.isDirectory(blockViews)) {
            Files.find(blockViews, 3, { path, attrs ->
                attrs.isRegularFile && path.fileName.toString() == "meta.json"
            }).use { blocks ->
                check(blocks.findFirst().isEmpty) { "Empty WAL with surviving block data in $directory" }
            }
        }
        return log
    } catch (failure: Throwable) {
        runCatching { log.close() }.onFailure(failure::addSuppressed)
        throw failure
    }
}

private class DiskWalStore(val log: SegmentedWalLog) : WalBatchStore {
    override fun append(batch: List<WalEntry>): Long = log.append(batch)
    override suspend fun getAt(lsn: Long): WalEntry? = withContext(Dispatchers.IO) { log.getAt(lsn) }
    override fun close() = log.close()
}
