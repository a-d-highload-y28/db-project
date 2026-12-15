package org.pirsbd.tsdb.wal

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.pirsbd.tsdb.wal.disk.SegmentedWalLog
import org.pirsbd.tsdb.wal.disk.WalHistoryStore
import kotlinx.coroutines.Deferred
import replication.coordination.AuthorityRejected
import org.pirsbd.tsdb.wal.mem.WalEntry
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path

class PersistentWal private constructor(
    private val store: DiskWalStore,
    afterApply: suspend (Long) -> Unit,
    onFatalFailure: (Throwable) -> Unit,
) : ManagedWal {
    private val queue = QueuedWal(store, afterApply, onFatalFailure)
    @Volatile private var applied: WalPosition? = store.tip()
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
    ) : this(openStore(directory, force), afterApply, onFatalFailure)

    internal fun replay(apply: (WalRecord) -> Unit) = store.log.replay(apply)
    fun bindAuthority(authority: replication.coordination.MutationAuthority, generation: () -> Long) =
        queue.bindAuthority(authority, generation)
    override fun submit(prepare: () -> List<WalEntry>, apply: (WalEntry, Long) -> Unit) = queue.submit(prepare) { entry, lsn ->
        apply(entry, lsn)
        store.log.identityAt(lsn)?.let { applied = WalPosition(it.timelineId, lsn) }
    }
    override suspend fun getAt(lsn: Long): WalEntry? = queue.getAt(lsn)
    override fun close() = queue.close()
    override fun history(): HistorySnapshot? = store.history.load()?.copy(durablePosition = store.tip())
    override fun appliedPosition(): WalPosition? = applied
    fun storageId(): String = store.history.storageId()
    override suspend fun getRecord(lsn: Long): ReplicatedWalRecord? = withContext(Dispatchers.IO) { store.log.getRecord(lsn) }
    override suspend fun barrier(): WalPosition? = queue.serialized { store.tip() }.await()
    override suspend fun installTimeline(clusterId: String, definition: TimelineDefinition, joined: Boolean) {
        queue.serialized {
            require(store.log.nextLsn == 0L || store.log.identityAt(0) != null) { "Cannot adopt v1 WAL" }
            val old = history()
            if (old != null && old.activeTimelineId != definition.id) {
                require(definition.forkAfterLsn == store.log.nextLsn - 1) { "Timeline must be installed at the durable boundary" }
                val candidate = old.copy(activeTimelineId = definition.id,
                    timelines = (old.timelines + definition).distinct())
                require(classifyHistory(old, candidate) == HistoryRelation.MATCHED) { "Timeline would replace existing history" }
            }
            store.history.install(clusterId, definition, joined)
        }.await()
    }
    override fun submitReplica(record: ReplicatedWalRecord, apply: (WalEntry, Long) -> Unit): Deferred<Long> =
        queue.serialized {
            val history = requireNotNull(history()) { "Missing managed history" }
            require(!history.quarantined) { "Quarantined WAL" }
            require(record.lsn == store.log.nextLsn) { "Expected LSN ${store.log.nextLsn}, found ${record.lsn}" }
            require(record.identity == WalIdentity(history.clusterId, timelineAt(history, record.lsn))) { "Wrong WAL identity" }
            val lsn = store.log.append(listOf(record.entry), record.identity)
            apply(record.entry, lsn)
            applied = WalPosition(record.identity.timelineId, lsn)
            lsn
        }
    override suspend fun quarantine(reason: String) { queue.serialized { store.history.quarantine(reason) }.await() }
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

private fun openStore(directory: Path, force: (FileChannel) -> Unit): DiskWalStore {
    val log = openLog(directory, force)
    try {
        val store = DiskWalStore(log, WalHistoryStore(directory.resolve("wal")))
        val history = store.history.load()
        for (lsn in 0 until log.nextLsn) {
            val identity = log.identityAt(lsn)
            require(if (history == null) identity == null else identity == WalIdentity(history.clusterId, timelineAt(history, lsn))) {
                "WAL identity does not match durable history"
            }
        }
        return store
    } catch (cause: Throwable) { log.close(); throw cause }
}

private class DiskWalStore(val log: SegmentedWalLog, val history: WalHistoryStore) : WalBatchStore {
    fun tip(): WalPosition? = (log.nextLsn - 1).takeIf { it >= 0 }?.let { lsn ->
        log.identityAt(lsn)?.let { WalPosition(it.timelineId, lsn) }
    }
    override fun append(batch: List<WalEntry>): Long {
        val snapshot = history.load()
        if (snapshot?.quarantined == true) throw AuthorityRejected("Quarantined WAL")
        return log.append(batch, snapshot?.let { WalIdentity(it.clusterId, it.activeTimelineId) })
    }
    override suspend fun getAt(lsn: Long): WalEntry? = withContext(Dispatchers.IO) { log.getAt(lsn) }
    override fun close() = log.close()
}
