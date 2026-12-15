# Task 2: Persist Timeline-Aware WAL Identity and Quarantine

**Shared specification:** [Overview, design baseline, and global constraints](README.md).

**Depends on:** [Task 1 — Contracts](01-lineage-and-control-contracts.md).

**Next:** [Task 3 — Runtime authority](03-runtime-authority.md).

## Files

- Create `storage-component/src/main/kotlin/org/pirsbd/tsdb/wal/disk/WalHistoryStore.kt`.
- Modify `storage-component/src/main/kotlin/org/pirsbd/tsdb/wal/disk/{WalBatchCodec,SegmentedWalLog}.kt`.
- Modify `storage-component/src/main/kotlin/org/pirsbd/tsdb/wal/{PersistentWal,QueuedWal,PersistentWalFactory}.kt`.
- Create tests `storage-component/src/test/kotlin/org/pirsbd/tsdb/{ManagedWalRecoveryTest,WalTimelineBoundaryTest}.kt`.
- Modify existing `storage-component/src/test/kotlin/org/pirsbd/tsdb/wal/disk/SegmentedWalLogTest.kt` only where new managed cases belong.

## Interfaces

- Consume [Task 1](01-lineage-and-control-contracts.md)'s `ManagedWal` and history types.
- Produce `PersistentWal`'s managed operations without removing the ordinary `Wal` API used by standalone operation. Retaining that API/v1 format does not preserve legacy replication startup modes.
- Extend `WalBatchCodec.encode(firstLsn, entries, knownIds, identity: WalIdentity? = null)` and `Decoded` with optional identity: null means existing v1, non-null means v2.
- Produce `WalHistoryStore.load(): HistorySnapshot?`, `install(clusterId: String, definition: TimelineDefinition, joined: Boolean): Unit`, and `quarantine(reason: String): Unit`. The durable position is reconstructed from the log on open, not trusted from JSON.

## Steps

- [ ] **RED:** Test managed sample/series/tombstone/flush round-trips with original source IDs and explicit source LSNs; reject a gap, duplicate append, foreign cluster, or wrong timeline before changing the WAL. Keep legacy v1 tests passing.
- [ ] **RED:** Inject failures before manifest rename, after rename, during file/directory fsync, and before the first child batch. Reopen safely fenced with no ambiguous identity. Persisted quarantine survives reopen. Reject v1 WAL adoption in managed mode without modifying existing data.
- [ ] Run `./gradlew :storage-component:test --tests '*ManagedWalRecoveryTest' --tests '*WalTimelineBoundaryTest'`; expect FAIL.
- [ ] Implement atomically persisted history and v2 identity headers. Serialize install/barrier/quarantine with queued WAL work; promotion cannot split a local append batch. For managed replica appends enforce `sourceLsn == nextLsn`, preserve source identity, and never auto-generate local flush records.
- [ ] Run the focused tests and `./gradlew :storage-component:test`; expect PASS, including existing CRC, incomplete-tail, fsync-failure, restart, and flush/delete recovery coverage. Commit as `feat: persist managed WAL timelines and quarantine`.
