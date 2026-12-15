# Task 1: Define Lineage and Managed-Control Contracts

**Shared specification:** [Overview, design baseline, and global constraints](README.md).

**Depends on:** None.

**Next:** [Task 2 — Timeline-aware WAL](02-timeline-aware-wal.md).

## Files

- Create `application-component/src/main/kotlin/org/pirsbd/tsdb/wal/WalHistory.kt`.
- Create `application-component/src/main/kotlin/org/pirsbd/tsdb/wal/ManagedWal.kt`.
- Create `application-component/src/main/kotlin/replication/coordination/HaContracts.kt`.
- Modify `application-component/build.gradle.kts` to add Kotlin/JUnit5 test support and configure `useJUnitPlatform()`.
- Create `application-component/src/test/kotlin/org/pirsbd/tsdb/wal/WalHistoryTest.kt`.

## Interfaces

- Produce `classifyHistory(local: HistorySnapshot, authoritative: HistorySnapshot): HistoryRelation`.
- Produce `timelineAt(history: HistorySnapshot, lsn: Long): String` and `promotionParent(history: HistorySnapshot): String`.
- Produce `ManagedWal : Wal` with `history(): HistorySnapshot?`, `getRecord(lsn: Long): ReplicatedWalRecord?` (suspending), `barrier(): WalPosition?` (suspending), `installTimeline(clusterId: String, definition: TimelineDefinition, joined: Boolean)` (suspending), `submitReplica(record: ReplicatedWalRecord, apply: (WalEntry, Long) -> Unit): Deferred<Long>`, and `quarantine(reason: String)` (suspending).
- Define `NodeMode { FENCED, FOLLOWER, PROMOTING, PRIMARY, DIVERGED }`, `LeadershipToken(nodeId: String, timelineId: String, leaseId: Long, leaderCreateRevision: Long)`, `MonotonicClock.nowNanos(): Long`, and `MutationAuthority.check(generation: Long): Unit`.
- Define `FrozenNode(bootId: String, generation: Long, history: HistorySnapshot?)`.
- Define `ManagedNodeStatus(mode: NodeMode, bootId: String, controlSequence: Long, generation: Long, history: HistorySnapshot?, appliedPosition: WalPosition?, upstream: String?, remainingGrantMillis: Long, token: LeadershipToken?, stopReason: String?)`.
- Define request DTOs with these exact fields:
  - `FreezeRequest(bootId: String, sequence: Long)`.
  - `PromoteRequest(bootId: String, sequence: Long, frozenGeneration: Long, clusterId: String, timeline: TimelineDefinition, token: LeadershipToken, grantMillis: Long)`.
  - `RenewRequest(bootId: String, sequence: Long, token: LeadershipToken, grantMillis: Long)`.
  - `FollowRequest(bootId: String, sequence: Long, upstreamHttpAddress: String, upstreamReplicationAddress: String, history: HistorySnapshot)`.
  - `FenceRequest(bootId: String, sequence: Long, expectedGeneration: Long, expectedToken: LeadershipToken?, reason: String)`.
  - `DivergeRequest(bootId: String, sequence: Long, reason: String)`.
  - HTTP addresses are absolute HTTP URLs; replication addresses use `grpc://host:port` and are validated before constructing a channel.

## Steps

- [ ] **RED:** Add table-driven tests with UUID aliases T1/T2/T3. Assertions: same-timeline 999/1000 → BEHIND; 1000/1000 → MATCHED; 1001/1000 → AHEAD. For T2 inheriting T1 through 1000: T1:999 and T1:1000 are compatible prefixes; T1:1001 is DIVERGED after T2 becomes authoritative.
- [ ] **RED:** Add multi-generation, same-boundary/no-new-write promotion, foreign-cluster, missing-parent, cyclic-parent, invalid-fork, and lagging-promotion tests. Specifically, a node only at T1:990 must not claim to inherit T2's own entries beginning at 1001. Missing ancestry produces UNKNOWN; malformed metadata is rejected.
- [ ] Run `./gradlew :application-component:test --tests '*WalHistoryTest'`; expect failure on missing contracts/classifier.
- [ ] Implement the contracts and pure ancestry algorithm; validate UUIDs, acyclic definitions, immutable definition IDs, and fork bounds. Validate only fully known history; do not infer equality from numeric LSN alone.
- [ ] Run the same command; expect PASS. Commit as `feat: define HA lineage and control contracts`.
