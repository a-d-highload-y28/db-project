# Task 4: Add Managed History Handshake, Resumable Streaming, and Progress

**Shared specification:** [Overview, design baseline, and global constraints](README.md).

**Depends on:** [Task 1 — Contracts](01-lineage-and-control-contracts.md), [Task 2 — WAL](02-timeline-aware-wal.md), [Task 3 — Runtime authority](03-runtime-authority.md).

**Next:** [Task 5 — DB control API](05-db-control-api.md).

## Files

- Modify `replication-component/src/main/proto/replication.proto`, `replication-component/src/main/kotlin/dto/ReplicationGrpcMapper.kt`.
- Modify `application-component/src/main/kotlin/replication/handlers/models/ReplicationDto.kt` and primary/replica handler contracts/implementations.
- Modify managed paths in `replication-component/src/main/kotlin/{primary,follower}/` and `replication-component/src/main/kotlin/follower/client/`.
- Create `replication-component/src/main/kotlin/coordination/ManagedReplicationLifecycle.kt`.
- Create `replication-component/src/test/kotlin/follower/client/ManagedHandshakeTest.kt`.
- Create `service-component/src/test/kotlin/org/pirsbd/tsdb/ManagedReplicationStreamTest.kt`.

## Interfaces

- Extend the existing replication machinery with managed protocol version 2: `Hello(clusterId: String, history: HistorySnapshot?, protocolVersion: Int)` and `Accepted(history: HistorySnapshot, protocolVersion: Int)`; snapshots include the durable tip. The first managed request must be Hello; no WAL application before acceptance. HA-disabled standalone operation neither opens a replication session nor accepts incoming replication; preserving a non-HA wire-protocol startup path is not required.
- Managed WAL responses carry `ReplicatedWalRecord` identity. Add distinct `Progress(durablePosition, appliedPosition)`; retain `Ack(ackedLsn)` as notification receipt only for the existing protocol.
- Produce suspending `ManagedReplicationLifecycle.stopAndDrain(request: FreezeRequest): FrozenNode`, `follow(request: FollowRequest): Unit`, and `servePrimary(token: LeadershipToken): Unit`. Use fresh channels/session IDs for each upstream connection.
- Managed primary notification is nonblocking and does not make local commit completion depend on the receipt ACK. Publish an initial durable tip at acceptance, even when no new write follows.

## Steps

- [ ] **RED:** Test resume from a nonempty recovered WAL, initial catch-up without a new primary write, disconnect/reconnect, and a timeline boundary after a replicated flush. Assert matching data and source identities, not identical block filenames.
- [ ] **RED:** Reject abandoned suffixes as DIVERGED, foreign clusters as configuration errors, and unknown ancestry without falsely declaring divergence. AHEAD on the same timeline is a refusal/diagnostic, not silent truncation. Test a valid lagging ancestor and multi-generation transition.
- [ ] **RED:** Block replica persistence/application and prove a notification ACK does not advance durable/applied progress. Freeze while frames are buffered and prove the old session cannot append after the promotion boundary.
- [ ] Run `./gradlew :replication-component:test --tests '*ManagedHandshakeTest' :service-component:test --tests '*ManagedReplicationStreamTest'`; expect FAIL.
- [ ] Implement explicit managed session lifecycle and bounded reconnect backoff (reuse the existing 3/6/12/15-second cap); stop retrying on quarantine, foreign cluster, or protocol corruption. Reuse existing transport/replay primitives and permit compatible managed reattachment after autonomous writes. Replace the connect-once admission restriction in managed mode; HA-disabled standalone operation has no replication lifecycle.
- [ ] Run both focused suites, existing mapper tests, and `./gradlew :replication-component:test :service-component:test`; expect PASS. Commit as `feat: resume managed replication with explicit WAL history`.
