# Task 3: Implement Runtime Authority and Finite DB Write Grants

**Shared specification:** [Overview, design baseline, and global constraints](README.md).

**Depends on:** [Task 1 — Contracts](01-lineage-and-control-contracts.md), [Task 2 — WAL](02-timeline-aware-wal.md).

**Next:** [Task 4 — Managed replication](04-managed-replication.md).

## Files

- Create `replication-component/src/main/kotlin/coordination/ManagedNodeState.kt`.
- Create `replication-component/src/test/kotlin/coordination/ManagedNodeStateTest.kt`.
- Modify `storage-component/src/main/kotlin/org/pirsbd/tsdb/wal/QueuedWal.kt` and `storage-component/src/main/kotlin/org/pirsbd/tsdb/api/impl/HeadAppender.kt` only to install/check the Task 1 mutation-authority hook for managed local writes. Standalone writes retain ordinary local WAL behavior without leadership grants.
- Create `storage-component/src/test/kotlin/org/pirsbd/tsdb/ManagedMutationAuthorityTest.kt`.

## Interfaces

- Produce `ManagedNodeState.status(): ManagedNodeStatus`, `freeze(request: FreezeRequest): Long`, `activate(request: PromoteRequest): Unit`, `renew(request: RenewRequest): Unit`, `fence(request: FenceRequest): Unit`, and `markDiverged(request: DivergeRequest): Unit`.
- `ManagedNodeState` implements `MutationAuthority`; inject `MonotonicClock`. A fresh process always starts FENCED with a new boot ID.
- Use a separate session/generation check for replica work: a public mutation grant must not be needed to replay a legitimate follower record, but frozen/cancelled sessions cannot append.

## Steps

- [ ] **RED:** With a fake clock, activate a 10,000 ms grant; writes pass before expiry and fail at expiry. Reject grants above 10,000 ms, wrong boot IDs/tokens, stale control sequences, and renew-after-fence. A stale fence must not disable a newer tenure.
- [ ] **RED:** Queue a write under generation G, freeze or expire G before worker execution, and assert no new WAL record is appended. Cover insert, delete, explicit flush, and a sample-triggered automatic flush. If authority expires during a started operation, do not report a successful client completion afterward; do not pretend its already-recorded suffix was undone.
- [ ] **RED:** Assert standalone mutations work without a grant or managed state. Conversely, expired/fenced managed writes remain rejected even when etcd, the daemon, or the upstream is disconnected; no runtime path switches them to standalone authority.
- [ ] Run `./gradlew :replication-component:test --tests '*ManagedNodeStateTest' :storage-component:test --tests '*ManagedMutationAuthorityTest'`; expect FAIL.
- [ ] Implement grant and role transitions, checking authority at execution as well as HTTP admission. Do not permit a delayed renewal to reopen a fenced generation. Keep WAL operation ordering intact.
- [ ] Re-run the focused tests plus `./gradlew :storage-component:test`; expect PASS. Commit as `feat: gate managed writes by boot-scoped leadership grants`.
