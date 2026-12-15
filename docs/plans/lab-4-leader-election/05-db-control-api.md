# Task 5: Expose Managed DB Role Controls and Wire the Service

**Shared specification:** [Overview, design baseline, and global constraints](README.md).

**Depends on:** [Task 2 — WAL](02-timeline-aware-wal.md), [Task 3 — Runtime authority](03-runtime-authority.md), [Task 4 — Replication](04-managed-replication.md).

**Next:** [Task 6 — etcd coordination](06-etcd-coordination.md).

## Files

- Create `service-component/src/main/kotlin/ha/{HaControlService,HaControlController,HaManagedConfiguration}.kt`.
- Modify `service-component/src/main/kotlin/web/service/DataAccess.kt`, `service-component/src/main/kotlin/web/rest/api/ReplicationStatusController.kt`, `service-component/src/main/kotlin/org/pirsbd/tsdb/TsdbServerConfiguration.kt`, and `service-component/src/main/resources/application.yml`.
- Modify `application-component/src/main/kotlin/replication/coordination/ReplicationRoleConditions.kt` and existing conditional service wiring to select standalone-versus-managed operation instead of static primary/follower startup roles.
- Create `service-component/src/test/kotlin/org/pirsbd/tsdb/{HaControlApiTest,ManagedRoleTransitionTest,StandaloneModeTest}.kt`.

## Interfaces

- `HaControlService.status(): ManagedNodeStatus`; suspending `freeze(FreezeRequest): FrozenNode`, `promote(PromoteRequest): ManagedNodeStatus`, `renew(RenewRequest): ManagedNodeStatus`, `follow(FollowRequest): ManagedNodeStatus`, `fence(FenceRequest): ManagedNodeStatus`, `diverge(DivergeRequest): ManagedNodeStatus`.
- Expose the [Design Baseline's HTTP endpoints](README.md#control-api-and-access) using [Task 1](01-lineage-and-control-contracts.md)'s DTOs, with shared-secret authentication.
- Status is available in every managed state; no persisted mode may automatically restore write authority.
- With `tsdb.ha.enabled=false`, `DataAccess` allows ordinary local reads/writes without a managed authority grant. Replication status is disconnected/inactive; neither replication sessions/admission nor managed control beans are active. Old `tsdb.replication.role` values must not activate replication.

## Steps

- [ ] **RED:** Test missing/wrong secret → 401, stale boot/sequence/frozen snapshot → 409, managed startup → FENCED, and all public mutations → 503 until promotion. Healthy follower writes remain 405. A quarantined node denies data operations but still reports status.
- [ ] **RED:** Promote a caught-up follower without restarting Spring: stop/drain its old session, persist its child timeline, write the next LSN, and serve replication. Simulate install failure and lease-grant expiry mid-transition; neither may leave the DB writable. Duplicate command retries are idempotent; conflicting reuse of the same sequence is rejected.
- [ ] **RED:** In `StandaloneModeTest`, start with HA disabled and no daemon/etcd configuration. Assert local insert/query/delete/debug flush work without a grant, replication status is disconnected/inactive, and no replication client/session, accepting replication service, or managed control beans are instantiated. Repeat with old primary/follower role settings to prove they cannot enable replication.
- [ ] Run `./gradlew :service-component:test --tests '*HaControlApiTest' --tests '*ManagedRoleTransitionTest' --tests '*StandaloneModeTest'`; expect FAIL.
- [ ] Implement the runtime adapter and standalone/managed bean separation. Apply the managed write gate to insert/delete/debug flush and keep etcd completely absent from DB/storage dependencies. Connectivity loss must not select standalone wiring or bypass managed authority.
- [ ] Run focused tests plus `./gradlew :service-component:test`; expect PASS, including standalone wiring, managed keepalive, WAL panic, and receipt-versus-durability coverage. Update tests whose expectations depend on removed legacy startup/one-shot policy; retain reusable WAL, mapper, and receipt-ACK correctness coverage. Commit as `feat: expose live managed HA controls`.
