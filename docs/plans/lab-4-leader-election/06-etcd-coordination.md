# Task 6: Implement Atomic etcd Ownership in the Daemon Module

**Shared specification:** [Overview, design baseline, and global constraints](README.md).

**Depends on:** [Task 1 — Contracts](01-lineage-and-control-contracts.md).

**Next:** [Task 7 — Daemon reconciliation](07-daemon-reconciliation.md).

## Files

- Modify `settings.gradle.kts`; create `ha-daemon/build.gradle.kts`.
- Create `ha-daemon/src/main/kotlin/org/pirsbd/tsdb/ha/{HaSettings,EtcdCoordinator}.kt`.
- Create `ha-daemon/src/test/kotlin/org/pirsbd/tsdb/ha/{EtcdCoordinatorTest,EtcdCoordinatorIntegrationTest}.kt`.

## Interfaces

- Define `LeaderPhase { PROMOTING, READY }`, `LeaderRecord(nodeId: String, httpAddress: String, replicationAddress: String, timelineId: String, phase: LeaderPhase)`, `ClusterView(clusterId: String, initialized: Boolean, head: String?, headRevision: Long?, timelines: List<TimelineDefinition>, leader: LeaderRecord?)`, `LeadershipClaim(token: LeadershipToken, confirmationStartedNanos: Long, confirmedTtlMillis: Long)`, and `MemberStatus(nodeId: String, bootId: String, mode: NodeMode, history: HistorySnapshot?)`. Configure each daemon's DB addresses in `HaSettings`; use them when writing its leader record.
- Produce `EtcdCoordinator.readView(): ClusterView` (suspending); `tryAcquire(member: MemberStatus, definition: TimelineDefinition, expectedHeadRevision: Long?, bootstrap: Boolean): LeadershipClaim?` (suspending); `confirm(token: LeadershipToken): LeadershipClaim?` (suspending); `publishReady(token: LeadershipToken): Boolean` (suspending); `release(token: LeadershipToken): Boolean` (suspending); `publishMember(member: MemberStatus): Unit` (suspending); and `close(): Unit`.
- `HaSettings` validates IDs, matching cluster namespace, URLs, positive timeouts, the 30/5/2/5/10-second defaults, and the designated bootstrap node. Use linearizable reads and bounded calls.
- Add `etcdIntegrationTest` as a separate Gradle Test task selecting JUnit tag `etcd-integration`; default tests exclude that tag. Supply endpoints via `ETCD_ENDPOINTS`.

## Steps

- [ ] **RED:** Unit-test transaction predicates and settings. Integration-test concurrent campaigns → exactly one owner; a live lease cannot be stolen; expiration permits a new owner; stale release/readiness updates cannot affect the successor.
- [ ] **RED:** Assert immutable history/head survive leader-key expiration, root initialization occurs once, only the configured bootstrap node can create a cluster, and a campaign using an outdated head revision fails.
- [ ] Run `./gradlew :ha-daemon:test`; expect FAIL until the module/adapter exists. Run tagged integration tests against dedicated etcd endpoints once the adapter compiles; tests use an isolated UUID namespace and clean up only their own keys/leases.
- [ ] Implement using pinned `io.etcd:jetcd-core:0.8.5`, coroutine adapters, and permanent-vs-leased key separation. Use the existing Spring Boot BOM for dependency alignment, `tools.jackson.module:jackson-module-kotlin` plus Kotlin reflection for daemon/control JSON, coroutine core/test, and Kotlin/JUnit5 tests. The daemon needs neither a Spring web server nor TSDB implementation dependencies. Use the leader create revision as part of ownership; do not use changing mod revision or etcd's internal term as the epoch identity.
- [ ] Run `./gradlew :ha-daemon:test` and `ETCD_ENDPOINTS=http://127.0.0.1:23790,http://127.0.0.1:23791,http://127.0.0.1:23792 ./gradlew :ha-daemon:etcdIntegrationTest`; expect PASS. Commit as `feat: coordinate HA ownership with etcd leases and transactions`.
