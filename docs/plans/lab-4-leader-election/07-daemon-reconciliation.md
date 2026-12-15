# Task 7: Implement the Daemon Reconciliation Loop

**Shared specification:** [Overview, design baseline, and global constraints](README.md).

**Depends on:** [Task 5 — DB control API](05-db-control-api.md), [Task 6 — etcd coordination](06-etcd-coordination.md).

**Next:** [Task 8 — Compose and smoke](08-compose-and-smoke.md).

## Files

- Create `ha-daemon/src/main/kotlin/org/pirsbd/tsdb/ha/{HaDaemon,HaLoop,DbControlClient}.kt`.
- Create `ha-daemon/src/test/kotlin/org/pirsbd/tsdb/ha/{HaLoopTest,DbControlClientTest}.kt`.
- Configure the Gradle application main class as `org.pirsbd.tsdb.ha.HaDaemonKt`.

## Interfaces

- Define `DbControlClient` methods matching [Task 5](05-db-control-api.md) exactly; use JDK HttpClient with the 2-second timeout and pair secret. Refresh status/boot ID after restart; do not guess accepted sequence after an ambiguous response.
- Produce `HaLoop.reconcileOnce(): Unit` (suspending), `run(): Unit` (suspending), and `close(): Unit` (suspending), with injected coordinator, DB client, settings, and clock.
- Campaign only after freezing a previously joined compatible DB; only the configured bootstrap node may campaign with no existing cluster.
- A heartbeat/renew result is interpreted through its ownership token and monotonic elapsed time, not merely through transport success.

## Steps

- [ ] **RED:** With fake etcd/DB/clock, test fresh bootstrap, normal follower attachment, replica promotion after leader loss, renewal without timeline change, same-node reacquisition with a new timeline, and no campaign from an unjoined empty or quarantined node.
- [ ] **RED:** Test DB process failure/restart, delayed old renew/fence responses, transient etcd uncertainty, expired ownership, and daemon termination. If the paired DB is unreachable, do not renew leader ownership indefinitely merely because the daemon is healthy. Writes cannot remain authorized beyond the DB-local grant under normal scheduling. A member can keep its membership lease while losing its distinct leader lease.
- [ ] **RED:** Test crash/failure at every promotion boundary: before acquisition, after permanent history publication, before/after local timeline install, and before READY. No rollback is attempted; a subsequent daemon iteration re-reads durable state. An incompatible returning higher-LSN node is quarantined while the current primary remains operational.
- [ ] Run `./gradlew :ha-daemon:test`; expect FAIL for the new loop tests.
- [ ] Implement the loop. Followers follow only a READY owner. Use member advertisements as hints, not authority; do not rank incompatible timelines by maximum numeric LSN. On uncertainty, fence; on proven incompatibility, persist DIVERGED. Release/stop renewing leadership when the paired DB fails health/status checks; a new DB boot ID requires a fresh tenure rather than renewal of the old one. Keep renewal independent of potentially long replication-control operations and never advance sequences concurrently without serialization.
- [ ] Re-run `./gradlew :ha-daemon:test`; expect PASS. Commit as `feat: orchestrate TSDB failover with a co-located HA daemon`.
