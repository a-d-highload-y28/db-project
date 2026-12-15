# Task 9: Prove Failover, Divergence Quarantine, and Scoped Failure Behavior

**Shared specification:** [Overview, design baseline, and global constraints](README.md).

**Depends on:** [Task 8 — Compose and smoke](08-compose-and-smoke.md).

## Files

- Create `scripts/ha-poc-faults.py`.
- Extend `service-component/src/test/kotlin/org/pirsbd/tsdb/ManagedReplicationStreamTest.kt`, `service-component/src/test/kotlin/org/pirsbd/tsdb/ManagedRoleTransitionTest.kt`, and daemon tests for any acceptance-discovered races.
- Complete the repository-root `README.md` HA section: guarantees, known gaps, commands, and expected status transitions.

## Steps

- [ ] **RED:** Add scenario assertions before any implementation fixes:
  - Stop the primary DB: its daemon must stop renewing leadership based solely on its own health; the surviving eligible replica becomes READY, creates one new timeline, and accepts writes.
  - Stop only the primary daemon: the still-running DB's local grant expires; failover follows lease expiry. Do not require watchdog-style guarantees under arbitrary process pauses.
  - Restart a caught-up replica: it resumes its nonempty WAL history rather than requiring an empty volume.
  - Stop one etcd member: etcd's internal election must not itself create a new TSDB timeline.
  - Lose etcd quorum: finite grants expire and writes are rejected; reads/status follow the documented role policy. Restore quorum and establish a new tenure rather than silently reviving expired authority.
  - Isolate daemon A from etcd while its DB still runs: A stops successful writes under normal scheduling and B can become primary.
  - Force an asynchronous lag window by disconnecting B from the DB replication network while leaving its daemon/control path intact. Write and flush on A, then isolate daemon A's etcd access. Wait for A's write grant to expire and B to promote from its shorter prefix; write a distinct suffix on B. Only then restore the isolated links. Assert A becomes DIVERGED while B continues serving. Do not rely on a race between replay and promotion to manufacture divergence.
  - Restore an old primary with no abandoned suffix: it follows the new timeline instead of being quarantined merely because it used to lead.
   - Restart a DIVERGED node: quarantine persists, it cannot campaign, and data requests remain rejected.
   - Verify explicit standalone startup with HA disabled accepts local reads/writes without any replication peer, daemon, etcd, or leadership grant. Contrast this with a disconnected HA-enabled node: ownership/grant loss fences writes and never switches it to standalone.
- [ ] Run the fault script against isolated PoC resources; expect the new assertions to expose missing behavior until implemented. Every scenario records the etcd leader token, both histories, DB boot IDs, and local grant status. Do not infer success from timing alone.
- [ ] Fix only the behavior required by these scenarios, adding deterministic unit/regression coverage in the owning task's tests. Keep no-rewind/no-production-fencing scope intact.
- [ ] Run `./gradlew test`, the [tagged etcd integration command from Task 6](06-etcd-coordination.md#steps), `python3 scripts/ha-poc-smoke.py --project tsdb-ha-poc`, and `python3 scripts/ha-poc-faults.py --project tsdb-ha-poc`; expect PASS. Also run the standalone Compose demo from Task 8 to verify local operation without replication/coordination dependencies. Legacy connect-once primary/follower startup behavior is not an acceptance requirement.
- [ ] Commit as `test: verify HA failover and divergent-node quarantine`.
