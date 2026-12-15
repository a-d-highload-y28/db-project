# Task 8: Package the Two-Node HA Compose Topology and Smoke Path

**Shared specification:** [Overview, design baseline, and global constraints](README.md).

**Depends on:** [Task 5 — DB control API](05-db-control-api.md), [Task 7 — Daemon reconciliation](07-daemon-reconciliation.md).

**Next:** [Task 9 — Failover and divergence tests](09-failover-and-divergence-tests.md).

## Files

- Create `Dockerfile.ha-daemon`, `compose.ha.yaml`, and `scripts/ha-poc-smoke.py`.
- Modify `Dockerfile` only if managed configuration needs packaging changes; use the same service image for standalone and HA operation.
- Modify the existing `compose.yaml` into a standalone/disconnected example; remove its dependence on legacy primary/follower replication startup and on receipt-ACK coupling.
- Add an HA section to the repository-root `README.md` with proposed assumptions explicitly called out.

## Deliverable

- Pin etcd image `quay.io/coreos/etcd:v3.5.17`; configure explicit member names, client/peer URLs, persistent member volumes, and a single initial-cluster token.
- Expose etcd test client ports 23790–23792 on loopback only. Expose DB HTTP ports 8080/8081; do not expose internal control secrets. Internal endpoints still require authentication even when their HTTP listener is host-mapped.
- DBs own their separate data volumes. Daemons own no DB files and mount no Docker socket.
- Separate each daemon/DB pair network from the etcd control network and DB replication network so faults can isolate daemon A's etcd access without also disabling all DB communication.
- Configure the same cluster ID, distinct node IDs, A-only bootstrap, managed mode, and per-pair control secrets. Daemons do not require a ready database leader before starting.
- The standalone example sets `tsdb.ha.enabled=false`, requires neither daemon nor etcd, and demonstrates local reads/writes with replication inactive. If it retains multiple DB containers, they are independent databases, not a replication pair.

## Steps

- [ ] **RED:** Write the smoke script using Python 3 standard library HTTP/subprocess/JSON support. It discovers READY leadership, writes a sample, waits for replica application, issues flush/delete, and verifies convergence. Each assertion has a bounded deadline (120 seconds startup, 45 seconds state transitions) with last observed status on failure.
- [ ] Run `docker compose -p tsdb-ha-poc -f compose.ha.yaml config`; expect failure before the topology exists.
- [ ] Implement images, networks, healthchecks, environment configuration, and the smoke script. Healthchecks must distinguish process availability from PRIMARY/READY status; a healthy follower or quarantined process is not automatically dead.
- [ ] Run `docker compose -p tsdb-ha-poc -f compose.ha.yaml config`, `docker compose -p tsdb-ha-poc -f compose.ha.yaml up --build -d`, and `python3 scripts/ha-poc-smoke.py --project tsdb-ha-poc`; expect valid config, exactly one READY primary, and passing sample/flush/delete replication assertions.
- [ ] Run `docker compose -p tsdb-standalone-poc -f compose.yaml config` and the standalone demo with isolated data volumes. Verify local write/read/delete/flush succeed without daemon/etcd or a replication peer, and replication remains disconnected/inactive.
- [ ] Document discovery and manual node-volume recreation without adding broad cleanup commands. Commit as `feat: add Compose topology for the etcd HA PoC`.
