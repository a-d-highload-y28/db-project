# etcd-Coordinated TSDB HA PoC Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans for sequential implementation, or superpowers:subagent-driven-development if the user explicitly chooses delegation. Steps use checkbox (`- [ ]`) syntax for tracking. Implementation requires review of this plan; adding these documents does not authorize implementation.

**Goal:** Demonstrate a single-writer TSDB cluster with a co-located HA daemon per database node, etcd-coordinated leadership, timeline-aware native WAL replication, automatic failover, and terminal quarantine of divergent nodes.

**Architecture:** The TSDB retains write ordering, local WAL durability, WAL streaming, and replay. A separate daemon manages leadership and drives a narrow database control API; only the daemon talks to etcd. A new primary tenure creates a timeline at the inherited WAL boundary; incompatible returning nodes become `DIVERGED`, without rewind or automatic repair.

**Tech Stack:** Existing Kotlin 2.4.10 / JDK 21 / Spring Boot 4.1.2 / Gradle 9.6; existing coroutine gRPC replication; proposed Kotlin/JVM daemon with `io.etcd:jetcd-core:0.8.5`; three etcd members in Docker Compose.

**Spec:** The [Design Baseline](#design-baseline) below captures the conversation and the proposed implementation decisions. This overview is the shared specification for all numbered subtask documents.

**Approval status:** The mode split is approved: HA disabled means standalone/disconnected operation; HA enabled extends the existing replication machinery with managed reconnect, role switching, and failover. Preserving legacy connect-once primary/follower startup modes is no longer a requirement. The remaining implementation proposals, including the Kotlin daemon, initial two-database topology, and timing values below, still require review; permission to update these documents does not authorize implementation.

**Implementation authorization:** Subsequently authorized by the user's “Using the plan, complete the task” request. Work is isolated on `feat/lab-4-leader-election`. Review refinements: control processing consumes the DB-local grant budget from request entry; an unconfirmed local fence never permits early leader-key release. Incomplete first bootstrap is recoverable only for the original fsynced storage identity, conditionally bound to the permanent pending root; first READY permanently closes this exception. This does not allow an arbitrary empty node to initialize an established cluster or revive a writable tenure.

## Subtasks

Read this overview first, then execute the numbered documents sequentially. Every subtask inherits the global constraints, design baseline, and completion criteria below.

| Order | Subtask | Depends on |
|---|---|---|
| 1 | [Lineage and managed-control contracts](01-lineage-and-control-contracts.md) | None |
| 2 | [Timeline-aware WAL persistence and quarantine](02-timeline-aware-wal.md) | 1 |
| 3 | [Runtime authority and finite write grants](03-runtime-authority.md) | 1–2 |
| 4 | [History handshake and resumable replication](04-managed-replication.md) | 1–3 |
| 5 | [Managed DB control API and service wiring](05-db-control-api.md) | 2–4 |
| 6 | [Atomic etcd ownership and daemon module](06-etcd-coordination.md) | 1 |
| 7 | [Daemon reconciliation and failover loop](07-daemon-reconciliation.md) | 5–6 |
| 8 | [Compose topology and smoke path](08-compose-and-smoke.md) | 5, 7 |
| 9 | [Failover and divergence acceptance tests](09-failover-and-divergence-tests.md) | 8 |

Each task follows RED → GREEN → focused regression → commit. Do not rewrite unrelated user changes. Commits are suggested task boundaries; stage only the task's files.

## Global Constraints

- Keep WAL persistence and write ordering inside the database; do not make etcd the database write log.
- Preserve the existing single-primary replication model; do not introduce multi-writer ingestion or merge semantics.
- Keep etcd clients and election logic out of the storage engine.
- No rewind, WAL suffix replacement, block repair, snapshot reseeding, watchdog, all-to-all election, production fencing guarantee, or zero-data-loss claim.
- `DIVERGED` is terminal across restarts until the operator explicitly recreates that node's data volume.
- Replication remains asynchronous: successful writes are locally durable, not necessarily durable on a replica. Failover may lose primary-only writes.
- A notification receipt ACK must never be reported as a durable replication ACK.
- Flush remains an ordered WAL mutation. It neither creates a timeline nor makes compatible histories divergent.
- Use fresh volumes for managed/HA mode. Do not silently adopt legacy WALs into a new cluster or migrate their format.
- With `tsdb.ha.enabled=false`, run standalone: local reads/writes work without replication, a daemon, etcd, or finite leadership grants. Existing startup-role configuration must not open replication connections or enable replication admission in this mode.
- With `tsdb.ha.enabled=true`, reuse and extend the existing WAL transport and replay machinery with history-validated reconnect/resume and managed role changes. Do not retain connect-once as the HA admission policy or build an unrelated second replication stack.
- Loss of connectivity or leadership in HA mode must never fall back to writable standalone operation. Fence public writes according to ownership/grant rules; follower reads retain the managed connectivity policy below.

## Review Focus

1. A previously writable node or a node with an expired grant must not become writable merely because it restarts, receives a delayed renewal, or reacquires network connectivity. Tasks 3, 5, and 7 test this.
2. Promotion can interrupt queued client writes or buffered replica application. The fork must reflect a drained, durable boundary, and stale work must not enter the new timeline. Tasks 2–5 test this.
3. Crashes between etcd acquisition, local history persistence, and publishing readiness must not expose an unrecorded timeline or release another node's lock. Tasks 2, 6, and 7 test this.
4. An empty node, an abandoned higher-LSN branch, or a lagging ancestor must not be mistaken for the freshest authoritative copy. Tasks 1, 4, and 7 test eligibility and classification.
5. Managed reconnects after flush, network loss, and process restart must preserve source LSN/timeline identity and distinguish unavailable history from proven divergence. Tasks 1, 2, 4, and 9 test these.

---

## Design Baseline

### Agreed model and alternatives

- Chosen direction: Patroni-style orchestration over the existing WAL replication, rather than Raft consensus over each TSDB write.
- Rejected for this PoC: embedding `etcd/raft`, storing mutations as etcd keys, or accepting concurrent database writers during a partition.
- Recovery decision: normal lag catches up; incompatible history is quarantined. No rewind implementation.
- Leadership epochs are analogous to Raft terms, but are application leadership generations, not etcd's internal Raft terms.
- An etcd lease provides exclusive ownership of a key, not proof that its owner holds every acknowledged database write.

### Topology and scope

Start with `db-a` + `ha-a`, `db-b` + `ha-b`, and `etcd-1..3`. Each daemon controls only its paired DB. This is logical co-location in Compose, not a demonstration of independent host failure domains.

Only node A may initialize an absent cluster. Once initialization is recorded, losing a leader key must never be interpreted as permission to initialize a new empty database. A database must previously have joined the existing cluster and have compatible local history to be a failover candidate.

With two DB nodes, the normal failover candidate is the one surviving replica. Do not claim that a general freshest-replica election algorithm has been implemented.

### Approved mode split and proposed process decisions

- `tsdb.ha.enabled=false` selects standalone/disconnected operation: local reads/writes remain available, replication is inactive, and no daemon, etcd access, or leadership grant is required.
- `tsdb.ha.enabled=true` selects managed HA operation; a managed DB always starts non-writable. The old `tsdb.replication.role` setting is not a standalone replication selector.
- Use live `freeze` / `promote` / `renew` / `follow` / `fence` / `diverge` controls. Do not grant the daemon access to the Docker socket or require it to restart another container.
- Replace static primary/follower startup selection with standalone-versus-managed wiring. Standalone must instantiate neither a replication client/session nor an accepting replication service; managed runtime roles must not instantiate conflicting static-role beans.
- HA is a superset of the existing replication machinery, not preservation of its connect-once policy: compatible histories can reconnect after disconnect/restart and follow a new leader; incompatible histories are quarantined. Receipt ACKs, if retained internally, remain receipt-only and never become a durability guarantee.
- Implement the daemon as a separate Kotlin application module, not a component of the DB process. It depends on shared contracts, not on the TSDB implementation.
- No public write proxy is needed. A client discovers the READY leader and sends writes to its existing HTTP API.

### Timing and the explicit safety boundary

Proposed PoC defaults: etcd leader lease TTL **30 seconds**, daemon reconciliation interval **5 seconds**, each etcd/DB RPC timeout **2 seconds**, renewal safety margin **5 seconds**, DB-local write grant maximum **10 seconds**.

Use monotonic elapsed time for local deadlines. Do not renew a DB write grant merely because etcd's keepalive stream exists: require a successful ownership/lease confirmation, account conservatively for elapsed RPC time, and refuse a grant that would outlive the remaining conservative lease budget.

The DB checks its finite write grant itself, so a normally scheduled DB stops accepting writes if its daemon dies. This is cooperative self-fencing, not watchdog fencing. Arbitrary process pauses, unbounded delivery delays, and machine scheduling failures are explicitly outside the PoC's split-brain prevention guarantee. Document that a paused in-flight write cannot be undone and may leave an abandoned suffix.

On ownership uncertainty, close write admission immediately; an expired local grant independently closes it even if the daemon cannot deliver a demotion command.

### History representation

Shared types, in `org.pirsbd.tsdb.wal`:

```kotlin
data class TimelineDefinition(
    val id: String,
    val parentId: String?,
    val forkAfterLsn: Long,
)
data class WalIdentity(val clusterId: String, val timelineId: String)
data class WalPosition(val timelineId: String, val lsn: Long)
data class ReplicatedWalRecord(val identity: WalIdentity, val lsn: Long, val entry: WalEntry)
data class HistorySnapshot(
    val clusterId: String,
    val activeTimelineId: String,
    val timelines: List<TimelineDefinition>,
    val durablePosition: WalPosition?,
    val joined: Boolean,
    val quarantined: Boolean,
)
enum class HistoryRelation { BEHIND, MATCHED, AHEAD, DIVERGED, FOREIGN_CLUSTER, UNKNOWN }
```

IDs are UUID strings. An empty WAL has no durable position; its last LSN is treated as `-1`. The root timeline has `parentId=null, forkAfterLsn=-1`. A child inherits its parent's complete logical history through `forkAfterLsn`; its first possible new mutation has LSN `forkAfterLsn + 1`.

The active local timeline is not necessarily the newest timeline advertised by an upstream: a lagging replica adopts a transition only when it reaches that boundary. Promotion chooses the parent at the node's actual drained position, not a remote timeline whose required prefix it has not received. This permits a lagging eligible replica to fork earlier, with explicitly accepted asynchronous data loss.

Metadata is an atomically replaced, fsynced `wal/history.json`, with a directory fsync. Every managed WAL batch records its cluster and timeline IDs in a version-2 header. Existing version-1 records remain supported only for non-HA operation. Recover durable positions from actual WAL records, not an independently advanced metadata counter.

Metadata proves lineage under the single-writer/fencing assumptions; it is not content authentication against two illicit writers using the same timeline ID. Missing ancestry is `UNKNOWN`, not proof of divergence.

### etcd namespace and ownership

Use `/tsdb/<cluster-id>/`:

- `cluster`: permanent initialization record; created only by the designated bootstrap node.
- `head`: permanent pointer to the most recently elected timeline.
- `timelines/<timeline-id>`: permanent, immutable timeline definition.
- `leader`: leased record containing node ID, DB HTTP address, replication address, timeline ID, and `PROMOTING` or `READY`.
- `members/<node-id>`: member status on a separate lease; diagnostic/eligibility hints, not write authority.

The leader key's **create revision**, lease ID, node ID, and timeline ID form its ownership token. Updating readiness must not change its ownership identity. Never interpret etcd's internal leader or Raft term as TSDB leadership.

A campaign compares leader-key absence and the expected permanent head revision, then atomically writes the new leader, head, and immutable timeline definition. Bootstrap also creates the permanent cluster record in that transaction. Refresh, publish-ready, and release operations must compare the exact ownership token; a stale daemon must not overwrite/delete a successor's key.

The acquisition transaction also compares the new timeline key's absence. An existing definition may only be read/validated, never overwritten with a different parent or fork.

Losing etcd quorum eventually disables writes; this design is not an AP multi-writer database.

### Promotion and rejoin protocol

1. Read the authoritative head/history linearly from etcd. Quarantined, foreign, unknown-history, and never-joined empty nodes cannot campaign, except for the designated node's first root bootstrap into a provably absent cluster.
2. Close DB write admission, stop upstream replication, invalidate the old replication session, and drain pending WAL work. Capture a frozen history snapshot and generation.
3. Derive a unique child timeline at the actual frozen boundary. Attempt the conditional acquisition transaction. On failure, stay fenced and re-read the current owner.
4. Persist the child definition in the DB and switch its active timeline under the WAL worker's serialization. Enable a finite write grant only for this boot ID, frozen generation, and ownership token.
5. Reconfirm ownership and publish READY. If any step fails or ownership is uncertain, fence locally; do not undo or erase the permanent history.
6. Replicas handshake with the READY owner, persist its ancestry before accepting entries, and preserve source LSN/timeline values. Only compatible histories resume.
7. A node with a suffix outside the authoritative ancestry is durably marked `DIVERGED`, disconnected, and excluded from data serving/elections. Other healthy nodes continue.

An ordinary lease renewal, flush, segment rotation, or replica restart does not create a timeline. A new primary tenure always does, including reacquisition by the former primary.

### Control API and access

Create internal HTTP endpoints under `/internal/ha/`, protected by a per-pair shared secret header `X-TSDB-HA-Token`. Do not publish that secret or require it for the ordinary data API.

All commands carry the DB's random per-process `bootId` and a monotonically increasing control sequence. Delayed commands for another boot or an older sequence are rejected. Renew cannot re-enable a fenced tenure; only a new successful promotion can.

- `GET status`: role, boot ID, control sequence, generation, history, applied position, upstream, remaining local grant, and stop reason.
- `POST freeze`: stop admission/replication, invalidate queued replica work, drain WAL, return `FrozenNode`.
- `POST promote`: expected frozen generation, timeline definition, ownership token, and requested finite grant.
- `POST renew`: matching current token and requested finite grant.
- `POST follow`: upstream endpoints plus authoritative history; classify before changing session.
- `POST fence`: expected current token/generation and reason; idempotently close admission.
- `POST diverge`: persist quarantine and stop data serving.

Wrong credentials return 401; stale/conflicting commands return 409; a data operation on a fenced/diverged node returns 503. Existing ordinary follower mutation rejection remains 405 while it is a healthy following replica.

For managed reads, preserve the current policy: a connected healthy follower may serve potentially stale data; a disconnected follower, FENCED node, or DIVERGED node returns 503. An expired PRIMARY grant transitions to FENCED and cannot be revived by renew. Status remains available throughout.

Exact retries of an already accepted sequence/payload return the original result without repeating its side effects or extending a grant. Reuse of that sequence with another payload is a conflict.

No automatic unquarantine/reset endpoint is included. Manual recovery means explicitly recreating only the affected node's volume.

## File Structure

Paths below and in the subtasks are relative to the repository root unless absolute. Existing package placement is uneven; follow its current package declarations rather than reorganizing unrelated sources.

| Area | Files and responsibility |
|---|---|
| Shared history | New `application-component/src/main/kotlin/org/pirsbd/tsdb/wal/WalHistory.kt`: types and pure lineage classification. New sibling `ManagedWal.kt`: history-aware WAL contract. |
| Shared HA contract | New `application-component/src/main/kotlin/replication/coordination/HaContracts.kt`: runtime modes, control requests/status, ownership token, clock and mutation-authority interfaces. |
| Durable storage | New `storage-component/src/main/kotlin/org/pirsbd/tsdb/wal/disk/WalHistoryStore.kt`; modify `WalBatchCodec.kt`, `SegmentedWalLog.kt`, `PersistentWal.kt`, `QueuedWal.kt`, and `WalFactory.kt` implementations as needed. |
| Runtime authority | New `replication-component/src/main/kotlin/coordination/ManagedNodeState.kt`: boot-scoped roles, finite grants, generation checks. New `ManagedReplicationLifecycle.kt`: freeze/follow/promote session ownership. |
| Existing replication | Reuse DTOs, proto, mapper, primary handlers/bus/service, follower manager/session runner/state/client bus, and replica handler for managed handshake/resume. Replace connect-once admission with history validation in HA mode; keep any receipt ACK distinct from durable/applied progress. |
| DB controls | New `service-component/src/main/kotlin/ha/HaControlService.kt`, `HaControlController.kt`, `HaManagedConfiguration.kt`; modify `DataAccess.kt`, startup-role conditions, status/configuration wiring and `application.yml` for standalone-versus-managed selection. |
| Daemon | New `ha-daemon/` Gradle application module: `HaDaemon.kt`, `HaSettings.kt`, `EtcdCoordinator.kt`, `HaLoop.kt`, `DbControlClient.kt`, with focused tests. Package `org.pirsbd.tsdb.ha`. |
| Demo | New `Dockerfile.ha-daemon`, `compose.ha.yaml`, `scripts/ha-poc-smoke.py`, `scripts/ha-poc-faults.py`; modify `README.md` and adapt the existing `compose.yaml` to demonstrate standalone/disconnected operation rather than legacy connect-once replication. |

## Completion Criteria

- One READY primary under ordinary operation; its TSDB WAL remains the sole local write-ordering mechanism.
- Daemons coordinate through etcd transactions/leases, without all-to-all consensus or putting TSDB writes into etcd.
- A new primary tenure durably establishes a new timeline before its first new write.
- Compatible followers resume after network loss/restart, including histories containing flush and delete.
- Returning abandoned branches are durably quarantined without stopping the healthy primary.
- DB-local write grants expire when the daemon stops; production watchdog/fencing limitations are demonstrated/documented rather than hidden.
- The entire PoC is reproducible with bounded assertions in Compose, and asynchronous failover data loss is explicitly visible in the divergence scenario.
- No rewind, automatic repair, existing-volume adoption, or zero-data-loss guarantee has slipped into scope.
- HA-disabled startup serves local reads/writes without replication connections, an accepting replication service, a daemon, etcd, or leadership grants, even if old primary/follower settings are present.
- HA connectivity/ownership loss never enables standalone writes; compatible managed sessions reconnect/resume instead of retaining the legacy connect-once restriction.

## Execution and Review

Suggested implementation order: Tasks 1–9 sequentially. The contracts, WAL boundary, runtime authority, and protocol changes are tightly dependent; do not dispatch overlapping edits in parallel.

Before implementation, review the proposed live-control choice, Kotlin daemon, timing defaults, and asynchronous durability policy. Native sequential execution is recommended for this PoC; implementation must not begin merely because these documents exist.

This plan does not constitute a claim that the existing build or these future tests have been run. Verification commands are instructions for the implementation session.
