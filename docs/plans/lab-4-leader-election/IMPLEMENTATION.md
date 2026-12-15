# Implementation handoff — 2026-12-15

Implemented on `feat/lab-4-leader-election` in
`/home/azat/.local/share/opencode/worktree/957ef7/lab-4-leader-election`.
The original checkout's supplied working files were preserved unchanged.
No merge or push was performed.

## Delivered

- Shared lineage/control contracts and ancestry validation.
- WAL v2 cluster/timeline identity, fsynced history, serialized timeline boundaries,
  source-LSN replay, separately tracked applied progress, persistent quarantine.
- Boot/generation-scoped finite grants, authenticated live controls, managed
  reconnect/resume, standalone/disconnected default wiring.
- Separate Kotlin daemon, atomic etcd ownership, conservative renewal and
  promotion, volume-bound recovery of incomplete first bootstrap.
- Three-member etcd/two-database Compose topology, standalone topology,
  bounded smoke/fault scripts, operating and safety documentation.

## Final verification

Against implementation commit `3eebf30`:

| Verification | Result |
|---|---|
| `./gradlew build` | PASS |
| `./gradlew test --rerun-tasks` | PASS — 224 tests, zero failures/skips |
| `ETCD_ENDPOINTS=http://127.0.0.1:23790,http://127.0.0.1:23791,http://127.0.0.1:23792 ./gradlew :ha-daemon:etcdIntegrationTest --rerun-tasks` | PASS — 2 integration tests |
| Fresh Compose build/config and `ha-poc-smoke.py` | PASS |
| `ha-poc-faults.py` on dedicated `tsdb-ha-lab4-reviewed` project | PASS |
| Reviewed service image in standalone Compose | PASS — insert/query/flush/delete, replication inactive |
| Whitespace / Python syntax / original-file comparison | PASS |

Fault coverage: nonempty replica restart; primary DB failure; dead daemon grant
expiration; unreachable DB control path without premature leadership release;
one etcd member loss; quorum loss/recovery; isolated daemon; shorter-prefix
promotion with explicit loss of primary-only samples; durable divergence after
restart while the healthy primary continues.

The session-created test containers were stopped without deleting their volumes.
Default tests exclude the explicitly tagged etcd tests.

## Independent review and fix pass

One fresh read-only whole-branch review identified two critical and two important
findings. All were addressed in one fix pass:

1. Failed local fence/drain no longer releases leadership early; stop renewing
   and leave the leased key until natural expiry.
2. Promotion/renewal grant deadlines start at DB command entry, before waiting for
   the control mutex, WAL queue or filesystem. Slow installation cannot create
   a fresh already-expired grant. Fake-clock 9.5s/31s regressions passed.
3. Initial bootstrap records a stable fsynced storage identity and permanent
   pending root intent. Only the original volume may recover this never-installed
   root; first READY atomically closes that exception. Restart, ambiguous-response,
   foreign-empty-volume, completed-initialization and real-etcd cases passed.
4. A deterministic control-service test blocks real WAL application, buffers an
   old-session notification, freezes and promotes, then verifies the drained fork
   and first child record. The original drain ordering was correct; the missing
   coverage was added without an unnecessary ordering rewrite.

The reviewer was not dispatched a second time; fixes were verified by regression
tests, the green full suite and the rebuilt Docker acceptance suite.

## Rulings

1. The implementation request approves the plan's proposed architecture/defaults.
   Cost if wrong: defaults may require later tuning.
2. Supplied uncommitted changes were snapshotted as baseline commit `0872449`
   only in the private worktree, separating inherited work from implementation.
   Cost: that baseline includes existing user work and must not be pushed casually.
3. Historical transport tests retain explicit test-only bean factories, not
   production static startup modes. Cost: extra historical test maintenance.
4. Incomplete bootstrap recovery is bound to the original persisted volume
   identity and permanently closed at first READY. Cost: a new initialization
   schema requires fresh PoC etcd volumes; incorrect identity validation could
   admit an empty volume, covered by negative recovery tests.

## Deferred minors and safety boundary

Two harmless unused-Unit expression compiler warnings remain in
`QueuedWal.serialized` callbacks.

This remains an asynchronous, cooperative-self-fencing PoC, not a production
watchdog or zero-data-loss system. No rewind, automatic unquarantine, old-volume
adoption, multi-writer ingestion or general freshest-replica election was added.
