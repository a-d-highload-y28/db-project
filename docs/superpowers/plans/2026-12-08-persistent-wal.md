# Persistent WAL Implementation Plan

> **Execution:** Use a subagent for Task 1 and implement Tasks 2–3 in the same checkout. Do not stage or commit.

**Goal:** A node writes each whole mutation batch to a persistent WAL and syncs it before applying it; after a crash it can replay the log and find an individual LSN quickly.

**References:** [Prometheus TSDB: WAL and checkpoint](https://ganeshvernekar.com/blog/prometheus-tsdb-wal-and-checkpoint/) and the [Prometheus WAL disk format](https://github.com/prometheus/prometheus/blob/main/tsdb/docs/format/wal.md).

## Global constraints

- Scope: WAL format, append/sync, recovery, and indexed `getAt(lsn)`. Keep all segments. No checkpoints, pruning, block transfer, election, quorum, or new replication wire messages.
- Kotlin/JDK 21. Match Prometheus's uncompressed physical framing. The batch payload is our versioned format, not a Prometheus TSDB payload.
- File binding: `data/wal/000000`, `000001`, …; numeric, gap-free segment order. Default target size 128 MiB, pages 32 KiB. A batch can cross pages but stays in one segment. A batch larger than the normal segment budget can use a dedicated oversized segment.
- Each logical entry keeps its existing LSN and wire representation. First LSN is `0`. One whole `Appender.commit` (including an automatically triggered flush) is one WAL batch. An individual received replication entry is one local batch.
- Prepare → write the complete framed batch → sync its bytes once → make LSNs readable → apply in order → notify once → complete the write. Segment creation syncs its directory entry, and rotation syncs the preceding segment's seal before writing the new batch. No apply, notification or successful completion on append/sync failure. A complete unacknowledged batch may survive and be replayed.
- Recovery may truncate only a structurally incomplete tail of the final segment. Reject checksum mismatch, invalid framing/payload, LSN gaps, missing earlier segments, or an empty WAL when flushed block data survives. Keep the existing panic policy for unexpected worker errors.

## Task 1: Segmented file WAL and indexed recovery

**Own:** New files under `storage-component/src/main/kotlin/org/pirsbd/tsdb/wal/disk/` and matching `storage-component/src/test/kotlin/org/pirsbd/tsdb/wal/disk/` tests. Do not edit the worker, the application `Wal` interface, appender, or service wiring.

**Produces:** Internal `SegmentedWalLog(directory: Path, segmentSize: Int = 128 * 1024 * 1024, force: (FileChannel) -> Unit = { it.force(true) }) : AutoCloseable`, with `val nextLsn: Long`, `fun append(entries: List<WalEntry>): Long` (last LSN), `fun getAt(lsn: Long): WalEntry?`, and `fun replay(apply: (WalRecord) -> Unit)`. Opening validates and recovers the log; replay is ordered and does not append. Use a single exclusive writer per WAL directory and positional reads independent of the append cursor.

- [x] Add failing tests for round-trip of all entry types, page fragmentation and padding, segment rotation, fast lookup across segments after reopening, tail truncation, checksum/gap rejection, and injected sync failure (no new readable entry).
- [x] Implement page framing: type byte `0` for padding, `1` full, `2` first, `3` middle, `4` last; two-byte big-endian fragment length, four-byte big-endian CRC32C over fragment bytes, then payload. No compression. Rotate before a batch would cross a segment, safely seal the previous segment, and sync segment directory metadata before acknowledging a newly created segment.
- [x] Encode a versioned batch: magic `0x5453574c`, version `1`, first LSN, stable series definitions, and the ordered typed entries. Series definitions map durable IDs to canonical labels and do not consume LSNs. Samples use those IDs; preserve selector labels on tombstones and the exact `FlushEntry.upTo` value. Choose/describe the remaining length fields in the codec and test invalid counts, lengths, unknown types and references.
- [x] Build an ordered in-memory index with one location per batch (`firstLsn`, end, segment, first fragment offset); add locations only after sync. Binary-search or floor-search for `getAt`, then read just the located batch. Do not persist a second index.
- [x] Run `./gradlew :storage-component:test --tests 'org.pirsbd.tsdb.wal.disk.*' --console=plain`; expected pass.

## Task 2: Preserve batching and sync before application

**Own:** `application-component/.../wal/Wal.kt`, `storage-component/.../wal/mem/MemoryWal.kt`, the shared writer and persistent `Wal` adapter, `HeadAppender.kt`, `MemoryHead.kt`, `DefaultTSDB.kt`, and relevant storage tests.

- [x] Replace the opaque `WalWrite.execute(wal)`/`record` path with `Wal.submit(prepare: () -> List<WalEntry>, apply: (WalEntry, Long) -> Unit): Deferred<Long>`. Keep the single-entry overload and `getAt`. Run preparation on the serialized worker. Reuse its lifecycle and panic handling for memory and disk implementations.
- [x] Plan automatic flush from the projected Head range (including the incoming samples), preserving the existing overflow behavior and the distinction between an empty Head and `Long.MAX_VALUE` as a sample timestamp. Put series, samples and any flush in the same prebuilt batch.
- [x] Test that a blocked or failing WAL sync cannot apply, notify or complete a write, and that the existing mutation ordering, LSN and notification tests still pass. An already-accepted write stays owned by the worker if the caller cancels.

## Task 3: Startup replay and service wiring

**Own:** Service WAL configuration, database startup wiring, and storage/service restart coverage.

- [x] Open the persistent WAL for both server roles. Rebuild Head and the WAL-managed block view from the complete log before serving requests; apply entries through the existing mutation functions without logging or notifying again. Build into a fresh derived block generation so replay never layers onto prior generated blocks. Never modify pre-WAL legacy blocks; require a fresh directory for this increment if legacy blocks exist.
- [x] Keep a recovered follower with local WAL history disconnected until there is a source-history/resume protocol. Fresh sessions and the existing `getAt` wire path continue to work.
- [x] Verify a write, explicit and automatic flush, deletion, a crash after a durable batch, restart and query, continuing the LSN sequence, and another restart without duplicating data. Verify recovery does not erase the existing legacy directory on refusal.
- [x] Run `./gradlew build :service-component:bootJar --console=plain` and `docker compose config --quiet`. The full build passed all 187 tests. The packaged server wrote a WAL and recovered samples and a deletion through two SIGKILL restarts.

## Review focus

1. A batch crossing pages is recoverable and never crosses two segment files.
2. No prefix of an incomplete final batch is indexed or applied.
3. Sync failure cannot publish an LSN early or mutate the Head.
4. Replay preserves delete/flush order without applying the log twice on existing blocks.
5. After reopening, `getAt` reads a historical batch directly and append continues without reusing a complete LSN.
