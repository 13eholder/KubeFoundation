# Architecture & Core Mechanisms

English | [简体中文](../zh-CN/architecture.md)

This document describes KubeFoundation's internal design and runtime mechanics. It first establishes the **architectural foundations** (Sections 1–5: layering, key-space layout, election fencing, multi-tier caching, and transaction retry semantics) before walking through the **core data flows and background workers** (Sections 6–9: linearizable reads, single-key CAS writes, the Watch engine, lease reaping, and physical compaction).

- **Foundations**: [1. Trade-offs & Layering](#1-top-level-trade-offs-and-layered-architecture) · [2. Revision & Layout](#2-revision-mapping-and-fdb-key-space-layout) · [3. Election & Fencing](#3-active-standby-election-and-dual-path-fencing) · [4. Caching](#4-in-process-multi-tier-caching) · [5. Error Handling & Retries](#5-transaction-error-handling-and-retry-semantics)
- **Workflows**: [6. Linearizable Reads](#6-linearizable-read-path-rangelistpage) · [7. Single-Key CAS Writes](#7-linearizable-write-path-single-key-cas) · [8. Watch Engine](#8-watch-engine) · [9. Leases & Compaction](#9-lease-reaping-and-physical-compaction)

---

## 1. Top-Level Trade-offs and Layered Architecture

KubeFoundation delegates **multi-replica durability, linearizable transactions, and horizontal storage scaling entirely to FoundationDB**, while keeping the upper compute tier **single-leader Active-Standby** rather than multi-active:

- **Benefits**: A single leader can maintain strongly validated in-process hot caches without cross-node invalidation protocols, perform lock-free-on-write in-memory Watch ordering and fanout, and eliminate cross-instance metadata write contention.
- **Boundaries and Mitigations**: Throughput and memory are bounded by a single leader instance, and failover causes brief Watch reconnects. KubeFoundation mitigates this with strict dual-path fencing in FDB and sub-second graceful step-down.

![KubeFoundation System Architecture](../assets/en/system-architecture.svg)

The workspace forms a strict one-way dependency DAG across three crates: `kubefoundation` (daemon binary) depends on `kubefoundation-core` (storage and service engine) and `kubefoundation-proto` (vendored etcd v3.6.5 Protobuf / gRPC definitions).

Inside `kubefoundation-core`, modules are organized into six layers plus cross-cutting foundations, with external infrastructure libraries isolated to dedicated adapters (only `fdb`, `layout`, and `error` touch `foundationdb`; only `service` touches `tonic` and Protobuf):

| Layer | Modules | Responsibility |
| --- | --- | --- |
| **Assembly** | `backend` | Coordinates `ClusterSession`, `Backend`, and `AdminProbe`; supervises 4 background loops and failover/shutdown lifecycles |
| **Protocol** | `service` | Exposes `KV`, `Lease`, `Watch`, and `Maintenance` gRPC services; validates request shapes and maps domain errors |
| **Scheduling** | `lessor`, `compactor`, `watcher`, `election` | Lease expiry reaping, logical/physical compaction, Watch publishing/replay fanout, and Active-Standby election/fencing |
| **Storage** | `mvcc`, `commit`, `cluster_meta` | Linearizable reads, single-key CAS, multi-tier in-process caching, ordered commit bridge, and idempotent cluster bootstrap |
| **Model** | `layout`, `command`, `rev` | FDB 6-subspace key/record codecs, protocol-independent domain models, and `CommitVersion ↔ Revision` mapping |
| **Transaction** | `fdb` | Sole owner of the FDB network singleton and connection pool; enforces transaction budgets, retry policies, and health sampling |
| **Cross-Cutting** | `config`, `error`, `util`, `metrics` | TOML config loading/validation, domain errors with redacted digests, stateless utilities, and Prometheus metric registration |

---

## 2. Revision Mapping and FDB Key-Space Layout

### 2.1 Lossless Revision Mapping

Rather than operating an external sequence generator, KubeFoundation maps FoundationDB's globally ordered 10-byte `CommitVersion` (8-byte big-endian `commit_version` + 2-byte big-endian intra-commit `batch` order) bidirectionally to etcd 64-bit `revision` values:

- On initial cluster bootstrap, the starting read version is persisted as `Meta::Base`.
- Every subsequent KV revision and auto-assigned `Lease` ID uses the same lossless formula:
  - Exact commit mapping: `revision = (commit_version - base) << 16 | batch`
  - Read-only snapshot upper bound: `max_revision(read_version) = (read_version - base) << 16 | 0xFFFF`
- The version delta spans 47 usable bits (FDB commit versions advance at roughly `10^6 / s`, giving ~4.4 years of continuous absolute version space with `+1` headroom reserved for exclusive end cursors) without signed 64-bit overflow.

### 2.2 FDB 6-Subspace Layout

All persistent keys live under `Subspace::from(cluster_id)` (current `SCHEMA_VERSION = 22`). User keys are capped at `8192 B` tuple-encoded length (`+2 B` allowed for exclusive range bounds), and fixed-width records use little-endian fixed-int `bincode` encoding:

| Subspace | ID | Key Tuple | Value Layout & Purpose |
| --- | --- | --- | --- |
| `SUB_LATEST` | `1` | `(key,)` | **Fixed 40 B `LatestRecord`**: 10 B `mod_commit` (atomically stamped at offset `0` via `SetVersionstampedValue`) + 30 B `ValueHeader` (`chunks`, `raw_len`, `create_rev`, `version`, `lease`). `version == 0` denotes a tombstone. |
| `SUB_VALUE` | `2` | `(key, Versionstamp, -chunk_idx)` | Stores live and historical values in `CHUNK_SIZE = 65_024 B` chunks. `chunk_idx = 0` inlines the 30 B `ValueHeader` plus the first chunk; `chunk_idx >= 1` stores remaining chunks. |
| `SUB_CHANGE` | `3` | `(Versionstamp,)` | Globally ordered single-stream `ChangeRecord` (`op`, `prev_commit`, `value_len`, `prev_value_len`, `key`). The versionstamp's `user_version` (`0..u16::MAX`) orders multiple events within one transaction, powering Watch catch-up, recovery, and physical compaction. |
| `SUB_COUNTER` | `4` | `(suffix: &[u8],)` | 8 B little-endian atomic counter (`MutationType::Add`). Maintained only for `/registry/` and subdirectory prefixes up to depth 3 (at most 4 atomic additions per write), providing an O(1) fast path for Kubernetes prefix counts. |
| `SUB_META` | `5` | `(name,)` or `("write_barrier", slot)` | Stores `schema`, `base`, `compact_revision`, `leader_epoch` (33 B), `leader_heartbeat` (16 B), and `64` write-barrier slots (`slot ∈ 0..64`). |
| `SUB_LEASE` | `6` | `(kind, ...)` | Complete persistent lease state: `kind = 1` `(vs,)` → 1 B `LeaseRecord { revoking }`; `kind = 2` `(expiry_ms, vs)` → persistent expiry index (re-pinned to `expiry_ms = 0` once revoking); `kind = 3` `(vs, key)` → attached key set. |

**Key Layout Trade-offs**:

- **Negated `-chunk_idx` ordering**: In FDB tuple order `-N < ... < -1 < 0`, so `chunk_idx = 0` sits at the end of a version's key range. Reverse scans for historical reads land directly on chunk `0` (with its inlined `ValueHeader`) in a single lookup without scanning trailing chunks.
- **Atomic Versionstamp stamping**: `SUB_LATEST`, `SUB_VALUE`, and `SUB_CHANGE` all receive their unified commit version atomically on commit without introducing an extra serialization hotspot.
- **No in-memory lease table**: Lease state, expiry order, and key attachments are stored solely in `SUB_LEASE`, allowing a newly elected leader to resume reaping immediately without rebuilding memory state.

---

## 3. Active-Standby Election and Dual-Path Fencing

![Active-Standby Election and Dual-Path Fencing](../assets/en/election-fencing.svg)

KubeFoundation runs in single-leader Active-Standby mode. All instances coordinate exclusively through `leader_epoch` and `leader_heartbeat` in `SUB_META` and never trust process-local state to determine cluster leadership.

### 3.1 Lifecycle State Transitions

| Stage | Core Behavior | Transition Condition |
| --- | --- | --- |
| **1. Standby** | Reads `leader_epoch` and `leader_heartbeat`; while an active leader's heartbeat has not exceeded `max(local_lease_ms, record.lease_ms)`, registers FDB watches on both keys and waits | Re-checks immediately on any key change or deadline expiry; enters campaigning only when absent, `VACANT`, orphaned by this process, or stalled past the lease window |
| **2. Campaign** | Runs an idempotent CAS transaction incrementing `epoch`, writing `ACTIVE` and `seq = 1` | Proceeds to startup confirmation on CAS win; backs off `5–36 ms` on contention and returns to Standby |
| **3. Confirm** | Loads initial head/compact revisions and completes the first heartbeat renewal within `self_fence_ms` | On first renewal success, spawns background workers, binds gRPC, and marks `/readyz` ready; exits without becoming ready on timeout |
| **4. Active Leader** | Background renewal checks `leader_epoch` non-snapshot and increments `heartbeat.seq` every `renew_interval_ms` (default `3s`) | Triggers local leadership-loss isolation whenever consecutive renewal failures exceed `self_fence_ms` (default `12s < lease_ms 15s`) or `epoch` changes—self-fencing before any standby can take over |

### 3.2 Dual-Path Fencing

All active-leader reads and writes pass through `LeaderFence` to prevent split-brain:

- **Write-path strong fence**: Performs a **non-snapshot read** of `leader_epoch`, adding it to the transaction's FDB read conflict set. Once a new leader increments `epoch`, any in-flight write from the deposed leader aborts on conflict.
- **Read-path zero-conflict fence**: Performs a **zero-conflict snapshot read** of `leader_epoch` and re-checks the local leadership-loss flag across long-scan window boundaries, guaranteeing linearizable validation without adding write contention.

### 3.3 Exit Paths

- **Graceful step-down (`SIGINT` / `SIGTERM`)**: Marks `/readyz` NotReady, disconnects active Watch streams, drains in-flight unary RPCs for up to `5s`, and writes `leader_epoch.state = VACANT` so standbys can take over immediately without waiting for `lease_ms`.
- **Runtime leadership loss**: Broadcasts local loss to reject new requests immediately, marks NotReady, drains for at most `250ms`, and exits so the process supervisor can restart it as a standby.

---

## 4. In-Process Multi-Tier Caching

All caches are **non-persistent leader-local accelerators**; FoundationDB remains the single source of truth:

- **Zero stale reads**: Before serving any hot value from cache, the reader verifies exact `(mod_commit, raw_len)` equality against the `SUB_LATEST` record read inside the current FDB transaction. Updates advance monotonically by `CommitVersion`, and deletes or observed tombstones immediately evict entries up to that commit.
- **Compact copies**: Single-chunk values are copied into compact `Bytes` buffers before caching so cached entries never pin full FDB read-page buffers.

### 4.1 Four In-Process Caches

| Cache | Capacity & Item Limit | Contents & Purpose | Eviction & Concurrency |
| --- | --- | --- | --- |
| `MvccCache::value_cache` | `mvcc.value_cache_bytes` (default `1 GiB`, byte-weighted, up to 64 shards); max `256 KiB` per value | `(commit, meta, value)` accelerating point reads, CAS previous-value loads, and Watch `prev_kv` assembly | Populated only by `Put` commits, point reads, and CAS `else-get`; empty or `> 256 KiB` values bypass cache and evict older entries |
| `MvccCache::commit_hints` | `mvcc.commit_cache_entries` (default `500_000` entries); keys sized `1 B..=128 KiB` | Lightweight `(commit, raw_len)` hints driving **parallel speculative `SUB_VALUE` prefetch** alongside `SUB_LATEST` reads, saving a serial RTT | Consumed only when `SUB_LATEST` matches the speculated version; discarded on mismatch. Oversized (`> 128 KiB`) values skip speculation |
| `page_counts` | Fixed `1024` entries | `(start, end, revision) → remaining_count` for paginated queries | Recorded whenever `Page` returns `more = true`, avoiding repeated tail counts across consecutive pages |
| `ChangeLogCache` | `64 MiB` / `4096` segments | Ordered raw `SUB_CHANGE` log segments for Watch historical catch-up | Built-in range singleflight coalesces overlapping scans from concurrent lagging Watch streams into a single FDB read; evicts compacted segments when `compact_revision` advances |

### 4.2 Three Cache Write Policies (Scan Pollution Isolation)

To prevent Kubernetes startup or re-index `List` scans from evicting hot point/CAS entries, read paths apply three write policies:

| Policy | Paths | Behavior |
| --- | --- | --- |
| **`FillValue`** | `Point`, post-commit backfill, CAS `else-get` | Updates both `commit_hints` and `value_cache` |
| **`HintOnly`** | `List`, `Page` range scans | Reads hot hits from `value_cache`, but cold FDB fetches update **only `commit_hints`**, never `value_cache` |
| **`EvictOnly`** | `Count`, `keys_only` scans | Never inserts; evicts stale cache entries whenever newer versions or tombstones are observed |

---

## 5. Transaction Error Handling and Retry Semantics

All FoundationDB transactions run through the `fdb` retry driver, strictly separating **bounded budgets**, **idempotent replay-safe writes**, and **non-idempotent at-most-once writes**.

### 5.1 Bounded Budgets and Native Error Predicates

- **Retries and timeouts**: Each logical operation executes up to `6` attempts. FDB's transaction timeout option is configured once at transaction creation (preserved across `on_error()` retries). Three wall-clock budgets apply:
  - **Standard operation (`5s`)**: Reads, CAS, election, lease grant, logical compaction, and revision probes.
  - **Batch background operation (`10s`)**: Physical compaction reclamation, batched lease revocation, and Watch change-log replay.
  - **Explicit deadline**: Aligns with caller deadlines (heartbeat renewal and graceful step-down).
- **Semantic passthrough**: Deterministic domain errors (`Compacted`, `FutureRevision`, `LeaseNotFound`, `LeadershipLost`) propagate verbatim and are never masked as timeouts; once `commit()` and any required `get_versionstamp()` succeed, the operation returns success immediately.
- **Native predicates**: Retry decisions rely strictly on native `FdbError` predicates (`is_retryable()`, `is_retryable_not_committed()`, `is_maybe_committed()`), never custom error-code allowlists.

### 5.2 Three Transaction Execution Paths

| Execution Path | Typical Operations | Read/Prepare Errors | Commit Errors |
| --- | --- | --- | --- |
| **Read-only** (`Fdb::read`) | `Range`, `Status`, watermark and change-log reads | Retries `is_retryable()` via `tx.on_error(e)`; returns `Timeout` on budget/attempt exhaustion | No commit |
| **Replay-safe write** (`WritePolicy::ReplaySafe`) | Metadata bootstrap, election/renew/step-down, physical reclaim, Watch conflict barriers | Same as above | Idempotent by design; retries all `is_retryable()` commit errors via `on_error()` |
| **At-most-once write** (`WritePolicy::AtMostOnce`) | Single-key CAS, lease grant/revocation, logical compaction | Same as above | On definite non-commit (`!is_maybe_committed()`), releases `CommitGuard` via `CommitHook` before any backoff (keeping backoff out of the inflight window), then retries `is_retryable_not_committed()` via `on_error()`. On `is_maybe_committed()` (`commit_unknown_result`) or `get_versionstamp()` failure/timeout, **never replays and never calls `on_error()`**; dropping `CommitGuard` marks dirty barrier slots for Watch recovery and returns `Timeout` (mapped to gRPC `Unavailable`) |

### 5.3 Background Backoff and Storage Validation Boundary

- **Background loops**: Election, renewal, lease reaping, physical compaction, and Watch publishing back off on transient errors (`Error::is_transient()`) while remaining responsive to shutdown signals; non-transient errors or leadership loss terminate immediately.
- **Validation and redaction**: Underlying storage durability is entrusted to FDB; KubeFoundation validates only the bytes actually read for each operation, returning `Error::DataLoss` (never panicking) with an 8-hex FNV-1a key digest so raw keys are never leaked.

---

## 6. Linearizable Read Path (Range/List/Page)

![Linearizable Read Path](../assets/en/range-list-path.svg)

### 6.1 Dispatch and Shared Constraints

`KV.Range` accepts only linearizable reads (`serializable = false`) and normalizes requests into four orthogonal modes. Every mode concurrently executes the Section 3.2 zero-conflict snapshot fence and applies the Section 4.2 cache write policy:

| Mode | Match Criteria | Goal | Cache Policy |
| --- | --- | --- | --- |
| **Point** | Empty `range_end`, `limit <= 1` | Single key at current or historical revision | `FillValue` |
| **Count** | Non-empty `range_end`, `count_only = true` | Total visible key count only | `EvictOnly` |
| **List** | Non-empty `range_end`, `limit = 0` | Full key range result | `HintOnly` |
| **Page** | Non-empty `range_end`, `limit > 0` | Bounded page with `more` / `count` contract | `HintOnly` |

> `List`, `Page`, and non-fast-path `Count` share the same range-scanning engine.

### 6.2 Point: Single-Key Read and Speculative Prefetch

1. **Concurrent read and speculation**: Within one read transaction, executes the snapshot fence and reads `SUB_LATEST`; when `revision == 0` and `commit_hints` holds an eligible hint, speculatively prefetches `SUB_VALUE` in parallel, eliminating a serial RTT on hit.
2. **Validation and fallback**: Hot cache and speculative results are consumed only after matching `SUB_LATEST`'s `(mod_commit, raw_len)`. On miss, live reads fetch `SUB_VALUE` by `mod_commit`, while historical reads reverse-scan chunk `0` of the latest version at or before `revision` and assemble remaining chunks.
3. **Backfill and response**: Updates both hints and values under `FillValue`; absent keys and tombstones return an empty result.

### 6.3 Count: Counter Fast Path and Scan Fallback

1. **O(1) fast path**: When `revision == 0` and the span maps to `/registry/` or a subdirectory prefix of depth ≤ 3, a single point lookup in `SUB_COUNTER` returns the count directly.
2. **Scan fallback**: Arbitrary ranges, deeper prefixes, and historical revisions fall back to a fixed-snapshot scan counting visible rows without reading values, evicting stale cache entries under `EvictOnly`.

### 6.4 List / Page: Sharded Scanning and Pipelined Hydration

1. **Fixed snapshot and initial window**: Opens the transaction by pinning a single logical `ReadSnapshot` while prefetching the first `SUB_LATEST` batch to gauge range size.
2. **Adaptive sharded scan**: Small ranges scan sequentially by cursor. Full `List` and large `Page` queries call FDB `get_range_split_points` (`512 KiB` chunks) and scan up to `12` subranges concurrently while merging results in strict key order.
3. **Concurrent hydration overlapped with prefetch**: Each `scan_batch` classifies rows as `Live`, `Absent`, or `Historical` and resolves cache misses and historical versions at `scan_concurrency` (default `128`), while asynchronously prefetching the next `SUB_LATEST` batch in parallel to hide network latency.
4. **Cache isolation**: `List` and `Page` use `HintOnly`—serving hot cache hits while never polluting `value_cache` with cold bulk-scan payloads.

### 6.5 Page: Limits, `more`, and Tail Counting

`Page` layers pagination semantics directly onto the shared scanning engine:

1. **Bounded collection**: Stops after collecting up to `limit` visible rows and determines `more` from whether additional visible keys remain under the fixed snapshot.
2. **Count reuse**: Reuses `SUB_COUNTER` when `revision == 0` and eligible, or `page_counts` on subsequent pages at the same snapshot revision.
3. **Tail count and caching**: When the total is unknown, inspects already-buffered rows first and runs a fixed-snapshot count scan only if needed; when `more = true`, records the next cursor's remaining count in `page_counts` (subsequent pages still pass full fencing and snapshot checks).

### 6.6 Cross-Transaction Continuation and Fault Boundaries

FoundationDB enforces a 5s `transaction_too_old` limit per physical transaction. When a scan reaches its `2s` soft window:

1. Cleanly closes the current read transaction, preserving the logical `ReadSnapshot` and key cursor.
2. Re-checks the local leadership-loss flag before opening the next window (aborting immediately if deposed).
3. Re-checks `compact_revision` inside the new transaction (returning `Compacted` if the target snapshot was compacted away) and resumes scanning under the same logical snapshot.

Large lists and deep paginations can therefore span multiple FDB transactions while preserving single-snapshot consistency.

---

## 7. Linearizable Write Path (Single-Key CAS)

![KV.Txn Single-Key CAS Write Path](../assets/en/cas-write-path.svg)

### 7.1 Entry Boundaries and Concurrent Non-Snapshot Reads

Kubernetes `etcd3` expresses creates, optimistic updates, and deletes as single-key `KV.Txn` CAS operations. After validating request shape, encoded size, and local leadership, the write path opens a `WritePolicy::AtMostOnce` transaction (single-key CAS carries revision, Watch event, and counter side effects and must never be blindly replayed on unknown outcomes):

1. **Concurrent non-snapshot reads**: Reads `get_read_version()`, checks the write-path strong fence (`leader_epoch` non-snapshot read conflict), and reads `SUB_LATEST` non-snapshot; when the compare is not `Mod(0)` or `Version(0)`, speculatively prefetches the cached value in parallel.
2. **Lease OCC validation**: For `Put` with a positive lease, concurrently reads `SUB_LEASE` non-snapshot to verify the lease exists and is not `revoking`, using FDB OCC against the background lease reaper to prevent orphan attachments.
3. **Compare evaluation**: Evaluates unconditional or single-key `EQUAL` (`MOD` or `VERSION`) compares. Failed compares and deletes of absent keys skip committing; if `else-get` is requested and the key is live, returns the current value and backfills cache under `FillValue`.

### 7.2 Atomic Multi-Subspace Writes and Pre-Commit Registration

On compare success, all persistent mutations and conflict ranges are staged in one atomic FDB transaction:

- Writes chunked payload to `SUB_VALUE` and updates `SUB_LATEST` (or writes a tombstone on delete);
- Appends a versionstamped `ChangeRecord` to `SUB_CHANGE`;
- Updates `SUB_LEASE` attachments and `/registry/` `SUB_COUNTER` atomic deltas as needed;
- Adds a **read conflict** on `WriteBarrier` slot `fnv1a32(key) % 64`—compared to a single-key barrier, 64 slots incur zero extra write conflict on the normal path while shrinking the conflict blast radius during unknown-commit recovery to 1/64;
- Immediately before `commit()`, registers a `CommitGuard` (carrying the minimum possible revision and touched `barrier_slots` bitmap) in `CommitTracker` via `CommitHook` so no lower-revision commit can slip past the published head.

### 7.3 Post-Commit Outcomes

| Outcome | Action | Client & Watch Effect |
| --- | --- | --- |
| **Committed** | Retrieves the 10 B `Versionstamp`, maps to `revision`, finalizes events in place, backfills `MvccCache`, and notifies `CommitTracker` | Returns `TxnOutcome` with the new `revision` immediately, **without waiting for Watch fanout** |
| **Definitely Not Committed** | Releases `CommitGuard` via `CommitHook` before any backoff (preventing stalled `safe_rev`), then retries `is_retryable_not_committed()` or returns error | No dirty watermark or lingering inflight slot |
| **Unknown Outcome** | On `commit_unknown_result` or `get_versionstamp()` failure/timeout: **never replays and never calls `on_error()`**; dropping `CommitGuard` marks dirty barrier slots | Triggers Watch `UnknownCommit` barrier recovery; returns `Timeout` (mapped to gRPC `Unavailable`) to client |

---

## 8. Watch Engine

![Watch Global Ordering and Recovery](../assets/en/watch-ordering.svg)

The Watch subsystem combines a **write-lock-free commit ordering bridge**, a **shared in-memory ring buffer**, and **ordered change-log replay and recovery** to guarantee strictly monotonic revisions, deterministic intra-revision event ordering, and safe progress watermarks.

### 8.1 Global Ordering and Live Publication

Although FoundationDB assigns globally monotonic `CommitVersion` values, concurrent writes can finish out of order at the application layer (a higher-revision commit returning before a lower-revision inflight write). `CommitTracker` eliminates this reordering:

1. **Pre-commit lower bound**: Every event-producing write registers a `CommitGuard` and `barrier_slots` bitmap before `commit()`, bounded below by:
   `min_rev = max(read_revision + 1, local_committed_max + 1, barrier_floor)`.
2. **Completion buffering**: On commit, the writer removes its inflight slot and inserts the finalized `CommitBatch` into a `BTreeMap` keyed by `revision` (discarding batches already at or below `ordered_head` after a recovery sweep); definite non-commits simply release the slot.
3. **Safe watermark**: The serial publisher computes `safe_rev = min(slot.min_rev - 1 for slot in inflight)` (or `i64::MAX` when no writes are inflight).
4. **Ordered draining**: Only buffered batches or progress targets satisfying `rev <= safe_rev` are drained in ascending revision order (packed up to `1 MiB` per page without splitting a revision), pushed into `PageRing`, and reflected in `ordered_head`.
5. **Intra-revision and per-stream order**: Multi-event transactions assign incrementing `user_version` (`0..u16::MAX`) in `SUB_CHANGE` so in-memory and storage-replayed ordering match identically. `PageRing` assigns monotonic page sequence numbers (`seq`), allowing each Watch stream to consume live pages independently without holding a Watch lock on the write path.

### 8.2 Creation, Historical Catch-Up, and Progress Notifications

1. **Fair per-stream loop**: Each gRPC Watch stream runs an independent session task that balances control commands, storage catch-up pages, ring replay, live page delivery, and progress notifications within bounded work turns.
2. **In-ring replay and storage catch-up**: Starting revisions inside `PageRing` replay directly from memory. Earlier start revisions enter storage catch-up—throttled by a global concurrency semaphore, scanning `SUB_CHANGE` via cross-page cursors, coalescing overlapping scans through `ChangeLogCache` singleflight, and fetching `SUB_VALUE` when `prev_kv` is needed.
3. **Seamless handoff and compaction cancel**: Once the catch-up cursor enters `PageRing`'s range, the stream switches seamlessly to live pages without gaps or duplicates. Only when a watcher's start revision genuinely falls below `compact_revision` does it receive a `canceled = true` response carrying `compact_revision`.
4. **Safe progress notifications**: Both periodic `progress_notify` (at `watch.progress_interval_ms`) and manual `ProgressRequest` advance through `CommitTracker` under the same `safe_rev` constraint, guaranteeing no unpublished local event exists below an announced progress revision.

### 8.3 Abnormal Recovery Paths

Whenever normal in-memory ordering cannot proceed, the publisher sweeps `SUB_CHANGE` in order, advances `ordered_head` and `barrier_floor = target_v + 1`, and lifts older inflight lower bounds so covered ranges cannot re-stall publishing:

| Recovery Reason | Trigger | Bounding & Convergence |
| --- | --- | --- |
| **Stall** | An inflight write blocks a lower pending target for more than `1s` | Reads a read-only FDB snapshot watermark `target_v` and sweeps `(ordered_head, target_v]` from `SUB_CHANGE`; late memory completions with `revision <= ordered_head` are discarded |
| **Buffer Offload** | Pending publish memory exceeds `watch.publish_buffer_bytes` | Drops the rebuildable in-memory publish buffer to prevent OOM, bounds recovery via a read-only snapshot, and rebuilds ordered pages from `SUB_CHANGE` |
| **Unknown Commit** | A write hits `commit_unknown_result` or drops an active `CommitGuard` | Commits a **write-conflict barrier transaction** over the dirty `WriteBarrier` slots: because writers add a read conflict on their hashed slot, once the barrier commits every earlier unknown write has either persisted at `revision <= barrier_rev` or aborted on conflict; sweeping `(ordered_head, barrier_rev]` converges with zero gaps |

---

## 9. Lease Reaping and Physical Compaction

### 9.1 Lease Grant, Attachment, and Stateless-Table Reaping (`lessor`)

Lease records, expiry order, and key attachments are persisted solely in `SUB_LEASE`, so leadership failover requires no in-memory state reconstruction:

1. **Grant and attachment**: `LeaseGrant` atomically persists the lease record and `(expiry_ms, vs)` expiry index and wakes the background reaper. Positive-lease `Put` validates via non-snapshot OCC that the lease exists and is not `revoking` while writing the `(vs, key)` attachment.
2. **Precision sleep**: When no lease is due, the reaper sleeps until the earliest unexpired deadline and wakes early whenever a new lease is granted.
3. **Pinned revocation and batched deletion**: For any expired or already-`revoking` (`expiry_ms = 0`) lease, the reaper sets `revoking = true` and pins its expiry index to `expiry_ms = 0`, then deletes attached keys in bounded steps (`1 MiB` Watch event page and `4 MiB` transaction byte budget), emitting standard ordered `DELETE` Watch events before removing the lease record and index.

### 9.2 Logical Compaction and Physical Reclamation (`compactor`)

Logical visibility boundaries and physical space reclamation are decoupled into two stages:

1. **Immediate logical compaction**: `KV.Compact` persists `Meta::CompactRevision`; historical reads and Watch catch-up below that revision are rejected immediately with `Compacted` without waiting for background cleanup.
2. **Paced sharded reclamation**: The background compactor runs every `compactor.interval_ms` (or on explicit wakeup), splits the compacted `SUB_CHANGE` range across `concurrency` workers bounded by transaction byte budgets and `max_batches_per_sec` pacing, and removes superseded `SUB_VALUE` versions, verified unresurrected orphan tombstones (checking `SUB_LATEST` non-snapshot so keys recreated after `compact_revision` are never cleared), and reclaimed `SUB_CHANGE` entries.
3. **Synchronous wait semantics**: When `physical = true`, the caller wakes the compactor (which bypasses pacing if reclamation lags) and blocks until the reclaimed watermark reaches the requested revision; `physical = false` returns immediately after advancing the logical watermark.
