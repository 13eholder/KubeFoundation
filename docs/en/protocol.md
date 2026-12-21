# Protocol Compatibility & Boundaries

English | [简体中文](../zh-CN/protocol.md)

This document specifies KubeFoundation's **etcd v3.6.5** gRPC API coverage, explicit rejection rules, error mappings, semantic alignment with **Kubernetes v1.35.5** `etcd3` storage, and known differences from upstream etcd.

---

## 1. Subsetting Principle

KubeFoundation implements the etcd v3.6.5 API subset actually exercised by Kubernetes v1.35.5. Unsupported RPCs and unsupported request field combinations fail fast at the protocol boundary with explicit gRPC errors (`Unimplemented` or `InvalidArgument`) rather than silently ignoring options.

---

## 2. gRPC API Support Matrix

### 2.1 `etcdserverpb.KV`

| RPC | Supported Request Shapes | Explicitly Rejected / Boundaries |
| --- | --- | --- |
| `Range` | Linearizable reads only (`serializable = false`), normalized into four orthogonal modes:<br>• **Point**: empty `range_end`, `limit <= 1`<br>• **Count**: non-empty `range_end`, `count_only = true`, `limit = 0` (O(1) counter fast path for `/registry/` prefixes up to depth 3 at `revision = 0`)<br>• **List**: non-empty `range_end`, `limit = 0`, supports `keys_only`<br>• **Page**: non-empty `range_end`, `limit > 0`, supports `keys_only`<br>Sorting allows only `SortTarget::Key` with `SortOrder::None` or `SortOrder::Ascend` | • `serializable = true`, empty `key`, negative `limit` or `revision`<br>• Cursor key tuple encoding exceeding `8194 B`<br>• `Point` with `count_only`, `keys_only`, or `limit > 1`<br>• `Count` with `keys_only` or `limit != 0`<br>• Descending order, non-Key sort targets, and `min/max_{mod,create}_revision` filters |
| `Txn` | Single-key atomic CAS:<br>• `success`: exactly 1 op—either single-key `Put` or single-key `DeleteRange`<br>• `compare`: 0 (unconditional) or 1 `EQUAL` compare on the same key targeting `MOD` or `VERSION` (empty `range_end`)<br>• `failure`: 0 or 1 current full point `Range` on the same key (`revision = 0`, `limit <= 1`, `SortOrder::None`, no `keys_only`/`count_only`)<br>• Positive-lease `Put` validates inside the transaction via OCC that the lease is active and not revoking | • Encoded request exceeding `server.max_request_bytes` (`RequestTooLarge`)<br>• Key tuple encoding exceeding `8192 B`<br>• `success.len() != 1`, `compare.len() > 1`, or `failure.len() > 1`<br>• Non-`EQUAL`, range, cross-key, or other compare targets<br>• `Put` with `prev_kv`, `ignore_value`, or `ignore_lease`<br>• `DeleteRange` with non-empty `range_end` or `prev_kv`<br>• Failure op other than a current full point read of the same key |
| `Put` | Unsupported | Rejected with `Unimplemented`; use `KV.Txn` |
| `DeleteRange` | Unsupported | Rejected with `Unimplemented`; use `KV.Txn` |
| `Compact` | `revision > 0`; `physical = false` advances logical compaction and returns immediately, `physical = true` wakes and blocks until physical reclamation catches up | • `revision <= 0` (`InvalidArgument`)<br>• `revision <= compact_revision` (`OutOfRange: compacted`)<br>• `revision > current_revision` (`OutOfRange: future revision`) |

### 2.2 `etcdserverpb.Lease`

| RPC | Supported Request Shapes | Explicitly Rejected / Boundaries |
| --- | --- | --- |
| `LeaseGrant` | Auto-assigned ID (`id == 0`, mapped from commit versionstamp) only; `ttl < 5` is clamped up to `5s`, `ttl <= 9_000_000_000s` | • Explicit `id != 0` (`Unimplemented`)<br>• `ttl > 9_000_000_000s` or millisecond timestamp overflow (`OutOfRange`) |
| `LeaseRevoke`, `LeaseKeepAlive`, `LeaseTimeToLive`, `LeaseLeases` | Unsupported | All rejected with `Unimplemented` |

### 2.3 `etcdserverpb.Watch`

| Request Union | Supported Request Shapes | Explicitly Rejected / Boundaries |
| --- | --- | --- |
| `CreateRequest` | Single-key, prefix, or full range (non-empty `key`); `start_revision >= 0`; supports `prev_kv` and `progress_notify`; multi-event revisions are ordered by sequence and paginated on complete revision boundaries | • Empty `key`, cursor key encoding > `8194 B`, negative `start_revision` (`InvalidArgument`)<br>• Custom `watch_id != 0`, `fragment = true`, non-empty `filters` (`Unimplemented`) |
| `CancelRequest` | Cancels the specified `watch_id` on the stream and responds with `canceled = true` | Unknown `watch_id` is ignored |
| `ProgressRequest` | Advances through the safe publish watermark and broadcasts progress notifications (coalesced to `watch_id = -1` when all non-future watchers share one revision) | Empty `RequestUnion` returns `InvalidArgument` and terminates the stream |

### 2.4 `etcdserverpb.Maintenance` and Other Services

| Service / RPC | Support Status | Notes |
| --- | --- | --- |
| `Maintenance.Status` | Supported | Verified via snapshot `LeaderEpoch` fence; returns `version = "3.6.5"`, estimated `db_size`, `leader`, `raft_term`, `raft_index`, and `ResponseHeader` |
| Other `Maintenance` RPCs | Unsupported | `Alarm`, `Defragment`, `Hash`, `HashKV`, `Snapshot`, `MoveLeader`, and `Downgrade` return `Unimplemented` |
| `Auth`, `Cluster`, etc. | Not registered | Not exposed by the tonic gRPC server |

---

## 3. Error Codes and Message Mapping

All external error strings align with etcd v3.6.5 so Kubernetes `etcd3` storage and `client/v3` retain native retry, conflict, and relist-watch handling:

| Scenario / Domain Error | gRPC `Code` | External Message |
| --- | --- | --- |
| Requested historical revision was compacted | `OutOfRange` | `etcdserver: mvcc: required revision has been compacted` |
| Requested revision exceeds current head | `OutOfRange` | `etcdserver: mvcc: required revision is a future revision` |
| Lease TTL exceeds maximum bound | `OutOfRange` | `etcdserver: too large lease TTL` |
| Missing or revoking lease attached on `Put` | `NotFound` | `etcdserver: requested lease not found` |
| Encoded request exceeds `server.max_request_bytes` | `InvalidArgument` | `etcdserver: request is too large` |
| Invalid arguments (empty key, negative value, oversized key, `serializable`) | `InvalidArgument` | `etcdserver: invalid request: <reason>` |
| Unsupported RPC or field combination | `Unimplemented` | `etcdserver: unsupported request: <reason>` |
| FDB write conflict exhausted (`NOT_COMMITTED`) | `Aborted` | `etcdserver: transaction conflicted` |
| Timeout, transient FDB error, or leadership loss | `Unavailable` | `etcdserver: request timed out` / `etcdserver: leader changed` / `etcdserver: fdb error <code>` |
| Watch streams opened or active during shutdown drain | `Unavailable` | `etcdserver: no leader` |
| Corrupt decoded record or missing value chunk | `DataLoss` | `etcdserver: data loss or corruption detected: <ctx>: key digest <fnv1a32>` (8-hex digest only; never exposes raw keys) |
| Other internal failures | `Internal` | `etcdserver: internal error: <detail>` |

---

## 4. Semantic Alignment with Kubernetes v1.35.5 `etcd3`

KubeFoundation aligns directly with Kubernetes `apiserver`'s `etcd3` call patterns:

- **Unified `KV.Txn` mutations**: Supports `Create` (`Compare::Mod(0)` + `Put`), `GuaranteedUpdate` (`Compare::Mod(rev)` + `Put` + failure `else-get`), and `Delete` (`Compare::Mod(rev)` + single-key `DeleteRange` + failure `else-get`).
- **List and paginated `Continue` tokens**: `RangeResponse.more` and `count` stay consistent under a single logical snapshot, accelerated by `/registry/` depth-3 prefix counters and per-cursor pagination count caching.
- **`cacher` bookmarks and `RequestProgress`**: Supports periodic `progress_notify` and manual `RequestProgress`, ensuring no late event can appear below an announced revision and coalescing aligned streams into a single `watch_id = -1` broadcast frame.
- **Compacted resync signal**: When a watcher's start or catch-up cursor falls behind `compact_revision`, emits a `canceled = true` `WatchResponse` with `compact_revision` so `apiserver`/`cacher` triggers a clean relist-watch.
- **Event lease reuse**: Supports `LeaseGrant(id = 0)` for TTL-scoped Kubernetes Events, with automatic background expiration cleanup emitting standard `DELETE` Watch events.

---

## 5. Known Differences from Upstream etcd v3.6.5

| Area | Upstream etcd v3.6.5 | KubeFoundation |
| --- | --- | --- |
| **Consensus & topology** | Multi-node Raft cluster with `MemberList` / `MoveLeader` | Single-leader Active-Standby compute tier over FoundationDB 7.3 |
| **`Status` & `ResponseHeader`** | Reports Raft member ID, Raft term, and Raft index | `version` is fixed to `"3.6.5"`; `raft_term` reflects leader `epoch`; `raft_index` reflects current `revision`; `db_size` is FDB's estimated logical subspace size |
| **Watch fragmentation** | Supports `WatchCreateRequest.fragment` splitting oversized event pages | `fragment = true` is rejected (`Unimplemented`); events are paginated on complete revision boundaries |
| **Read/write limits** | Default `max-request-bytes = 1.5 MiB`; supports `serializable` reads | Default `server.max_request_bytes = 1.5 MiB` (configurable `64 KiB..=4 MiB`); all reads are strictly linearizable (`serializable = true` rejected) |
| **Durability & backups** | Local BoltDB with `Maintenance.Snapshot` / `Defragment` | Multi-replica durability, backups, and storage maintenance are handled by FoundationDB rather than etcd Maintenance RPCs |
