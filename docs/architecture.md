# TreeDB Architecture

## 1. Engine Model

TreeDB exposes one primary public engine (`treedb.Open`) with a cached write-back layer enabled by default.

The runtime consists of:

- B+Tree index in `index.db` (mmap pager, copy-on-write commits).
- Value log (`value_vlog/value-l*.log`) for out-of-line large values.
- Optional split leaf log (`leaf_vlog/value-l*.log`) for outer leaf
  generations. In split `leaf_vlog` mode (unless `Options.DisableTwigLog` is
  set), height-1 inline-only leaf-parent ("twig") nodes use an adaptive
  $\lambda$-gated 1-level Twig-Log delta overlay: sparse batches append sorted
  4 KiB delta leaf pages to `leaf_vlog` tracked by a paired 2-page
  `[TwigMeta, TwigBloom]` sidecar in `index.db` (`run[3] > run[2] > run[1] >
  run[0] > base`, bounded at `132 / 16 / 16 / 16` descriptors and
  `max(1600, 8 * childCount)` keys, with a bounded pinned `TwigMetaCache`
  preloaded on reopen), while dense batches (`lambda >= 3`) bypass directly to
  base leaves and `CompactStorage` pre-seals and drains dirty twigs cleanly.
- Commit log / journal (`wal/commit-l*.log`) for cached-mode replay;
  future user-command WAL frames extend this same segment family.
- Value-log dictionaries and template definitions persisted inside
  `index.db` `SystemRootPageID` (inline/2 KiB chunked entries by default,
  or optional raw `dictID=0` `ValuePtr` records in `value_vlog/`).

TreeDB's value log is the only value storage path for values.

## 2. Component Responsibilities

### 2.1 Index (B+Tree)

- Stores keys in lexicographic order.
- Stores either:
  - inline value bytes, or
  - a fixed-size `ValuePtr` reference into the value log.
- Uses copy-on-write page rewrites and dual complete root selectors for durability.
- Fresh `no_wal_fast` stores select a top-level exact-key immutable delta
  directory over a materialized DATA B-tree base, with fixed complete A/B
  capsules in `index.db.primary`. Other fresh profiles retain DATA dual-meta
  selection. See [selected capsule format](https://github.com/snissn/gomap/blob/694784b6dd66ca3a18247cdc26b68fb65dbd0aed/TreeDB/docs/spec/storage-format.md#30-selected-primary-capsules-v6-construction).
- Capsule readers own immutable copied directory bytes and actual component
  references. Recovery, physical export and Snapshot restore use the same
  complete capsule authority. Vacuum commits an identity-bound private
  DATA/PRIMARY pair under writer exclusion, retains old Snapshot owners and
  refuses namespace cutover with independently retained physical cuts.
  Joint recovery runs under LOCK before legacy cleanup. Native whole-cost,
  semantic materialization progress and performance remain unqualified.

### 2.2 Value Log

- Append-only segment files. On Linux and macOS, a clean local cached
  no-WAL close can leave a writer hint in the advisory RID watermark. The
  next exclusive open may append to the same ordinary lane below its size
  limit after checking file identity, change time, length, link count and
  protected byte frontiers. Existing root prefixes remain unchanged.
  A missing or stale hint falls back to lazy creation. Leaf, auxiliary native,
  encrypted, template, remote and command-WAL writers do not resume this way.
- Stores large values and grouped frames.
- Is persistent storage, not a transient write-ahead buffer.

### 2.3 Commit Log (Journal/WAL)

- Redo metadata stream used by cached-mode recovery.
- Replays legacy raw `set inline`, `set rid`, and `delete` operations.
- Target user-command WAL adds typed command frames to the same journal rather
  than adding collection-specific WAL files.
- Is independent from value-log lifetime.

### 2.4 Cached Layer

- Buffers writes in mutable memtables, or explicitly selected immutable COW roots.
- Mutable modes rotate immutable memtables; COW freezes bounded sources on the
  write/maintenance side. Both flush through canonical backend batches.
- Writes commit-log/value-log data as part of ingest path.
- Applies adaptive backpressure and optional background checkpointing.

### 2.5 Backend Layer

- Owns pager, freelist/lifecycle, commit sequence, and snapshots.
- Applies batches via zipper merge into new page generations.
- Maintains active value-log segment set for reads.

### 2.6 Immutable COW cache

`internal/memtable` also supplies a separately owned COW writer/read-header
capability around installed tidwall/btree. It owns immutable string payloads,
private preparation and finite source-generation reservations. Explicit
`MemtableMode="cow_btree"` integrates it with one coherent cached cut: fixed
shard roots, bounded frozen sources and a retained backend snapshot basis.
Capture pins that cut without rotating shards or scanning historical records.
Raw preparation admits all changed roots and resource owners before command
append; publication installs the complete cut once. One bounded DB-wide accepted
prefix owns sparse participant projections and original cleanup custody. Logical
visibility, visible command coverage, stable WAL coverage and sealed-root coverage
are distinct frontiers. The lower native bridge pairs immutable semantic state
with this same raw cut and exact disk Snapshot; it does not import collection
implementations or discover participants through another registry. Unmigrated
collection producers retain their exclusion barriers until their complete native
route is installed. See
[COW cached publication](https://github.com/snissn/gomap/blob/694784b6dd66ca3a18247cdc26b68fb65dbd0aed/TreeDB/docs/spec/cow-cache-publication.md) for public capabilities,
limits, checkpoint handoff and refusal, and
[immutable memtable ownership](https://github.com/snissn/gomap/blob/694784b6dd66ca3a18247cdc26b68fb65dbd0aed/TreeDB/docs/spec/cow-memtable-ownership.md) for the precise
pre-frame preparation, lease and retirement contract; mutable `BTree.Freeze`
does not provide this capability.

## 3. Directory Layout

Public `treedb.Open(opts)` uses a single flat directory at `opts.Dir`:

- `<dir>/`
  - `index.db`
  - `index.db.primary` (selected PRIMARY format)
  - `LOCK`
  - `INIT.LOCK`
  - `format.json`
  - `wal/`
    - `commit-l<lane>-<seq>.log`
  - `value_vlog/`
    - `value-l<lane>-<seq>.log`
  - `leaf_vlog/`
    - `value-l<lane>-<seq>.log`

## 4. Open and Locking Model

### 4.1 Read-write open

- Backend DB acquires an exclusive lock file at `<dir>/LOCK`.
- Only one read-write process may open a given DB directory.

### 4.2 Read-only open

- Read-only open does not acquire write locks.
- Read-only open does not run mutating recovery steps.
- Required directories must already exist.

## 5. Snapshot and Reader Model

- Readers use snapshots (`AcquireSnapshot`) with a pinned commit sequence.
- Snapshots pin the index generation and referenced value-log set.
- In cached mode, snapshots and iterators also include buffered memtable writes by reading from immutable queued memtables (newest-first) plus a backend snapshot.
- Iterators are point-in-time views and must be closed.
- Writers are serialized; readers run concurrently.

In explicit COW mode, root/source/basis ownership belongs to the same cut.
Pointer/dictionary materialization and copying run outside its publication
latch. An accepted flush retains its exact covered-prefix receipt through
handoff refusal or a reported post-acceptance error; newer sources remain
visible. Maintenance refresh uses the existing flush fence and physical
retention authorities. COW does not introduce a second value-log GC registry.

### Remote range readers

The shared range reader consumes one pinned object through a verified origin
callback and optional RAM and disk caches. Cache keys include the content hash,
block size, and block index. The RAM cache owns a copy of each block, and reads
copy into the caller's destination. Close rejects new operations and drains
accepted reads before the opener releases its source. Cache and source
lifetimes remain with the opener.

Cached reads share overlapping block misses within a reader, including
read-ahead blocks. A verified disk hit ends a read-ahead run and wakes its
waiters before the origin read. A cancelled waiter can exit while the owner
finishes its fetch. The reservation lock covers only in-flight state and RAM
lookups. The RAM LRU serializes cache bookkeeping, and the object-storage
adapter serializes ETag checks briefly. These locks are released before origin
reads and disk cache operations. Uncached reads and batches of small arbitrary
ranges still use direct origin reads to avoid block amplification.

## 6. Write Path Modes

Durability mode controls WAL/journal behavior, not whether value log exists.

- `DurabilityDurable`: WAL on, sync on sync APIs.
- `DurabilityWALOnRelaxed`: WAL on; legacy sync APIs are relaxed, while command-WAL explicit sync APIs opt up to a durable V2 prefix.
- `DurabilityWALOffRelaxed`: WAL off, value log still used for pointers.

See [write-path-and-durability.md](https://github.com/snissn/gomap/blob/694784b6dd66ca3a18247cdc26b68fb65dbd0aed/TreeDB/docs/spec/write-path-and-durability.md).

## 7. Architectural Constraints for Reimplementations

A compatible implementation should preserve:

1. Lexicographic ordered index semantics.
2. Long-lived value-pointer semantics.
3. Separation of commit log durability from value-log storage lifetime.
4. Coherent recovery order:
   - index meta selection,
   - value-log RID scan,
   - commit-log replay,
   - replay log cleanup.
5. Single-writer + multi-reader snapshot behavior.


The selected V6 ordinary producer shares constructor-to-capsule machinery with
the typed bounded construction API. Its directory certificate borrows the
actual immutable arena image; its DATA certificate is reusable only for the
identical retained generation/pager/base/system identities. The existing
runtime and root owners retain physical custody. Typed codec output is reused
inside the same guarded publication, while Open/recovery validate raw physical
bytes independently. This introduces no additional ownership lifecycle or
scheduler. Native producer admission, protected semantic floor proof and
same-Request materialization progress are still construction obligations.

### Ordinary transaction ownership from logical construction

For selected V6 writes, the existing DurableRootTransaction is created by the
ordinary zipper before its immutable logical directory and components are
constructed. The arena bank retains that transaction as constructor
discoverability. The visible member, candidate and later promotion refer to the
same transaction; they do not each allocate a new control owner. After binding,
the existing resource set's owner cell controls handoff. Independent physical
root references are still necessary: the constructor holds one reference through
Finish, visible state holds its own, and durable current/parent closures acquire
their actual references at promotion.

Relaxed visibility does not select a durable slot or parent. Each logical root
remains independently immutable while later relaxed writes replace visible
state. Fresh promotion binds the actual current parent and alternate fixed slot,
encodes the complete three-page capsule, and retains its two closures in the
same transaction. The existing DATA and PRIMARY dependency syncs precede capsule
installation; the final PRIMARY fence remains separate. Durable report runs the
same transaction's ordinary Finish, detaches constructor discoverability,
releases the actual resource set and drops the constructor edge. Old readers
retain their independently owned immutable roots after that detach.

Ordinary Finish remains synchronous and uses ordinary resource callbacks.
The selected experiment does not connect the native private producer or its
typed Accepted retirement cursor. Native admission, complete accounting and a
protected semantic-floor/materialization adapter remain unqualified.

### Ordinary publication views and producer input

Selected V6 DB current state and visible runtime membership borrow the existing
DurableRootTransaction's immutable publication projection. Its candidate and
single-member group are views of the same construction owner; the resource-set
owner cell controls transferred custody. Constructor, visible-state, durable-slot,
parent and reader references remain distinct physical edges.

Store inputs describe their actual accepted logical postimage. A constant-size
pre-compaction summary survives ordinary batch and cache backend-bypass routes;
existing physical flushes retain their physical semantics. Raw or mixed input
remains unqualified. Flat-combiner callers block synchronously until the active
leader completes or drains their request before returning, so borrowed caller
keys, values, and producer inputs remain valid through publication without
per-op copying or surviving past return. Exact floor metadata follows the
same ordinary Write or WriteSync route without changing its ACK boundary.

This ordinary prerequisite exports no Request, Capture, protected-floor issuer
or protected-version proof. It does not connect native Accepted/Finish, semantic
materialization adaptation or same-Request rank.

The SAME ordinary transaction remains the identity of its candidate/current
views through publication. After successful synchronous Finish it drops
completed callback, prepared-root, candidate, resource-set and promotion scratch
references. Independently owned state, slot, reader and cut references retain the
immutable roots and persistent value resources; a consumed transaction is not an
extra owner of its former mutable publication projection.

The published V6 logical root has no backpointer to mutable publication work.
Private constructor discovery ends at successful Bind before visibility; the
runtime and coordinator retain the same transaction until its once-only Finish.
Promotion acquires the original immutable logical root and its actual parent.
The existing slot separately owns the coalesced dependency closure and capsule
image charge; it does not clone the logical RAM directory or attach new
dependencies to a reader's root. Current and parent slot closures remain
independent edges and are included in resource capture, physical cuts, recovery
and overwrite disposal. The capsule codec copies and validates the original
logical operand when encoding its physical slot image. Successful Finish expires
borrowed candidate views after clearing their constructor storage; independently
owned state, slot and reader references remain valid.

## 8. Semantic Compression Policy (`compresspolicy`)

TreeDB uses a single semantic compression policy engine (`internal/compresspolicy`)
across value logs, outer leaves, command WAL, and typed columnar storage.
Callers choose a high-level `CompressionBalanceProfile` instead of tuning
per-layer codec flags:

| Profile | Alias(es) | Intent |
| :--- | :--- | :--- |
| `auto` | — | Generation-tiered Pareto default (`Gen0`/`L0` fast -> `Gen1`/`L1` balanced -> `Cold` dense). |
| `fastest_prefer_speed` | `write_speed`, `speed` | Minimize hot encode CPU on ingest. |
| `read_latency` | — | Optimize point-read decode latency with fast-decode codecs and no dict overhead. |
| `balanced_prefer_fast` | `balanced_fast` | Balanced ratio with a mild encode-speed preference. |
| `balanced` | — | Balanced write speed, read latency, and stored footprint. |
| `read_heavy_full_section` | `read_heavy` | Optimize full-section decode throughput and density for read-heavy scans. |
| `best_compression_bounded_slow` | `storage_dense`, `density`, `archive`, `dense` | Minimize stored bytes with a bounded encode-speed floor. |
| `off` | `none`, `disabled` | Disable compression across all lifecycle tiers. |

### Tiered Automatic Lifecycle

- **`Gen0` / `L0` (hot ingest):** Fast write-oriented codecs (`MinLZ`/raw, FSST/dictionary auto on eligible strings) to avoid blocking foreground writes.
- **`Gen1` / `L1` (warm merge/rewrite):** Compete eligible logical encodings (PCO/delta/dict/FSST/raw) and physical codecs against the table or DB `BalanceProfile`, stamping the effective policy onto `TCIM` part headers so repeated compactions converge without infinite rewrites.
- **`Cold` (archival compaction):** Dense rewrite/pack/merge pass favoring minimum footprint within the profile's bounded speed floor.

In Go, configure `treedb.Options.ValueLog.BalanceProfile`, `collections.EnginePresetConfig.BalanceProfile`, or `collections.ColumnStoreCompactOptions.BalanceProfile`, and parse strings with `treedb.ParseCompressionBalanceProfile`.

## 9. Formal Verification & Crash-Consistency

TreeDB's core storage, recovery, checksum, and cache-publication protocols are backed by a continuous Lean 4 formal verification and modeled power-loss testing pipeline (never a Go build or runtime dependency):

- [`verification.md`](verification.md) — Overview of the 4-layer continuous verification pipeline, verified protocol domains, genuine bugs caught, claim & trust boundary, and local reproduction commands.
- [`../internal/proofs/README.md`](../internal/proofs/README.md) — Pinned zero-dependency Lean 4 Lake package (`61` exported user theorems, `0 sorry`), reverse-complete AST proof contracts, live NDJSON differential suites, and the 13-mutant adversarial gate.
- [`../internal/powerlossoracle/README.md`](../internal/powerlossoracle/README.md) — Stable namespace and `SyncFile`/`SyncDir` persistence-barrier model underlying the 29 continuous modeled power-loss crash witnesses.
