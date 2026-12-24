# Command-WAL V2 Recovery Semantics

This document specifies the canonical recovery classification and replay rules for TreeDB's command-WAL V2 (`engine/db/command_wal_v2_recovery.go`, `engine/db/wal_recovery.go`), matching the Lean 4 model (`internal/proofs/TreedbProofs/CommandWAL.lean`) and durability test suite (`engine/db/command_wal_pool_durability_test.go`).

## Durable Frontier (`H`)

On open, TreeDB selects the latest valid durable root and reads its `AppliedCommandLSN` (`applied`). Recovery then scans command-WAL segments across all lanes, sorts decoded physical frames stably by `(LSN, lane, segment_sequence, start_offset)`, and computes the durable frontier `H`:

- `H` starts at `applied`.
- Every complete frame with `DurabilityClass == CommandDurabilityDurable` raises `H = max(H, frame.LSN)`.

## Classification Rules

Frames with `LSN <= applied` are already covered by the selected durable root and are skipped. For frames with `LSN > applied`, recovery walks in ascending LSN order starting at `expected = applied + 1`:

### 1. At or below `H` (strict fail-closed)

Any defect at or below `H` (`frame.LSN <= H` or `expected <= H`) is fatal corruption before any mutation:

- **Incomplete frame:** fails closed with `commitlog.ErrCorrupt`.
- **Gap or duplicate LSN:** fails closed with `ErrCommandWALAppliedLSNNonContig`.
- **Missing value-log dependency (`RID`):** fails closed with `ErrCommandWALMissingValueLogRID`.
- **Any incomplete or missing-dependency durable frame** (`CommandDurabilityDurable`), even when `LSN > H`, also fails closed (`commitlog.ErrCorrupt` or `ErrCommandWALMissingValueLogRID`).

### 2. Above `H` (relaxed prefix replay + suffix repair)

Above `H`, only relaxed frames (`CommandDurabilityRelaxed`) can appear without raising `H`:

- **Replayed (`CompletePrefix`):** Recovery keeps and replays the **longest complete, contiguous, dependency-satisfied run** of relaxed frames starting immediately after `H` (continuing from `applied + 1` through `H` and beyond).
- **Value-log dependency sync before replay:** Before replaying any relaxed frame above `H`, `captureCommandWALReplayRelaxedDependencies` (`engine/db/wal_recovery.go`) resolves every `RID` referenced by those frames, registers their value-log segments, and calls `SyncThrough()` plus namespace stabilization so replayed state never points at unsynced value-log data.
- **Discarded and repaired (`DiscardSuffix`):** Starting at the **first** relaxed frame above `H` that is incomplete, non-contiguous, duplicated, or missing a required `RID`, that frame and all subsequent frames form `DiscardSuffix`. In read-write mode, `repairCommandWALV2Suffix` truncates/removes `DiscardSuffix` in reverse global-LSN order before replay; in read-only mode, recovery returns structured `ErrRecoveryRequired` diagnostics without mutating files.

## Recycled Fixed-WAL Tradeoff (`TDBWAL4`)

Preallocated fixed-WAL segments recycled via `TDBWAL4` (`internal/commitlog/fixed_wal.go`) reuse disk space without zeroing the full segment, distinguishing current-generation extents from stale bytes using the per-use 16-byte segment `identity`. Consequently, post-fsync storage corruption that zeroes an extent witness or alters its `identity` bytes in a recycled segment can look like EOF (a standard tradeoff of zero-free WAL recycling; ordinary power loss on drives honoring `fsync` does not trigger this).
