# TreeDB Formal Protocol Model Proofs (`internal/proofs`)

This directory contains zero-dependency, machine-checked Lean 4 proofs (`TreedbProofs.lean`) verifying key safety and algebraic invariants of TreeDB's storage, recovery, checksum, and cache protocols.

> **Scope note:** These theorems verify abstract protocol models written in pure Lean 4 core (no `Mathlib`, `0` `sorry`, `0` custom axioms). They complement—rather than replace—TreeDB's empirical Go conformance, persistence-cut, SIGKILL, and race suites (`internal/storagefuzz/`, `internal/powerlosscert/`).

## Verified Theorem-to-Code Mapping

| Theorem Family | Lean 4 Theorems (`TreedbProofs.lean`) | Corresponding TreeDB Go Symbols |
| --- | --- | --- |
| **1. V6 Primary Capsule A/B Selection** | `v6_capsule_equal_commit_seq_rejected`, `v6_capsule_torn_slot_invariance_right`, `v6_capsule_torn_slot_invariance_left`, `v6_capsule_torn_slot_invariance`, `v6_capsule_commit_monotonicity` | `SelectPrimaryCapsulesV6` (`internal/rootpublication/primary_capsule_v6.go`), `engine/db/durable_primary_recovery_v5.go`, `engine/page/durable_meta_v1.go` |
| **2. Command WAL V2 Recovery** | `command_wal_multilane_out_of_order_recovered`, `command_wal_equal_lsn_coordinate_order`, `command_wal_equal_lsn_order_preserved`, `command_wal_torn_tail_invariance`, `command_wal_torn_tail_prefix_preserved_witness`, `command_wal_torn_within_durable_horizon_rejected`, `command_wal_missing_deps_within_durable_horizon_rejected`, `command_wal_missing_deps_above_horizon_truncates_suffix`, `command_wal_duplicate_above_applied_rejected`, `command_wal_lsn_gap_rejected` | `classifyCommandWALV2Frames` (`engine/db/command_wal_v2_recovery.go`), `internal/commitlog/` (`fixed_wal.go`, `command_frame_v2.go`, `reader.go`) |
| **3. COW Cached Cut Frontiers** | `cow_frontier_hierarchy_preserved`, `cow_seal_preserves_exact_endpoint`, `cow_frontier_allows_root_neutral_and_physical_seal`, `cow_prefix_retire_no_data_loss` | `LogicalFrontiers`, `SealedPrefix`, `AcceptedCut.CompleteHandoff`, `retire` loop (`internal/rootpublication/accepted_prefix.go`), `engine/caching/cow_accepted_prefix.go`, `docs/architecture.md` §2.6 |
| **4. GF(2) IEEE 802.3 CRC-32 Algebra** | `crc_append_zeros_additive`, `crc_append_zeros_exact`, `crc_zero_gap_split_exact`, `crc_page_zero_gap_checksum_exact`, `crc_combine_exact` | `CalculateChecksumWithZeroGap` & `updateChecksumZeroes` (`engine/page/page.go`), `crc32IEEECombine` (`internal/commitlog/fixed_wal.go`), and planned `#119` shared GF(2) helpers in `internal/crc/` |
| **5. Abstract Replay Admission, Dependency Fencing, Snapshot Retention & Observed Swizzle Guard** | `foreign_store_id_never_replayed`, `acknowledged_durability_covers_dependencies`, `empty_required_deps_acknowledged`, `missing_required_dep_rejected`, `retained_snapshot_prevents_page_reuse`, `swizzle_invalidated_or_epoch_mismatch_never_followed` | Abstract protocol contracts targeting `#130` (`StoreID` WAL replay admission), durable dependency fencing (`internal/rootpublication/durable_format_v1.go`, `engine/db/durable_root_recovery.go`), snapshot retention (`internal/pager/pager.go`), and `#128` observed-entry swizzle guard (`internal/tree/internal_route_cache.go`) |

## Verification

Verified with `Lean (version 4.22.0-rc2, arm64-apple-darwin23.6.0, commit 6a60de2ac701d1a3f5dc88894b7822f17c3a980b, Release)`:

```sh
set -eu
lean --version
lean internal/proofs/TreedbProofs.lean
rc=0; grep -n "sorry" internal/proofs/TreedbProofs.lean || rc=$?
test "$rc" -eq 1
CGO_ENABLED=0 go vet ./...
CGO_ENABLED=0 go test -v ./internal/repoguards
```

All `#print axioms` checks at the bottom of `TreedbProofs.lean` confirm zero `sorryAx` and zero custom axioms.
