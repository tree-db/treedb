# TreeDB Formal Protocol Model Proofs (`internal/proofs`)

This directory contains a pinned, zero-dependency Lean 4 Lake package (`treedb_proofs`) verifying key safety and algebraic invariants of TreeDB's storage, recovery, checksum, and cache protocols.

> **Scope note:** These theorems verify abstract protocol models written in pure Lean 4 core (pinned in `lean-toolchain`, zero `[[require]]` entries / no `Mathlib`, `0` `sorry`, `0` custom axioms). They complement—rather than replace—TreeDB's empirical Go conformance, persistence-cut, SIGKILL, and race suites (`internal/storagefuzz/`, `internal/powerlosscert/`).

## Modular Lake Package Layout

All Lake metadata lives strictly inside `internal/proofs/` (never at repo root `/`):

- `lean-toolchain` — pinned Lean 4 release (`leanprover/lean4:v4.22.0-rc2`)
- `lakefile.toml` — zero-dependency Lake package (`treedb_proofs`, `warningAsError = true`)
- `lake-manifest.json` — zero-dependency Lake manifest (`"packages": []`)
- `TreedbProofs.lean` — root library re-export importing all 6 submodules
- `TreedbProofs/CommandWAL.lean` — Command WAL V2 recovery, durable horizon, torn-tail, and duplicate/gap rejection
- `TreedbProofs/CapsuleStoreID.lean` — V6 Primary Capsule A/B selection and StoreID WAL replay admission
- `TreedbProofs/COWFrontiers.lean` — COW cached cut frontier partial order and prefix retirement
- `TreedbProofs/CRC.lean` — GF(2) IEEE 802.3 CRC-32 zero-gap and combine algebra
- `TreedbProofs/Contracts.lean` — dependency fencing, snapshot retention, and observed swizzle guard
- `TreedbProofs/CrashProtocol.lean` — scaffold for integrated end-to-end crash-recovery protocol composition
- `verify.sh` — automated toolchain, build, `sorry`/custom-axiom scan, `#print axioms` audit, and negative-control verifier

Every submodule opens `namespace TreeDBProofs` (preserving all `TreeDBProofs.*` theorem names) and maintains its own `#print axioms` block at the bottom of the file.

## Verified Theorem-to-Code Mapping

| Module (`internal/proofs/TreedbProofs/`) | Lean 4 Theorems (`TreeDBProofs.*`) | Corresponding TreeDB Go Symbols |
| --- | --- | --- |
| **`CapsuleStoreID.lean`** | `v6_capsule_equal_commit_seq_rejected`, `v6_capsule_torn_slot_invariance_right`, `v6_capsule_torn_slot_invariance_left`, `v6_capsule_torn_slot_invariance`, `v6_capsule_commit_monotonicity`, `foreign_store_id_never_replayed` | `SelectPrimaryCapsulesV6` (`internal/rootpublication/primary_capsule_v6.go`), `engine/db/durable_primary_recovery_v5.go`, `engine/page/durable_meta_v1.go`, `#130` StoreID WAL replay admission |
| **`CommandWAL.lean`** | `command_wal_multilane_out_of_order_recovered`, `command_wal_equal_lsn_coordinate_order`, `command_wal_equal_lsn_order_preserved`, `command_wal_torn_tail_invariance`, `command_wal_torn_tail_prefix_preserved_witness`, `command_wal_torn_within_durable_horizon_rejected`, `command_wal_missing_deps_within_durable_horizon_rejected`, `command_wal_missing_deps_above_horizon_truncates_suffix`, `command_wal_duplicate_above_applied_rejected`, `command_wal_lsn_gap_rejected` | `classifyCommandWALV2Frames` (`engine/db/command_wal_v2_recovery.go`), `internal/commitlog/` (`fixed_wal.go`, `command_frame_v2.go`, `reader.go`) |
| **`COWFrontiers.lean`** | `cow_frontier_hierarchy_preserved`, `cow_seal_preserves_exact_endpoint`, `cow_frontier_allows_root_neutral_and_physical_seal`, `cow_prefix_retire_no_data_loss` | `LogicalFrontiers`, `SealedPrefix`, `AcceptedCut.CompleteHandoff`, `retire` loop (`internal/rootpublication/accepted_prefix.go`), `engine/caching/cow_accepted_prefix.go`, `docs/architecture.md` §2.6 |
| **`CRC.lean`** | `crc_append_zeros_additive`, `crc_append_zeros_exact`, `crc_zero_gap_split_exact`, `crc_page_zero_gap_checksum_exact`, `crc_combine_exact` | `CalculateChecksumWithZeroGap` & `updateChecksumZeroes` (`engine/page/page.go`), `crc32IEEECombine` (`internal/commitlog/fixed_wal.go`), shared GF(2) helpers in `internal/crc/` |
| **`Contracts.lean`** | `acknowledged_durability_covers_dependencies`, `empty_required_deps_acknowledged`, `missing_required_dep_rejected`, `retained_snapshot_prevents_page_reuse`, `swizzle_invalidated_or_epoch_mismatch_never_followed` | Durable dependency fencing (`internal/rootpublication/durable_format_v1.go`, `engine/db/durable_root_recovery.go`), snapshot retention (`internal/pager/pager.go`), `#128` observed-entry swizzle guard (`internal/tree/internal_route_cache.go`) |
| **`CrashProtocol.lean`** | *(scaffold for end-to-end crash-recovery composition)* | Imports `CapsuleStoreID` and `CommandWAL` |

## Local Verification & CI Enforcement

Run the full verification script locally (requires `elan` / Lean 4 and `python3` on `PATH`):

```sh
./internal/proofs/verify.sh
```

`verify.sh` runs from `internal/proofs` so `elan` resolves `lean-toolchain` automatically, and enforces:

1. **Pinned toolchain check:** `lean --version` matches `internal/proofs/lean-toolchain` (`v4.22.0-rc2`).
2. **Zero-warning Lake build:** `lake build` with `warningAsError = true`.
3. **Source scan:** zero `sorry` or custom `axiom` declarations outside comments across all `.lean` files.
4. **Programmatic `#print axioms` audit:** every exported `theorem` declared in `TreedbProofs/*.lean` is audited (currently 30 theorems) and may depend only on standard Lean 4 core axioms (`propext`, `Classical.choice`, `Quot.sound`) or zero axioms.
5. **Automated negative controls:** verifies that Lean rejects an invalid proof non-zero, rejects an incomplete `sorry` proof under `-DwarningAsError=true`, and emits `sorryAx` which the programmatic axiom parser rejects non-zero.

### CI Enforcement

The blocking `lean-proofs` job in `.github/workflows/ci.yml` installs `elan` (caching `~/.elan/toolchains` and `internal/proofs/.lake/build`) and runs `./internal/proofs/verify.sh` on every push to `main` and every non-draft pull request.
