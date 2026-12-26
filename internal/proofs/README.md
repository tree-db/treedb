# TreeDB Formal Protocol Proofs & Trust-Boundary Matrix (`internal/proofs`)

This directory contains a pinned, zero-dependency Lean 4 Lake package (`treedb_proofs`) and persistent NDJSON conformance oracle (`treedb-lean-oracle`) that formally verify key safety and algebraic invariants of TreeDB's storage, recovery, checksum, cache, and crash-recovery protocols, and continuously check TreeDB's production Go implementation against those models on every PR and nightly schedule.

> **Scope summary:** Pure Lean 4 core (pinned in `lean-toolchain`, zero `[[require]]` entries / no `Mathlib`, **74 exported user theorems**, `0 sorry`, `0 admit`, `0` custom axioms). Lean is **never** a Go build or runtime dependency of `treedb.dev`.

## Modular Lake Package Layout

All Lake metadata lives strictly inside `internal/proofs/` (never at repository root `/`):

- `lean-toolchain` — pinned Lean 4 release (`leanprover/lean4:v4.22.0-rc2`)
- `lakefile.toml` — zero-dependency Lake package (`treedb_proofs` library + `treedb-lean-oracle` executable, `warningAsError = true`)
- `lake-manifest.json` — zero-dependency Lake manifest (`"packages": []`)
- `TreedbProofs.lean` — root library re-export importing all 9 submodules
- `OracleMain.lean` / `TreedbProofs/OracleJSON.lean` — persistent stdin/stdout NDJSON oracle server (`treedb-lean-oracle/v1`) and zero-dependency RFC 8259 JSON parser/serializer
- `TreedbProofs/CapsuleStoreID.lean` — V6 Primary Capsule A/B selection, durable root candidate-set cleanup refusal, and StoreID WAL replay admission (11 theorems)
- `TreedbProofs/CommandWAL.lean` — Command WAL V2 multi-lane recovery, durable horizon, torn-tail, missing-RID, and duplicate/gap rejection (14 theorems)
- `TreedbProofs/COWFrontiers.lean` — COW accepted-prefix frontier hierarchy (`S <= W <= C <= V`), active-cut handoff, poisoning, and prefix retirement (10 theorems)
- `TreedbProofs/CRC.lean` — GF(2) IEEE 802.3 CRC-32 zero-gap, header-field cancellation, basis squaring, and combine algebra (12 theorems)
- `TreedbProofs/Contracts.lean` — dependency fencing, 2-way swizzle route-cache invalidation/epoch guard, and snapshot retention boundary protection (9 theorems)
- `TreedbProofs/CrashProtocol.lean` — integrated crash-recovery protocol (`DiskState`, crash cuts, `Scenario.Validate` parity, and observed power-loss witness evidence checker) (5 theorems)
- `TreedbProofs/CompactionLiveness.lean` — background storage compaction scheduler anti-starvation, stale-audit fallback, backlog-deferral ceiling, and exponential backoff reset (`bgStorageMaintainWorker`, `#318`) (6 theorems)
- `TreedbProofs/TwigFrontiers.lean` — adaptive height-1 Twig-Log 4-run delta overlay (`run[3] > run[2] > run[1] > run[0] > base`), chronological minor-slot placement, `{2, 1}` minor-suffix & `run[0]` major folding, monotonic `FindChildRange` binary search, bounded drain equivalence, and 2-page `[TwigMeta, TwigBloom]` walker reachability (`#1446`) (7 theorems)
- `oracle_bridge.go` / `shrink_scaffold.go` — Go stdlib-only NDJSON oracle bridge, golden-vector verifier (`CheckOrUpdateVectors`, read-only `LoadVectorFile`), and deterministic counterexample shrinker
- `contracts/*.json` — 9 drift-checked proof contracts (8 theorem-bearing + `oracle_bridge`) enforced by `TestProofContracts`: in all modes (including zero-Lean), checks that every listed Go AST symbol and runnable Go `Test*` signature exists, every contract `domain` is unique, and every `TreedbProofs/*.lean` submodule is covered by a contract (Lean submodule reverse completeness); whenever a discoverable `lake` toolchain and built Lean artifacts are present (set `TREEDB_REQUIRE_LEAN_ORACLE=1` to fail closed, as in live Lean CI & nightly), also enforces Lean exported-theorem reverse completeness (even when `theorems: []`) and `#print axioms` output presence (`verify.sh` enforces the separate disallowed-axiom allowlist)
- `testdata/*_vectors.json` — 9 committed Lean-generated golden vector fixtures (`<= 64 KiB` each) verified against live Lean when present and used in zero-Lean fallback mode
- `mutation_gate_test.go` — consolidated 15-mutant adversarial gate (`TestMutationSuiteKillsAll13Defects` — function name preserved for nightly workflow compatibility — covering 15 mandatory domain defects + 7 companion sub-defects, plus `TestMutationGateDetectsUncaughtMutant` (3 RED-to-GREEN meta-control subtests))
- `verify.sh` — automated pinned-toolchain check, `lake build`, source scanner across all **11** Lean files (`TreedbProofs.lean`, `OracleMain.lean`, and 9 submodules under `TreedbProofs/`) rejecting `sorry`/`admit`/`axiom`/`implemented_by`/`extern`/`unsafe` (stripping comments, strings, Lean `Char` literals `'"'`, and raw strings `r#"..."#`), elaborated-environment + `#print axioms` audit across all `TreedbProofs.*` + `OracleMain` constants (`min_theorems=61`, 74 exported user theorems, plus `cinfo.isUnsafe` / `Compiler.getImplementedBy?` / `getExternAttrData?` checking `0 unsafe/implemented_by/extern declarations`), and **2 positive controls + 9 automated negative controls (22 negative sub-checks; 24 checks total)**

Every proof submodule opens `namespace TreeDBProofs` (preserving all `TreeDBProofs.*` theorem names) and maintains `#print axioms` audits for every exported theorem.

---

## Trust-Boundary Verification Matrix

| Domain | Lean Module & Audited Theorems (`74` total) | Production Go Symbols (AST-checked by `TestProofContracts`) | Differential & Golden Tests | Mutation Controls | CI / Nightly Cadence |
| --- | --- | --- | --- | --- | --- |
| **`capsule_storeid`** | `TreedbProofs.CapsuleStoreID` (**11**): `v6_capsule_equal_commit_seq_rejected`, `v6_capsule_torn_slot_invariance_right`, `v6_capsule_torn_slot_invariance_left`, `v6_capsule_torn_slot_invariance`, `v6_capsule_commit_monotonicity`, `v6_cleanup_refusal_blocks_selection`, `v6_equal_commit_seq_divergent_meta_rejected`, `foreign_store_id_never_replayed`, `store_id_corrupt_header_never_misclassified_as_mismatch`, `store_id_root_zero_adopts_format_id`, `store_id_rebind_rejects_source_wal` | `SelectPrimaryCapsulesV6` (`internal/rootpublication/primary_capsule_v6.go`), `selectDurableRootCandidateSetV1`, `originalRecoveryCleanupRefused` (`engine/db/durable_root_recovery.go`), `ValidateStoreIDGate` (`engine/db/format_config.go`), `effectiveStoreIDForWALValidation`, `validateCommandWALSegmentsStoreID` (`engine/db/db.go`), `ReadSegmentStoreID` (`internal/commitlog/reader.go`), `validateFormatStoreID` (`readonly/readonly.go`) | `internal/rootpublication`: `TestSelectPrimaryCapsulesV6LeanDiff`, `TestSelectPrimaryCapsulesV6LeanGoldenVectors`; `engine/db`: `TestStoreIDAndCapsuleLeanCandidateSetDiff`, `TestStoreIDAndCapsuleLeanStoreAdmissionDiff`, `TestStoreIDAndCapsuleLeanGoldenVectors`; `internal/proofs`: `TestCapsuleStoreIDGoldenVectors` | `TestSelectPrimaryCapsulesV6LeanMutationNegativeControls` + 15-mutant gate (`#1`, `#2`, `#3`, `#9`) | PR CI (`lean-proofs` live `-race` + `vet-guards-and-wasm` zero-Lean) + Daily Nightly |
| **`command_wal`** | `TreedbProofs.CommandWAL` (**14**): `command_wal_multilane_out_of_order_recovered`, `command_wal_equal_lsn_coordinate_order`, `command_wal_equal_lsn_order_preserved`, `command_wal_torn_tail_invariance`, `command_wal_torn_tail_prefix_preserved_witness`, `command_wal_missing_deps_within_durable_horizon_rejected`, `command_wal_missing_deps_above_horizon_truncates_suffix`, `command_wal_torn_within_durable_horizon_rejected`, `command_wal_duplicate_above_applied_rejected`, `command_wal_lsn_gap_rejected`, `command_wal_preflight_invalid_barrier_rejected`, `command_wal_durable_frontier_ge_applied`, `command_wal_prefix_suffix_partition`, `command_wal_no_durable_frame_discarded` | `classifyCommandWALV2Frames`, `commandWALV2MissingRIDs` (`engine/db/command_wal_v2_recovery.go`) | `engine/db`: `TestClassifyCommandWALV2LeanDifferential` (2.5k PR / 50k nightly randomized + exhaustive), `TestClassifyCommandWALV2MaxUint64NoWraparound` | `TestClassifyCommandWALV2LeanMutationControls` + 15-mutant gate (`#4`, `#5`, `#6`) | PR CI (`lean-proofs` live `-race`) + Daily Nightly (`TREEDB_LEAN_DEEP=1`, 50k randomized) |
| **`cow_prefix`** | `TreedbProofs.COWFrontiers` (**10**): `cow_frontier_hierarchy_preserved`, `cow_seal_preserves_exact_endpoint`, `cow_frontier_allows_root_neutral_and_physical_seal`, `cow_prefix_retire_no_data_loss`, `accepted_trace_never_retires_unsealed`, `accepted_trace_never_drains_during_active_cut`, `accepted_trace_poison_freezes_seal_and_prevents_double_release`, `accepted_trace_no_duplicate_custody_release`, `accepted_trace_frontiers_well_formed`, `runAcceptedTraceObs_eq_map_encodeStepObs` | `Coordinator.ConfigureAcceptedPrefix`, `Coordinator.ReserveAccepted`, `AcceptedTicket.RecordAssigned`, `AcceptedTicket.RecordAssignedRange`, `AcceptedTicket.InstallAccepted`, `AcceptedTicket.CancelAccepted`, `Coordinator.ObserveStableWAL`, `Coordinator.CaptureAcceptedCut`, `AcceptedCut.CompleteHandoff`, `AcceptedCut.Abandon`, `Coordinator.observeAcceptedPhysicalSeal`, `Coordinator.drainSealedAccepted`, `Coordinator.CloseAccepted` (`internal/rootpublication/accepted_prefix.go`) | `internal/rootpublication`: `TestAcceptedPrefixLeanDifferential` (1k PR / 10k nightly traces) | `TestAcceptedPrefixLeanMutationNegativeControls` + 15-mutant gate (`#10` + active-cut & custody-error sub-defects) | PR CI (`lean-proofs` live `-race` + `vet-guards-and-wasm` zero-Lean) + Daily Nightly (`TREEDB_LEAN_DEEP=1`, 10k traces) |
| **`crc`** | `TreedbProofs.CRC` (**12**): `crc_append_zeros_additive`, `crc_append_zeros_exact`, `crc_zero_gap_split_exact`, `crc_page_zero_gap_checksum_exact`, `crc_combine_exact`, `crc_cancel_header_field_exact`, `crc_cancel_header_field_combine_exact`, `crc_page_zero_gap_cancel_deferred_exact`, `crc_page_zero_gap_cancel_eager_exact`, `crc_shift_pow2_step`, `crc_raw_shift_zeros_fast_exact`, `crc_shift_basis_fast_exact` | `Combine`, `AppendZeros`, `gf2ShiftZeroBytes` (`internal/crc/combine.go`); `CalculateChecksum`, `CalculateChecksumWithZeroGap`, `cancelPageChecksumField` (`engine/page/page.go`) | `internal/proofs`: `TestCRCLeanDifferential` (golden vectors, GF(2) linearity, exhaustive $2^{62}$ basis, 4096B page cancellation, 4-way randomized) | `TestCRCMutationKillsOmittedAppendZerosMask`, `TestCRCMutationKillsWrongPageCancelShift`, `TestCRCMutationKillsFlippedBasisBit` + 15-mutant gate (`#7`, `#8`) | PR CI (`lean-proofs` live `-race` + `vet-guards-and-wasm` zero-Lean) + Daily Nightly |
| **`cache_snapshot`** | `TreedbProofs.Contracts` (**9**): `acknowledged_durability_covers_dependencies`, `empty_required_deps_acknowledged`, `missing_required_dep_rejected`, `retained_snapshot_prevents_page_reuse`, `swizzle_invalidated_or_epoch_mismatch_never_followed`, `swizzle_trace_never_returns_stale_version`, `swizzle_hash_eviction_invalidates_victim`, `snapshot_boundary_retired_page_remains_protected`, `inflight_acquire_blocks_all_reclamation` | `Pager.PutInternalRoute`, `Pager.InvalidateInternalRoute`, `Pager.ClearInternalRouteCache`, `InternalRouteEntry.SwizzleChild` (`internal/pager/pager.go`); `Tree.descendCachedInternalRoutes` (`internal/tree/internal_route_cache.go`); `DB.MinPinnedSnapshotCommitSeq` (`engine/db/snapshot_pins.go`); `FreelistGenerationV1.SnapshotPageUnusedV1` (`internal/freelist/generation_snapshot_v1.go`) | `internal/proofs`: `TestCacheSnapshotGoldenVectors`; `internal/pager`: `TestSwizzleLeanDiff` (1k PR / 10k nightly); `internal/tree`: `TestSwizzleLeanTreeDiff` (150 PR / 1000 nightly under `TREEDB_LEAN_DEEP=1\|true`); `internal/freelist`: `TestSnapshotRetentionLeanDiff`; `engine/db`: `TestSnapshotPinsLeanDiff` | `TestSwizzleLeanMutationNegativeControl`, `TestSwizzleLeanTreeEpochMutationNegativeControl`, `TestSnapshotRetentionLeanMutationNegativeControl` + 15-mutant gate (`#11`, `#12`) | PR CI (`lean-proofs` live `-race` + `vet-guards-and-wasm` zero-Lean) + Daily Nightly (`TREEDB_LEAN_DEEP=1`, 10k pager / 1k tree traces) |
| **`crash_protocol`** | `TreedbProofs.CrashProtocol` (**5**): `diskState_durableAck_append_preserves_wf`, `crash_cut_preserves_durable_acks`, `crash_cut_never_selects_incomplete_generation`, `crash_cut_relaxed_loss_is_suffix_only`, `crash_protocol_rejects_early_meta_or_reuse_violation` | `Point` (`internal/durabilitycut/durabilitycut.go`), `Scenario.Validate` (`internal/powerlossoracle/scenario.go`), `Stable`, `StableChild` (`internal/powerlossreopen/reopen.go`) | `internal/powerlossoracle`: `TestLeanCrashOracleScenarioParity`, `TestPowerLossContinuousWitnessesMatchLeanCrashOracle` (29/29 continuous modeled power-loss witnesses) | `TestLeanCrashOracleMutationControls` + 15-mutant gate (`#13` + dep-sync sub-defect) | PR CI (`lean-proofs` 29/29 witnesses + live Lean `-race`; `vet-guards-and-wasm` smoke) + Daily Nightly (29/29 witnesses + live Lean) |
| **`compaction_liveness`** | `TreedbProofs.CompactionLiveness` (**6**): `autonomous_stale_audit_always_triggers_fallback_regardless_of_backlog`, `autonomous_continuous_writes_no_permanent_starvation`, `manual_repeated_stale_audit_surfaces_error`, `manual_first_stale_audit_transient_suppressed`, `fallback_compaction_resets_backoff_and_advances_progress`, `autonomous_fallback_failure_arms_backoff` | `bgStaleAuditAction`, `decideBgStaleAuditAction`, `bgStorageMaintainWorker.runOnceMode`, `bgStorageMaintainWorker.runFallbackFullCompactionOnStalePlan` (`engine/kv/bg_storage_maintain.go`) | `engine/kv`: `TestBgStorageMaintainLeanDifferential` (exhaustive decision matrix + 200 PR / 2,000 nightly multi-step worker traces + golden vectors) | `TestBgStorageMaintainLeanMutationControls` + 15-mutant gate (`#14` + `decide_stale_audit` companion) | PR CI + Daily Nightly (`TREEDB_LEAN_DEEP=1`, 2k traces) |
| **`twig_frontiers`** | `TreedbProofs.TwigFrontiers` (**7**): `twig_shadow_precedence_newer_run_wins`, `twig_tombstone_annihilates_older_runs_and_base`, `twig_drain_equivalence_point_lookup`, `twig_minor_and_major_fold_preserve_overlay_semantics`, `twig_find_child_range_iff_contains`, `twig_bounded_capacity_forces_drain`, `twig_walk_retains_meta_bloom_and_all_delta_files` | `TwigMetaView.FindChildRange`, `ParseTwigMetaWithBloomView`, `CopyInternalWithTwigMeta` (`internal/node/twig_meta.go`); `nextEmptyMinorRunSlot`, `Zipper.HasAnyDirtyTwig`, `Zipper.DrainAllTwigDeltas` (`internal/zipper/twig_log.go`); `Tree.GetAppend` (`internal/tree/tree.go`); `DB.DrainAllTwigDeltas` (`engine/db/twig_drain.go`) | `internal/proofs`: `TestTwigFrontiersGoldenVectors`, `TestTwigFrontiersLeanDifferential` (`1,050` PR / `4,500` nightly randomized `FindChildRange` + trace + walker checks) | `TestTwigFrontiersLeanMutationControls` + 15-mutant gate (`#15` + `FindChildRange` off-by-one companion) | PR CI (`lean-proofs` live `-race` + `vet-guards-and-wasm` zero-Lean) + Daily Nightly (`TREEDB_LEAN_DEEP=1`) |
| **`oracle_bridge`** | `TreedbProofs.OracleJSON` (infrastructure, `theorems: []`, `treedb.dev/internal/proofs`) | `OpenOracle`, `CheckOrUpdateVectorsAt` (`internal/proofs/oracle_bridge.go`), `Shrink` (`internal/proofs/shrink_scaffold.go`) | `internal/proofs`: `TestOracleBridgePingAndRoundTrip`, `TestCommittedPingGoldenVectors`, `TestProofContracts`, `TestMutationSuiteKillsAll13Defects`, `TestMutationGateDetectsUncaughtMutant`, `TestProofContractGuardDetectsOrphanGoSymbol`, `TestProofContractGuardWithLiveLeanCompiler` | `TestProofContractGuardDetectsOrphanGoSymbol`, `TestProofContractGuardWithLiveLeanCompiler`, `TestMutationGateDetectsUncaughtMutant` (3 meta-controls) | PR CI (`lean-proofs` live `-race` + `vet-guards-and-wasm` zero-Lean) + Daily Nightly |

---

## Consolidated 15-Mutant Adversarial Gate (`mutation_gate_test.go`)

`TestMutationSuiteKillsAll13Defects` (in external `package proofs_test`, zero import cycles, 32-bit `GOARCH=386` clean, `goleak` verified; function name preserved for nightly CI workflow compatibility) verifies that the Lean oracle and differential comparators deterministically catch all **15** mandatory domain defects (+ **7** companion sub-defects) plus **3** meta-controls against both the live Lean oracle (`TREEDB_REQUIRE_LEAN_ORACLE=1`) and committed golden vectors (zero-Lean fallback, zero skips). Because `mutation_gate_test.go` lives in external `package proofs_test`, it invokes exported production implementations directly where available (`internal/crc`, `engine/page`, `internal/node`, `internal/rootpublication` via `SelectPrimaryCapsulesV6` for `#1`/`#2`, `internal/pager`, `internal/freelist`) and uses isolated test-local clean/mutated evaluators for unexported internal classifiers (such as `engine/db`'s Command WAL V2 classifier, `internal/rootpublication`'s unexported COW drain hooks, `engine/kv`'s unexported `decideBgStaleAuditAction` / `bgStorageMaintainWorker` scheduler, and `internal/zipper`'s unexported `nextEmptyMinorRunSlot` transition); production Go implementation regressions in those internal symbols are caught directly by the live package-level differential and white-box mutation suites running alongside this gate in PR CI and nightly.

Every mutant enforces a strict **anti-tautology contract**:
1. The **clean baseline evaluator** MUST execute cleanly and match the full Lean oracle output on the exact same input (`cleanMatches == true`).
2. The **mutated evaluator** MUST execute without RPC/decode/setup errors and diverge semantically from the Lean oracle (`mutantMatches == false`).
3. **`TestMutationGateDetectsUncaughtMutant`** (RED-to-GREEN meta-control) proves that passing a clean evaluator as a mutant, breaking the clean baseline, or returning an execution error all cause `runMutationGate` itself to fail loudly.

| # | Mutant ID | Domain / Op | Injected Defect |
| --- | --- | --- | --- |
| 1 | `capsule-older-valid-selected` | `capsule_storeid/select_capsule` | Selects older valid V6 capsule instead of higher `CommitSeq` |
| 2 | `capsule-equal-commitseq-accepted` | `capsule_storeid/select_capsule` | Accepts ambiguous equal `CommitSeq` across both valid slots instead of failing closed |
| 3 | `capsule-cleanup-refusal-fallback` | `capsule_storeid/select_candidate_set` | Falls back to older valid slot after `originalRecoveryCleanupRefused` (+ companion: lower cleanup refusal blocks higher valid slot) |
| 4 | `wal-incomplete-durable-replayed` | `command_wal/classify_v2` | Replays an incomplete frame inside the durable horizon instead of failing closed |
| 5 | `wal-missing-rid-ignored` | `command_wal/classify_v2` | Ignores a missing value-log RID inside the durable horizon |
| 6 | `wal-tiebreak-order-dropped` | `command_wal/classify_v2` | Omits `(lane, segSeq, startOffset)` tie-breaker on equal-LSN frames (compared by coordinate-free partition membership) |
| 7 | `crc-missing-prepost-xor` | `crc/append_zeros` | Omits `0xFFFFFFFF` pre/post XOR in `crc.AppendZeros` |
| 8 | `crc-wrong-header-cancel-shift` | `crc/page_zero_gap` (+ `crc/page_checksum` companion) | Cancels page checksum header `[8:12]` by `PageSize-12` instead of `PageSize-8` |
| 9 | `storeid-foreign-wal-admitted` | `capsule_storeid/admit_store_open` | Admits non-zero foreign WAL `StoreID != rootStoreID` |
| 10 | `cow-retire-unsealed-or-active-cut` | `cow_prefix/run_trace` | Retires unsealed head entry (+ companions: drains during `activeCut != 0`, advances `S` on custody error) |
| 11 | `swizzle-eviction-missing-invalidate` | `cache_snapshot/run_swizzle_trace` | Skips `victim.Invalidate()` on 2-way hash collision eviction |
| 12 | `snapshot-boundary-off-by-one` | `cache_snapshot/check_snapshot_unused` | Classifies a retired page with `retiredSeq == oldestCommit` as unused/reusable (`<=` instead of `<`) |
| 13 | `crash-protocol-early-meta-before-sync` | `crash_protocol/check_observed_evidence` | Permits target meta write before index/dependency file sync completes (+ dep-sync companion + valid-trace positive control) |
| 14 | `compaction-backend-stale-plan-starvation` | `compaction_liveness/run_trace` (+ `decide_stale_audit` companion) | Gates autonomous stale-audit fallback on `autonomous && backlog > 0` (`#318`), causing permanent compaction starvation in backend mode (`backlog == 0`) under continuous writes |
| 15 | `twig-newer-batch-appended-below-occupied-minor-run` | `twig_frontiers/run_trace` (+ `find_child_range` off-by-one companion) | Appends a newer Twig-Log batch into `run[0]` below an occupied `run[1]`, violating chronological shadow precedence (`#1446`) |

---

## Genuine Production Bugs Discovered & Fixed

Live Lean-vs-Go differential testing caught **5** real edge-case defects in production and oracle code during this verification campaign:

1. **Command WAL V2 `MaxUint64` LSN wraparound (`engine/db/command_wal_v2_recovery.go`, PR `#300`):** After accepting a relaxed frame at `LSN = math.MaxUint64`, `expected := lsn + 1` wrapped to `0` (`0 <= DurableFrontier`), causing subsequent relaxed duplicates or incomplete frames strictly above the durable frontier to be misclassified as fatal `non_contiguous` / `corrupt` errors instead of discarded. Fixed with overflow tracking (`expectedOverflow`) and locked in by `TestClassifyCommandWALV2MaxUint64NoWraparound`.
2. **COW Accepted-Prefix zero-nonce / inactive `AcceptedCut` (`internal/rootpublication/accepted_prefix.go`, PR `#301`):** Owner-bound zero-nonce / inactive `AcceptedCut` matched `activeCut == 0` and could trigger spurious `drainSealedAccepted()`. Fixed and locked in by `TestAcceptedCutZeroNonceRejected`.
3. **COW Accepted-Prefix abandoned empty `Range` (`internal/rootpublication/accepted_prefix.go`, PR `#301`):** `AcceptedCut.Range` skipped active-cut validation when `cut.start >= cut.count`, accepting abandoned empty cuts. Fixed and locked in by `TestAcceptedCutEmptyRangeRejectsAbandonedCut`.
4. **COW Accepted-Prefix `MaxUint64` frontier wraparound (`internal/rootpublication/accepted_prefix.go`, PR `#301`):** `AcceptedTicket.BeginInstall` wrapped `V + 1` / `C + 1` at `math.MaxUint64`. Fixed and locked in by `TestAcceptedPrefixSequenceExhaustionAtMaxUint64`.
5. **Unstable tie-break ordering in `internal/powerlossoracle/scenario.go` (PR `#313`):** Parity checking against Lean `CrashProtocol` exposed non-deterministic `sort.Slice` tie ordering that could reverse equal-LSN command WAL frames in `Scenario.Validate`; replaced with deterministic `sort.SliceStable` ordering.

---

## Local Verification & CI / Nightly Cadence

### Local Verification

Run the Lean 4 proof & axiom verifier (requires `elan` / Lean 4 and `python3` on `PATH`):

```sh
./internal/proofs/verify.sh
```

Run the live Lean differential suites, proof contracts, 15-mutant gate, and 29/29 live continuous power-loss witnesses locally:

```sh
export TREEDB_LEAN_ORACLE="$PWD/internal/proofs/.lake/build/bin/treedb-lean-oracle"
export TREEDB_REQUIRE_LEAN_ORACLE=1
go test -trimpath -race -count=1 -v ./internal/proofs/...
go test -trimpath -race -count=1 -v ./engine/db -run '^Test(ClassifyCommandWALV2|StoreIDAndCapsuleLean|SnapshotPinsLean)'
go test -trimpath -race -count=1 -v ./engine/kv -run '^TestBgStorageMaintainLean'
go test -trimpath -race -count=1 -v ./internal/rootpublication
go test -trimpath -race -count=1 -v ./internal/pager -run '^TestSwizzleLean'
go test -trimpath -race -count=1 -v ./internal/tree -run '^TestSwizzleLean'
go test -trimpath -race -count=1 -v ./internal/freelist -run '^TestSnapshotRetentionLean'
(
  PL_EVIDENCE="$(mktemp -d)"
  trap 'rm -rf "$PL_EVIDENCE"' EXIT
  CGO_ENABLED=0 go run -trimpath ./internal/cmd/power_loss_certify -continuous -subset all -keep-evidence -out "$PL_EVIDENCE"
  TREEDB_POWERLOSS_EVIDENCE_ROOT="$PL_EVIDENCE" go test -trimpath -race -count=1 -v ./internal/powerlossoracle -run '^Test(LeanCrashOracle|PowerLossContinuousWitnessesMatchLean)'
)
```

Run zero-Lean golden-vector fallback verification (requires only Go, zero skips):

```sh
unset TREEDB_REQUIRE_LEAN_ORACLE
TREEDB_LEAN_ORACLE=/nonexistent/path CGO_ENABLED=0 go test -trimpath -short -count=1 ./internal/crc ./internal/rootpublication ./internal/powerlossoracle ./internal/proofs/...
TREEDB_LEAN_ORACLE=/nonexistent/path CGO_ENABLED=0 go test -trimpath -short -count=1 ./engine/kv -run '^TestBgStorageMaintainLean'
```

### Continuous Enforcement

- **Blocking PR CI (`.github/workflows/ci.yml`):**
  - `lean-proofs` job (`ubuntu-latest`, `timeout-minutes: 25`): builds and audits all 74 Lean theorems (`./internal/proofs/verify.sh`), then runs ALL 8 Go packages (including `./engine/kv -run '^TestBgStorageMaintainLean'`) with `-race` against live `treedb-lean-oracle` (`TREEDB_REQUIRE_LEAN_ORACLE=1`), including `TestProofContracts`, `TestMutationSuiteKillsAll13Defects` (15/15), `TestMutationGateDetectsUncaughtMutant`, and live 29/29 continuous modeled power-loss witnesses cross-checked against Lean `CrashProtocol`.
  - `vet-guards-and-wasm` job (`CGO_ENABLED=0`): runs fast continuous power-loss smoke (`power_loss_certify -continuous -subset smoke`, zero skips) and zero-Lean golden verification across `./internal/crc`, `./internal/rootpublication`, `./internal/powerlossoracle`, `./internal/proofs/...`, and `./engine/kv -run '^TestBgStorageMaintainLean'`.
- **Daily Scheduled Nightly & Manual Dispatch (`.github/workflows/formal-and-durability-nightly.yml`, `cron: "17 6 * * *"` + `workflow_dispatch`):**
  - Runs `./internal/proofs/verify.sh`, deep `TREEDB_LEAN_DEEP=1` Lean-vs-Go differential fuzzing (`~78k+` randomized/exhaustive inputs across all 8 theorem-bearing domains / 9 contract domains / 8 Go packages — 50k WAL v2 cases, 10k COW traces (up to 400k ops), 10k pager swizzle traces, 1k tree swizzle traces, 2k compaction-liveness traces, 4.5k Twig-Log frontier checks, plus CRC basis/4-way, capsule/StoreID exhaustive, and crash-protocol parity), `TestProofContracts`, dedicated `15/15` adversarial mutation gate (`-race`), 29/29 continuous modeled power-loss witnesses + live Lean `CrashProtocol` cross-check, `internal/storagefuzz` crash/truncation suite, and bounded native fuzzing (`FuzzStorageKV` 45s + `FuzzStorageCollections` 30s), publishing a Markdown **Formal & Durability Verification Scorecard** to `$GITHUB_STEP_SUMMARY` (tracking `power_loss_certify` and live Lean `CrashProtocol` cross-check outcomes independently with dynamic `cases_total`, and creating zero GitHub Releases).

---

## Assumptions & Claim Boundary

Honest engineering requires stating precisely what is formally proved, what is continuously tested, and what remains outside the model:

### 1. Formally Proved (Machine-Checked in Lean 4)
- **Protocol & algebraic invariants:** Exact mathematical properties of the 8 theorem-bearing abstract models (`CapsuleStoreID`, `CommandWAL`, `COWFrontiers`, `CRC`, `Contracts`, `CrashProtocol`, `CompactionLiveness`, `TwigFrontiers`) — 74 exported user theorems, 0 `sorry`, 0 `admit`, 0 custom axioms (only Lean 4 standard core axioms `propext`, `Classical.choice`, `Quot.sound`).
- **Audit integrity:** Both the source scanner across all **11** Lean files (`TreedbProofs.lean`, `OracleMain.lean`, and all 9 submodules under `TreedbProofs/`, stripping comments, strings, Lean `Char` literals `'"'`, and raw strings `r#"..."#`) and Lean's elaborated `Environment` audit (`cinfo.isUnsafe`, `Compiler.getImplementedBy?`, `getExternAttrData?` across all `TreedbProofs.*` + `OracleMain` constants, `min_theorems=61`, 74 exported user theorems) reject `sorry`, `admit`, `axiom`, `unsafe`, `implemented_by`, and `extern` (`0 unsafe/implemented_by/extern declarations`), guarded by **2 positive controls + 9 automated negative controls (22 negative sub-checks; 24 checks total)** in `verify.sh`.

### 2. Continuously Checked Against Production Go (Every Non-Draft PR & Nightly)
- **Live Lean-vs-Go behavioral conformance:** Differential testing executes production Go code and live `treedb-lean-oracle` side-by-side across all 8 theorem-bearing domains (9 contract domains) and 8 packages, with exhaustive boundary matrices, randomized multi-step trace fuzzing (`TREEDB_LEAN_DEEP=1` nightly), and committed golden vectors verified in both live-Lean and zero-Lean modes.
- **Drift & mutation resistance:** `TestProofContracts` checks in all modes that every listed Go AST symbol and runnable Go `Test*` signature exists, every contract `domain` is unique, and every `TreedbProofs/*.lean` submodule is covered by a contract, and whenever a discoverable `lake` toolchain and built Lean artifacts are present (failing closed with `TREEDB_REQUIRE_LEAN_ORACLE=1` in live Lean CI and nightly), also enforces Lean exported-theorem reverse completeness and `#print axioms` output presence (while `verify.sh` enforces the disallowed-axiom allowlist); `TestMutationSuiteKillsAll13Defects` (15 mandatory domain defects + 7 companion sub-defects) + 3 meta-controls (including `TestMutationGateDetectsUncaughtMutant`) verify that the Lean oracle and differential comparators deterministically detect all injected defect classes, complementing the live package-level differential and white-box mutation suites that test production Go implementations directly.
- **Modeled crash & fault-injection durability:** 29/29 continuous modeled power-loss witnesses (stable/dirty writeback cuts, torn meta, dependency sync fences, reopen verification) cross-checked against Lean `CrashProtocol`, plus nightly `internal/storagefuzz` and bounded native Go fuzzing (`FuzzStorageKV`, `FuzzStorageCollections`).

### 3. Explicitly Outside the Formal Model (Trusted Computing Base)
- **Go toolchain & runtime:** Go compiler (`gc`), standard library, runtime scheduler, memory model, garbage collector, and race detector are trusted.
- **OS, filesystem & storage hardware:** Linux/macOS/Windows kernel syscalls, VFS/page-cache semantics, directory/file `fsync` durability guarantees, NVMe/SSD controller firmware, power-loss capacitors, and hardware RAM/CPU/ECC integrity are outside the Lean model (power-loss tests validate modeled filesystem writeback cuts, not physical AC power pulls on bare metal).
- **No Level-5 whole-implementation refinement:** We do **not** claim a machine-checked end-to-end refinement proof from Go source/machine code to the Lean specification. Conformance between the Lean protocol models and Go implementation is established through continuous live differential testing, AST proof contracts, and the 15-mutant adversarial gate rather than a verified Go-to-Lean compiler/extractor.
