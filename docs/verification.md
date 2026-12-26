# Formal Verification & Power-Loss Durability

TreeDB pairs a pinned, zero-dependency Lean 4 model ([`internal/proofs/`](../internal/proofs/README.md)) with continuous live differential testing, an adversarial mutation gate, and modeled power-loss certification on every non-draft PR (`vet-guards-and-wasm` zero-Lean + power-loss smoke runs on all PRs including drafts) and daily nightly schedule. Lean 4 is strictly a verification toolchain and is **never** a Go build or runtime dependency of `treedb.dev`.

- **Command-WAL V2 Recovery Semantics:** [`recovery.md`](recovery.md)
- **Full Theorem Matrix & Mutation Catalog:** [`internal/proofs/README.md`](../internal/proofs/README.md)
- **Crash-Consistency Namespace Model:** [`internal/powerlossoracle/README.md`](../internal/powerlossoracle/README.md)
- **Web Overview:** [treedb.dev/verification](https://treedb.dev/verification)

## 4-Layer Continuous Verification Pipeline

1. **Lean 4 Protocol Proofs:** Pinned Lake package (`leanprover/lean4:v4.22.0-rc2`, no Mathlib) across **11** Lean files (**9** submodules, **8** theorem-bearing) with **74 exported user theorems** (`0 sorry`, `0 admit`, `0` custom axioms, `0 unsafe/implemented_by/extern`). [`verify.sh`](../internal/proofs/verify.sh) rejects `sorry`, `admit`, `axiom`, `implemented_by`, `extern`, and `unsafe` in both source (stripping comments, strings, `Char` literals `'"'`, and raw strings `r#"..."#`) and Lean's elaborated `Environment` (`cinfo.isUnsafe`, `Compiler.getImplementedBy?`, `getExternAttrData?` across `TreedbProofs.*` + `OracleMain`, `min_theorems=61`), running **2 positive controls + 9 automated negative controls (22 negative sub-checks; 24 checks total)**.
2. **Live NDJSON Differential Testing & Proof Contracts:** Persistent oracle `treedb-lean-oracle` checks production Go across **9** contract domains (**8** theorem-bearing + `oracle_bridge`) / 8 packages on every non-draft PR (`-race`) and nightly (`TREEDB_LEAN_DEEP=1`, `~78k+` inputs). `TestProofContracts` checks listed Go AST symbols, listed `Test*` signatures, unique domains, and reverse `TreedbProofs/*.lean` submodule coverage in all modes, plus reverse exported-theorem completeness and `#print axioms` output-presence checks whenever a discoverable `lake` toolchain and built Lean artifacts are present (set `TREEDB_REQUIRE_LEAN_ORACLE=1` to fail closed; `verify.sh` enforces the disallowed-axiom allowlist), with golden vectors for zero-Lean fallback.
3. **15-Mutant Adversarial Gate:** `TestMutationSuiteKillsAll13Defects` injects **15** mandatory defects (+ **7** companion sub-defects) against live Lean and golden vectors, paired with **3** meta-controls (`TestMutationGateDetectsUncaughtMutant` and contract-guard controls).
4. **29 Modeled Power-Loss Witnesses & Fuzzing:** `power_loss_certify` runs **29** continuous modeled power-loss witnesses cross-checked against Lean `CrashProtocol`, plus nightly `internal/storagefuzz` and bounded native fuzzing (`FuzzStorageKV`, `FuzzStorageCollections`).

## Verified Protocol Domains (74 Theorems)

| Domain | Lean Module | Thms | Core Invariants |
| --- | --- | ---: | --- |
| `capsule_storeid` | [`CapsuleStoreID.lean`](../internal/proofs/TreedbProofs/CapsuleStoreID.lean) | 11 | V6 A/B capsule selection, cleanup refusal, StoreID WAL admission |
| `command_wal` | [`CommandWAL.lean`](../internal/proofs/TreedbProofs/CommandWAL.lean) | 14 | Multi-lane WAL V2 recovery, durable horizon, torn tail, missing RIDs, duplicate/gap rejection |
| `cow_prefix` | [`COWFrontiers.lean`](../internal/proofs/TreedbProofs/COWFrontiers.lean) | 10 | Accepted-prefix frontiers (`S <= W <= C <= V`), active-cut handoff, poisoning, retirement |
| `crc` | [`CRC.lean`](../internal/proofs/TreedbProofs/CRC.lean) | 12 | GF(2) CRC-32 zero-gap, header cancellation, basis squaring, combine algebra |
| `cache_snapshot` | [`Contracts.lean`](../internal/proofs/TreedbProofs/Contracts.lean) | 9 | Dependency fencing, 2-way swizzle epoch/eviction safety, snapshot retention boundary |
| `crash_protocol` | [`CrashProtocol.lean`](../internal/proofs/TreedbProofs/CrashProtocol.lean) | 5 | Crash cuts, `Scenario.Validate` parity, power-loss witness checker |
| `compaction_liveness` | [`CompactionLiveness.lean`](../internal/proofs/TreedbProofs/CompactionLiveness.lean) | 6 | Background compaction anti-starvation, stale-audit fallback, backlog-deferral ceiling, backoff reset |
| `twig_frontiers` | [`TwigFrontiers.lean`](../internal/proofs/TreedbProofs/TwigFrontiers.lean) | 7 | Height-1 Twig-Log 4-run shadow precedence, tombstone annihilation, tiered folding, `FindChildRange`, drain equivalence, walker reachability |

[`OracleJSON.lean`](../internal/proofs/TreedbProofs/OracleJSON.lean) provides NDJSON transport. See [`internal/proofs/README.md`](../internal/proofs/README.md) for theorem names, AST-checked Go symbols, and the mutation catalog.

## Genuine Bugs Found & Fixed

Live Lean-to-Go verification caught 5 real defects:

1. `engine/db/command_wal_v2_recovery.go` ([`#300`](https://github.com/tree-db/treedb/pull/300)): `uint64` `expected` wraparound at `math.MaxUint64`.
2. `internal/rootpublication/accepted_prefix.go` ([`#301`](https://github.com/tree-db/treedb/pull/301)): zero-nonce / inactive `AcceptedCut` matched `activeCut == 0` and could trigger spurious `drainSealedAccepted()`.
3. `internal/rootpublication/accepted_prefix.go` ([`#301`](https://github.com/tree-db/treedb/pull/301)): `AcceptedCut.Range` skipped active-cut validation when `cut.start >= cut.count`, accepting abandoned empty cuts.
4. `internal/rootpublication/accepted_prefix.go` ([`#301`](https://github.com/tree-db/treedb/pull/301)): `AcceptedTicket.BeginInstall` wrapped `V + 1` / `C + 1` at `math.MaxUint64`.
5. `internal/powerlossoracle/scenario.go` ([`#313`](https://github.com/tree-db/treedb/pull/313)): unstable `sort.Slice` could reverse equal-LSN WAL frames (`sort.SliceStable`).

## Claim & Trust Boundary

- **Formally proved in Lean 4:** Invariants of the 8 theorem-bearing protocol models (`74` theorems, `0 sorry`, `0 admit`, only Lean core axioms `propext`, `Classical.choice`, `Quot.sound`).
- **Continuously checked against Go:** Live differential suites across 8 packages, AST/Lean proof contracts (`TestProofContracts`), 15-mutant gate, 29 modeled power-loss witnesses against `CrashProtocol`, and nightly `storagefuzz`/fuzzing.
- **Outside the formal model (TCB):** Go compiler/runtime/stdlib/race detector; OS kernel, `fsync`/page-cache semantics, and SSD/NVMe hardware/firmware. Physical AC power pulls and `dm-flakey` tests are outside the automated boundary; no Level-5 Go-to-Lean compiler/refinement proof is claimed.

## Local Reproduction & CI

```sh
./internal/proofs/verify.sh
CGO_ENABLED=0 go test -trimpath -short -count=1 ./internal/crc ./internal/rootpublication ./internal/powerlossoracle ./internal/proofs/...
TREEDB_LEAN_ORACLE="$PWD/internal/proofs/.lake/build/bin/treedb-lean-oracle" TREEDB_REQUIRE_LEAN_ORACLE=1 go test -trimpath -race -count=1 ./internal/proofs/...
CGO_ENABLED=0 go run -trimpath ./internal/cmd/power_loss_certify -continuous -subset smoke
(
  PL_EVIDENCE="$(mktemp -d)" || exit 1
  trap 'rm -rf "$PL_EVIDENCE"' EXIT
  CGO_ENABLED=0 go run -trimpath ./internal/cmd/power_loss_certify -continuous -subset all -keep-evidence -out "$PL_EVIDENCE" &&
    TREEDB_POWERLOSS_EVIDENCE_ROOT="$PL_EVIDENCE" TREEDB_LEAN_ORACLE="$PWD/internal/proofs/.lake/build/bin/treedb-lean-oracle" TREEDB_REQUIRE_LEAN_ORACLE=1 go test -trimpath -race -count=1 ./internal/powerlossoracle -run '^TestPowerLossContinuousWitnessesMatchLeanCrashOracle$'
)
```

See [`internal/proofs/README.md`](../internal/proofs/README.md) for the complete local reproduction commands across all 7 packages.

- **PR CI:** [`.github/workflows/ci.yml`](../.github/workflows/ci.yml) ([Actions](https://github.com/tree-db/treedb/actions/workflows/ci.yml))
- **Nightly:** [`.github/workflows/formal-and-durability-nightly.yml`](../.github/workflows/formal-and-durability-nightly.yml) ([Actions](https://github.com/tree-db/treedb/actions/workflows/formal-and-durability-nightly.yml))
