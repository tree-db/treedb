# TreeDB Documentation

This directory holds lean, user-facing documentation for `tree-db/treedb` (`module treedb.dev`):

- [`architecture.md`](architecture.md) — Engine architecture overview
- [`recovery.md`](recovery.md) — Command-WAL V2 recovery semantics (durable frontier, relaxed prefix replay, and suffix repair)
- [`verification.md`](verification.md) — Formal verification (Lean 4 proofs), live differential testing, and modeled power-loss durability
- [`guides/`](guides/) — Quickstarts and developer guides (collections, SQL, pgwire, hybrid search, vector search, JSONL migration)

## Benchmarks & Performance Reports

Cross-engine benchmark harnesses, comparative methodologies, and performance reports live in dedicated repositories so `tree-db/treedb` stays ultra-lean to clone:

- **Benchmarks & Performance Docs:** [`tree-db/treedb-bench/docs`](https://github.com/tree-db/treedb-bench/tree/main/docs)
- **Live Scorecards & Reports:** [treedb.dev/benchmarks](https://treedb.dev/benchmarks)

`TestGoModAndArtifactHygiene` in `internal/repoguards` enforces this boundary in CI (banning `benchmarks/`, `docs/benchmarks/`, `docs/performance/`, `docs/evidence/`, `docs/reports/`, `artifacts/`, `testdata/benchmarks/`, bulky report/profile/archive extensions outside `testdata/`, and capping total `docs/` size at `<= 384 KiB`).
