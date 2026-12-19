# TreeDB Repository Guide (`tree-db/treedb`)

`tree-db/treedb` (`module treedb.dev`) is the standalone, 100% pure-Go (`CGO_ENABLED=0`), MIT-licensed TreeDB database engine.

Use the [release runbook](docs/release-runbook.md) for candidate qualification, publication and downstream recovery.

## Project Status (Pre-Alpha)

- TreeDB is **Pre-Alpha (`v0.1.x`)**. On-disk formats and public APIs may change without binary backward-compatibility guarantees.
- For logical collection migrations between versions, use `treedb collections-export-jsonl` and `treedb collections-import-jsonl` (see [docs/guides/jsonl-migration.md](docs/guides/jsonl-migration.md)).

## Architecture & Storage Model

- **WAL (journal):** Redo log for durability/recovery (can be disabled in cached mode). Decoupled from the value log.
- **Value log (vlog):** Persistent append-only storage for large values referenced by `ValuePtr` pointers in the B-tree index, managed via reachability GC and rewrite/compaction.
- **Index (B-Tree):** Copy-on-write paged index storing inline values or value-log pointers.
- See [docs/architecture.md](docs/architecture.md) for the subsystem overview.

## Repository Boundaries (Enforced by `internal/repoguards`)

- `go.mod` must remain `module treedb.dev` with **zero** `replace` directives, **zero** `github.com/snissn/*` dependencies (`TestGoModAndArtifactHygiene`), and **zero** legacy consensus / MPL-2.0 / BoltDB dependencies (`TestNoLegacyConsensusOrMPLDependencies`). `treedb.dev/replication` may import ONLY Go stdlib, `treedb.dev`, and `treedb.dev/objstore` (`TestReplicationImportFirewall`), and lightweight KV/`readonly` packages must not transitively import the Mongo driver (`TestLightweightLayerDependencies`).
- Keep `/` clean (`TestRootDirectoryLayout`, `TestRootFacadeExportsMatchEngineKV`): exact 2 root `.go` files (`doc.go`, `treedb.go` 1:1 facade over `engine/kv`) and 12 top-level semantic directories (`cmd/`, `collections/`, `docs/`, `engine/`, `examples/`, `internal/`, `objstore/`, `protocol/`, `query/`, `readonly/`, `replication/`, `sql/`). Place KV engine implementation and tests in `engine/kv/`, storage internals in `internal/`, and wire servers in `protocol/`.
- Keep `tree-db/treedb` ultra-lean to clone: cross-engine benchmark harnesses, comparative methodologies, and performance reports belong in [`tree-db/treedb-bench`](https://github.com/tree-db/treedb-bench); CGO/non-Go connectors belong in [`tree-db/treedb-integrations`](https://github.com/tree-db/treedb-integrations).
- `TestGoModAndArtifactHygiene` enforces banned benchmark/report directories (`benchmarks/`, `docs/benchmarks/`, `docs/performance/`, `docs/evidence/`, `docs/reports/`, `artifacts/`, `testdata/benchmarks/`), bulky artifact extensions outside `testdata/`, per-file size caps (`<= 128 KiB` in `testdata/`, `<= 512 KiB` for non-`.go` files), and the `<= 384 KiB` `docs/` budget.

## Verification

```sh
umask 0022
CGO_ENABLED=0 go vet ./...
CGO_ENABLED=0 go test -v ./internal/repoguards
CGO_ENABLED=0 go test -short ./...
GOOS=js GOARCH=wasm go build ./readonly
GOOS=wasip1 GOARCH=wasm go build -o /dev/null ./examples/treedb_wasi
```
