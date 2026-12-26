# TreeDB

[![CI](https://github.com/tree-db/treedb/actions/workflows/ci.yml/badge.svg)](https://github.com/tree-db/treedb/actions/workflows/ci.yml)
[![Formal and Durability Nightly](https://github.com/tree-db/treedb/actions/workflows/formal-and-durability-nightly.yml/badge.svg)](https://github.com/tree-db/treedb/actions/workflows/formal-and-durability-nightly.yml)
[![Go Reference](https://pkg.go.dev/badge/treedb.dev.svg)](https://pkg.go.dev/treedb.dev)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

> **Pre-Alpha Developer Preview (`v0.1.x`):** TreeDB is under active development. On-disk storage formats and public APIs may change between pre-alpha releases without binary backward-compatibility guarantees. For logical collection migrations between versions, use `treedb collections-export-jsonl` and `treedb collections-import-jsonl`.

**TreeDB** (`module treedb.dev`) is a 100% pure-Go (`CGO_ENABLED=0`), MIT-licensed embedded and server database engine unifying key-value storage, document collections, SQL, BM25 full-text search, HNSW/SQ4 vector search, columnar analytics, and HTTP 206 `Range` / S3 object-storage snapshots in one binary.

- **Website & Verification:** [treedb.dev](https://treedb.dev) · [treedb.dev/benchmarks](https://treedb.dev/benchmarks) · [treedb.dev/verification](https://treedb.dev/verification)
- **Cross-Engine Benchmarks:** [`tree-db/treedb-bench`](https://github.com/tree-db/treedb-bench)
- **Integrations (PG17 FDW, go-ethereum, embedded Rust/Python, Python client):** [`tree-db/treedb-integrations`](https://github.com/tree-db/treedb-integrations) ([guide](docs/guides/embedded-bindings.md))
- **AI Agent MCP Server:** [`tree-db/treedb-repo-mcp`](https://github.com/tree-db/treedb-repo-mcp) ([treedb.ai](https://treedb.ai))

## Install

```sh
go get treedb.dev@v0.1.0
```

Install the standalone CLI (`info`, `stats`, `verify`, `checkpoint`, `compact`, `vacuum`, `collections-export-jsonl`, `collections-import-jsonl`):

```sh
go install treedb.dev/cmd/treedb@v0.1.0
```

## Quickstart (Embedded KV)

```go
package main

import (
	"fmt"
	"log"

	treedb "treedb.dev"
)

func main() {
	db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileDurable, "./data"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	if err := db.Set([]byte("hello"), []byte("treedb")); err != nil {
		log.Fatal(err)
	}
	val, err := db.Get([]byte("hello"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(val))
}
```

## Package Architecture

| Package | Purpose |
| --- | --- |
| `treedb.dev` | Public root facade (`Open`, durability profiles `ProfileDurable`/`ProfileFast`/`ProfileWALOnFast`, KV & batch APIs) |
| `treedb.dev/engine/*` | Core KV engine (`engine/kv`, `engine/db`, `engine/caching`, `engine/mvcc`, `engine/batch`, `engine/iterator`, `engine/page`) |
| `treedb.dev/collections` | Document collections (JSON/BSON), secondary indexes, BM25 full-text, HNSW/SQ4 vectors (`collections/vectorpartition`), columnar parts, Parquet ingest |
| `treedb.dev/sql` & `treedb.dev/query` | Pure-Go SQL parser/planner and columnar query IR |
| `treedb.dev/objstore` | S3 / S3 Express / HTTP 206 `Range` immutable snapshot publisher, CAS manifest fencing, rollback-pointer GC, conformance/fault-injection harness & restore |
| `treedb.dev/replication` | Consensus-agnostic `Applier`, watermark/idempotency seam, and snapshot cut export/install hooks |
| `treedb.dev/readonly` | Lightweight read-only engine for browser & WASI WebAssembly (`GOOS=js`, `GOOS=wasip1`) |
| `treedb.dev/protocol/*` | Wire protocol servers & gateways (`protocol/pgwire`, `protocol/nativewire`, `protocol/mongo_gateway`, `protocol/documentservice`) |
| `treedb.dev/cmd/treedb*` | CLI (`cmd/treedb`) and server binaries (`treedb-native-server`, `treedb-pgwire`, `treedb-document-service`, `treedb-schema-advisor`) |

See [`objstore/PROVIDERS.md`](objstore/PROVIDERS.md) for zero-dependency S3-compatible provider setup (Cloudflare R2, AWS S3, S3 Express One Zone, MinIO, GCS XML/HMAC, Latitude.sh). For static **Object-Storage Search** sites (`math.treedb.dev`, `pequalnp.treedb.dev`, `law.treedb.dev`, `treedb.dev`), see [`github.com/tree-db/objsearch`](https://github.com/tree-db/objsearch).

## Storage Maintenance

TreeDB exposes three explicit maintenance verbs with distinct responsibilities:

| Verb | Scope | When to use |
| --- | --- | --- |
| `DB.Checkpoint()` | Durability boundary | Flush buffered memtables and advance the durable root without repacking logs or defragmenting the index. |
| `DB.CompactStorage(ctx, CompactStorageOptions{Mode: CompactStorageFull})` | Full storage cleanup (`value_vlog` + `leaf_vlog` + `index.db`) | Canonical reclamation: rewrites/GCs `value_vlog`, seals active `leaf_vlog` lanes, upgrades hot outer-leaf frames to ZSTD under automatic/ZSTD profiles, GCs dead generations, and vacuums `index.db`. Use `CompactStorageQuick` for bounded passes without sealing active lanes or codec-upgrade repack. |
| `DB.VacuumIndexOnline(ctx)` | Low-level `index.db` B-tree only | Online B-tree defragmentation (`< 1ms` no-op when the published root has not changed since the last vacuum). |

## Formal Verification & Power-Loss Durability

TreeDB's storage, recovery, cache, and checksum protocols are continuously verified against a pinned, zero-dependency Lean 4 model (`leanprover/lean4:v4.22.0-rc2`, no Mathlib). Lean is strictly a verification toolchain and is **never** a Go build or runtime dependency of `treedb.dev`:

- **Lean 4 Protocol Proofs (`internal/proofs/`):** **61 exported user theorems** (**1,308** elaborated theorem constants audited, `0 sorry`, `0 admit`, `0` custom axioms) across 6 domains (`CapsuleStoreID`, `CommandWAL`, `COWFrontiers`, `CRC`, `Contracts`, `CrashProtocol`).
- **Live Differential Testing & 13-Mutant Adversarial Gate:** A persistent NDJSON oracle (`treedb-lean-oracle`) continuously checks production Go code across 7 packages, guarded by AST/Lean proof contracts (`TestProofContracts`) and a consolidated **13-mutant adversarial gate** (+ 5 companion sub-defects and 3 meta-controls) running on every non-draft PR (`-race`, with zero-Lean golden + smoke checks on all PRs including drafts) and daily nightly (`~72k+` deep inputs).
- **Modeled Power-Loss Durability:** **29 continuous modeled power-loss crash witnesses** (`power_loss_certify`) cross-checked against the Lean `CrashProtocol` model, complemented by nightly `internal/storagefuzz` and bounded native Go fuzzing.

See [`docs/verification.md`](docs/verification.md) for the architecture overview, 5 real production/oracle bugs caught, claim & trust boundary, and local reproduction commands; [`internal/proofs/README.md`](internal/proofs/README.md) for the full 61-theorem trust-boundary matrix; [`internal/powerlossoracle/README.md`](internal/powerlossoracle/README.md) for the modeled crash-consistency namespace; and [treedb.dev/verification](https://treedb.dev/verification).

## Build & Test

```sh
CGO_ENABLED=0 go vet ./...
CGO_ENABLED=0 go test ./...
GOOS=js GOARCH=wasm go build ./readonly
```

## License

MIT — see [LICENSE](LICENSE). Historical development lineage from `snissn/gomap` is documented in [HISTORY.md](HISTORY.md).
