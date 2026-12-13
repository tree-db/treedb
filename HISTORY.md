# History & Provenance

`tree-db/treedb` (`module treedb.dev`) was extracted cleanly from the historical R&D monorepo [`snissn/gomap`](https://github.com/snissn/gomap) at commit `694784b6dd66ca3a18247cdc26b68fb65dbd0aed` (`2026-12-13`).

## What Changed at Extraction (`v0.1.0`)

- **Canonical Go module:** Promoted `github.com/snissn/gomap/TreeDB` to `module treedb.dev` at repository root with `0` `replace` directives, `0` CGO dependencies, and `0` cross-engine benchmark comparators.
- **Public CLI promotion:** Promoted `TreeDB/cmd/treemap` (pure TreeDB + stdlib) to `cmd/treedb` alongside `cmd/treedb-{native-server,pgwire,document-service,cluster-server,schema-advisor}`, moving internal engineering/certification tools under `internal/cmd/`.
- **Clean ecosystem split:**
  - Cross-engine comparative benchmarks & profilers moved to [`tree-db/treedb-bench`](https://github.com/tree-db/treedb-bench).
  - Heavy/CGO/non-Go connectors (`postgres-fdw`, `geth-ethdb`, `python`) moved to [`tree-db/treedb-integrations`](https://github.com/tree-db/treedb-integrations).
  - Patched pure-Go dependencies published under `github.com/tree-db/{raft,raft-boltdb,minlz,compress,go-crc32-asm}` without `replace` directives.
- **API note (`ZSTDEncoderLevel`):** `type ZSTDEncoderLevel = zstd.EncoderLevel` now aliases `github.com/tree-db/compress/zstd.EncoderLevel`. Callers should prefer the exported `treedb.ZSTDLevel*` constants.
