# Embedded Bindings (Rust and Python)

TreeDB stays 100% pure Go (`CGO_ENABLED=0`) in `tree-db/treedb`. Non-Go embedded
bindings live in [`tree-db/treedb-integrations`](https://github.com/tree-db/treedb-integrations)
as a three-layer stack:

1. **`cabi/`** — Go 1.26 `-buildmode=c-shared` library implementing `TDB_CABI_V1`
   ([`cabi/ABI.md`](https://github.com/tree-db/treedb-integrations/blob/main/cabi/ABI.md)).
2. **`rust/`** — Safe RAII Rust crate (`treedb-embedded`) over `treedb-sys`.
3. **`python/treedb/`** — DuckDB-style Python bindings (`treedb-embedded`,
   `import treedb`) built with `PyO3` + `maturin` over the Rust crate.

## Embedded vs. Server Mode

| Mode | Entry Point | Runtime |
| --- | --- | --- |
| Embedded Go | `treedb.dev` | Pure Go (`CGO_ENABLED=0`), local directory |
| Embedded Rust | `treedb-embedded` (`rust/treedb/`) | In-process via `cabi/`, local directory |
| Embedded Python | `treedb-embedded` (`import treedb`) | In-process via Rust + `cabi/`, local directory |
| Networked client | `treedb-client` (`python/treedb_client/`) | HTTP / `native-wire-tcp` to a running server |
| MongoDB / pgwire | `protocol/mongo_gateway`, `protocol/pgwire` | Wire-compatible server processes |

## Embedded Rust Quickstart

```rust
use treedb_embedded::{engine_version, Database, SqlParam};

fn main() -> treedb_embedded::Result<()> {
    let db = Database::open("./my_data")?;
    println!("TreeDB engine: {}", engine_version());

    db.set(b"hello", b"treedb")?;
    println!("KV get(hello) = {:?}", db.get(b"hello")?);

    db.execute(
        "CREATE TABLE notes (_id TEXT PRIMARY KEY, body TEXT NOT NULL) ENGINE = row;",
        &[],
    )?;
    db.execute(
        "INSERT INTO notes (_id, body) VALUES ($1, $2)",
        &[SqlParam::String("n1".into()), SqlParam::String("Embedded Rust works".into())],
    )?;
    let res = db.query("SELECT _id, body FROM notes", &[])?;
    println!("SQL rows = {:?}", res.rows);

    db.close()?;
    Ok(())
}
```

## Embedded Python Quickstart

```python
import treedb

with treedb.open(
    "./my_data",
    profile="command_wal_durable",
    sizing="embedded",
) as db:
    db.set(b"hello", b"world")
    assert db.get(b"hello") == b"world"

    col = db.create_collection('{"name":"events"}')
    # Optional bulk ingest (requires existing Parquet/JSONL files):
    # col.ingest_files(["data/*.parquet"], format="auto")

    db.execute("CREATE TABLE notes (_id TEXT PRIMARY KEY, body TEXT NOT NULL) ENGINE = row;")
    db.execute("INSERT INTO notes (_id, body) VALUES ($1, $2)", ["n1", "hello sql"])
    print(db.execute("SELECT _id, body FROM notes").fetchall())
```

## Supported Platforms and Runtime Caveats

- **Pre-Alpha (`v0.1.x`):** On-disk formats and APIs may change between
  pre-alpha releases without binary backward-compatibility guarantees. For
  cross-version logical migrations, use `treedb collections-export-jsonl` and
  `treedb collections-import-jsonl` ([JSONL migration](jsonl-migration.md)).
- **Directory storage:** TreeDB stores a local **directory** (`index.db`, WAL,
  value log) with an exclusive writer lock rather than a single file.
- **Not fork-safe:** Embedding the Go runtime means `os.fork()` (including
  Linux Python `multiprocessing` default `fork`) is unsupported. Use
  `multiprocessing.get_context("spawn")`.
- **`COPY FROM` security:** Disabled by default (`allow_copy_from_file=False`).
  Enabling it requires explicit non-empty `copy_from_roots`.
- **Wheel matrix:** `linux-x86_64` (`manylinux_2_28`), `linux-arm64`
  (`manylinux_2_28`), and `darwin-arm64` (`macos-14`). Windows, musl Linux, and
  `darwin-x86_64` are deferred.

## Benchmarks

Frozen-SHA ClickBench and mixed OLTP benchmarks (`treedb.dev v0.1.25` via `treedb-embedded`, `strict_durable` `command_wal_durable` with `sizing="columnar"`) were run on a 10-core Intel Core Ultra 5 225F Linux NVMe host (30.4 GiB RAM, Python 3.14.4) against DuckDB `2.0.1` (`strict_durable` persistent and `ephemeral` Parquet view), Polars `2.2.0` (`ephemeral` Parquet scan), and SQLite `3.46.1` (`strict_durable`, `WAL/FULL`) with 100% canonical digest parity across all 43 ClickBench queries:

- **10M rows (`cb-10m`):** Compacted TreeDB uses **918.4 MiB** WAL-excluded (`922.4 MiB` total, **46% smaller** than persistent DuckDB's `1.7 GiB`), ingests at **3.4 GiB** peak RSS (`2.5×` less RAM than DuckDB's `8.5 GiB`; load time `13.83s` vs. `9.91s`), executes all 43 warm queries in **0.563s** (**2.93×** faster than persistent DuckDB `1.649s`, **4.52×** faster than Polars `2.546s`; `Q22` `0.026s` vs. `0.060s`), and runs mixed OLTP (`1,000` lookups / `1,000` durable inserts) in **0.021s / 0.188s** (**12.2× / 4.79×** faster than DuckDB `0.260s / 0.900s`).
- **1M rows (`cb-1m`):** TreeDB loads Parquet in **1.57s** (**1.90×** faster than persistent DuckDB `2.97s`, **8.21×** faster than SQLite `12.86s`), compacts to **74.5 MiB** WAL-excluded (`78.5 MiB` total vs. DuckDB `138.3 MiB` and SQLite `615.6 MiB`), and runs all 43 warm queries in **0.158s** (`0.249s` DuckDB, `0.320s` Polars).
- **Trade-offs:** Zero-ETL Parquet engines (Polars, DuckDB `parquet_view`) incur no load/compaction step for one-off file scans, and DuckDB (`0.019s`/`0.073s`) and Polars (`0.018s`/`0.026s`) lead on bulk unaggregated 1M-row Arrow export (`0.084s`/`0.223s` on TreeDB). Under a hard `4 GiB` cgroup v2 cap (`MemorySwapMax=0`), 1M rows pass with default settings (`0.144s`, `1.0 GiB` RSS), while 10M rows require `GOMEMLIMIT=2800MiB` (`0.530s`, `3.5 GiB` RSS) because Go's runtime does not read cgroup memory limits automatically.

See the full scorecard at [treedb.dev/benchmarks#python-embedded](https://treedb.dev/benchmarks#python-embedded) and the reproducible harness and raw artifacts in [`tree-db/treedb-bench/benchmarks/python_embedded`](https://github.com/tree-db/treedb-bench/tree/main/benchmarks/python_embedded).

## Building From Source

See [`tree-db/treedb-integrations`](https://github.com/tree-db/treedb-integrations)
for `cabi/build.sh`, `rust/`, `python/treedb/`, and CI workflows (tracked in
[`tree-db/treedb-integrations#7`](https://github.com/tree-db/treedb-integrations/issues/7)).
