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

Reproducible ClickBench (`cb-1m` / `cb-10m`), Arrow export, mixed OLTP, and `4 GiB` cgroup memory-cap benchmarks for `treedb-embedded` (`treedb.dev v0.1.25`) live in [`tree-db/treedb-bench/benchmarks/python_embedded`](https://github.com/tree-db/treedb-bench/tree/main/benchmarks/python_embedded) with full per-engine scorecards and durability labels at [treedb.dev/benchmarks#python-embedded](https://treedb.dev/benchmarks#python-embedded).

Operational guidance from the embedded Python suite:

- **Durability vs. zero-ETL trade-off:** TreeDB ingests and compacts into a crash-durable (`command_wal_durable`, `sizing="columnar"`) local directory for repeated SQL queries and durable mixed OLTP; one-off queries over existing Parquet files avoid load/compaction overhead in ephemeral scanners.
- **Read-only analytical reopen:** Open compacted databases with `read_only=True` for analytical queries and zero-copy `execute_arrow()` streaming.
- **Bounded container memory caps:** Under tight Linux cgroup v2 memory limits (`MemorySwapMax=0`), set `GOMEMLIMIT` below the cgroup ceiling (for example `GOMEMLIMIT=2800MiB` in a `4 GiB` container) because Go's runtime does not read cgroup limits automatically.

## Building From Source

See [`tree-db/treedb-integrations`](https://github.com/tree-db/treedb-integrations)
for `cabi/build.sh`, `rust/`, `python/treedb/`, and CI workflows (tracked in
[`tree-db/treedb-integrations#7`](https://github.com/tree-db/treedb-integrations/issues/7)).
