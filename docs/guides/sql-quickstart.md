# TreeDB Pure-Go SQL Quickstart

`sql` provides a pure-Go (`CGO_ENABLED=0`, zero external SQL dependencies)
analytical, document, and hybrid AI SQL compiler and `database/sql/driver`
backed directly by `query` and `collections`.

TreeDB is **pre-alpha**. Public SQL dialect coverage, `EXPLAIN` output columns,
and collection storage APIs may evolve without backward-compatibility guarantees.

## Opening a Database

### Option 1: Borrow an Existing `CollectionManager`

Use `tdbsql.OpenDB(mgr)` or `tdbsql.NewConnector(mgr)` when your application
already manages the `TreeDB` backend and `*collections.CollectionManager`.
Calling `sql.DB.Close()` does **not** close the borrowed `CollectionManager`.

```go
package main

import (
	"fmt"
	"log"

	treedb "treedb.dev"
	"treedb.dev/collections"
	tdbsql "treedb.dev/sql"
)

func main() {
	opts := treedb.Options{Dir: "/tmp/treedb-sql-demo"}
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		log.Fatal(err)
	}
	defer cleanup()

	mgr := collections.NewCollectionManager(backend)
	defer mgr.Close()

	db := tdbsql.OpenDB(mgr, tdbsql.WithDefaultFormat(collections.DocumentFormatTemplateV1))
	defer db.Close()

	_, err = db.Exec(`INSERT INTO orders (_id, dept, amount, user.country) VALUES
		('o1', 'eng', 120, 'US'),
		('o2', 'eng', 240, 'CA'),
		('o3', 'sales', 80, 'US')`)
	if err != nil {
		log.Fatal(err)
	}

	var dept string
	var cnt, total int64
	err = db.QueryRow(`
		SELECT dept, COUNT(*) AS cnt, SUM(amount) AS total
		FROM orders
		WHERE user.country = ?
		GROUP BY dept
		ORDER BY total DESC
		LIMIT 1`, "US").Scan(&dept, &cnt, &total)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("top dept=%s cnt=%d total=%d\n", dept, cnt, total)
}
```

### Option 2: Standard `database/sql.Open` with a DSN

Import `treedb.dev/sql` for its side effect (`sql.Register("treedb", ...)`).
DSN-opened handles own their underlying `TreeDB` backend and `CollectionManager`,
closing both cleanly when `db.Close()` is called:

```go
import (
	"database/sql"
	_ "treedb.dev/sql"
)

db, err := sql.Open("treedb", "file:///path/to/dir?format=template-v1")
// Supported formats: json (default), template-v1, bson.
// Bare directory paths (e.g. "/path/to/dir") are also accepted.
```

## Supported SQL Features

- **Document & JSON paths**: dotted paths (`user.country`, `"user.country"`),
  JSON-path operators (`doc->'user'->>'country'`), `JSON_EXTRACT(doc, '$.user.country')`,
  `_id`, and `SELECT *` (projects `_id` and JSON `_doc` across `json`, `template-v1`, and `bson`).
- **Predicates & parameters**: `=`, `!=`/`<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`,
  `IN (...)`, `NOT IN (...)`, `IS [NOT] NULL`, `LIKE`, `ILIKE`, `AND`, `OR`, `NOT`,
  with positional `?` and `$1` parameters under SQL 3-valued `NULL` semantics.
- **Aggregates & expressions**: `COUNT(*)`, `COUNT(x)`, `COUNT(DISTINCT x)`,
  `SUM`, `AVG`, `MIN`, `MAX`, arithmetic `+ - * / %`, `COALESCE`, `NULLIF`,
  `LOWER`, `UPPER`, `LENGTH`, `ABS`, `ROUND`, `CAST(x AS INT|BIGINT|FLOAT|DOUBLE|TEXT|BOOL)`,
  and `CASE WHEN ... THEN ... ELSE ... END`.
- **Literal `SELECT` & scalar functions**: `SELECT 1`, `SELECT 1 + 2 AS s`, `SELECT LOWER('ABC')`, `SELECT version()`.
- **Common Table Expressions (CTEs)**: non-recursive `WITH cte1 [(c1, c2)] AS (SELECT ...), cte2 AS (...) SELECT ...` bounded by `MaxMemoryBytes` / `MaxResultBytes`.
- **Subqueries**: derived tables (`FROM (SELECT ...) [AS alias]`), uncorrelated `expr [NOT] IN (SELECT ...)` with SQL 3-valued `NULL` semantics, uncorrelated and basic correlated equality `[NOT] EXISTS (SELECT ... WHERE inner.fk = outer.pk)`, and uncorrelated scalar subqueries (0 rows -> `NULL`, >1 rows -> error).
- **Window functions**: `ROW_NUMBER()`, `RANK()`, `DENSE_RANK()`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, and window aggregates (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`) with `OVER ([PARTITION BY ...] [ORDER BY ...])` using SQL `RANGE` peer-group semantics when `ORDER BY` is present.
- **Array unnest & same-DB joins**: `[CROSS JOIN] UNNEST(path) [AS alias]` and
  `[INNER | LEFT [OUTER] | RIGHT [OUTER] | FULL [OUTER]] JOIN other [AS o] ON a.fk = o._id`.
- **Typed storage & column sidecars**: `GROUP BY` and `ORDER BY ... LIMIT N`
  queries automatically lower onto column sidecars (`RouteColumnSidecar`),
  covering indexes (`RouteCoveringIndex`), or late-materialized Top-N
  (`RouteLateMaterializedTopN`) via `query`.
- **Hybrid AI search**:
  - BM25F text search: `WHERE MATCH(field_or_index, ?)` with `BM25_SCORE()`.
  - Filtered vector ANN: `VECTOR_DISTANCE(field_or_index, ? [, 'cosine'|'l2'|'ip'])`
    accepting `[]float32` parameters directly via `driver.NamedValueChecker`,
    combined with scalar `WHERE` predicates and `ORDER BY ... ASC LIMIT K`.
  - Hybrid RRF fusion: combining `MATCH(...)` and `VECTOR_DISTANCE(...)` in the same query.
- **Table, index, and view DDL**:
  - `CREATE TABLE [IF NOT EXISTS] name [(col type [NOT NULL | NULL] [PRIMARY KEY], ...)] [ENGINE = document|row|column|hybrid|vector] [WITH (...)]`
  - `DROP TABLE [IF EXISTS] name`
  - `TRUNCATE [TABLE] name` (deletes all rows while preserving schema and indexes)
  - `ALTER TABLE name ADD [COLUMN] col type [NULL | NOT NULL]`
  - `CREATE [UNIQUE | TEXT | VECTOR] INDEX [IF NOT EXISTS] idx ON tbl (col [ASC|DESC], ...) [WITH (...)]`
  - `DROP INDEX [IF EXISTS] idx ON tbl`
  - `CREATE [OR REPLACE] VIEW name AS SELECT ...` and `DROP VIEW [IF EXISTS] name` (persisted in reserved `_treedb_sql_views`, hidden from `SHOW TABLES`)
  - `SHOW TABLES` (returns sorted `name`, `engine`, `primary_layout`, `document_format`, `has_column_sidecars`, `index_count`)
- **Multi-statement `;` batches**: `ExecContext` executes `;`-separated DDL, DML, and SQL transaction control statements sequentially (respecting quotes and comments; stops on first error). `QueryContext` accepts a single statement with an optional trailing `;` and rejects multiple statements with `ErrUnsupportedSQL`.
- **Query plan inspection**: `EXPLAIN SELECT ...` returns `engine`, `route`,
  `selected_indexes`, `pushed_predicates`, and `notes`.
- **Format-aware DML**:
  - `INSERT INTO col (_id, doc) VALUES (?, ?)` and multi-row
    `INSERT INTO col (_id, f1, f2, ...) VALUES (...)` matching `json`, `template-v1`, or `bson`.
  - `UPDATE col SET f1 = ?, counter = counter + ?, opt = NULL WHERE ...`:
    routes `template-v1` updates directly through `UpdateTemplateV1Patch` /
    `UpdateTemplateV1PatchBatch` (slotted fast-path splicing), `bson` top-level
    `$set` through `UpdateBSONSet`, and `json` through field patching.
  - `DELETE FROM col WHERE ...`: fast `_id` point delete or query-resolved
    chunked `DeleteBatch`.

When TreeDB projects a top-level field from a BSON document without also
projecting a descendant of that field, it uses the first occurrence of the
key. This matches BSON lookup and single-field index extraction. A first
BSON null counts as a value. Malformed elements encountered during projection
still return an error, and projection may stop once all requested slots are
resolved.

## Indexed BSON lookups through SQL

A unique BSON index on an integer field does not guarantee a point
lookup. For example, compare the following table to one loaded with
the same documents and no index.

```sql
CREATE TABLE indexed_docs (id BIGINT, bucket BIGINT, payload BYTEA)
  ENGINE = document WITH (document_format = 'bson');
CREATE UNIQUE INDEX indexed_docs_id ON indexed_docs (id ASC)
  WITH (value_type='int64');
EXPLAIN SELECT id,bucket,payload FROM indexed_docs WHERE id=42;
EXPLAIN SELECT id,bucket,payload FROM indexed_docs
  WHERE id>=42 AND id<=169 ORDER BY id;
```

At [237a333](https://github.com/tree-db/treedb/commit/237a3332e18903f53c95b11533cc87edba69b399),
both tables used `parallel_projected_scan` with no selected index.
The same held for binary parameters with `$1::bigint` and
`$2::bigint`. A NativeWire document key lookup exercises a different
operation. SQL here tests a field in the document.

The scan can encounter a projection error before it filters out a row.
For example, selecting `id,bucket` for `id=1` can fail if the row with
`id=2` contains a fractional Decimal128 bucket. The scan also enforces
`MaxScanDocs`. Reading only matching index entries would miss both
failures. The regression tests show this difference and check the first
occurrence of a duplicate BSON key.

An indexed implementation would need to prove that top-level types,
ordering and casts agree, account for skipped errors and scan limits,
and preserve row-level security, residual filters and cancellation.
Use the scan when these conditions cannot be established. The test
probe reads candidates and their binary payloads from one collection
read view. The captured values survive a concurrent replacement and
deletion. A new view observes each change. This proves snapshot
consistency for the probe alone.

Run from the repository root on Linux. The tests log the plans. The
benchmarks use 64,000 documents per table with 128-byte payloads. Each
client warms up with 12 reads. The timed visits alternate table order
for three pairs at one and four clients. The row control requests two
rows through a secondary index with command WAL durability. Documents
use the durable profile settings of `treedb-pgwire -bench-tuning`.

```sh
export GOMAXPROCS=2 GOFLAGS=-p=2 GOWORK=off
go test ./query ./protocol/pgwire -count=1 -v -run BSONInt64
go test -c -o /tmp/bson-read.test ./protocol/pgwire
/tmp/bson-read.test -test.run '^$' -test.bench '^BenchmarkPGWire_BSONInt64RowGuard' -test.benchtime 20000x -test.benchmem
/tmp/bson-read.test -test.run '^$' -test.bench '^BenchmarkPGWire_BSONInt64(Point|Range128)$' -test.benchtime 100x -test.benchmem -test.cpuprofile /tmp/bson.cpu -test.memprofile /tmp/bson.heap -test.timeout 20m
go tool pprof -top /tmp/bson-read.test /tmp/bson.cpu
go tool pprof -top -sample_index=alloc_space /tmp/bson-read.test /tmp/bson.heap
```

On a Ryzen 7 9700X with Linux amd64, Go 1.26.0 and two Go workers,
all visits completed without errors or retries. The document figures
are medians of three visits of 100 operations each. With this few reads
the p99 is sensitive to individual requests. The row guard uses one
20,000-operation visit per client count and a different query.

| Read | Clients | Table | Ops/s (min–max) | p50 / p95 / p99 ms | B/op | Allocs/op |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| RowGuard | 1 | row | 40456.0 | 0.022 / 0.035 / 0.057 | 44,024 | 263 |
| RowGuard | 4 | row | 64966.0 | 0.053 / 0.106 / 0.178 | 44,024 | 262 |
| Point | 1 | plain | 76.2 (75.8–76.5) | 12.841 / 15.164 / 18.035 | 1,042,703 | 64,169 |
| Point | 1 | indexed_docs | 75.9 (75.2–76.0) | 12.830 / 16.262 / 17.806 | 1,043,284 | 64,173 |
| Point | 4 | plain | 85.1 (84.7–85.5) | 43.784 / 77.992 / 91.131 | 1,045,747 | 64,170 |
| Point | 4 | indexed_docs | 84.7 (84.1–85.0) | 45.124 / 72.065 / 86.215 | 1,046,493 | 64,175 |
| Range128 | 1 | plain | 62.8 (62.4–62.9) | 15.808 / 19.038 / 20.440 | 1,223,438 | 64,964 |
| Range128 | 1 | indexed_docs | 62.8 (62.7–63.8) | 15.770 / 17.892 / 19.744 | 1,221,866 | 64,968 |
| Range128 | 4 | plain | 72.0 (70.4–72.9) | 54.080 / 89.762 / 100.825 | 1,224,323 | 64,965 |
| Range128 | 4 | indexed_docs | 71.5 (70.9–72.9) | 53.451 / 87.115 / 110.711 | 1,224,914 | 64,970 |

The indexed and plain scans had similar throughput. Across the document
process, including setup and warmup, projected scan workers accounted for
98.08% of sampled CPU time. Splitting field paths in
`query.splitUnnestPath` accounted for 64.94% of sampled allocated bytes
(3,822.56 MiB). The process used 102.24 user and 0.33 system CPU seconds,
with peak RSS 124,656 KiB. The separate row control used 1.24 user and
0.22 system seconds with peak RSS 350,412 KiB. These profiles include
client work and cannot isolate server latency.

## Bounded secondary reads

Prepared pgwire queries and Embedded SQL can read a bounded range from an
ascending two-column index on a row table. The leading column is a non-null
`BIGINT` with an equality predicate. The second column is the non-null,
ordered `BIGINT` primary key. Supply both a lower and an upper bound on the
primary key and order by that key ascending.

```sql
CREATE TABLE items (id BIGINT NOT NULL PRIMARY KEY, bucket BIGINT NOT NULL, payload BYTEA) ENGINE=row;
CREATE INDEX items_bucket_id ON items (bucket, id);
SELECT id, bucket FROM items WHERE bucket = $1 AND id >= $2 AND id < $3 ORDER BY id;
SELECT id, bucket, payload FROM items WHERE bucket = $1 AND id >= $2 AND id < $3 ORDER BY id;
```

The first query reads the two selected columns from the index. The second also
reads the payload from each matching primary row in the same snapshot. The
projection can contain up to 16 plain references to the indexed columns and
`BYTEA` columns. Compatible reads return zero rows for empty bounds. Index
removal, additional predicates or sorting, incompatible types or collations,
row-level security, active transactions, and configured scan or result-size
limits use the existing SQL execution route. The query memory budget limits
buffered rows. The reader releases its snapshot before pgwire sends results to
the client. Cancellation and storage or projection errors stop the read.

From the repository root on a leased Linux host, run the prepared-read
benchmark with the parallelism assigned by the lease. It reports throughput,
p50/p95/p99, and allocations for covered and payload reads plus primary-key
point and range controls, each with one and four clients.

```sh
CGO_ENABLED=0 go test -run '^$' -bench '^BenchmarkPGWire_Secondary$' -benchmem -benchtime 12000x -count=3 ./protocol/pgwire
```

## Transactions (MVCC Snapshot Isolation)

`sql` supports single-node COW MVCC transactions backed by
`CollectionManager.BeginTransaction` via both Go's `database/sql` transaction
API and standalone SQL transaction control statements:

- **`database/sql` API**: `db.Begin()` and `db.BeginTx(ctx, opts)` with
  `LevelDefault` or `LevelSnapshot` (snapshot isolation; `LevelSerializable` and other levels fail closed with `ErrTransactionsUnsupported`).
  Read-only transactions (`ReadOnly: true`) pin a consistent MVCC snapshot and
  reject write/DDL statements with `ErrTransactionsUnsupported`.
- **SQL transaction control**: `BEGIN [TRANSACTION | WORK]`,
  `COMMIT [TRANSACTION | WORK]`, and `ROLLBACK [TRANSACTION | WORK]` on a
  pinned `*sql.Conn` (cannot be mixed with driver-managed `db.Begin()`/`BeginTx`).
- **Semantics**: snapshot isolation across connections, read-your-own-writes
  (RYOW) for point lookups (`WHERE _id = ?`) and scans, atomic all-or-nothing
  `Commit()`, and optimistic write-write conflict detection returning
  `collections.ErrTxnConflict`.
- **Session cleanup**: returning a connection to the pool (`ResetSession`, on
  next pool reuse) or closing a connection automatically aborts any uncommitted
  transaction.

```go
if _, err := db.Exec(`CREATE TABLE accounts (_id TEXT PRIMARY KEY, balance INTEGER)`); err != nil {
	log.Fatal(err)
}
if _, err := db.Exec(`INSERT INTO accounts (_id, balance) VALUES ('a1', 100), ('a2', 50)`); err != nil {
	log.Fatal(err)
}

tx, err := db.Begin()
if err != nil {
	log.Fatal(err)
}
defer tx.Rollback()

if _, err := tx.Exec(`UPDATE accounts SET balance = balance - 25 WHERE _id = 'a1'`); err != nil {
	log.Fatal(err)
}
if _, err := tx.Exec(`UPDATE accounts SET balance = balance + 25 WHERE _id = 'a2'`); err != nil {
	log.Fatal(err)
}
if err := tx.Commit(); err != nil {
	// Check errors.Is(err, collections.ErrTxnConflict) for optimistic conflicts.
	log.Fatal(err)
}
```

## Fail-Closed Dialect & Transaction Boundaries

`sql` fails closed with `ErrUnsupportedSQL` for constructs outside the
embedded analytical/document subset:

- Recursive CTEs (`WITH RECURSIVE ...`)
- Correlated scalar or `IN` subqueries, and non-equality correlated `EXISTS` predicates
- Explicit window frame clauses (`ROWS` / `RANGE` / `GROUPS BETWEEN ...`) and window functions in `WHERE` / `GROUP BY` / `HAVING`
- Unsupported SQL DDL (`ALTER TABLE ... DROP COLUMN`, `DROP INDEX idx` without `ON table`, `SHOW DATABASES`)
- Multi-statement `;` batches in `QueryContext` / `PrepareContext`

- `SAVEPOINT` / `ROLLBACK TO` (fail closed with `ErrUnsupportedSQL`)

Unsupported transaction constructs fail closed with `ErrTransactionsUnsupported`:

- Nested transactions (`BEGIN` inside an active transaction)
- DDL (`CREATE TABLE`, `DROP TABLE`, `TRUNCATE`, `ALTER TABLE`, `CREATE INDEX`, `DROP INDEX`, `CREATE VIEW`, `DROP VIEW`) inside a transaction
- Multi-statement `;` batches inside an active transaction
- Extended `SELECT` constructs (CTEs, subqueries, window functions, `RIGHT`/`FULL` joins, literal `SELECT`, views) inside a transaction
- Unsupported isolation levels (e.g. `sql.LevelReadUncommitted`)
- Mixing SQL `BEGIN`/`COMMIT`/`ROLLBACK` inside a driver-managed `db.Begin()`/`BeginTx`

Autocommit query-wide `UPDATE` and `DELETE` execute as chunked by-ID mutations
(non-atomic across chunks); wrap multi-row mutations in a transaction when
atomic all-or-nothing commit is required.
