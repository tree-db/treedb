# TreeDB PostgreSQL Wire Protocol v3 Quickstart

`protocol/pgwire` and `cmd/treedb-pgwire` provide a pure-Go (`CGO_ENABLED=0`,
zero new external dependencies) PostgreSQL Wire Protocol v3 server backed
directly by `sql` and `collections`. Standard PostgreSQL clients
such as `psql`, `libpq`, Python `psycopg`/`pg_support.py`, and Go `pgx` can
connect directly to TreeDB over TCP or Unix domain sockets without running a
separate PostgreSQL process.

TreeDB is **pre-alpha**. Protocol coverage, SQL dialect support, and CLI flags
may evolve without backward-compatibility guarantees.

## Building & Running `treedb-pgwire`

```sh
CGO_ENABLED=0 go build -trimpath -o ./bin/treedb-pgwire ./cmd/treedb-pgwire

./bin/treedb-pgwire \
  -dir /tmp/treedb-pgwire-data \
  -network tcp \
  -addr 127.0.0.1:5432 \
  -durability durable \
  -format template-v1 \
  -default-engine row
```

When ready, `treedb-pgwire` prints the bound listen address (for example
`127.0.0.1:5432` or the resolved ephemeral port when `-addr 127.0.0.1:0` is
passed) to `stdout` and shuts down cleanly on `SIGINT` or `SIGTERM`.

### CLI Flags

| Flag | Default | Description |
| --- | --- | --- |
| `-dir` | `./treedb-pgwire-data` | TreeDB data directory |
| `-network` | `tcp` | Listen network: `tcp` or `unix` |
| `-addr` | `127.0.0.1:5432` | Listen address (`host:port` for `tcp`, socket path for `unix`) |
| `-durability` | `durable` | Durability profile: `durable` (synchronous fsync-on-commit without Command WAL, supporting row/document tables and `CREATE INDEX`/`DROP INDEX`), `command-wal-durable` (`ProfileCommandWALDurable`, required for `column` engine tables), `relaxed` (`DurabilityWALOnRelaxed`), or `fast` (benchmark-only `ProfileNoWALFast` / compatibility alias `ProfileFast`) |
| `-format` | `template-v1` | Default document format for auto-created document tables: `template-v1`, `json`, or `bson` |
| `-default-engine` | `document` | Default `CREATE TABLE` storage engine when `ENGINE = ...` is omitted: `document`, `row`, `column` (requires `-durability command-wal-durable`), `hybrid`, or `vector` |
| `-max-frame-bytes` | `67108864` (64 MiB) | Maximum incoming PG wire frame length guard |

## Connecting with `psql`

```sh
psql "host=127.0.0.1 port=5432 dbname=treedb sslmode=disable"
```

Example session with `-default-engine row`:

```sql
CREATE TABLE items (
    id bigint NOT NULL PRIMARY KEY,
    bucket bigint NOT NULL,
    payload bytea NOT NULL
);

CREATE INDEX items_bucket_id ON items (bucket, id);

INSERT INTO items (id, bucket, payload) VALUES (1, 1, 'aGVsbG8=');
SELECT id, bucket, payload FROM items WHERE id = 1;
SHOW TABLES;
```

## Joining typed arrays

```sh
psql "host=127.0.0.1 port=5432 dbname=treedb sslmode=disable" -X -Atc \
  "SELECT array_to_string('{1,NULL,2}'::pg_catalog._int4, ',', 'x')"
```

The query returns `1,x,2`. `array_to_string` accepts text, integer, boolean,
and bytea elements, including persisted row-table arrays and text-format
parameters cast to an array type. Multidimensional arrays are joined in
row-major order. An omitted or NULL third argument skips NULL elements. Use a
typed array NULL for a NULL first argument. A NULL array or delimiter returns
NULL, and an empty array returns an empty string. The three-argument form still
evaluates its arguments when the delimiter is NULL.

Arrays can have up to six matching dimensions. Typed array casts use a 10 MiB
input and decoded-byte limit and a one-million-element limit. Join results are
limited to 10 MiB. Malformed literals and invalid integer elements return
`22P02`, out-of-range integers return `22003`, and ragged array constructors
return `2202E`. Untyped string elements in a bare constructor adopt the
compatible typed elements' common type. Direct columns retain their scalar type
through derived-table and CTE projections and grouping. For integer
addition, subtraction, multiplication and remainder with known input types, the
constructor uses the operator's integer width, including inside comparisons.
Known non-text delimiters or markers return `42883` even when the row value is
NULL. A scalar `COALESCE` with resolvable arguments contributes their
common type. Each nested constructor resolves its own type. An explicit
array cast supplies the scalar target for all nested elements while still
checking the original integer width of each operator.
Use explicit element casts for expressions whose result type the constructor
cannot infer. Shifts and division retain TreeDB's ordinary operator behavior.
Incompatible element types return `42804` or `42846`. Explicit lower-bound
syntax, binary array binds, and other element representations such as floats
are outside this support.

## Embedding `protocol/pgwire` in Go

```go
package main

import (
	"log"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/protocol/pgwire"
)

func main() {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, "/tmp/treedb-pgwire")
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		log.Fatal(err)
	}
	defer cleanup()

	mgr := collections.NewCollectionManager(backend)
	defer mgr.Close()

	srv := pgwire.New(mgr, pgwire.Config{
		DefaultEngine: "row",
		DefaultFormat: collections.DocumentFormatTemplateV1,
	})
	defer srv.Close()

	if err := srv.ListenAndServe("tcp", "127.0.0.1:5432"); err != nil {
		log.Fatal(err)
	}
}
```

## Supported Protocol Features

- **Connection lifecycle**: TCP and Unix domain sockets (safe stale-socket
  cleanup), `SSLRequest` (`'N'` decline), `GSSENCRequest` (`'N'` decline),
  `CancelRequest` (cancels the active query context for matching `(pid, secret)`),
  `StartupMessage` v3.0, `AuthenticationOk`, `ParameterStatus`, `BackendKeyData`,
  `ReadyForQuery`, and `Terminate` (`'X'`).
- **Simple Query (`'Q'`)**: DDL (`CREATE TABLE`, `DROP TABLE`, `CREATE INDEX`,
  `SHOW TABLES`), DML (`INSERT`, `UPDATE`, `DELETE`), `SELECT`, `EXPLAIN`,
  transaction control (`BEGIN`, `COMMIT`, `ROLLBACK`), and session compatibility
  commands (`SET`, `SHOW`, `RESET`, `DISCARD`, `DEALLOCATE`, empty query).
- **Extended Query (`'P'`, `'B'`, `'D'`, `'E'`, `'C'`, `'S'`, `'H'`)**: named and
  unnamed prepared statements and portals, `$1`/`$2` parameters, `Describe('S')`
  and `Describe('P')`, text (`0`) and binary (`1`) parameter and result codecs
  for `int8` (OID 20), `int4` (OID 23), `float8` (OID 701), `bool` (OID 16),
  `text` (OID 25), `bytea` (OID 17), and `json` (OID 114).
- **Transaction state machine (`'I'` / `'T'` / `'E'`)**: tracks idle, active,
  and failed transaction states, rejects commands in `'E'` with SQLSTATE `25P02`
  until `ROLLBACK` (or `COMMIT`, which rolls back with `ROLLBACK` tag), and skips
  subsequent Extended Query messages until `Sync` (`'S'`) after an error.
- **Bulk `COPY ... FROM STDIN`**: supports `FORMAT binary` (`PGCOPY\n\377\r\n\0`
  compatible with `libpq` `PQputCopyData`) and `FORMAT text` (tab-delimited with
  `\N` NULLs), with clean abort on `CopyFail` (`'f'`).
- **Streaming NDJSON `COPY ... FROM STDIN (FORMAT json | ndjson | jsonl)`**:
  streams newline-delimited JSON objects directly into `Collection.InsertBatch`
  in bounded batches (`BATCH_SIZE`, default `256000`, capped at `64 MiB` per
  batch) with `ON_ERROR stop` (default) or `ON_ERROR ignore`. Unlike classic
  transactional `FORMAT binary`/`text`, `FORMAT json` cannot run inside an
  explicit or implicit transaction block and commits each full batch as it
  streams so multi-billion-row loads run in bounded RAM. If a later batch or
  line fails (`ON_ERROR stop`, `CopyFail`, transport error, or collection
  replacement), earlier committed batches remain visible and the error message
  reports `(committed N rows in earlier batches)` so clients can reconcile the
  accepted prefix.

## Transaction isolation

pgwire defaults to `READ COMMITTED`. Each statement sees newly committed rows.
TreeDB Embedded SQL keeps its repeatable-read default. Use
`BEGIN ISOLATION LEVEL REPEATABLE READ` for a stable snapshot or request
`SERIALIZABLE` explicitly. `READ UNCOMMITTED` has read-committed visibility.

Use `SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE`
or `SET default_transaction_isolation = 'serializable'` to change subsequent
transactions. `RESET default_transaction_isolation` restores the pgwire default.
`SHOW transaction_isolation` reports the current level. Change it with
`SET TRANSACTION` before the first query. `AND CHAIN` keeps that level.
`SAVEPOINT`, `ROLLBACK TO SAVEPOINT` and `RELEASE SAVEPOINT` are supported.
Rolling back to a savepoint also restores the previous isolation default.
Session defaults remain provisional until the simple Query succeeds, the
extended cycle reaches Sync, or the client commits. A simple Query sent
before Sync finishes the pending cycle. An error discards pending changes,
including a SET issued before the first write. An internal storage retry
keeps the setting until the cycle ends. Outside a transaction, `DISCARD ALL` restores
the read-committed default for the next borrower of the connection.

## Prepared primary-key ranges

An eligible prepared SELECT can stream rows directly when Execute has
`maxRows = 0`, the connection uses the default search path and there is
no explicit or implicit transaction. A suspended portal uses the ordinary
cursor path. The server checks the projected columns before emitting rows.
On an encoding, cancellation or write error it stops that stream. A client
may have received a prefix. The server never reruns a partially emitted
range through another plan. A transport failure ends the connection.

The encoder batches complete DataRow frames and flushes at 24 KiB. A
single row can exceed that size. After flushing, the connection discards
scratch buffers larger than 1 MiB. The SQL reader reuses one value slice
sized to the projected column count for the duration of the scan.

Run from the repository root on the assigned benchmark host.

```sh
go test ./protocol/pgwire -run 'TestPGWire(Range|_ExtendedBinaryPointAndRange)' -count=1
go test ./protocol/pgwire -run '^$' -bench '^BenchmarkPGWire_Secondary$/Binary/(RangeGuard|Range128|PointGuard|Covered|Payload)/Clients' -benchtime 22000x -benchmem -count=6
```

Use identical benchmark sources for both builds. The binary client reads
frames into reusable storage. Allocations include client and server work.
RangeGuard reads eight rows and Range128 reads 128 rows. Compare the
one-client and four-client distributions separately.

## Fail-Closed Boundaries & Non-Goals

- **No client authentication or transport encryption**: the server does not
  authenticate clients — it replies `AuthenticationOk` to `StartupMessage`
  without checking credentials, and declines `SSLRequest`/`GSSENCRequest` with
  `'N'`. Anyone who can connect to the listener can issue SQL against the
  configured database. Run `treedb-pgwire` only on a trusted loopback interface
  (`127.0.0.1`), a permission-restricted Unix domain socket directory, or
  behind an authenticated TLS-terminating proxy; **do not expose the listener
  directly to an untrusted network**.
- `COPY ... TO STDOUT` and `FORMAT csv` fail closed with SQLSTATE `0A000`.
- SQL GRANT statements do not provide a client authentication boundary.
- Full `pg_catalog` and `information_schema` emulation is out of scope.
- Incoming frames exceeding `-max-frame-bytes` fail closed with SQLSTATE `08P01`.

## Inspecting ordinary views

Use the active search path or supply a schema-qualified name. The OID
form uses this session's current catalog. Avoid saving OIDs across DDL.

```sql
CREATE VIEW example AS SELECT 1 AS n;
SELECT pg_get_viewdef('example'::text, true);
SELECT pg_get_viewdef(oid) FROM pg_catalog.pg_class
 WHERE relkind = 'v' AND relname = 'example';
```

Both statements return ` SELECT 1 AS n;`. Missing names yield SQLSTATE
`42P01`. NULL, unknown numeric OIDs and ordinary tables yield NULL.
CREATE, CREATE OR REPLACE and DROP VIEW participate in transactions and
savepoints. Both pg_class and pg_get_viewdef see staged tables and views.
COMMIT rejects exchanging a table and view of the same name in one
transaction (0A000). The two kinds use separate publication paths.
New views store a synthetic OID. Replacement preserves it, while dropping
and recreating a view generates a fresh identity. Old records without this
field use the legacy name-based identifier.

The initial formatter supports simple projections, constants, a stored
table with declared columns for `*`, and simple comparison filters.
Pretty mode omits the outer parentheses around a comparison. Formatting
uses the saved search path and respects quoted names containing dots.
New simple views retain the resolved source key, including explicit
`public` references under a nondefault search path. A declared table's
star projection is fixed at creation for reads and updatable view writes.
An unmatched wildcard qualifier raises 42P01. New row schemas retain
declared smallint and integer widths for catalog metadata. Older schemas
fall back to their physical type. ALTER COLUMN TYPE refreshes the declared
width even when the physical storage stays the same. TreeDB permits
a type change on a column referenced by a view and reports the new
type. PostgreSQL 17 rejects that change with 0A000 until the dependent
view is dropped. Transactional UPDATE
and DELETE predicates that read the catalog buffer the scan before
evaluation. Input and output share the query memory limit.
Transactional queries that require
the extended executor reject row locking with 0A000. TreeDB view
execution and catalog metadata also include the implicit `_id` column.
The formatter lists only declared columns for a star. Comparison
operands keep NULL and quoted constants untyped so the other operand
determines their type. The output can differ from PostgreSQL's explicit
casts when TreeDB has discarded the original integer width.
It does not reconstruct a PostgreSQL parse tree or preserve the original
whitespace. Joins, grouping, ordering, complex expressions and OID wrap
widths are outside this subset and return `0A000`. The text plus integer
overload does not exist and returns `42883`.

Run `go test ./protocol/pgwire -run ViewDefinition -count=1` from the
repository root to check the PostgreSQL 17 fixtures and reopen behavior.
