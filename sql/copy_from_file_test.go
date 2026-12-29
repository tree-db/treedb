package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/tree-db/compress/gzip"
	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
)

func ingestFilesOpenSQLDB(t *testing.T, opts ...Option) (*stdsql.DB, *collections.CollectionManager) {
	t.Helper()
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend db: %v", err)
	}
	mgr := collections.NewCollectionManager(db)
	conn := NewConnector(mgr, opts...)
	sqlDB := stdsql.OpenDB(conn)
	t.Cleanup(func() {
		_ = sqlDB.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = db.Close()
	})
	return sqlDB, mgr
}

func ingestFilesWriteGzipSQL(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write([]byte(content)); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestCopyFromFile_FailClosedAndRootTraversalSecurity(t *testing.T) {
	baseDir := t.TempDir()
	allowedDir := filepath.Join(baseDir, "allowed")
	outsideDir := filepath.Join(baseDir, "outside")
	if err := os.MkdirAll(allowedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outsideDir, 0o755); err != nil {
		t.Fatal(err)
	}
	allowedFile := filepath.Join(allowedDir, "ok.ndjson")
	outsideFile := filepath.Join(outsideDir, "secret.ndjson")
	if err := os.WriteFile(allowedFile, []byte(`{"id":1,"name":"alice"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(outsideFile, []byte(`{"id":2,"name":"secret"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	escapeLink := filepath.Join(allowedDir, "escape.ndjson")
	if err := os.Symlink(outsideFile, escapeLink); err != nil {
		t.Skipf("symlink creation unavailable: %v", err)
	}

	// 1. Default Connector (fail-closed) MUST reject COPY FROM file.
	dbDisabled, _ := ingestFilesOpenSQLDB(t)
	if _, err := dbDisabled.Exec(`CREATE TABLE sec_tbl (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := dbDisabled.Exec(fmt.Sprintf(`COPY sec_tbl FROM '%s' (FORMAT ndjson)`, allowedFile)); !errors.Is(err, ErrCopyFromFileDisabled) {
		t.Fatalf("expected ErrCopyFromFileDisabled by default, got: %v", err)
	}

	// 2. Enabled with CopyFromRoots must allow files inside root and reject ../ and symlinks escaping root.
	dbRooted, _ := ingestFilesOpenSQLDB(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{allowedDir}))
	if _, err := dbRooted.Exec(`CREATE TABLE sec_tbl (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}

	// Allowed file succeeds.
	res, err := dbRooted.Exec(fmt.Sprintf(`COPY sec_tbl FROM '%s' (FORMAT ndjson)`, allowedFile))
	if err != nil {
		t.Fatalf("allowed COPY FROM failed: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("allowed COPY RowsAffected=%d, want 1", n)
	}

	// Literal ../ traversal (without filepath.Join cleaning) to existing outside file rejected.
	sep := string(filepath.Separator)
	traversalPath := allowedDir + sep + ".." + sep + "outside" + sep + "secret.ndjson"
	if _, err := dbRooted.Exec(fmt.Sprintf(`COPY sec_tbl FROM '%s' (FORMAT ndjson)`, traversalPath)); !errors.Is(err, ErrCopyFromPathDenied) {
		t.Fatalf("expected ErrCopyFromPathDenied for ../ traversal, got: %v", err)
	}

	// Literal ../ traversal to non-existent file outside root still rejected as ErrCopyFromPathDenied.
	missingTraversal := allowedDir + sep + ".." + sep + "outside" + sep + "does_not_exist.ndjson"
	if _, err := dbRooted.Exec(fmt.Sprintf(`COPY sec_tbl FROM '%s' (FORMAT ndjson)`, missingTraversal)); !errors.Is(err, ErrCopyFromPathDenied) {
		t.Fatalf("expected ErrCopyFromPathDenied for missing ../ traversal, got: %v", err)
	}

	// Literal ../ glob traversal outside root rejected.
	globTraversal := allowedDir + sep + ".." + sep + "outside" + sep + "*.ndjson"
	if _, err := dbRooted.Exec(fmt.Sprintf(`COPY sec_tbl FROM '%s' (FORMAT ndjson)`, globTraversal)); !errors.Is(err, ErrCopyFromPathDenied) {
		t.Fatalf("expected ErrCopyFromPathDenied for glob ../ traversal, got: %v", err)
	}

	// Symlink inside allowedDir pointing outside allowedDir rejected.
	if _, err := dbRooted.Exec(fmt.Sprintf(`COPY sec_tbl FROM '%s' (FORMAT ndjson)`, escapeLink)); !errors.Is(err, ErrCopyFromPathDenied) {
		t.Fatalf("expected ErrCopyFromPathDenied for symlink escape, got: %v", err)
	}
}

func TestCopyFromFile_GlobMultiFormatOnErrorAndWorkerParity(t *testing.T) {
	dataDir := t.TempDir()

	var gzBuf, ndBuf strings.Builder
	for i := 1; i <= 40; i++ {
		fmt.Fprintf(&gzBuf, `{"id":%d,"kind":"gz","score":%d}`+"\n", i, i*10)
	}
	gzBuf.WriteString("not-json-garbage\n")
	for i := 41; i <= 80; i++ {
		fmt.Fprintf(&ndBuf, `{"id":%d,"kind":"nd","score":%d}`+"\n", i, i*10)
	}
	ingestFilesWriteGzipSQL(t, filepath.Join(dataDir, "b1.json.gz"), gzBuf.String())
	if err := os.WriteFile(filepath.Join(dataDir, "b2.ndjson"), []byte(ndBuf.String()), 0o644); err != nil {
		t.Fatal(err)
	}

	var tsvBuf strings.Builder
	for i := 81; i <= 100; i++ {
		fmt.Fprintf(&tsvBuf, "%d\ttsv\t%d\n", i, i*10)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "b3.tsv"), []byte(tsvBuf.String()), 0o644); err != nil {
		t.Fatal(err)
	}

	runLoad := func(workers int) (int64, []string) {
		db, _ := ingestFilesOpenSQLDB(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
		if _, err := db.Exec(`CREATE TABLE items (id INT PRIMARY KEY, kind TEXT, score INT)`); err != nil {
			t.Fatalf("create table: %v", err)
		}

		// ON_ERROR stop on b1.json.gz must fail.
		if _, err := db.Exec(fmt.Sprintf(`COPY items FROM '%s' (FORMAT json, ON_ERROR stop, WORKERS %d)`,
			filepath.Join(dataDir, "b1.json.gz"), workers)); err == nil {
			t.Fatalf("expected ON_ERROR stop failure for workers=%d", workers)
		}

		// Single multi-file glob COPY matching b1.json.gz + b2.ndjson + b3.tsv so Workers=4 runs concurrently.
		rAll, err := db.Exec(fmt.Sprintf(`COPY items FROM '%s' (ON_ERROR ignore, WORKERS %d, BATCH_SIZE 16)`,
			filepath.Join(dataDir, "b*"), workers))
		if err != nil {
			t.Fatalf("copy b* (w=%d): %v", workers, err)
		}
		nAll, _ := rAll.RowsAffected()

		var count int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM items`).Scan(&count); err != nil {
			t.Fatalf("count: %v", err)
		}
		if count != nAll || count != 100 {
			t.Fatalf("workers=%d count=%d (nAll=%d), want 100", workers, count, nAll)
		}

		rows, err := db.QueryContext(context.Background(), `SELECT id, kind, score FROM items ORDER BY id`)
		if err != nil {
			t.Fatalf("select: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var out []string
		for rows.Next() {
			var id, score int
			var kind string
			if err := rows.Scan(&id, &kind, &score); err != nil {
				t.Fatalf("scan: %v", err)
			}
			out = append(out, fmt.Sprintf("%d:%s:%d", id, kind, score))
		}
		return count, out
	}

	c1, rows1 := runLoad(1)
	c4, rows4 := runLoad(4)
	if c1 != c4 || len(rows1) != len(rows4) {
		t.Fatalf("count mismatch w1=%d w4=%d", c1, c4)
	}
	for i := range rows1 {
		if rows1[i] != rows4[i] {
			t.Fatalf("row %d mismatch: w1=%q w4=%q", i, rows1[i], rows4[i])
		}
	}
}

func TestCopyFromFile_RejectsCheckAndForeignKeyConstraints(t *testing.T) {
	dataDir := t.TempDir()
	ndPath := filepath.Join(dataDir, "rows.ndjson")
	if err := os.WriteFile(ndPath, []byte(`{"id":1,"score":-5,"parent_id":999}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	db, _ := ingestFilesOpenSQLDB(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
	if _, err := db.Exec(`CREATE TABLE parents (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("create parents: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE checked_tbl (id INT PRIMARY KEY, score INT CHECK (score > 0))`); err != nil {
		t.Fatalf("create checked_tbl: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE fk_tbl (id INT PRIMARY KEY, parent_id INT REFERENCES parents(id))`); err != nil {
		t.Fatalf("create fk_tbl: %v", err)
	}

	// CHECK-constrained table must fail closed before ingesting any rows.
	if _, err := db.Exec(fmt.Sprintf(`COPY checked_tbl FROM '%s' (FORMAT ndjson)`, ndPath)); err == nil {
		t.Fatal("expected error for COPY FROM file on CHECK-constrained table, got nil")
	} else {
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "0A000" {
			t.Fatalf("expected SQLSTATE 0A000 for CHECK table, got: %v", err)
		}
	}
	var checkedCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM checked_tbl`).Scan(&checkedCount); err != nil {
		t.Fatalf("count checked_tbl: %v", err)
	}
	if checkedCount != 0 {
		t.Fatalf("checked_tbl count=%d, want 0", checkedCount)
	}

	// FOREIGN KEY-constrained table must fail closed before ingesting any rows.
	if _, err := db.Exec(fmt.Sprintf(`COPY fk_tbl FROM '%s' (FORMAT ndjson)`, ndPath)); err == nil {
		t.Fatal("expected error for COPY FROM file on FOREIGN KEY-constrained table, got nil")
	} else {
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "0A000" {
			t.Fatalf("expected SQLSTATE 0A000 for FK table, got: %v", err)
		}
	}
	var fkCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM fk_tbl`).Scan(&fkCount); err != nil {
		t.Fatalf("count fk_tbl: %v", err)
	}
	if fkCount != 0 {
		t.Fatalf("fk_tbl count=%d, want 0", fkCount)
	}
}

func TestCopyFromFile_RejectsPartitionedParentTable(t *testing.T) {
	dataDir := t.TempDir()
	ndPath := filepath.Join(dataDir, "part_rows.ndjson")
	if err := os.WriteFile(ndPath, []byte(`{"id":1,"bucket":10}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	db, _ := ingestFilesOpenSQLDB(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
	if _, err := db.Exec(`CREATE TABLE part_events (id INT PRIMARY KEY, bucket INT) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("create partitioned parent: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE part_events_p1 PARTITION OF part_events FOR VALUES FROM (0) TO (100)`); err != nil {
		t.Fatalf("create partition child: %v", err)
	}

	if _, err := db.Exec(fmt.Sprintf(`COPY part_events FROM '%s' (FORMAT ndjson)`, ndPath)); err == nil {
		t.Fatal("expected error for COPY FROM file on partitioned parent table, got nil")
	} else {
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "0A000" {
			t.Fatalf("expected SQLSTATE 0A000 for partitioned parent table, got: %v", err)
		}
	}

	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM part_events`).Scan(&cnt); err != nil {
		t.Fatalf("count part_events: %v", err)
	}
	if cnt != 0 {
		t.Fatalf("part_events count=%d, want 0", cnt)
	}
}

func TestCopyFromFile_ArrayEnumSerialAndBracketFilenames(t *testing.T) {
	dataDir := t.TempDir()
	bracketFile := filepath.Join(dataDir, "chunk[1].jsonl")
	if err := os.WriteFile(bracketFile, []byte(`{"id":10,"label":"loaded"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	db, _ := ingestFilesOpenSQLDB(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))

	// 1. Typed array column table rejected with SQLSTATE 0A000.
	if _, err := db.Exec(`CREATE TABLE arr_tbl (id INT PRIMARY KEY, tags TEXT[])`); err != nil {
		t.Fatalf("create arr_tbl: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY arr_tbl FROM '%s' (FORMAT jsonl)`, filepath.Join(dataDir, "chunk*.jsonl"))); err == nil {
		t.Fatal("expected error for COPY FROM file on typed array table, got nil")
	} else {
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "0A000" {
			t.Fatalf("expected SQLSTATE 0A000 for array table, got: %v", err)
		}
	}

	// 2. Enum column table rejected with SQLSTATE 0A000.
	if _, err := db.Exec(`CREATE TYPE status_enum AS ENUM ('open', 'closed')`); err != nil {
		t.Fatalf("create enum: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE enum_tbl (id INT PRIMARY KEY, st status_enum)`); err != nil {
		t.Fatalf("create enum_tbl: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY enum_tbl FROM '%s' (FORMAT jsonl)`, filepath.Join(dataDir, "chunk*.jsonl"))); err == nil {
		t.Fatal("expected error for COPY FROM file on enum table, got nil")
	} else {
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "0A000" {
			t.Fatalf("expected SQLSTATE 0A000 for enum table, got: %v", err)
		}
	}

	// 3. SERIAL table + filename containing brackets (`chunk[1].jsonl` matched by `chunk*.jsonl`):
	//    INSERT 1 -> COPY id=10 -> next INSERT must allocate id=11 (no collision!).
	if _, err := db.Exec(`CREATE TABLE ser_tbl (id SERIAL PRIMARY KEY, label TEXT)`); err != nil {
		t.Fatalf("create ser_tbl: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ser_tbl (label) VALUES ('first')`); err != nil {
		t.Fatalf("seed serial insert: %v", err)
	}
	res, err := db.Exec(fmt.Sprintf(`COPY ser_tbl FROM '%s' (FORMAT jsonl)`, filepath.Join(dataDir, "chunk*.jsonl")))
	if err != nil {
		t.Fatalf("COPY ser_tbl from chunk[1].jsonl: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("COPY ser_tbl RowsAffected=%d, want 1", n)
	}
	if _, err := db.Exec(`INSERT INTO ser_tbl (label) VALUES ('after_copy')`); err != nil {
		t.Fatalf("post-COPY SERIAL INSERT failed (counter not invalidated?): %v", err)
	}
	var maxID int64
	if err := db.QueryRow(`SELECT MAX(id) FROM ser_tbl`).Scan(&maxID); err != nil {
		t.Fatalf("select max(id): %v", err)
	}
	if maxID != 11 {
		t.Fatalf("post-COPY SERIAL MAX(id) = %d, want 11", maxID)
	}

	// 4. Filename containing an apostrophe (`O'Brien.jsonl`) escaped as `''` in SQL string literal.
	apostropheFile := filepath.Join(dataDir, "O'Brien.jsonl")
	if err := os.WriteFile(apostropheFile, []byte(`{"id":20,"label":"obrien"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	escapedSQLPath := strings.ReplaceAll(apostropheFile, "'", "''")
	resApos, err := db.Exec(fmt.Sprintf(`COPY ser_tbl FROM '%s' (FORMAT jsonl)`, escapedSQLPath))
	if err != nil {
		t.Fatalf("COPY ser_tbl from O'Brien.jsonl: %v", err)
	}
	if n, _ := resApos.RowsAffected(); n != 1 {
		t.Fatalf("COPY O'Brien.jsonl RowsAffected=%d, want 1", n)
	}

	// 5. Reserved internal SQL catalog collection rejected with SQLSTATE 42501.
	if _, err := db.Exec(`CREATE VIEW sample_v AS SELECT 1 AS x`); err != nil {
		t.Fatalf("create view: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY "%s" FROM '%s' (FORMAT jsonl)`, reservedViewsCollection, escapedSQLPath)); err == nil {
		t.Fatal("expected error for COPY FROM file into reserved SQL catalog collection, got nil")
	} else {
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "42501" {
			t.Fatalf("expected SQLSTATE 42501 for reserved catalog collection, got: %v", err)
		}
	}
}

func TestCopyFromFile_SearchPathMatViewAndTriggerGuards(t *testing.T) {
	dataDir := t.TempDir()
	ndPath := filepath.Join(dataDir, "rows.ndjson")
	if err := os.WriteFile(ndPath, []byte(`{"id":1,"name":"scoped"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	db, _ := ingestFilesOpenSQLDB(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()

	// 1. search_path resolution: CREATE SCHEMA app; SET search_path TO app; COPY unqualified table resolves to app.t.
	if _, err := conn.ExecContext(ctx, `CREATE SCHEMA app`); err != nil {
		t.Fatalf("create schema app: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE app.scoped_tbl (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create app.scoped_tbl: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `SET search_path TO app`); err != nil {
		t.Fatalf("set search_path: %v", err)
	}
	res, err := conn.ExecContext(ctx, fmt.Sprintf(`COPY scoped_tbl FROM '%s' (FORMAT ndjson)`, ndPath))
	if err != nil {
		t.Fatalf("COPY under search_path=app failed: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("COPY under search_path=app RowsAffected=%d, want 1", n)
	}
	var cnt int64
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM app.scoped_tbl`).Scan(&cnt); err != nil {
		t.Fatalf("count app.scoped_tbl: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("app.scoped_tbl count=%d, want 1", cnt)
	}

	// Reset search_path back to public for matview & trigger tests.
	if _, err := conn.ExecContext(ctx, `SET search_path TO public`); err != nil {
		t.Fatalf("reset search_path: %v", err)
	}

	// 2. Materialized view must be rejected with SQLSTATE 0A000.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE mv_src (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create mv_src: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE MATERIALIZED VIEW mv_target AS SELECT id, name FROM mv_src`); err != nil {
		t.Fatalf("create matview: %v", err)
	}
	if _, err := conn.ExecContext(ctx, fmt.Sprintf(`COPY mv_target FROM '%s' (FORMAT ndjson)`, ndPath)); err == nil {
		t.Fatal("expected error for COPY FROM file into materialized view, got nil")
	} else {
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "0A000" {
			t.Fatalf("expected SQLSTATE 0A000 for materialized view, got: %v", err)
		}
	}

	// 3. Table with INSERT trigger must be rejected with SQLSTATE 0A000.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE trig_log (msg TEXT)`); err != nil {
		t.Fatalf("create trig_log: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE trig_tbl (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create trig_tbl: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION log_ins() RETURNS TRIGGER LANGUAGE SQL AS $$ INSERT INTO trig_log (msg) VALUES ('ins') $$`); err != nil {
		t.Fatalf("create trigger function: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER trg_after_ins AFTER INSERT ON trig_tbl FOR EACH STATEMENT EXECUTE FUNCTION log_ins()`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	if _, err := conn.ExecContext(ctx, fmt.Sprintf(`COPY trig_tbl FROM '%s' (FORMAT ndjson)`, ndPath)); err == nil {
		t.Fatal("expected error for COPY FROM file into trigger table, got nil")
	} else {
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "0A000" {
			t.Fatalf("expected SQLSTATE 0A000 for trigger table, got: %v", err)
		}
	}

	// 4. Explicit column list with JSON/NDJSON/JSONL (explicit or auto-detected) must fail closed with 0A000.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE collist_tbl (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create collist_tbl: %v", err)
	}
	for _, stmt := range []string{
		fmt.Sprintf(`COPY collist_tbl (id) FROM '%s' (FORMAT json)`, ndPath),
		fmt.Sprintf(`COPY collist_tbl (id) FROM '%s' (FORMAT ndjson)`, ndPath),
		fmt.Sprintf(`COPY collist_tbl (id) FROM '%s'`, ndPath),
	} {
		if _, err := conn.ExecContext(ctx, stmt); err == nil {
			t.Fatalf("expected error for %q, got nil", stmt)
		} else {
			var stErr *SQLStateError
			if !errors.As(err, &stErr) || stErr.Code != "0A000" {
				t.Fatalf("expected SQLSTATE 0A000 for %q, got: %v", stmt, err)
			}
		}
	}

	// 5. Quoted identifier with escaped double-quotes (`"a""b"` -> `a"b`).
	if _, err := conn.ExecContext(ctx, `CREATE TABLE "a""b" (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("create quoted table: %v", err)
	}
	resQ, err := conn.ExecContext(ctx, fmt.Sprintf(`COPY "a""b" FROM '%s' (FORMAT ndjson)`, ndPath))
	if err != nil {
		t.Fatalf(`COPY "a""b" failed: %v`, err)
	}
	if n, _ := resQ.RowsAffected(); n != 1 {
		t.Fatalf(`COPY "a""b" RowsAffected=%d, want 1`, n)
	}
	var qCnt int64
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM "a""b"`).Scan(&qCnt); err != nil {
		t.Fatalf(`count "a""b": %v`, err)
	}
	if qCnt != 1 {
		t.Fatalf(`"a""b" count=%d, want 1`, qCnt)
	}
}

func TestCopyFromFile_SerialHighwaterPreservedOnCacheMissAndCancel(t *testing.T) {
	dataDir := t.TempDir()
	db, mgr := ingestFilesOpenSQLDB(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))

	if _, err := db.Exec(`CREATE TABLE ser_hw (id SERIAL PRIMARY KEY, label TEXT)`); err != nil {
		t.Fatalf("create ser_hw: %v", err)
	}
	// Seed persisted SERIAL highwater at 10 via normal INSERT + explicit highwater persistence.
	if _, err := db.Exec(`INSERT INTO ser_hw (label) VALUES ('init')`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}
	if err := savePersistedSerialValue(mgr, "ser_hw", "id", 10); err != nil {
		t.Fatalf("savePersistedSerialValue: %v", err)
	}
	// Evict in-memory cache entry to simulate a cold cache miss after restart.
	key := serialSeqKey{dbID: mgr.BackendIdentity(), table: "ser_hw", column: "id"}
	evictSerialSeqEntry(key)

	// COPY a smaller ID (id=3) on a cache miss: persisted highwater (10) MUST be preserved!
	smallPath := filepath.Join(dataDir, "small.ndjson")
	if err := os.WriteFile(smallPath, []byte(`{"id":3,"label":"small"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY ser_hw FROM '%s' (FORMAT ndjson)`, smallPath)); err != nil {
		t.Fatalf("COPY smaller id: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ser_hw (label) VALUES ('after_small')`); err != nil {
		t.Fatalf("insert after small COPY: %v", err)
	}
	var maxID int64
	if err := db.QueryRow(`SELECT MAX(id) FROM ser_hw`).Scan(&maxID); err != nil {
		t.Fatalf("select max(id): %v", err)
	}
	if maxID != 11 {
		t.Fatalf("after cache-miss small COPY, MAX(id) = %d, want 11 (persisted highwater 10 preserved)", maxID)
	}

	// Cancelled ctx during SERIAL reconciliation must still advance highwater past committed id=25.
	col, err := mgr.OpenCollection("ser_hw")
	if err != nil {
		t.Fatalf("OpenCollection(ser_hw): %v", err)
	}
	bigPath := filepath.Join(dataDir, "big.ndjson")
	if err := os.WriteFile(bigPath, []byte(`{"id":25,"label":"big"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := col.IngestFiles(context.Background(), []string{bigPath}, collections.IngestFilesOptions{Format: collections.IngestFilesFormatNDJSON, Workers: 1}); err != nil {
		t.Fatalf("direct IngestFiles(id=25): %v", err)
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	reconcileCopySerialHighwater(canceledCtx, mgr, col, "ser_hw", col.Meta().Options.RowSchema)
	if _, err := db.Exec(`INSERT INTO ser_hw (label) VALUES ('after_cancel_reconcile')`); err != nil {
		t.Fatalf("insert after canceled-ctx reconcile: %v", err)
	}
	if err := db.QueryRow(`SELECT MAX(id) FROM ser_hw`).Scan(&maxID); err != nil {
		t.Fatalf("select max(id) after cancel reconcile: %v", err)
	}
	if maxID != 26 {
		t.Fatalf("after canceled-ctx reconcile, MAX(id) = %d, want 26", maxID)
	}
}

func TestCopyFromFile_ParseCompactOption(t *testing.T) {
	// Default (omitted) must be false.
	spec, err := ParseCopyFromFileStatement(`COPY hits FROM '/tmp/hits.parquet' (FORMAT parquet)`)
	if err != nil {
		t.Fatalf("ParseCopyFromFileStatement(default): %v", err)
	}
	if spec.Compact {
		t.Fatalf("expected default Compact=false")
	}

	// Bare COMPACT and truthy values.
	for _, opt := range []string{"COMPACT", "COMPACT true", "COMPACT t", "COMPACT on", "COMPACT 1", "COMPACT 'TRUE'"} {
		s, err := ParseCopyFromFileStatement(fmt.Sprintf(`COPY hits FROM '/tmp/hits.parquet' (FORMAT parquet, %s)`, opt))
		if err != nil {
			t.Fatalf("ParseCopyFromFileStatement(%s): %v", opt, err)
		}
		if !s.Compact {
			t.Fatalf("option %q: expected Compact=true", opt)
		}
	}

	// Falsy values.
	for _, opt := range []string{"COMPACT false", "COMPACT f", "COMPACT off", "COMPACT 0", "COMPACT 'FALSE'"} {
		s, err := ParseCopyFromFileStatement(fmt.Sprintf(`COPY hits FROM '/tmp/hits.parquet' (FORMAT parquet, %s)`, opt))
		if err != nil {
			t.Fatalf("ParseCopyFromFileStatement(%s): %v", opt, err)
		}
		if s.Compact {
			t.Fatalf("option %q: expected Compact=false", opt)
		}
	}

	// Invalid boolean value returns SQLSTATE 22023.
	for _, bad := range []string{"maybe", "yes", "2"} {
		_, err := ParseCopyFromFileStatement(fmt.Sprintf(`COPY hits FROM '/tmp/hits.parquet' (FORMAT parquet, COMPACT %s)`, bad))
		var stErr *SQLStateError
		if !errors.As(err, &stErr) || stErr.Code != "22023" {
			t.Fatalf("COMPACT %s: expected SQLSTATE 22023, got %v", bad, err)
		}
	}

	// Duplicate COMPACT option returns ErrSyntax.
	if _, err := ParseCopyFromFileStatement(`COPY hits FROM '/tmp/hits.parquet' (COMPACT true, COMPACT false)`); !errors.Is(err, ErrSyntax) {
		t.Fatalf("duplicate COMPACT: expected ErrSyntax, got %v", err)
	}
}

type copyCompactParquetRow struct {
	Grp int64  `parquet:"grp"`
	ID  int64  `parquet:"id"`
	Val int64  `parquet:"val"`
	Tag string `parquet:"tag"`
}

func writeCopyCompactParquet(t *testing.T, path string, groups [][]copyCompactParquetRow) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	w := parquet.NewGenericWriter[copyCompactParquetRow](f)
	for gi, rows := range groups {
		if len(rows) > 0 {
			if _, err := w.Write(rows); err != nil {
				t.Fatalf("write row group %d: %v", gi, err)
			}
			if err := w.Flush(); err != nil {
				t.Fatalf("flush row group %d: %v", gi, err)
			}
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close parquet writer: %v", err)
	}
}

func openColumnSQLDBForCopyTest(t *testing.T, opts ...Option) (*stdsql.DB, *collections.CollectionManager) {
	t.Helper()
	dir := t.TempDir()
	dbOpts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(dbOpts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	conn := NewConnector(mgr, opts...)
	sqlDB := stdsql.OpenDB(conn)
	t.Cleanup(func() {
		_ = sqlDB.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = cleanup()
	})
	return sqlDB, mgr
}

func TestCopyFromFile_CompactParquetAndNoOpCases(t *testing.T) {
	dataDir := t.TempDir()

	// Build a 250-row multi-row-group Parquet file with unsorted grp/id keys.
	const numGroups = 5
	const rowsPerGroup = 50
	const totalRows = numGroups * rowsPerGroup
	groups := make([][]copyCompactParquetRow, numGroups)
	var wantSum int64
	for g := 0; g < numGroups; g++ {
		rows := make([]copyCompactParquetRow, rowsPerGroup)
		for i := 0; i < rowsPerGroup; i++ {
			idx := g*rowsPerGroup + i
			grp := int64((idx*7 + 3) % 10)
			id := int64(totalRows - idx)
			val := int64(idx + 1)
			wantSum += val
			rows[i] = copyCompactParquetRow{
				Grp: grp,
				ID:  id,
				Val: val,
				Tag: fmt.Sprintf("tag_%d", grp),
			}
		}
		groups[g] = rows
	}
	pqPath := filepath.Join(dataDir, "multi_batch.parquet")
	writeCopyCompactParquet(t, pqPath, groups)

	emptyPQPath := filepath.Join(dataDir, "empty.parquet")
	writeCopyCompactParquet(t, emptyPQPath, nil)

	ndPath := filepath.Join(dataDir, "row_data.ndjson")
	if err := os.WriteFile(ndPath, []byte(`{"id":1,"name":"alpha"}`+"\n"+`{"id":2,"name":"beta"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Partial-error multi-file NDJSON: 2 valid 25-row files followed by a 3rd file with a malformed line,
	// so ON_ERROR stop commits 2 L0 parts (50 rows) and fails on the 3rd file without compacting.
	for fileIdx := 1; fileIdx <= 2; fileIdx++ {
		var buf strings.Builder
		for i := 1; i <= 25; i++ {
			id := (fileIdx-1)*25 + i
			fmt.Fprintf(&buf, `{"grp":%d,"id":%d,"val":1,"tag":"ok"}`+"\n", id%5, id)
		}
		if err := os.WriteFile(filepath.Join(dataDir, fmt.Sprintf("partial_err_%d.ndjson", fileIdx)), []byte(buf.String()), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dataDir, "partial_err_3.ndjson"), []byte(`{"grp":1,"id":51,"val":1,"tag":"ok"}`+"\n{not-valid-json\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	db, mgr := openColumnSQLDBForCopyTest(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
	ctx := context.Background()

	// 1. Control table WITHOUT COMPACT leaves multiple L0 parts.
	if _, err := db.Exec(`CREATE TABLE pq_uncompacted (grp BIGINT NOT NULL, id BIGINT NOT NULL, val BIGINT NOT NULL, tag TEXT NOT NULL) ENGINE = column ORDER BY (grp, id)`); err != nil {
		t.Fatalf("create pq_uncompacted: %v", err)
	}
	resUncomp, err := db.Exec(fmt.Sprintf(`COPY pq_uncompacted FROM '%s' (FORMAT parquet, WORKERS 1, BATCH_SIZE 50, COMPACT false)`, pqPath))
	if err != nil {
		t.Fatalf("COPY pq_uncompacted: %v", err)
	}
	if n, _ := resUncomp.RowsAffected(); n != totalRows {
		t.Fatalf("pq_uncompacted RowsAffected=%d want %d", n, totalRows)
	}
	colUncomp, err := mgr.OpenCollection("pq_uncompacted")
	if err != nil {
		t.Fatalf("OpenCollection(pq_uncompacted): %v", err)
	}
	uncompParts, err := colUncomp.InspectTypedColumnPartMetadata(ctx)
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata(uncompacted): %v", err)
	}
	if len(uncompParts) <= 1 {
		t.Fatalf("expected >1 uncompacted L0 parts with BATCH_SIZE 50 across 250 rows, got %d (%+v)", len(uncompParts), uncompParts)
	}

	// 2. Column table WITH COMPACT true compacts multiple L0 parts into a single sorted L1 part.
	if _, err := db.Exec(`CREATE TABLE pq_compacted (grp BIGINT NOT NULL, id BIGINT NOT NULL, val BIGINT NOT NULL, tag TEXT NOT NULL) ENGINE = column ORDER BY (grp, id)`); err != nil {
		t.Fatalf("create pq_compacted: %v", err)
	}
	resComp, err := db.Exec(fmt.Sprintf(`COPY pq_compacted FROM '%s' (FORMAT parquet, WORKERS 1, BATCH_SIZE 50, COMPACT true)`, pqPath))
	if err != nil {
		t.Fatalf("COPY pq_compacted: %v", err)
	}
	if n, _ := resComp.RowsAffected(); n != totalRows {
		t.Fatalf("pq_compacted RowsAffected=%d want %d", n, totalRows)
	}
	colComp, err := mgr.OpenCollection("pq_compacted")
	if err != nil {
		t.Fatalf("OpenCollection(pq_compacted): %v", err)
	}
	compParts, err := colComp.InspectTypedColumnPartMetadata(ctx)
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata(compacted): %v", err)
	}
	if len(compParts) != 1 {
		t.Fatalf("expected 1 compacted L1 part after COPY COMPACT true, got %d (%+v)", len(compParts), compParts)
	}
	if compParts[0].Rows != totalRows || !compParts[0].HasFullMinMax {
		t.Fatalf("unexpected compacted L1 part metadata: %+v", compParts[0])
	}

	var gotCnt, gotSum int64
	if err := db.QueryRow(`SELECT COUNT(*), SUM(val) FROM pq_compacted`).Scan(&gotCnt, &gotSum); err != nil {
		t.Fatalf("select count/sum pq_compacted: %v", err)
	}
	if gotCnt != totalRows || gotSum != wantSum {
		t.Fatalf("pq_compacted count=%d sum=%d, want count=%d sum=%d", gotCnt, gotSum, totalRows, wantSum)
	}

	// 3. Bare COMPACT keyword also compacts cleanly.
	if _, err := db.Exec(`CREATE TABLE pq_bare_compact (grp BIGINT NOT NULL, id BIGINT NOT NULL, val BIGINT NOT NULL, tag TEXT NOT NULL) ENGINE = column ORDER BY (grp, id)`); err != nil {
		t.Fatalf("create pq_bare_compact: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY pq_bare_compact FROM '%s' (FORMAT parquet, WORKERS 1, BATCH_SIZE 50, COMPACT)`, pqPath)); err != nil {
		t.Fatalf("COPY pq_bare_compact: %v", err)
	}
	colBare, err := mgr.OpenCollection("pq_bare_compact")
	if err != nil {
		t.Fatalf("OpenCollection(pq_bare_compact): %v", err)
	}
	bareParts, err := colBare.InspectTypedColumnPartMetadata(ctx)
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata(bare): %v", err)
	}
	if len(bareParts) != 1 || bareParts[0].Rows != totalRows {
		t.Fatalf("expected 1 compacted part for bare COMPACT, got %+v", bareParts)
	}

	// 4. No-op on non-column (row) table with COMPACT true.
	if _, err := db.Exec(`CREATE TABLE row_tbl (id INT PRIMARY KEY, name TEXT) ENGINE = row`); err != nil {
		t.Fatalf("create row_tbl: %v", err)
	}
	resRow, err := db.Exec(fmt.Sprintf(`COPY row_tbl FROM '%s' (FORMAT ndjson, COMPACT true)`, ndPath))
	if err != nil {
		t.Fatalf("COPY row_tbl COMPACT true: %v", err)
	}
	if n, _ := resRow.RowsAffected(); n != 2 {
		t.Fatalf("row_tbl RowsAffected=%d want 2", n)
	}

	// 5. No-op on 0-row Parquet ingest on column table with COMPACT true.
	if _, err := db.Exec(`CREATE TABLE pq_empty (grp BIGINT NOT NULL, id BIGINT NOT NULL, val BIGINT NOT NULL, tag TEXT NOT NULL) ENGINE = column ORDER BY (grp, id)`); err != nil {
		t.Fatalf("create pq_empty: %v", err)
	}
	resEmpty, err := db.Exec(fmt.Sprintf(`COPY pq_empty FROM '%s' (FORMAT parquet, COMPACT true)`, emptyPQPath))
	if err != nil {
		t.Fatalf("COPY pq_empty COMPACT true: %v", err)
	}
	if n, _ := resEmpty.RowsAffected(); n != 0 {
		t.Fatalf("pq_empty RowsAffected=%d want 0", n)
	}

	// 6. Partial/failed ingest with COMPACT true returns ingest error and does NOT compact.
	if _, err := db.Exec(`CREATE TABLE pq_partial_err (grp BIGINT NOT NULL, id BIGINT NOT NULL, val BIGINT NOT NULL, tag TEXT NOT NULL) ENGINE = column ORDER BY (grp, id)`); err != nil {
		t.Fatalf("create pq_partial_err: %v", err)
	}
	// Seed 2 uncompacted L0 parts first (COMPACT false) so compaction would visibly merge them into 1 L1 part.
	for fileIdx := 1; fileIdx <= 2; fileIdx++ {
		p := filepath.Join(dataDir, fmt.Sprintf("partial_err_%d.ndjson", fileIdx))
		if _, err := db.Exec(fmt.Sprintf(`COPY pq_partial_err FROM '%s' (FORMAT ndjson, WORKERS 1, BATCH_SIZE 25, COMPACT false)`, p)); err != nil {
			t.Fatalf("seed pq_partial_err file %d: %v", fileIdx, err)
		}
	}
	colPartErr, err := mgr.OpenCollection("pq_partial_err")
	if err != nil {
		t.Fatalf("OpenCollection(pq_partial_err): %v", err)
	}
	partsBeforeErr, err := colPartErr.InspectTypedColumnPartMetadata(ctx)
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata(before err): %v", err)
	}
	if len(partsBeforeErr) != 2 {
		t.Fatalf("expected 2 seeded L0 parts before failed COPY, got %d (%+v)", len(partsBeforeErr), partsBeforeErr)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY pq_partial_err FROM '%s' (FORMAT ndjson, ON_ERROR stop, WORKERS 1, BATCH_SIZE 25, COMPACT true)`, filepath.Join(dataDir, "partial_err_3.ndjson"))); err == nil {
		t.Fatalf("expected ingest error on malformed ndjson, got nil")
	}
	partErrParts, err := colPartErr.InspectTypedColumnPartMetadata(ctx)
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata(partial_err): %v", err)
	}
	if len(partErrParts) < 2 {
		t.Fatalf("expected failed COPY COMPACT true NOT to compact existing L0 parts, got %d parts (%+v)", len(partErrParts), partErrParts)
	}
}

func TestCopyFromFile_CompactRLSEnforcedBeforeIngest(t *testing.T) {
	dataDir := t.TempDir()
	ndPath := filepath.Join(dataDir, "rls_rows.ndjson")
	if err := os.WriteFile(ndPath, []byte(
		`{"tenant_id":"acme","id":1,"val":10}`+"\n"+
			`{"tenant_id":"acme","id":2,"val":20}`+"\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}

	db, mgr := openColumnSQLDBForCopyTest(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
	ctx := context.Background()
	bypassCtx := collections.WithPrincipal(ctx, collections.Principal{AllowBypass: true})
	tenantCtx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "acme"})

	if _, err := db.Exec(`CREATE TABLE rls_col (tenant_id TEXT NOT NULL, id BIGINT NOT NULL, val BIGINT NOT NULL) ENGINE = column ORDER BY (id)`); err != nil {
		t.Fatalf("create rls_col: %v", err)
	}
	mgr.SetCollectionRLSPolicy("rls_col", collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	countRows := func() int64 {
		t.Helper()
		var cnt int64
		if err := db.QueryRowContext(bypassCtx, `SELECT COUNT(*) FROM rls_col`).Scan(&cnt); err != nil {
			t.Fatalf("SELECT COUNT(*) FROM rls_col: %v", err)
		}
		return cnt
	}

	copySQL := fmt.Sprintf(`COPY rls_col FROM '%s' (FORMAT ndjson, WORKERS 1, BATCH_SIZE 1, COMPACT true)`, ndPath)

	// 1. Missing principal must fail fast BEFORE IngestFiles with ErrRLSMissingPrincipal and 0 rows committed.
	if _, err := db.ExecContext(ctx, copySQL); !errors.Is(err, collections.ErrRLSMissingPrincipal) {
		t.Fatalf("COPY COMPACT without principal: err = %v, want ErrRLSMissingPrincipal", err)
	}
	if got := countRows(); got != 0 {
		t.Fatalf("rows committed after missing-principal COPY COMPACT = %d, want 0", got)
	}

	// 2. Non-bypass tenant principal must fail fast BEFORE IngestFiles with ErrRLSDenied and 0 rows committed.
	if _, err := db.ExecContext(tenantCtx, copySQL); !errors.Is(err, collections.ErrRLSDenied) {
		t.Fatalf("COPY COMPACT with non-bypass tenant principal: err = %v, want ErrRLSDenied", err)
	}
	if got := countRows(); got != 0 {
		t.Fatalf("rows committed after non-bypass tenant COPY COMPACT = %d, want 0", got)
	}

	// 3. AllowBypass principal succeeds, commits rows, and compacts into 1 L1 part.
	res, err := db.ExecContext(bypassCtx, copySQL)
	if err != nil {
		t.Fatalf("COPY COMPACT with AllowBypass principal failed: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 2 {
		t.Fatalf("AllowBypass COPY COMPACT RowsAffected = %d, want 2", n)
	}
	if got := countRows(); got != 2 {
		t.Fatalf("rows committed after AllowBypass COPY COMPACT = %d, want 2", got)
	}
	col, err := mgr.OpenCollection("rls_col")
	if err != nil {
		t.Fatalf("OpenCollection(rls_col): %v", err)
	}
	parts, err := col.InspectTypedColumnPartMetadata(bypassCtx)
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata: %v", err)
	}
	if len(parts) != 1 || parts[0].Rows != 2 {
		t.Fatalf("expected 1 compacted part with 2 rows after AllowBypass COPY COMPACT, got %+v", parts)
	}
}

func TestCopyFromFile_PostCompactErrorPreservesCommittedRowsAndSQLState(t *testing.T) {
	dataDir := t.TempDir()
	ndPath := filepath.Join(dataDir, "rows.ndjson")
	if err := os.WriteFile(ndPath, []byte(
		`{"grp":1,"id":1,"val":10}`+"\n"+
			`{"grp":2,"id":2,"val":20}`+"\n"+
			`{"grp":1,"id":3,"val":30}`+"\n"+
			`{"grp":2,"id":4,"val":40}`+"\n",
	), 0o644); err != nil {
		t.Fatal(err)
	}

	genericErr := errors.New("injected compaction IO failure")
	cases := []struct {
		name      string
		compactEr error
		wantState string
	}{
		{
			name:      "generic_error",
			compactEr: genericErr,
			wantState: "XX000",
		},
		{
			name:      "context_canceled",
			compactEr: context.Canceled,
			wantState: "57014",
		},
		{
			name:      "context_deadline_exceeded",
			compactEr: context.DeadlineExceeded,
			wantState: "57014",
		},
		{
			name:      "delegated_sqlstate_error",
			compactEr: &SQLStateError{Code: "55P03", Message: "lock not available"},
			wantState: "55P03",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, _ := openColumnSQLDBForCopyTest(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
			if _, err := db.Exec(`CREATE TABLE compact_fail (grp BIGINT NOT NULL, id BIGINT NOT NULL, val BIGINT NOT NULL) ENGINE = column ORDER BY (grp, id)`); err != nil {
				t.Fatalf("create compact_fail: %v", err)
			}

			orig := copyFromFileCompactFn
			copyFromFileCompactFn = func(ctx context.Context, col *collections.Collection, opts collections.ColumnStoreCompactOptions) (collections.ColumnStoreCompactStats, error) {
				return collections.ColumnStoreCompactStats{}, tc.compactEr
			}
			t.Cleanup(func() { copyFromFileCompactFn = orig })

			_, err := db.Exec(fmt.Sprintf(`COPY compact_fail FROM '%s' (FORMAT ndjson, WORKERS 1, BATCH_SIZE 2, COMPACT true)`, ndPath))
			if err == nil {
				t.Fatalf("expected post-COPY compaction error, got nil")
			}

			var postErr *CopyPostCompactError
			if !errors.As(err, &postErr) {
				t.Fatalf("expected *CopyPostCompactError, got %T (%v)", err, err)
			}
			if postErr.Table != "compact_fail" {
				t.Fatalf("postErr.Table = %q, want %q", postErr.Table, "compact_fail")
			}
			if postErr.RowsCommitted != 4 {
				t.Fatalf("postErr.RowsCommitted = %d, want 4", postErr.RowsCommitted)
			}
			if !errors.Is(err, tc.compactEr) {
				t.Fatalf("errors.Is(err, %v) = false; err=%v", tc.compactEr, err)
			}
			if gotState := postErr.SQLState(); gotState != tc.wantState {
				t.Fatalf("postErr.SQLState() = %q, want %q", gotState, tc.wantState)
			}
			if !strings.Contains(err.Error(), "committed 4 rows") {
				t.Fatalf("error message %q does not include committed row count", err.Error())
			}

			// Verify all 4 ingested rows remain durably visible despite compaction failure.
			var cnt int64
			if err := db.QueryRow(`SELECT COUNT(*) FROM compact_fail`).Scan(&cnt); err != nil {
				t.Fatalf("SELECT COUNT(*) after failed compact: %v", err)
			}
			if cnt != 4 {
				t.Fatalf("SELECT COUNT(*) = %d, want 4", cnt)
			}
		})
	}
}
