package sql_test

import (
	"compress/gzip"
	"context"
	stdsql "database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func jsonbenchOpenDBWithCopy(t *testing.T, dir string, initFormat bool) (*collections.CollectionManager, *stdsql.DB, func()) {
	t.Helper()
	if initFormat {
		if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
			RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
		}); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	db := tdbsql.OpenDB(mgr, tdbsql.WithAllowCopyFromFile(true))
	return mgr, db, func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = d.Close()
	}
}

func TestJSONBenchBlueskyDDL_PathOrderByCopyCompactAndQueries(t *testing.T) {
	dir := t.TempDir()
	mgr, db, closeFn := jsonbenchOpenDBWithCopy(t, dir, true)

	const blueskyDDL = `CREATE TABLE bluesky (
    kind TEXT NOT NULL,
    operation TEXT PATH 'commit.operation',
    collection TEXT PATH 'commit.collection',
    did TEXT NOT NULL,
    time_us BIGINT NOT NULL
) ENGINE = column WITH (
    document_format = 'json',
    retained_payload = 'non-column',
    omit_primary_key_index = true
) ORDER BY (kind, operation, collection, did, time_us)`

	if _, err := db.Exec(blueskyDDL); err != nil {
		closeFn()
		t.Fatalf("CREATE TABLE bluesky: %v", err)
	}

	col, err := mgr.OpenCollection("bluesky")
	if err != nil {
		closeFn()
		t.Fatalf("OpenCollection(bluesky): %v", err)
	}
	meta := col.Meta()
	layout, err := collections.ResolveTypedStorageLayout(meta)
	if err != nil {
		closeFn()
		t.Fatalf("ResolveTypedStorageLayout(bluesky): %v", err)
	}

	wantSortKey := []collections.ColumnSortKey{
		{Column: "kind"},
		{Column: "operation"},
		{Column: "collection"},
		{Column: "did"},
		{Column: "time_us"},
	}
	if !slices.Equal(layout.SortKey, wantSortKey) {
		closeFn()
		t.Fatalf("layout.SortKey = %+v, want %+v (nullable ORDER BY columns must not drop SortKey)", layout.SortKey, wantSortKey)
	}

	fieldPaths := make(map[string]string, len(layout.Fields))
	fieldNullable := make(map[string]bool, len(layout.Fields))
	for _, f := range layout.Fields {
		fieldPaths[f.Name] = f.Path
		fieldNullable[f.Name] = f.Nullable
	}
	if fieldPaths["operation"] != "commit.operation" || !fieldNullable["operation"] {
		closeFn()
		t.Fatalf("operation field = (path=%q, nullable=%v), want (\"commit.operation\", true)", fieldPaths["operation"], fieldNullable["operation"])
	}
	if fieldPaths["collection"] != "commit.collection" || !fieldNullable["collection"] {
		closeFn()
		t.Fatalf("collection field = (path=%q, nullable=%v), want (\"commit.collection\", true)", fieldPaths["collection"], fieldNullable["collection"])
	}

	// Verify SHOW CREATE TABLE round-trips PATH '...', ORDER BY, and omit_primary_key_index cleanly.
	tbl, showDDL := orderbyShowCreateTable(t, db, "bluesky")
	if tbl != "bluesky" {
		closeFn()
		t.Fatalf("SHOW CREATE TABLE table = %q, want bluesky", tbl)
	}
	if !strings.Contains(showDDL, "PATH 'commit.operation'") ||
		!strings.Contains(showDDL, "PATH 'commit.collection'") ||
		!strings.Contains(showDDL, "ORDER BY (kind, operation, collection, did, time_us)") ||
		!strings.Contains(showDDL, "omit_primary_key_index = true") {
		closeFn()
		t.Fatalf("SHOW CREATE TABLE bluesky missing expected clauses: %s", showDDL)
	}
	if strings.Contains(showDDL, "PATH 'kind'") || strings.Contains(showDDL, "PATH 'did'") {
		closeFn()
		t.Fatalf("SHOW CREATE TABLE emitted redundant PATH for identity-mapped column: %s", showDDL)
	}
	parsedStmt, err := tdbsql.Parse(showDDL)
	if err != nil {
		closeFn()
		t.Fatalf("Parse(SHOW CREATE TABLE) failed for %q: %v", showDDL, err)
	}
	ct, ok := parsedStmt.(*tdbsql.CreateTableStmt)
	if !ok {
		closeFn()
		t.Fatalf("parsed statement = %T, want *CreateTableStmt", parsedStmt)
	}
	if len(ct.Columns) != 5 || ct.Columns[1].JSONPath != "commit.operation" || ct.Columns[2].JSONPath != "commit.collection" {
		closeFn()
		t.Fatalf("parsed columns = %+v, want JSONPath preserved on operation & collection", ct.Columns)
	}
	roundTripDDL := strings.Replace(showDDL, "CREATE TABLE bluesky ", "CREATE TABLE bluesky_roundtrip ", 1)
	if _, err := db.Exec(roundTripDDL); err != nil {
		closeFn()
		t.Fatalf("Exec(roundTripDDL %q): %v", roundTripDDL, err)
	}
	rtCol, err := mgr.OpenCollection("bluesky_roundtrip")
	if err != nil {
		closeFn()
		t.Fatalf("OpenCollection(bluesky_roundtrip): %v", err)
	}
	rtLayout, err := collections.ResolveTypedStorageLayout(rtCol.Meta())
	if err != nil || !slices.Equal(rtLayout.SortKey, wantSortKey) {
		closeFn()
		t.Fatalf("round-trip layout err=%v sortKey=%+v want %+v", err, rtLayout.SortKey, wantSortKey)
	}
	if !rtCol.Meta().Options.ColumnStore.OmitPrimaryKeyIndex {
		closeFn()
		t.Fatalf("bluesky_roundtrip lost omit_primary_key_index = true")
	}

	// Verify CREATE TABLE ... LIKE preserves JSONPath.
	if _, err := db.Exec(`CREATE TABLE bluesky_like (LIKE bluesky) ENGINE = column`); err != nil {
		closeFn()
		t.Fatalf("CREATE TABLE bluesky_like: %v", err)
	}
	_, likeDDL := orderbyShowCreateTable(t, db, "bluesky_like")
	if !strings.Contains(likeDDL, "PATH 'commit.operation'") || !strings.Contains(likeDDL, "PATH 'commit.collection'") {
		closeFn()
		t.Fatalf("CREATE TABLE LIKE lost PATH clauses: %s", likeDDL)
	}

	// Build two Bluesky-shaped .ndjson.gz files mixing commit/identity/account
	// events, missing nested fields, explicit nulls, deep non-column JSON with
	// embedded \u0000, malformed split JSON lines, and bad time_us type coercions.
	fixtureDir := t.TempDir()
	writeGZLines := func(name string, lines []string) string {
		p := filepath.Join(fixtureDir, name)
		f, err := os.Create(p)
		if err != nil {
			t.Fatalf("create %s: %v", p, err)
		}
		gz := gzip.NewWriter(f)
		for _, ln := range lines {
			if _, err := gz.Write([]byte(ln + "\n")); err != nil {
				t.Fatalf("write gz %s: %v", p, err)
			}
		}
		if err := gz.Close(); err != nil {
			t.Fatalf("close gz %s: %v", p, err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close %s: %v", p, err)
		}
		return p
	}

	file1Lines := []string{
		// Valid identity & account events omitting "commit" altogether -> operation=NULL, collection=NULL.
		`{"did":"did:plc:id1","time_us":1730000005000000,"kind":"identity","identity":{"handle":"alice.bsky.social","seq":10}}`,
		`{"did":"did:plc:acct1","time_us":1730000006000000,"kind":"account","account":{"active":true,"status":"ok"}}`,
		// Valid commit event with embedded NUL in retained payload and deep nesting.
		`{"did":"did:plc:u2","time_us":1730000002000000,"kind":"commit","commit":{"rev":"r2","operation":"create","collection":"app.bsky.feed.post","record":{"text":"hello\u0000world","nested":{"a":{"b":{"c":[1,2,3]}}}}}}`,
		// Malformed truncated JSON line (skipped under ON_ERROR ignore).
		`{"did":"did:plc:trunc","time_us":1730000000,"kind":"commit","commit":{"operation":`,
		// Valid JSON syntax, but invalid BIGINT coercion on time_us (Gap 2A: skipped individually under ON_ERROR ignore!).
		`{"did":"did:plc:bad_time","time_us":"invalid","kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`,
		// Valid commit create like & post.
		`{"did":"did:plc:u1","time_us":1730000001000000,"kind":"commit","commit":{"rev":"r1","operation":"create","collection":"app.bsky.feed.post","record":{"text":"first post"}}}`,
		`{"did":"did:plc:u1","time_us":1730000003000000,"kind":"commit","commit":{"rev":"r3","operation":"create","collection":"app.bsky.feed.like","record":{"subject":"at://post1"}}}`,
	}
	file2Lines := []string{
		// Valid JSON syntax, but missing NOT NULL column "kind" (skipped under ON_ERROR ignore).
		`{"did":"did:plc:no_kind","time_us":1730000009000000,"commit":{"operation":"create","collection":"app.bsky.feed.post"}}`,
		// Non-object JSON array line (skipped under ON_ERROR ignore).
		`[1, 2, 3]`,
		// Valid commit with explicit null operation & collection.
		`{"did":"did:plc:explicit_null","time_us":1730000007000000,"kind":"commit","commit":{"rev":"r7","operation":null,"collection":null}}`,
		// Valid commit delete & second post by u1.
		`{"did":"did:plc:u3","time_us":1730000004000000,"kind":"commit","commit":{"rev":"r4","operation":"delete","collection":"app.bsky.feed.post"}}`,
		`{"did":"did:plc:u1","time_us":1730000008000000,"kind":"commit","commit":{"rev":"r8","operation":"create","collection":"app.bsky.feed.post","record":{"text":"second post"}}}`,
	}
	writeGZLines("part1.ndjson.gz", file1Lines)
	writeGZLines("part2.ndjson.gz", file2Lines)

	globPattern := filepath.ToSlash(filepath.Join(fixtureDir, "*.ndjson.gz"))
	copySQL := fmt.Sprintf("COPY bluesky FROM '%s' (FORMAT ndjson, ON_ERROR ignore, COMPACT true)", strings.ReplaceAll(globPattern, "'", "''"))
	copyRes, err := db.Exec(copySQL)
	if err != nil {
		closeFn()
		t.Fatalf("COPY bluesky: %v", err)
	}
	affected, err := copyRes.RowsAffected()
	if err != nil {
		closeFn()
		t.Fatalf("COPY RowsAffected: %v", err)
	}
	// 5 valid rows in file1 + 3 valid rows in file2 = 8 valid rows (4 skipped: 1 truncated JSON, 1 bad time_us, 1 missing kind, 1 array).
	if affected != 8 {
		closeFn()
		t.Fatalf("COPY RowsAffected = %d, want 8", affected)
	}

	copyLikeSQL := fmt.Sprintf("COPY bluesky_like FROM '%s' (FORMAT ndjson, ON_ERROR ignore, COMPACT true)", strings.ReplaceAll(globPattern, "'", "''"))
	if _, err := db.Exec(copyLikeSQL); err != nil {
		closeFn()
		t.Fatalf("COPY bluesky_like: %v", err)
	}

	// Verify EXPLAIN routes q2-shaped aggregate over PATH columns to columnar execution (never RouteFullScan).
	var expEngine, expRoute, expIdxs, expPreds, expNotes string
	if err := db.QueryRow(`EXPLAIN SELECT collection, COUNT(*), COUNT(DISTINCT did) FROM bluesky WHERE kind = 'commit' AND operation = 'create' GROUP BY collection ORDER BY COUNT(*) DESC`).Scan(&expEngine, &expRoute, &expIdxs, &expPreds, &expNotes); err != nil {
		closeFn()
		t.Fatalf("EXPLAIN q2: %v", err)
	}
	if !strings.Contains(expRoute, "columnar_scan") && !strings.Contains(expRoute, "column_sidecar") {
		closeFn()
		t.Fatalf("EXPLAIN q2 did not use columnar route: route=%q notes=%q", expRoute, expNotes)
	}

	// Verify q2-shaped query output over nested PATH columns.
	type q2Row struct {
		collection  stdsql.NullString
		cnt         int64
		distinctDID int64
	}
	verifyQueries := func(qdb *stdsql.DB, wantTotal int64, wantPostCreate int64, wantPostDistinct int64) {
		t.Helper()
		var total int64
		if err := qdb.QueryRow(`SELECT COUNT(*) FROM bluesky`).Scan(&total); err != nil {
			t.Fatalf("SELECT COUNT(*): %v", err)
		}
		if total != wantTotal {
			t.Fatalf("total rows = %d, want %d", total, wantTotal)
		}

		rows, err := qdb.Query(`SELECT collection, COUNT(*), COUNT(DISTINCT did) FROM bluesky WHERE kind = 'commit' AND operation = 'create' GROUP BY collection ORDER BY COUNT(*) DESC, collection ASC`)
		if err != nil {
			t.Fatalf("q2 query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		var got []q2Row
		for rows.Next() {
			var r q2Row
			if err := rows.Scan(&r.collection, &r.cnt, &r.distinctDID); err != nil {
				t.Fatalf("q2 scan: %v", err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("q2 rows.Err: %v", err)
		}
		want := []q2Row{
			{collection: stdsql.NullString{String: "app.bsky.feed.post", Valid: true}, cnt: wantPostCreate, distinctDID: wantPostDistinct},
			{collection: stdsql.NullString{String: "app.bsky.feed.like", Valid: true}, cnt: 1, distinctDID: 1},
		}
		if !slices.Equal(got, want) {
			t.Fatalf("q2 got = %+v, want %+v", got, want)
		}

		// Verify SQL 3VL IS NULL / IS NOT NULL on nullable PATH sort-key columns.
		var nullOps int64
		if err := qdb.QueryRow(`SELECT COUNT(*) FROM bluesky WHERE operation IS NULL`).Scan(&nullOps); err != nil {
			t.Fatalf("SELECT operation IS NULL: %v", err)
		}
		if nullOps != 3 {
			t.Fatalf("operation IS NULL count = %d, want 3 (identity + account + explicit null commit)", nullOps)
		}
		var nonNullOps int64
		if err := qdb.QueryRow(`SELECT COUNT(*) FROM bluesky WHERE operation IS NOT NULL`).Scan(&nonNullOps); err != nil {
			t.Fatalf("SELECT operation IS NOT NULL: %v", err)
		}
		if nonNullOps != wantTotal-3 {
			t.Fatalf("operation IS NOT NULL count = %d, want %d", nonNullOps, wantTotal-3)
		}

		// Verify SELECT * expands declared columns using their nested JSON PATHs
		// while labeling output columns with their declared SQL names.
		starRows, err := qdb.Query(`SELECT * FROM bluesky WHERE did = 'did:plc:u2'`)
		if err != nil {
			t.Fatalf("SELECT * for did:plc:u2: %v", err)
		}
		defer func() { _ = starRows.Close() }()
		cols, err := starRows.Columns()
		if err != nil {
			t.Fatalf("SELECT * Columns: %v", err)
		}
		if !slices.Equal(cols, []string{"kind", "operation", "collection", "did", "time_us"}) {
			t.Fatalf("SELECT * column labels = %v, want [kind operation collection did time_us]", cols)
		}
		if !starRows.Next() {
			t.Fatalf("SELECT * returned no row for did:plc:u2")
		}
		var sKind, sOp, sColl, sDid string
		var sTime int64
		if err := starRows.Scan(&sKind, &sOp, &sColl, &sDid, &sTime); err != nil {
			t.Fatalf("SELECT * Scan: %v", err)
		}
		if sKind != "commit" || sOp != "create" || sColl != "app.bsky.feed.post" || sDid != "did:plc:u2" {
			t.Fatalf("SELECT * values = (%q, %q, %q, %q, %d)", sKind, sOp, sColl, sDid, sTime)
		}

		// Verify non-column JSON fields (including embedded NUL and deep nesting)
		// are retained in semantic-stream-v1 (retained_payload = 'non-column') and
		// reconstructed alongside nested commit.{operation,collection}.
		var rawDoc string
		if err := qdb.QueryRow(`SELECT _doc FROM bluesky_like WHERE did = 'did:plc:u2'`).Scan(&rawDoc); err != nil {
			t.Fatalf("SELECT _doc from bluesky_like for did:plc:u2: %v", err)
		}
		var parsed map[string]any
		if err := json.Unmarshal([]byte(rawDoc), &parsed); err != nil {
			t.Fatalf("Unmarshal reconstructed _doc %q: %v", rawDoc, err)
		}
		commitObj, ok := parsed["commit"].(map[string]any)
		if !ok {
			t.Fatalf("reconstructed _doc missing nested commit object: %v", parsed)
		}
		if commitObj["operation"] != "create" || commitObj["collection"] != "app.bsky.feed.post" || commitObj["rev"] != "r2" {
			t.Fatalf("reconstructed commit object = %+v, want operation=create, collection=app.bsky.feed.post, rev=r2", commitObj)
		}
		recObj, ok := commitObj["record"].(map[string]any)
		if !ok || recObj["text"] != "hello\x00world" {
			t.Fatalf("reconstructed commit.record = %+v, want embedded NUL text preserved", commitObj["record"])
		}
	}

	verifyQueries(db, 8, 3, 2)

	// Verify SQL INSERT INTO bluesky (...) writes nested commit.operation & commit.collection cleanly.
	if _, err := db.Exec(`INSERT INTO bluesky (kind, operation, collection, did, time_us) VALUES ('commit', 'create', 'app.bsky.feed.post', 'did:plc:sql_ins', 1730000010000000)`); err != nil {
		closeFn()
		t.Fatalf("INSERT INTO bluesky: %v", err)
	}
	verifyQueries(db, 9, 4, 3)

	// Verify physical order in compacted single part before the extra SQL insert
	// and persistence across DB close/reopen.
	closeFn()

	_, db2, closeFn2 := jsonbenchOpenDBWithCopy(t, dir, false)
	defer closeFn2()

	_, reopenDDL := orderbyShowCreateTable(t, db2, "bluesky")
	if !strings.Contains(reopenDDL, "PATH 'commit.operation'") || !strings.Contains(reopenDDL, "PATH 'commit.collection'") {
		t.Fatalf("reopen SHOW CREATE TABLE missing PATH: %s", reopenDDL)
	}
	verifyQueries(db2, 9, 4, 3)
}

func TestCreateTablePathClauseValidationAndHybridSupport(t *testing.T) {
	dir := t.TempDir()
	mgr, db, closeFn := orderbyOpenDB(t, dir, true)
	defer closeFn()

	ctx := context.Background()

	// 1. Non-reserved identifier: column named "path" works alongside PATH '...' modifier.
	if _, err := db.ExecContext(ctx, `CREATE TABLE path_ident (path TEXT NOT NULL, op TEXT PATH 'meta.op') ENGINE = column`); err != nil {
		t.Fatalf("CREATE TABLE with column named path: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO path_ident (path, op) VALUES ('/v1/posts', 'create')`); err != nil {
		t.Fatalf("INSERT path_ident: %v", err)
	}
	var gotPath, gotOp string
	if err := db.QueryRowContext(ctx, `SELECT path, op FROM path_ident WHERE op = 'create'`).Scan(&gotPath, &gotOp); err != nil {
		t.Fatalf("SELECT path_ident: %v", err)
	}
	if gotPath != "/v1/posts" || gotOp != "create" {
		t.Fatalf("got (%q, %q), want (\"/v1/posts\", \"create\")", gotPath, gotOp)
	}

	// 2. ENGINE = hybrid WITH (document_format = 'json') supports PATH '...' across
	//    INSERT, SELECT, UPDATE (direct, numeric increment, and UPDATE ... FROM),
	//    secondary/UNIQUE indexes (including transactional CREATE INDEX), and SHOW CREATE TABLE.
	if _, err := db.ExecContext(ctx, `CREATE TABLE hybrid_json (kind TEXT NOT NULL, op TEXT PATH 'commit.operation', cnt BIGINT PATH 'commit.cnt') ENGINE = hybrid WITH (document_format = 'json') ORDER BY (kind, op)`); err != nil {
		t.Fatalf("CREATE TABLE hybrid_json: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO hybrid_json (kind, op, cnt) VALUES ('commit', 'create', 10), ('identity', NULL, NULL)`); err != nil {
		t.Fatalf("INSERT hybrid_json: %v", err)
	}
	var hybridCreateCnt int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM hybrid_json WHERE op = 'create'`).Scan(&hybridCreateCnt); err != nil {
		t.Fatalf("SELECT hybrid_json: %v", err)
	}
	if hybridCreateCnt != 1 {
		t.Fatalf("hybrid_json op='create' count = %d, want 1", hybridCreateCnt)
	}

	// Direct UPDATE and numeric increment UPDATE on PATH columns must mutate nested JSON paths.
	if _, err := db.ExecContext(ctx, `UPDATE hybrid_json SET op = 'update', cnt = cnt + 5 WHERE kind = 'commit'`); err != nil {
		t.Fatalf("UPDATE hybrid_json direct + inc: %v", err)
	}
	var updatedOp, updatedDoc string
	var updatedCnt int64
	if err := db.QueryRowContext(ctx, `SELECT op, cnt, _doc FROM hybrid_json WHERE kind = 'commit'`).Scan(&updatedOp, &updatedCnt, &updatedDoc); err != nil {
		t.Fatalf("SELECT after UPDATE hybrid_json: %v", err)
	}
	if updatedOp != "update" || updatedCnt != 15 {
		t.Fatalf("after UPDATE hybrid_json got (op=%q, cnt=%d), want (\"update\", 15)", updatedOp, updatedCnt)
	}
	var updatedMap map[string]any
	if err := json.Unmarshal([]byte(updatedDoc), &updatedMap); err != nil {
		t.Fatalf("Unmarshal updated _doc %q: %v", updatedDoc, err)
	}
	if _, strayTop := updatedMap["op"]; strayTop {
		t.Fatalf("UPDATE wrote stray top-level 'op' instead of nested commit.operation: %v", updatedMap)
	}

	// Multi-row UPDATE ... FROM on PATH columns must also mutate nested JSON paths.
	if _, err := db.ExecContext(ctx, `CREATE TABLE op_patch (k TEXT NOT NULL, next_op TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE op_patch: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO op_patch (k, next_op) VALUES ('commit', 'delete')`); err != nil {
		t.Fatalf("INSERT op_patch: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE hybrid_json SET op = op_patch.next_op FROM op_patch WHERE hybrid_json.kind = op_patch.k`); err != nil {
		t.Fatalf("UPDATE ... FROM hybrid_json: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT op FROM hybrid_json WHERE kind = 'commit'`).Scan(&updatedOp); err != nil {
		t.Fatalf("SELECT after UPDATE ... FROM: %v", err)
	}
	if updatedOp != "delete" {
		t.Fatalf("after UPDATE ... FROM op = %q, want \"delete\"", updatedOp)
	}

	// Secondary UNIQUE index on a PATH column (both direct and transactional CREATE UNIQUE INDEX)
	// must index nested commit.operation and reject duplicate nested values.
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_hybrid_op ON hybrid_json (op) WITH (value_type = 'string')`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX idx_hybrid_op: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO hybrid_json (kind, op, cnt) VALUES ('commit', 'delete', 1)`); err == nil {
		t.Fatalf("expected unique violation inserting duplicate nested op='delete', got nil")
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO hybrid_json (kind, op, cnt) VALUES ('commit', 'create', 2)`); err != nil {
		t.Fatalf("INSERT distinct nested op='create' with unique index: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX idx_hybrid_cnt ON hybrid_json (cnt) WITH (value_type = 'int64') WHERE op = 'delete'`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX idx_hybrid_cnt WHERE op = 'delete': %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO hybrid_json (kind, op, cnt) VALUES ('commit', 'repost', 15)`); err != nil {
		t.Fatalf("INSERT distinct op='repost' with cnt=15 outside partial index filter: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE hybrid_json SET op = 'delete' WHERE op = 'repost'`); err == nil {
		t.Fatalf("expected partial unique index violation updating op='repost' (cnt=15) to op='delete' (colliding with existing op='delete', cnt=15), got nil")
	}

	_, hybridShow := orderbyShowCreateTable(t, db, "hybrid_json")
	if !strings.Contains(hybridShow, "PATH 'commit.operation'") || !strings.Contains(hybridShow, "document_format = 'json'") {
		t.Fatalf("SHOW CREATE TABLE hybrid_json = %s, want PATH and document_format = 'json'", hybridShow)
	}
	if _, err := db.ExecContext(ctx, strings.Replace(hybridShow, "CREATE TABLE hybrid_json ", "CREATE TABLE hybrid_json_rt ", 1)); err != nil {
		t.Fatalf("replay SHOW CREATE TABLE hybrid_json (%q): %v", hybridShow, err)
	}

	// ENUM validation on UPDATE of a PATH column + JOIN on PATH columns (including alias-collision guard).
	if _, err := db.ExecContext(ctx, `CREATE TYPE hybrid_op_enum AS ENUM ('create', 'update', 'delete')`); err != nil {
		t.Fatalf("CREATE TYPE hybrid_op_enum: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE enum_path_tbl (id TEXT NOT NULL, op hybrid_op_enum PATH 'commit.operation') ENGINE = hybrid WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE enum_path_tbl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO enum_path_tbl (id, op) VALUES ('e1', 'create')`); err != nil {
		t.Fatalf("INSERT enum_path_tbl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE enum_path_tbl SET op = 'not_in_enum' WHERE id = 'e1'`); err == nil {
		t.Fatalf("expected ENUM validation failure on UPDATE of PATH column, got nil")
	}
	if _, err := db.ExecContext(ctx, `UPDATE enum_path_tbl SET op = 'delete' WHERE id = 'e1'`); err != nil {
		t.Fatalf("valid ENUM UPDATE on PATH column: %v", err)
	}

	// JOIN where both local and foreign tables use PATH columns AND joined alias is "commit"
	// (testing primary PATH alias-shadowing protection + foreign PATH projection & JOIN ON).
	if _, err := db.ExecContext(ctx, `CREATE TABLE join_rhs_path (op_key TEXT PATH 'rhs.operation', label TEXT PATH 'rhs.label') ENGINE = hybrid WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE join_rhs_path: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE INDEX idx_rhs_op ON join_rhs_path (op_key) WITH (value_type = 'string')`); err != nil {
		t.Fatalf("CREATE INDEX idx_rhs_op: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO join_rhs_path (op_key, label) VALUES ('delete', 'DeletedOp')`); err != nil {
		t.Fatalf("INSERT join_rhs_path: %v", err)
	}
	var jLocalOp, jForeignLabel string
	if err := db.QueryRowContext(ctx, `SELECT l.op, "commit".label FROM enum_path_tbl AS l JOIN join_rhs_path AS "commit" ON l.op = "commit".op_key`).Scan(&jLocalOp, &jForeignLabel); err != nil {
		t.Fatalf("SELECT JOIN on PATH columns with colliding alias: %v", err)
	}
	if jLocalOp != "delete" || jForeignLabel != "DeletedOp" {
		t.Fatalf("JOIN on PATH columns got (%q, %q), want (\"delete\", \"DeletedOp\")", jLocalOp, jForeignLabel)
	}

	// Extended-SQL CTE / subquery / UNION ALL materialization resolves PATH columns
	// (and multi-document transactions fail closed on typed-storage collections).
	var cteOp string
	if err := db.QueryRowContext(ctx, `WITH cte AS (SELECT id, op FROM enum_path_tbl) SELECT op FROM cte WHERE id = 'e1'`).Scan(&cteOp); err != nil {
		t.Fatalf("CTE SELECT on PATH column: %v", err)
	}
	if cteOp != "delete" {
		t.Fatalf("CTE SELECT on PATH column got %q, want \"delete\"", cteOp)
	}
	var subOp string
	if err := db.QueryRowContext(ctx, `SELECT op FROM (SELECT id, op FROM enum_path_tbl UNION ALL SELECT 'z', 'none') AS sub WHERE id = 'e1'`).Scan(&subOp); err != nil {
		t.Fatalf("subquery UNION ALL SELECT on PATH column: %v", err)
	}
	if subOp != "delete" {
		t.Fatalf("subquery UNION ALL SELECT on PATH column got %q, want \"delete\"", subOp)
	}
	txRead, err := db.BeginTx(ctx, &stdsql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTx(txRead): %v", err)
	}
	var txCteOp string
	if err := txRead.QueryRowContext(ctx, `WITH cte AS (SELECT id, op FROM enum_path_tbl) SELECT op FROM cte WHERE id = 'e1'`).Scan(&txCteOp); err == nil {
		_ = txRead.Rollback()
		t.Fatalf("expected legacy multi-doc tx SELECT on typed-storage table to fail closed, got %q", txCteOp)
	}
	_ = txRead.Rollback()

	// TEXT and VECTOR index lookup by declared SQL alias on PATH columns in CompileSelect.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "search_path_tbl",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineHybrid,
			DocumentFormat: collections.DocumentFormatJSON,
			PrimaryLayout:  collections.PrimaryLayoutRow,
			ColumnStore: &collections.ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: collections.ColumnRetainedPayloadFull,
				Columns: []collections.ColumnStoreColumn{
					{Name: "label", Path: "rhs.label", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
					{Name: "emb", Path: "rhs.emb", ValueType: collections.ColumnStoreValueFloat32Vector, VectorDims: 2, Owner: collections.TypedStorageOwnerColumnPart},
				},
			},
		},
		TextIndexes: []collections.TextIndexDefinition{
			{Name: "idx_txt_path", Fields: []collections.TextIndexField{{Field: "rhs.label", Weight: 1.0}}},
		},
		VectorIndexes: []collections.VectorIndexDefinition{
			{Name: "idx_vec_path", Field: "rhs.emb", Dimensions: 2, Metric: collections.VectorMetricCosine},
		},
	}); err != nil {
		t.Fatalf("CreateCollection(search_path_tbl): %v", err)
	}
	searchCol, err := mgr.OpenCollection("search_path_tbl")
	if err != nil {
		t.Fatalf("OpenCollection(search_path_tbl): %v", err)
	}
	for _, qStr := range []string{
		`SELECT label FROM search_path_tbl WHERE MATCH(label, 'hello')`,
		`SELECT label FROM search_path_tbl ORDER BY VECTOR_DISTANCE(emb, '[1.0, 0.0]') LIMIT 1`,
	} {
		parsed, pErr := tdbsql.Parse(qStr)
		if pErr != nil {
			t.Fatalf("Parse(%q): %v", qStr, pErr)
		}
		if _, cErr := tdbsql.CompileSelect(searchCol, mgr, parsed.(*tdbsql.SelectStmt), nil, query.QueryOptions{}); cErr != nil {
			t.Fatalf("CompileSelect(%q): %v", qStr, cErr)
		}
	}

	// Transactional ALTER TABLE ADD COLUMN ... PATH, ON CONFLICT, RETURNING, and DOMAIN numeric increment fail closed.
	txAlt, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx(txAlt): %v", err)
	}
	if _, err := txAlt.ExecContext(ctx, `CREATE TABLE tx_doc_tbl (id BIGINT PRIMARY KEY, v TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
		_ = txAlt.Rollback()
		t.Fatalf("tx CREATE TABLE tx_doc_tbl: %v", err)
	}
	if _, err := txAlt.ExecContext(ctx, `ALTER TABLE tx_doc_tbl ADD COLUMN extra TEXT PATH 'a.b'`); err == nil {
		_ = txAlt.Rollback()
		t.Fatalf("expected transactional ALTER TABLE ADD COLUMN ... PATH to fail closed, got nil")
	}
	_ = txAlt.Rollback()

	for _, unsupportedDML := range []string{
		`INSERT INTO enum_path_tbl (id, op) VALUES ('e2', 'create') RETURNING op`,
		`UPDATE enum_path_tbl SET op = 'create' WHERE id = 'e1' RETURNING op`,
		`DELETE FROM enum_path_tbl WHERE id = 'e1' RETURNING op`,
		`INSERT INTO hybrid_json (kind, op, cnt) VALUES ('commit', 'create', 99) ON CONFLICT (op) DO NOTHING`,
	} {
		if _, err := db.ExecContext(ctx, unsupportedDML); err == nil {
			t.Fatalf("expected %q to fail closed on custom PATH table, got nil", unsupportedDML)
		}
	}

	if _, err := db.ExecContext(ctx, `CREATE DOMAIN pos_cnt_dom AS BIGINT CHECK (VALUE >= 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN pos_cnt_dom: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE dom_path_tbl (id TEXT NOT NULL, cnt pos_cnt_dom PATH 'commit.cnt') ENGINE = hybrid WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE dom_path_tbl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO dom_path_tbl (id, cnt) VALUES ('d1', 5)`); err != nil {
		t.Fatalf("INSERT dom_path_tbl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE dom_path_tbl SET cnt = cnt - 10 WHERE id = 'd1'`); err == nil {
		t.Fatalf("expected numeric increment on DOMAIN column with custom PATH to fail closed, got nil")
	}

	// 3. Invalid PATH syntax and unsupported engines fail closed with clear errors.
	badCases := []struct {
		name string
		sql  string
	}{
		{
			name: "empty_path",
			sql:  `CREATE TABLE bad_empty (op TEXT PATH '') ENGINE = column`,
		},
		{
			name: "non_string_path",
			sql:  `CREATE TABLE bad_ident (op TEXT PATH commit.op) ENGINE = column`,
		},
		{
			name: "duplicate_path_clause_on_column",
			sql:  `CREATE TABLE bad_dup_mod (op TEXT PATH 'a.b' PATH 'c.d') ENGINE = column`,
		},
		{
			name: "constraint_prefix_before_path",
			sql:  `CREATE TABLE bad_constraint_path (op TEXT CONSTRAINT c1 PATH 'a.b') ENGINE = column`,
		},
		{
			name: "leading_dot",
			sql:  `CREATE TABLE bad_lead_dot (op TEXT PATH '.commit.op') ENGINE = column`,
		},
		{
			name: "trailing_dot",
			sql:  `CREATE TABLE bad_trail_dot (op TEXT PATH 'commit.op.') ENGINE = column`,
		},
		{
			name: "double_dot",
			sql:  `CREATE TABLE bad_dbl_dot (op TEXT PATH 'commit..op') ENGINE = column`,
		},
		{
			name: "backslash_in_path",
			sql:  `CREATE TABLE bad_bslash (op TEXT PATH 'commit\op') ENGINE = column`,
		},
		{
			name: "nul_byte_in_path",
			sql:  "CREATE TABLE bad_nul (op TEXT PATH 'commit.\x00op') ENGINE = column",
		},
		{
			name: "duplicate_effective_json_path",
			sql:  `CREATE TABLE bad_dup_eff (a TEXT PATH 'commit.op', b TEXT PATH 'commit.op') ENGINE = column`,
		},
		{
			name: "path_collides_with_other_column_default_path",
			sql:  `CREATE TABLE bad_collide_col (op TEXT, alias_op TEXT PATH 'op') ENGINE = column`,
		},
		{
			name: "path_collides_with_other_column_name",
			sql:  `CREATE TABLE bad_collide_name (a TEXT PATH 'b', b TEXT PATH 'c.d') ENGINE = column`,
		},
		{
			name: "reserved_id_path",
			sql:  `CREATE TABLE bad_res_id (a TEXT PATH '_id') ENGINE = column`,
		},
		{
			name: "reserved_id_subtree_path",
			sql:  `CREATE TABLE bad_res_id_sub (a TEXT PATH '_id.child') ENGINE = column`,
		},
		{
			name: "ancestor_descendant_path_collision_default_and_nested",
			sql:  `CREATE TABLE bad_anc_desc1 (meta TEXT, op TEXT PATH 'meta.op') ENGINE = column`,
		},
		{
			name: "ancestor_descendant_path_collision_both_nested",
			sql:  `CREATE TABLE bad_anc_desc2 (a TEXT PATH 'commit.meta', b TEXT PATH 'commit.meta.op') ENGINE = column`,
		},
		{
			name: "engine_row_rejected",
			sql:  `CREATE TABLE bad_row (id BIGINT PRIMARY KEY, op TEXT PATH 'commit.op') ENGINE = row`,
		},
		{
			name: "engine_default_row_rejected",
			sql:  `CREATE TABLE bad_def_row (op TEXT PATH 'commit.op')`,
		},
		{
			name: "engine_document_rejected",
			sql:  `CREATE TABLE bad_doc (op TEXT PATH 'commit.op') ENGINE = document WITH (document_format = 'json')`,
		},
		{
			name: "engine_vector_rejected",
			sql:  `CREATE TABLE bad_vec (op TEXT PATH 'commit.op', v VECTOR(4) NOT NULL) ENGINE = vector`,
		},
		{
			name: "engine_hybrid_default_template_v1_rejected",
			sql:  `CREATE TABLE bad_hyb_tpl (id BIGINT PRIMARY KEY, op TEXT PATH 'commit.op') ENGINE = hybrid`,
		},
		{
			name: "engine_hybrid_explicit_template_v1_rejected",
			sql:  `CREATE TABLE bad_hyb_tpl2 (op TEXT PATH 'commit.op') ENGINE = hybrid WITH (document_format = 'template-v1')`,
		},
		{
			name: "alter_table_add_column_path_rejected",
			sql:  `ALTER TABLE path_ident ADD COLUMN extra TEXT PATH 'meta.extra'`,
		},
	}

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := db.ExecContext(ctx, tc.sql); err == nil {
				t.Fatalf("expected error for %s (%q), got nil", tc.name, tc.sql)
			}
		})
	}
}
