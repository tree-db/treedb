package sql_test

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"treedb.dev/collections"
	tdbsql "treedb.dev/sql"
)

func decodeJSONStrictMap(t *testing.T, raw string) map[string]any {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil {
		t.Fatalf("decode JSON %q: %v", raw, err)
	}
	return obj
}

func TestJSONBenchGap1C_BlueskySQLDocAndUndeclaredFields(t *testing.T) {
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

	// Build two NDJSON files mixing commit/identity/account events, nested
	// undeclared fields, \u0000, explicit nulls, missing commit object, and one
	// malformed line that ON_ERROR ignore must skip cleanly.
	type fixtureRow struct {
		timeUS int64
		raw    string
		obj    map[string]any
	}
	var validRows []fixtureRow
	var file1Lines, file2Lines []string

	ops := []string{"create", "update", "delete"}
	cols := []string{"app.bsky.feed.post", "app.bsky.feed.like", "app.bsky.graph.follow"}
	const totalValid = 120
	for i := 0; i < totalValid; i++ {
		// Deliberately out-of-order timestamps so ORDER BY time_us exercises sorting.
		ts := int64(1730000000000000) + int64((i*37)%totalValid)*10000 + int64(i)
		did := fmt.Sprintf("did:plc:jb1c%04d", i%17)
		var line string
		switch i % 5 {
		case 0:
			line = fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"identity","identity":{"did":%q,"handle":"h%d.bsky.social","seq":%d}}`, did, ts, did, i, i*11)
		case 1:
			line = fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"account","account":{"active":true,"seq":%d,"status":null},"extra":{"arr":[1,2,3]}}`, did, ts, i*7)
		case 2:
			line = fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"commit","commit":{"rev":"rev-%04d","operation":%q,"collection":%q,"rkey":"rk-%d","record":{"$type":"app.bsky.feed.post","text":"line\u0000nullbyte 🚀 %d","langs":["en"]}}}`,
				did, ts, i, ops[i%len(ops)], cols[i%len(cols)], i, i)
		case 3:
			line = fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"commit","commit":{"rev":"rev-%04d","operation":null,"collection":%q,"cid":"bafy-%d"}}`,
				did, ts, i, cols[i%len(cols)], i)
		default:
			line = fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"commit","commit":{"rev":"rev-%04d","operation":%q,"collection":%q,"rkey":"rk-%d","record":{"text":"hello bluesky %d","nested":{"k":"v-%d"}}}}`,
				did, ts, i, ops[i%len(ops)], cols[i%len(cols)], i, i, i)
		}
		validRows = append(validRows, fixtureRow{
			timeUS: ts,
			raw:    line,
			obj:    decodeJSONStrictMap(t, line),
		})
		if i < totalValid/2 {
			file1Lines = append(file1Lines, line)
		} else {
			file2Lines = append(file2Lines, line)
		}
	}
	// Inject malformed JSON line and bad type coercion line to verify ON_ERROR ignore.
	file1Lines = append(file1Lines, `{not valid json`)
	file2Lines = append(file2Lines, `{"did":"did:plc:bad","time_us":"not-an-int","kind":"commit"}`)

	f1 := filepath.Join(dir, "part1.ndjson")
	f2 := filepath.Join(dir, "part2.ndjson")
	if err := os.WriteFile(f1, []byte(strings.Join(file1Lines, "\n")+"\n"), 0o644); err != nil {
		closeFn()
		t.Fatalf("WriteFile(f1): %v", err)
	}
	if err := os.WriteFile(f2, []byte(strings.Join(file2Lines, "\n")+"\n"), 0o644); err != nil {
		closeFn()
		t.Fatalf("WriteFile(f2): %v", err)
	}

	sortedByTime := append([]fixtureRow(nil), validRows...)
	sort.Slice(sortedByTime, func(i, j int) bool { return sortedByTime[i].timeUS < sortedByTime[j].timeUS })

	verifySQLPhase := func(phase string, curDB *stdsql.DB, expectedCount int) {
		t.Helper()

		// 1. SELECT * must expose ONLY the 5 declared columns (implicit locator hidden).
		starRows, err := curDB.Query(`SELECT * FROM bluesky ORDER BY time_us LIMIT 5`)
		if err != nil {
			t.Fatalf("%s SELECT *: %v", phase, err)
		}
		colNames, err := starRows.Columns()
		if err != nil {
			_ = starRows.Close()
			t.Fatalf("%s SELECT * Columns(): %v", phase, err)
		}
		wantCols := []string{"kind", "operation", "collection", "did", "time_us"}
		if !reflect.DeepEqual(colNames, wantCols) {
			_ = starRows.Close()
			t.Fatalf("%s SELECT * columns=%v want %v", phase, colNames, wantCols)
		}
		starCount := 0
		for starRows.Next() {
			var kind, did string
			var op, coll stdsql.NullString
			var ts int64
			if err := starRows.Scan(&kind, &op, &coll, &did, &ts); err != nil {
				_ = starRows.Close()
				t.Fatalf("%s SELECT * Scan: %v", phase, err)
			}
			starCount++
		}
		_ = starRows.Close()
		if starCount != 5 {
			t.Fatalf("%s SELECT * rows=%d want 5", phase, starCount)
		}

		// 2. SELECT _doc LIMIT 5 (un-ordered fast LIMIT path).
		limRows, err := curDB.Query(`SELECT _doc FROM bluesky LIMIT 5`)
		if err != nil {
			t.Fatalf("%s SELECT _doc LIMIT 5: %v", phase, err)
		}
		limCount := 0
		for limRows.Next() {
			var docStr string
			if err := limRows.Scan(&docStr); err != nil {
				_ = limRows.Close()
				t.Fatalf("%s SELECT _doc LIMIT 5 Scan: %v", phase, err)
			}
			if !json.Valid([]byte(docStr)) {
				_ = limRows.Close()
				t.Fatalf("%s SELECT _doc LIMIT 5 invalid JSON: %q", phase, docStr)
			}
			limCount++
		}
		_ = limRows.Close()
		if limCount != 5 {
			t.Fatalf("%s SELECT _doc LIMIT 5 count=%d want 5", phase, limCount)
		}

		// 3. SELECT _doc ORDER BY time_us LIMIT 10 -> exact lossless match!
		orderedRows, err := curDB.Query(`SELECT _doc FROM bluesky ORDER BY time_us LIMIT 10`)
		if err != nil {
			t.Fatalf("%s SELECT _doc ORDER BY time_us LIMIT 10: %v", phase, err)
		}
		var gotDocs []string
		for orderedRows.Next() {
			var docStr string
			if err := orderedRows.Scan(&docStr); err != nil {
				_ = orderedRows.Close()
				t.Fatalf("%s SELECT _doc ORDER BY Scan: %v", phase, err)
			}
			gotDocs = append(gotDocs, docStr)
		}
		_ = orderedRows.Close()
		if len(gotDocs) != 10 {
			t.Fatalf("%s SELECT _doc ORDER BY got %d rows want 10", phase, len(gotDocs))
		}
		for i, docStr := range gotDocs {
			gotObj := decodeJSONStrictMap(t, docStr)
			wantObj := sortedByTime[i].obj
			if !reflect.DeepEqual(gotObj, wantObj) {
				gotB, _ := json.Marshal(gotObj)
				wantB, _ := json.Marshal(wantObj)
				t.Fatalf("%s SELECT _doc ORDER BY row[%d] mismatch:\n got: %s\nwant: %s", phase, i, string(gotB), string(wantB))
			}
		}

		// 4. Undeclared nested field projection + WHERE on declared column.
		undefRows, err := curDB.Query(`SELECT kind, commit.rev, commit.record.text FROM bluesky WHERE kind = 'commit' AND commit.rev = 'rev-0002'`)
		if err != nil {
			t.Fatalf("%s undeclared field query: %v", phase, err)
		}
		var gotKind, gotRev, gotText string
		undefCount := 0
		for undefRows.Next() {
			if err := undefRows.Scan(&gotKind, &gotRev, &gotText); err != nil {
				_ = undefRows.Close()
				t.Fatalf("%s undeclared field Scan: %v", phase, err)
			}
			undefCount++
		}
		_ = undefRows.Close()
		if undefCount != 1 || gotKind != "commit" || gotRev != "rev-0002" || !strings.Contains(gotText, "line\x00nullbyte 🚀 2") {
			t.Fatalf("%s undeclared field query got count=%d kind=%q rev=%q text=%q", phase, undefCount, gotKind, gotRev, gotText)
		}

		// 5. _doc JSON arrow operators (->> and ->).
		var arrowDid, arrowRev string
		if err := curDB.QueryRow(`SELECT _doc->>'did', _doc->'commit'->>'rev' FROM bluesky WHERE kind = 'commit' AND commit.rev = 'rev-0002'`).Scan(&arrowDid, &arrowRev); err != nil {
			t.Fatalf("%s _doc arrow query: %v", phase, err)
		}
		if arrowDid != "did:plc:jb1c0002" || arrowRev != "rev-0002" {
			t.Fatalf("%s _doc arrow query got (%q, %q) want (\"did:plc:jb1c0002\", \"rev-0002\")", phase, arrowDid, arrowRev)
		}

		// 6. Pure declared-column COUNT(*) still matches expectedCount.
		var total int64
		if err := curDB.QueryRow(`SELECT COUNT(*) FROM bluesky`).Scan(&total); err != nil {
			t.Fatalf("%s SELECT COUNT(*): %v", phase, err)
		}
		if total != int64(expectedCount) {
			t.Fatalf("%s SELECT COUNT(*)=%d want %d", phase, total, expectedCount)
		}
	}

	// Phase 1: COPY file 1 with COMPACT false -> verify BEFORE compaction (L0).
	if _, err := db.Exec(fmt.Sprintf(`COPY bluesky FROM '%s' (FORMAT ndjson, ON_ERROR ignore, COMPACT false)`, f1)); err != nil {
		closeFn()
		t.Fatalf("COPY part1 (COMPACT false): %v", err)
	}
	// Verify file 1 subset before compaction.
	var preCompactCount int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM bluesky`).Scan(&preCompactCount); err != nil {
		closeFn()
		t.Fatalf("pre-compact COUNT(*): %v", err)
	}
	if preCompactCount != totalValid/2 {
		closeFn()
		t.Fatalf("pre-compact COUNT(*)=%d want %d", preCompactCount, totalValid/2)
	}
	var preDoc string
	if err := db.QueryRow(`SELECT _doc FROM bluesky WHERE kind = 'commit' AND commit.rev = 'rev-0002'`).Scan(&preDoc); err != nil {
		closeFn()
		t.Fatalf("pre-compact SELECT _doc: %v", err)
	}
	if !reflect.DeepEqual(decodeJSONStrictMap(t, preDoc), validRows[2].obj) {
		closeFn()
		t.Fatalf("pre-compact SELECT _doc mismatch: got %s", preDoc)
	}

	// Phase 2: COPY file 2 with COMPACT true (runs GlobalSortMerge + ReclaimSupersededColumnAssets).
	if _, err := db.Exec(fmt.Sprintf(`COPY bluesky FROM '%s' (FORMAT ndjson, ON_ERROR ignore, COMPACT true)`, f2)); err != nil {
		closeFn()
		t.Fatalf("COPY part2 (COMPACT true): %v", err)
	}
	verifySQLPhase("post-copy-compact", db, totalValid)

	// Phase 3: Explicit GlobalSortMerge + ReclaimSupersededColumnAssets via Collection API.
	col, err := mgr.OpenCollection("bluesky")
	if err != nil {
		closeFn()
		t.Fatalf("OpenCollection: %v", err)
	}
	compactStats, err := col.ColumnStoreCompact(context.Background(), collections.ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		GlobalSortMerge:      true,
		TargetMergedPartRows: 60,
	})
	if err != nil {
		closeFn()
		t.Fatalf("ColumnStoreCompact(GlobalSortMerge): %v", err)
	}
	if len(compactStats.SupersededRefs) > 0 {
		if _, err := col.ReclaimSupersededColumnAssets(context.Background(), compactStats.SupersededRefs); err != nil {
			closeFn()
			t.Fatalf("ReclaimSupersededColumnAssets: %v", err)
		}
	}
	verifySQLPhase("post-explicit-global-sort-reclaim", db, totalValid)

	// Phase 4: Close and Reopen!
	closeFn()
	_, db2, closeFn2 := jsonbenchOpenDBWithCopy(t, dir, false)
	defer closeFn2()
	verifySQLPhase("post-reopen", db2, totalValid)
}

func TestJSONBenchGap1C_RetainedPayloadNoneStillFailsClosedOnDoc(t *testing.T) {
	dir := t.TempDir()
	_, db, closeFn := jsonbenchOpenDBWithCopy(t, dir, true)
	defer closeFn()

	const ddl = `CREATE TABLE hits_none (
    kind TEXT NOT NULL,
    time_us BIGINT NOT NULL
) ENGINE = column WITH (
    document_format = 'json',
    retained_payload = 'none',
    omit_primary_key_index = true
) ORDER BY (kind, time_us)`

	if _, err := db.Exec(ddl); err != nil {
		t.Fatalf("CREATE TABLE hits_none: %v", err)
	}
	ndjsonPath := filepath.Join(dir, "hits.ndjson")
	if err := os.WriteFile(ndjsonPath, []byte("{\"kind\":\"commit\",\"time_us\":100,\"extra\":\"dropped\"}\n"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf(`COPY hits_none FROM '%s' (FORMAT ndjson, COMPACT true)`, ndjsonPath)); err != nil {
		t.Fatalf("COPY hits_none: %v", err)
	}

	// Declared columns query succeeds.
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM hits_none`).Scan(&cnt); err != nil || cnt != 1 {
		t.Fatalf("SELECT COUNT(*) got (%d, %v) want (1, nil)", cnt, err)
	}

	// SELECT _doc MUST still fail closed with ErrPrimaryKeyIndexOmitted!
	var doc string
	err := db.QueryRow(`SELECT _doc FROM hits_none LIMIT 1`).Scan(&doc)
	if !errors.Is(err, collections.ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("SELECT _doc on retained_payload='none' err=%v want ErrPrimaryKeyIndexOmitted", err)
	}

	// Undeclared JSON field projection MUST also fail closed with ErrPrimaryKeyIndexOmitted!
	var extra string
	err = db.QueryRow(`SELECT extra FROM hits_none LIMIT 1`).Scan(&extra)
	if !errors.Is(err, collections.ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("SELECT undeclared field on retained_payload='none' err=%v want ErrPrimaryKeyIndexOmitted", err)
	}
	_ = bytes.Equal
	_ = tdbsql.OpenDB
}
