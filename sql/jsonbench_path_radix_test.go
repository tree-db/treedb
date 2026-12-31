package sql_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func TestSQLJSONBenchBlueskyPathColumns_Q1ToQ5_Parity(t *testing.T) {
	dir := t.TempDir()
	mgr, db, closeFn := jsonbenchOpenDBWithCopy(t, dir, true)
	defer closeFn()

	ctx := context.Background()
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

	if _, err := db.ExecContext(ctx, blueskyDDL); err != nil {
		t.Fatalf("CREATE TABLE bluesky: %v", err)
	}

	// Build a deterministic multi-batch NDJSON dataset matching real Bluesky
	// structure (nested commit.operation & commit.collection).
	type q3Key struct {
		event string
		hour  int64
	}
	wantQ1 := make(map[string]int64)
	wantQ2Users := make(map[string]map[string]struct{})
	wantQ3 := make(map[q3Key]int64)
	wantMinTS := make(map[string]int64)
	wantMaxTS := make(map[string]int64)

	colls := []string{
		"app.bsky.feed.post",
		"app.bsky.feed.like",
		"app.bsky.feed.repost",
		"app.bsky.graph.follow",
	}

	const numFiles = 3
	const rowsPerFile = 1200
	for f := 0; f < numFiles; f++ {
		ndjsonPath := filepath.Join(dir, fmt.Sprintf("part_%d.ndjson", f))
		fh, err := os.Create(ndjsonPath)
		if err != nil {
			t.Fatalf("create ndjson: %v", err)
		}
		enc := json.NewEncoder(fh)
		for r := 0; r < rowsPerFile; r++ {
			idx := f*rowsPerFile + r
			kind := "commit"
			if idx%17 == 0 {
				kind = "identity"
			}
			op := "create"
			if idx%11 == 0 {
				op = "delete"
			}
			coll := colls[idx%len(colls)]
			didIdx := (idx * 5) % 300
			did := fmt.Sprintf("did:plc:sqluser%04d", didIdx)
			ts := int64(1_730_000_000_000_000) + int64(idx%24)*3_600_000_000 + int64(didIdx)*int64(f+1)*500_000 + int64(r%13)*1234
			if didIdx == 42 {
				ts = int64(1_730_000_000_000_000) + int64(f)*50_000_000_000
			} else if didIdx == 99 {
				ts = int64(1_730_000_000_000_000) + int64(f)*40_000_000_000
			} else if didIdx == 177 {
				ts = int64(1_730_000_000_000_000) + int64(f)*30_000_000_000
			}
			doc := map[string]any{
				"kind":    kind,
				"did":     did,
				"time_us": ts,
				"commit": map[string]any{
					"operation":  op,
					"collection": coll,
				},
			}
			if err := enc.Encode(doc); err != nil {
				_ = fh.Close()
				t.Fatalf("encode doc: %v", err)
			}
			if kind == "commit" && op == "create" {
				wantQ1[coll]++
				if wantQ2Users[coll] == nil {
					wantQ2Users[coll] = make(map[string]struct{})
				}
				wantQ2Users[coll][did] = struct{}{}
				if coll == "app.bsky.feed.post" || coll == "app.bsky.feed.repost" || coll == "app.bsky.feed.like" {
					sec := ts / 1_000_000
					hr := int64(time.Unix(sec, 0).UTC().Hour())
					wantQ3[q3Key{event: coll, hour: hr}]++
				}
				if coll == "app.bsky.feed.post" {
					if prev, ok := wantMinTS[did]; !ok || ts < prev {
						wantMinTS[did] = ts
					}
					if prev, ok := wantMaxTS[did]; !ok || ts > prev {
						wantMaxTS[did] = ts
					}
				}
			}
		}
		if err := fh.Close(); err != nil {
			t.Fatalf("close ndjson: %v", err)
		}
		if _, err := db.ExecContext(ctx, fmt.Sprintf("COPY bluesky FROM '%s' WITH (FORMAT json)", ndjsonPath)); err != nil {
			t.Fatalf("COPY part %d: %v", f, err)
		}
	}

	col, err := mgr.OpenCollection("bluesky")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Verify Q1, Q2, Q3, Q4, Q5 via official SQL queries!
	// Q1:
	const q1SQL = `SELECT collection AS event, COUNT(*) AS count
FROM bluesky
WHERE kind = 'commit' AND operation = 'create'
GROUP BY event
ORDER BY count DESC, event ASC`
	rows, err := db.QueryContext(ctx, q1SQL)
	if err != nil {
		t.Fatalf("Q1 query: %v", err)
	}
	gotQ1 := make(map[string]int64)
	for rows.Next() {
		var ev string
		var cnt int64
		if err := rows.Scan(&ev, &cnt); err != nil {
			_ = rows.Close()
			t.Fatalf("Q1 scan: %v", err)
		}
		gotQ1[ev] = cnt
	}
	_ = rows.Close()
	if !reflect.DeepEqual(gotQ1, wantQ1) {
		t.Fatalf("Q1 mismatch:\ngot:  %#v\nwant: %#v", gotQ1, wantQ1)
	}

	// Q2:
	const q2SQL = `SELECT collection AS event, COUNT(*) AS count, COUNT(DISTINCT did) AS users
FROM bluesky
WHERE kind = 'commit' AND operation = 'create'
GROUP BY event
ORDER BY count DESC, event ASC`
	rows, err = db.QueryContext(ctx, q2SQL)
	if err != nil {
		t.Fatalf("Q2 query: %v", err)
	}
	type q2Row struct {
		cnt   int64
		users int64
	}
	gotQ2 := make(map[string]q2Row)
	for rows.Next() {
		var ev string
		var cnt, users int64
		if err := rows.Scan(&ev, &cnt, &users); err != nil {
			_ = rows.Close()
			t.Fatalf("Q2 scan: %v", err)
		}
		gotQ2[ev] = q2Row{cnt: cnt, users: users}
	}
	_ = rows.Close()
	for ev, cnt := range wantQ1 {
		wantUsers := int64(len(wantQ2Users[ev]))
		if gotQ2[ev] != (q2Row{cnt: cnt, users: wantUsers}) {
			t.Fatalf("Q2 mismatch for %s: got=%+v want={cnt:%d users:%d}", ev, gotQ2[ev], cnt, wantUsers)
		}
	}

	// Q3:
	const q3SQL = `SELECT collection AS event, EXTRACT(HOUR FROM TO_TIMESTAMP(DIV(time_us, 1000000))) AS hour_of_day, COUNT(*) AS count
FROM bluesky
WHERE kind = 'commit' AND operation = 'create' AND collection IN ('app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like')
GROUP BY event, hour_of_day
ORDER BY hour_of_day, event`
	rows, err = db.QueryContext(ctx, q3SQL)
	if err != nil {
		t.Fatalf("Q3 query: %v", err)
	}
	gotQ3 := make(map[q3Key]int64)
	for rows.Next() {
		var ev string
		var hr, cnt int64
		if err := rows.Scan(&ev, &hr, &cnt); err != nil {
			_ = rows.Close()
			t.Fatalf("Q3 scan: %v", err)
		}
		gotQ3[q3Key{event: ev, hour: hr}] = cnt
	}
	_ = rows.Close()
	if !reflect.DeepEqual(gotQ3, wantQ3) {
		t.Fatalf("Q3 mismatch:\ngot:  %#v\nwant: %#v", gotQ3, wantQ3)
	}

	// Q4:
	const q4SQL = `SELECT did AS user_id, MIN(time_us) AS first_post_ts
FROM bluesky
WHERE kind = 'commit' AND operation = 'create' AND collection = 'app.bsky.feed.post'
GROUP BY user_id
ORDER BY first_post_ts ASC, user_id ASC
LIMIT 3`
	type kvRow struct {
		did string
		val int64
	}
	var wantQ4 []kvRow
	for did, ts := range wantMinTS {
		wantQ4 = append(wantQ4, kvRow{did: did, val: ts})
	}
	sort.Slice(wantQ4, func(i, j int) bool {
		if wantQ4[i].val != wantQ4[j].val {
			return wantQ4[i].val < wantQ4[j].val
		}
		return wantQ4[i].did < wantQ4[j].did
	})
	wantQ4 = wantQ4[:3]

	rows, err = db.QueryContext(ctx, q4SQL)
	if err != nil {
		t.Fatalf("Q4 query: %v", err)
	}
	var gotQ4 []kvRow
	for rows.Next() {
		var did string
		var ts int64
		if err := rows.Scan(&did, &ts); err != nil {
			_ = rows.Close()
			t.Fatalf("Q4 scan: %v", err)
		}
		gotQ4 = append(gotQ4, kvRow{did: did, val: ts})
	}
	_ = rows.Close()
	if !reflect.DeepEqual(gotQ4, wantQ4) {
		t.Fatalf("Q4 mismatch:\ngot:  %#v\nwant: %#v", gotQ4, wantQ4)
	}

	// Q5:
	const q5SQL = `SELECT did AS user_id, DIV(MAX(time_us) - MIN(time_us), 1000) AS activity_span
FROM bluesky
WHERE kind = 'commit' AND operation = 'create' AND collection = 'app.bsky.feed.post'
GROUP BY user_id
ORDER BY activity_span DESC, user_id ASC
LIMIT 3`
	var wantQ5 []kvRow
	for did, minTS := range wantMinTS {
		span := (wantMaxTS[did] - minTS) / 1000
		wantQ5 = append(wantQ5, kvRow{did: did, val: span})
	}
	sort.Slice(wantQ5, func(i, j int) bool {
		if wantQ5[i].val != wantQ5[j].val {
			return wantQ5[i].val > wantQ5[j].val
		}
		return wantQ5[i].did < wantQ5[j].did
	})
	wantQ5 = wantQ5[:3]

	rows, err = db.QueryContext(ctx, q5SQL)
	if err != nil {
		t.Fatalf("Q5 query: %v", err)
	}
	var gotQ5 []kvRow
	for rows.Next() {
		var did string
		var span int64
		if err := rows.Scan(&did, &span); err != nil {
			_ = rows.Close()
			t.Fatalf("Q5 scan: %v", err)
		}
		gotQ5 = append(gotQ5, kvRow{did: did, val: span})
	}
	_ = rows.Close()
	if !reflect.DeepEqual(gotQ5, wantQ5) {
		t.Fatalf("Q5 mismatch:\ngot:  %#v\nwant: %#v", gotQ5, wantQ5)
	}

	// Also verify SQL-compiled plans for Q1, Q3, Q4, Q5 route cleanly to columnar
	// execution (not full doc scan) and do NOT synchronously trigger QRBG build.
	for name, sqlText := range map[string]string{
		"q1": q1SQL,
		"q3": q3SQL,
		"q4": q4SQL,
		"q5": q5SQL,
	} {
		stmt, err := tdbsql.Parse(sqlText)
		if err != nil {
			t.Fatalf("Parse(%s): %v", name, err)
		}
		compiled, err := tdbsql.CompileSelect(col, mgr, stmt.(*tdbsql.SelectStmt), nil, query.QueryOptions{})
		if err != nil {
			t.Fatalf("CompileSelect(%s): %v", name, err)
		}
		if compiled.Plan == nil || compiled.Plan.ScanNeedsRawDoc() {
			t.Fatalf("CompileSelect(%s): expected columnar route without raw doc scan, explain=%+v", name, compiled.Plan.Explain())
		}
	}
	if col.HasPreparedQueryReadyColumnGeneration() {
		t.Fatalf("expected cold narrow-table Q1-Q5 queries not to synchronously build QRBG")
	}
}
