package sql_test

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func openColdBlueskyFixture(t *testing.T, totalRows, numParts int, prepareQRBG bool) (*collections.CollectionManager, *collections.Collection, func()) {
	t.Helper()
	dir := t.TempDir()

	openDB := func() (*collections.CollectionManager, func() error) {
		opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
		opts.ValueLog.PointerThreshold = 128
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		d, closeDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		return mgr, func() error {
			err1 := mgr.Close()
			err2 := closeDB()
			if err1 != nil {
				return err1
			}
			return err2
		}
	}

	mgr, closeSetup := openDB()
	var colOpts collections.CollectionOptions
	rawOpts := fmt.Sprintf(`{
		"document_format":"json",
		"primary_layout":"column_shredded",
		"column_store":{
			"enabled":true,
			"columns":[
				{"name":"event","path":"commit.collection","value_type":"string","dictionary":true,"nullable":true,"owner":%q},
				{"name":"did","path":"did","value_type":"string","dictionary":true,"nullable":true,"owner":%q},
				{"name":"kind","path":"kind","value_type":"string","dictionary":true,"nullable":true,"owner":%q},
				{"name":"operation","path":"commit.operation","value_type":"string","dictionary":true,"nullable":true,"owner":%q},
				{"name":"time_us","path":"time_us","value_type":"int64","owner":%q}
			],
			"sort_key":[{"column":"time_us"}],
			"retained_payload":%q,
			"retained_payload_encoding":%q,
			"reconstruction":%q
		}
	}`,
		collections.TypedStorageOwnerColumnPart,
		collections.TypedStorageOwnerColumnPart,
		collections.TypedStorageOwnerColumnPart,
		collections.TypedStorageOwnerColumnPart,
		collections.TypedStorageOwnerColumnPart,
		collections.ColumnRetainedPayloadNonColumn,
		collections.ColumnRetainedPayloadEncodingSemanticStreamV1,
		collections.ColumnReconstructionRetainedPayloadAndColumns,
	)
	if err := json.Unmarshal([]byte(rawOpts), &colOpts); err != nil {
		_ = closeSetup()
		t.Fatalf("unmarshal options: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bluesky",
		Options: colOpts,
	}); err != nil {
		_ = closeSetup()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bluesky")
	if err != nil {
		_ = closeSetup()
		t.Fatalf("OpenCollection: %v", err)
	}

	const baseUS int64 = 1725494400_000_000 // 2024-09-05T00:00:00Z
	const hourUS int64 = 3_600_000_000
	collectionsList := []string{
		"app.bsky.feed.like",
		"app.bsky.feed.post",
		"app.bsky.feed.repost",
		"app.bsky.graph.follow",
		"app.bsky.graph.block",
	}

	if numParts < 1 {
		numParts = 1
	}
	rowsPerPart := (totalRows + numParts - 1) / numParts
	seq := 0
	for p := 0; p < numParts && seq < totalRows; p++ {
		end := min(seq+rowsPerPart, totalRows)
		n := end - seq
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			rowIdx := seq + i
			ids[i] = []byte(fmt.Sprintf("%020d", rowIdx+1))
			ts := baseUS + int64(rowIdx%24)*hourUS + int64(rowIdx)*1_000_000
			did := fmt.Sprintf("did:plc:user%04d", rowIdx%250)
			switch {
			case rowIdx%17 == 0:
				// Identity event with NULL commit.collection and commit.operation.
				docs[i] = []byte(fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"identity"}`, did, ts))
			case rowIdx%11 == 0:
				// Delete commit (excluded by operation = 'create').
				docs[i] = []byte(fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"commit","commit":{"operation":"delete","collection":"app.bsky.feed.post"}}`, did, ts))
			default:
				ev := collectionsList[rowIdx%len(collectionsList)]
				docs[i] = []byte(fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"commit","commit":{"operation":"create","collection":%q}}`, did, ts, ev))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = closeSetup()
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
		seq = end
	}
	if err := closeSetup(); err != nil {
		t.Fatalf("Close setup db: %v", err)
	}

	reopenMgr, closeReopen := openDB()
	reopenCol, err := reopenMgr.OpenCollection("bluesky")
	if err != nil {
		_ = closeReopen()
		t.Fatalf("OpenCollection reopened: %v", err)
	}
	var prepared *collections.QueryReadyColumnPreparedGeneration
	if prepareQRBG {
		prepared, err = reopenCol.PrepareQueryReadyColumnGeneration(context.Background(), collections.QueryReadyColumnPreparationOptions{
			MaxWorkers:       1,
			MaxInFlightBytes: 64 << 20,
		})
		if err != nil {
			_ = closeReopen()
			t.Fatalf("PrepareQueryReadyColumnGeneration: %v", err)
		}
	}
	return reopenMgr, reopenCol, func() {
		if prepared != nil {
			_ = prepared.Close()
		}
		_ = closeReopen()
	}
}

func scanAllStringRows(t *testing.T, db *stdsql.DB, q string) [][]string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), q)
	if err != nil {
		t.Fatalf("QueryContext(%q): %v", q, err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("Columns(%q): %v", q, err)
	}
	var out [][]string
	for rows.Next() {
		raw := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("Scan(%q): %v", q, err)
		}
		rec := make([]string, len(cols))
		for i, v := range raw {
			switch x := v.(type) {
			case nil:
				rec[i] = "<NULL>"
			case []byte:
				rec[i] = string(x)
			default:
				rec[i] = fmt.Sprint(x)
			}
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err(%q): %v", q, err)
	}
	return out
}

func TestColdBlueskyNarrowTableSkipsQRBG_Q1ToQ5(t *testing.T) {
	ctx := context.Background()
	coldMgr, coldCol, closeCold := openColdBlueskyFixture(t, 2048, 4, false)
	defer closeCold()

	warmMgr, warmCol, closeWarm := openColdBlueskyFixture(t, 2048, 4, true)
	defer closeWarm()

	if coldCol.HasPreparedQueryReadyColumnGeneration() {
		t.Fatalf("expected cold reopened 5-col bluesky table to start unprepared")
	}
	if !warmCol.HasPreparedQueryReadyColumnGeneration() {
		t.Fatalf("expected warm reference 5-col bluesky table to have prepared QRBG")
	}

	coldConn := tdbsql.NewConnector(coldMgr, tdbsql.WithMaxMemoryBytes(1<<30), tdbsql.WithMaxScanDocs(1<<40))
	coldDB := stdsql.OpenDB(coldConn)
	defer func() { _ = coldDB.Close() }()

	warmConn := tdbsql.NewConnector(warmMgr, tdbsql.WithMaxMemoryBytes(1<<30), tdbsql.WithMaxScanDocs(1<<40))
	warmDB := stdsql.OpenDB(warmConn)
	defer func() { _ = warmDB.Close() }()

	queries := []struct {
		name string
		sql  string
	}{
		{
			name: "q1_coalesce",
			sql:  `SELECT COALESCE(data.commit.collection, '') AS event, count() AS count FROM bluesky AS data GROUP BY event ORDER BY count DESC, event ASC`,
		},
		{
			name: "q1_pg",
			sql:  `SELECT "commit.collection" AS event, COUNT(*) AS count FROM bluesky GROUP BY event ORDER BY count DESC, event ASC`,
		},
		{
			name: "q2_uniqExact",
			sql:  `SELECT COALESCE(data.commit.collection, '') AS event, count() AS count, uniqExact(COALESCE(data.did, '')) AS users FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' GROUP BY event ORDER BY count DESC, event ASC`,
		},
		{
			name: "q2_pg_distinct",
			sql:  `SELECT "commit.collection" AS event, COUNT(*) AS count, COUNT(DISTINCT did) AS users FROM bluesky WHERE kind = 'commit' AND "commit.operation" = 'create' GROUP BY event ORDER BY count DESC, event ASC`,
		},
		{
			name: "q3_toHour",
			sql:  `SELECT data.commit.collection AS event, toHour(fromUnixTimestamp64Micro(data.time_us)) AS hour_of_day, count() AS count FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection IN ('app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like') GROUP BY event, hour_of_day ORDER BY hour_of_day ASC, event ASC`,
		},
		{
			name: "q3_pg_extract_div",
			sql:  `SELECT "commit.collection" AS event, EXTRACT(HOUR FROM TO_TIMESTAMP(DIV(time_us, 1000000))) AS hour_of_day, COUNT(*) AS count FROM bluesky WHERE kind = 'commit' AND "commit.operation" = 'create' AND "commit.collection" IN ('app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like') GROUP BY event, hour_of_day ORDER BY hour_of_day ASC, event ASC`,
		},
		{
			name: "q4_min",
			sql:  `SELECT data.did::String AS user_id, min(fromUnixTimestamp64Micro(data.time_us)) AS first_post_ts FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection = 'app.bsky.feed.post' AND data.did != '' GROUP BY user_id ORDER BY first_post_ts ASC, user_id ASC LIMIT 3`,
		},
		{
			name: "q5_span",
			sql:  `SELECT data.did::String AS user_id, date_diff('microseconds', min(fromUnixTimestamp64Micro(data.time_us)), max(fromUnixTimestamp64Micro(data.time_us))) AS activity_span FROM bluesky AS data WHERE data.kind = 'commit' AND data.commit.operation = 'create' AND data.commit.collection = 'app.bsky.feed.post' AND data.did != '' GROUP BY user_id ORDER BY activity_span DESC, user_id ASC LIMIT 3`,
		},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			got := scanAllStringRows(t, coldDB, tc.sql)
			want := scanAllStringRows(t, warmDB, tc.sql)
			if len(got) == 0 {
				t.Fatalf("%s returned 0 rows", tc.name)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("%s cold vs warm mismatch:\ngot:  %v\nwant: %v", tc.name, got, want)
			}

			// Verify StreamSelectParams also skips cold QRBG build.
			stmt, err := tdbsql.ParseUncached(tc.sql)
			if err != nil {
				t.Fatalf("ParseUncached(%s): %v", tc.name, err)
			}
			var streamed int
			if _, handled, err := coldConn.StreamSelectParams(ctx, stmt.(*tdbsql.SelectStmt), nil, nil, func(_ []query.Value) error {
				streamed++
				return nil
			}); err != nil || !handled {
				t.Fatalf("StreamSelectParams(%s): handled=%v err=%v", tc.name, handled, err)
			}
			if streamed != len(want) {
				t.Fatalf("StreamSelectParams(%s) rows=%d want %d", tc.name, streamed, len(want))
			}

			// Verify EXPLAIN ANALYZE also never builds QRBG.
			var eng, rt, idxs, preds, notes string
			if err := coldDB.QueryRowContext(ctx, "EXPLAIN ANALYZE "+tc.sql).Scan(&eng, &rt, &idxs, &preds, &notes); err != nil {
				t.Fatalf("EXPLAIN ANALYZE %s: %v", tc.name, err)
			}
			if strings.Contains(notes, "QueryReadyColumnGeneration") {
				t.Fatalf("cold EXPLAIN ANALYZE %s unexpectedly used QueryReadyColumnGeneration: %q", tc.name, notes)
			}

			// Verify direct CompileSelect + Plan.Execute (execColumnSidecar with
			// columnNullableGroup == true) also delegates without building QRBG.
			cs, err := tdbsql.CompileSelect(coldCol, coldMgr, stmt.(*tdbsql.SelectStmt), nil, query.QueryOptions{})
			if err != nil {
				t.Fatalf("CompileSelect(%s): %v", tc.name, err)
			}
			res, err := cs.Plan.Execute(ctx)
			if err != nil {
				t.Fatalf("Plan.Execute(%s): %v", tc.name, err)
			}
			if len(res.Rows) != len(want) {
				t.Fatalf("Plan.Execute(%s) rows=%d want %d", tc.name, len(res.Rows), len(want))
			}

			// Contrast: explicitly prepared warmCol executes directly via RouteColumnSidecar
			// on its prepared QueryReadyColumnGeneration with identical results.
			warmCS, err := tdbsql.CompileSelect(warmCol, warmMgr, stmt.(*tdbsql.SelectStmt), nil, query.QueryOptions{})
			if err != nil {
				t.Fatalf("CompileSelect warm(%s): %v", tc.name, err)
			}
			warmRes, err := warmCS.Plan.Execute(ctx)
			if err != nil {
				t.Fatalf("Plan.Execute warm(%s): %v", tc.name, err)
			}
			if len(warmRes.Rows) != len(want) {
				t.Fatalf("Plan.Execute warm(%s) rows=%d want %d", tc.name, len(warmRes.Rows), len(want))
			}

			if coldCol.HasPreparedQueryReadyColumnGeneration() {
				t.Fatalf("%s unexpectedly triggered PrepareQueryReadyColumnGeneration on cold 5-col bluesky table", tc.name)
			}
			if hits, misses := coldConn.QueryReadyCacheStats(); hits != 0 || misses != 0 {
				t.Fatalf("%s unexpectedly used QRD cache on cold 5-col bluesky table: hits=%d misses=%d", tc.name, hits, misses)
			}
		})
	}

	if !warmCol.HasPreparedQueryReadyColumnGeneration() {
		t.Fatalf("expected warm reference bluesky collection to keep its prepared QRBG")
	}
}
