package sql

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func newTestClickBenchHitsConnector(tb testing.TB, numRows int) (*collections.CollectionManager, *Connector, *collections.Collection) {
	tb.Helper()
	dir := filepath.Join(tb.TempDir(), "db")
	opts := treedb.OptionsFor(treedb.ProfileDurable, dir)
	opts.ValueLog.PointerThreshold = 128
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	db, closeDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open db: %v", err)
	}
	tb.Cleanup(func() { _ = closeDB() })

	mgr := collections.NewCollectionManager(db)
	tb.Cleanup(func() { _ = mgr.Close() })

	cols := []collections.ColumnStoreColumn{
		{Name: "WatchID", Path: "WatchID", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueInt64},
		{Name: "AdvEngineID", Path: "AdvEngineID", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueInt64},
		{Name: "UserID", Path: "UserID", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueInt64},
		{Name: "CounterID", Path: "CounterID", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueInt64},
		{Name: "EventDate", Path: "EventDate", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueString, Dictionary: true},
		{Name: "EventTime", Path: "EventTime", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueInt64},
		{Name: "URL", Path: "URL", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueString, Dictionary: true},
		{Name: "Title", Path: "Title", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueString, Dictionary: true},
		{Name: "SearchPhrase", Path: "SearchPhrase", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueString, Dictionary: true},
		{Name: "RegionID", Path: "RegionID", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueInt64},
		{Name: "ResolutionWidth", Path: "ResolutionWidth", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueInt64},
		{Name: "IsRefresh", Path: "IsRefresh", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueInt64},
		{Name: "DontCountHits", Path: "DontCountHits", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueInt64},
		{Name: "IsLink", Path: "IsLink", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueInt64},
		{Name: "Referer", Path: "Referer", Owner: collections.TypedStorageOwnerColumnPart, ValueType: collections.ColumnStoreValueString, Dictionary: true},
	}
	// Pad out to 105 columns to mirror ClickBench hits schema width.
	for i := len(cols); i < 105; i++ {
		if i%3 == 0 {
			cols = append(cols, collections.ColumnStoreColumn{
				Name:       fmt.Sprintf("ExtraStr%03d", i),
				Path:       fmt.Sprintf("ExtraStr%03d", i),
				Owner:      collections.TypedStorageOwnerColumnPart,
				ValueType:  collections.ColumnStoreValueString,
				Dictionary: true,
				Nullable:   true,
			})
		} else {
			cols = append(cols, collections.ColumnStoreColumn{
				Name:      fmt.Sprintf("ExtraInt%03d", i),
				Path:      fmt.Sprintf("ExtraInt%03d", i),
				Owner:     collections.TypedStorageOwnerColumnPart,
				ValueType: collections.ColumnStoreValueInt64,
				Nullable:  true,
			})
		}
	}

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "hits",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineHybrid,
			DocumentFormat: collections.DocumentFormatJSON,
			PrimaryLayout:  collections.PrimaryLayoutRow,
			ColumnStore: &collections.ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: collections.ColumnRetainedPayloadFull,
				Columns:         cols,
			},
		},
	}); err != nil {
		tb.Fatalf("create hits: %v", err)
	}
	col, err := mgr.OpenCollection("hits")
	if err != nil {
		tb.Fatalf("open hits: %v", err)
	}

	if numRows > 0 {
		ids := make([][]byte, 0, numRows)
		docs := make([][]byte, 0, numRows)
		for i := 0; i < numRows; i++ {
			doc := map[string]any{
				"WatchID":         int64(1000000 + i),
				"AdvEngineID":     int64(i % 5),
				"UserID":          int64(100 + (i % 40)),
				"CounterID":       int64(62 + (i % 3)),
				"EventDate":       fmt.Sprintf("2013-07-%02d", 1+(i%28)),
				"EventTime":       int64(1372636800 + i*60),
				"URL":             fmt.Sprintf("https://example.com/page/%d", i%25),
				"Title":           fmt.Sprintf("Title %d", i%15),
				"SearchPhrase":    fmt.Sprintf("phrase_%d", i%10),
				"RegionID":        int64(200 + (i % 12)),
				"ResolutionWidth": int64(1024 + (i%8)*128),
				"IsRefresh":       int64(i % 2),
				"DontCountHits":   int64(i % 4),
				"IsLink":          int64(i % 3),
				"Referer":         fmt.Sprintf("https://ref.example.com/%d", i%7),
			}
			raw, err := json.Marshal(doc)
			if err != nil {
				tb.Fatalf("marshal row %d: %v", i, err)
			}
			ids = append(ids, []byte(fmt.Sprintf("row-%06d", i)))
			docs = append(docs, raw)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("insert batch: %v", err)
		}
		if err := mgr.FlushAll(); err != nil {
			tb.Fatalf("flush all: %v", err)
		}
	}

	conn := NewConnector(mgr)
	tb.Cleanup(func() { _ = conn.Close() })
	return mgr, conn, col
}

func parseTestSelect(tb testing.TB, sqlStr string) *SelectStmt {
	tb.Helper()
	stmt, err := Parse(sqlStr)
	if err != nil {
		tb.Fatalf("parse %q: %v", sqlStr, err)
	}
	sel, ok := stmt.(*SelectStmt)
	if !ok {
		tb.Fatalf("expected *SelectStmt for %q, got %T", sqlStr, stmt)
	}
	return sel
}

func TestSelectPlanCache_HitMissInvalidationAndSafety(t *testing.T) {
	mgr, conn, col := newTestClickBenchHitsConnector(t, 200)
	ctx := context.Background()

	// Q1-like aggregate query routed through StreamSelectParams.
	selQ1 := parseTestSelect(t, `SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0`)

	runCount := func(sel *SelectStmt) int64 {
		var got int64
		cols, handled, err := conn.StreamSelectParams(ctx, sel, nil, nil, func(row []query.Value) error {
			if len(row) != 1 || row[0].Kind != query.KindInt64 {
				return fmt.Errorf("unexpected row: %+v", row)
			}
			got = row[0].I64
			return nil
		})
		if err != nil || !handled || len(cols) != 1 {
			t.Fatalf("StreamSelectParams = (cols=%v, handled=%v, err=%v)", cols, handled, err)
		}
		return got
	}

	got1 := runCount(selQ1)
	if got1 != 160 {
		t.Fatalf("first Q1 count = %d, want 160", got1)
	}
	hits1, misses1 := conn.SelectPlanCacheStats()
	if hits1 != 0 || misses1 != 1 {
		t.Fatalf("after 1st query: hits=%d misses=%d, want 0/1", hits1, misses1)
	}

	// Second execution with same cached SelectStmt AST must hit the plan cache.
	got2 := runCount(selQ1)
	if got2 != 160 {
		t.Fatalf("second Q1 count = %d, want 160", got2)
	}
	hits2, misses2 := conn.SelectPlanCacheStats()
	if hits2 != 1 || misses2 != 1 {
		t.Fatalf("after 2nd query: hits=%d misses=%d, want 1/1", hits2, misses2)
	}

	// Mutating the returned cols slice from StreamSelectParams must not corrupt cached columns.
	colsA, handled, err := conn.StreamSelectParams(ctx, selQ1, nil, func(cols []string, _ *collections.RowSchema) bool {
		if len(cols) > 0 {
			cols[0] = "MUTATED_IN_VALIDATE"
		}
		return true
	}, func(_ []query.Value) error { return nil })
	if err != nil || !handled {
		t.Fatalf("mutating validateCols run failed: handled=%v err=%v", handled, err)
	}
	colsA[0] = "MUTATED_RETURN"
	colsB, handled, err := conn.StreamSelectParams(ctx, selQ1, nil, nil, func(_ []query.Value) error { return nil })
	if err != nil || !handled || len(colsB) != 1 || colsB[0] == "MUTATED_IN_VALIDATE" || colsB[0] == "MUTATED_RETURN" {
		t.Fatalf("cached columns corrupted: %v", colsB)
	}

	// DDL schema/index change replaces CollectionMeta pointer -> automatic O(1) invalidation.
	if _, err := col.CreateIndex(collections.IndexDefinition{
		Name:      "idx_adv_engine",
		Field:     "AdvEngineID",
		ValueType: collections.IndexValueInt64,
	}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	hitsBeforeDDL, missesBeforeDDL := conn.SelectPlanCacheStats()
	gotAfterDDL := runCount(selQ1)
	if gotAfterDDL != 160 {
		t.Fatalf("after DDL Q1 count = %d, want 160", gotAfterDDL)
	}
	hitsAfterDDL, missesAfterDDL := conn.SelectPlanCacheStats()
	if missesAfterDDL != missesBeforeDDL+1 || hitsAfterDDL != hitsBeforeDDL {
		t.Fatalf("expected cache miss after DDL meta change: before=(%d,%d) after=(%d,%d)",
			hitsBeforeDDL, missesBeforeDDL, hitsAfterDDL, missesAfterDDL)
	}

	// Subsequent call after DDL hits the refreshed plan cache entry.
	_ = runCount(selQ1)
	hitsAfterDDL2, missesAfterDDL2 := conn.SelectPlanCacheStats()
	if hitsAfterDDL2 != hitsAfterDDL+1 || missesAfterDDL2 != missesAfterDDL {
		t.Fatalf("expected cache hit on 2nd call after DDL: got (%d,%d)", hitsAfterDDL2, missesAfterDDL2)
	}

	// RLS enable must bypass the plan cache completely.
	col.SetRLSPolicy(collections.RLSPolicy{
		Enabled:     true,
		TenantField: "EventDate",
	})
	hitsBeforeRLS, missesBeforeRLS := conn.SelectPlanCacheStats()
	rlsCtx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "2013-07-01"})
	_, handled, err = conn.StreamSelectParams(rlsCtx, selQ1, nil, nil, func(_ []query.Value) error { return nil })
	if err != nil || !handled {
		t.Fatalf("RLS StreamSelectParams failed: handled=%v err=%v", handled, err)
	}
	hitsAfterRLS, missesAfterRLS := conn.SelectPlanCacheStats()
	if hitsAfterRLS != hitsBeforeRLS || missesAfterRLS != missesBeforeRLS {
		t.Fatalf("RLS query must bypass plan cache: before=(%d,%d) after=(%d,%d)",
			hitsBeforeRLS, missesBeforeRLS, hitsAfterRLS, missesAfterRLS)
	}
	col.SetRLSPolicy(collections.RLSPolicy{Enabled: false})

	// Volatile and session-dependent functions (NOW(), RANDOM(), GEN_RANDOM_UUID(), CURRENT_DATABASE()) must NEVER be cached.
	selNow := parseTestSelect(t, `SELECT NOW() FROM hits LIMIT 1`)
	selRand := parseTestSelect(t, `SELECT RANDOM() FROM hits LIMIT 1`)
	selUUID := parseTestSelect(t, `SELECT GEN_RANDOM_UUID() FROM hits LIMIT 1`)
	selCurDB := parseTestSelect(t, `SELECT CURRENT_DATABASE() FROM hits LIMIT 1`)
	if conn.selectPlanCacheEligible(col, selNow, nil, ctx) {
		t.Fatalf("NOW() query must not be eligible for select plan cache")
	}
	if conn.selectPlanCacheEligible(col, selRand, nil, ctx) {
		t.Fatalf("RANDOM() query must not be eligible for select plan cache")
	}
	if conn.selectPlanCacheEligible(col, selUUID, nil, ctx) {
		t.Fatalf("GEN_RANDOM_UUID() query must not be eligible for select plan cache")
	}
	if conn.selectPlanCacheEligible(col, selCurDB, nil, ctx) {
		t.Fatalf("CURRENT_DATABASE() query must not be eligible for select plan cache")
	}
	selCustomCast := parseTestSelect(t, `SELECT CAST(AdvEngineID AS my_custom_domain) FROM hits LIMIT 1`)
	if conn.selectPlanCacheEligible(col, selCustomCast, nil, ctx) {
		t.Fatalf("custom domain cast query must not be eligible for select plan cache")
	}
	selBuiltinCast := parseTestSelect(t, `SELECT CAST(AdvEngineID AS BIGINT) FROM hits LIMIT 1`)
	if !conn.selectPlanCacheEligible(col, selBuiltinCast, nil, ctx) {
		t.Fatalf("builtin BIGINT cast query should be eligible for select plan cache when no session lookup")
	}
	for _, relSQL := range []string{
		`SELECT DATE 'today' FROM hits LIMIT 1`,
		`SELECT DATE 'yesterday' FROM hits LIMIT 1`,
		`SELECT DATE 'tomorrow' FROM hits LIMIT 1`,
		`SELECT TIMESTAMP 'now' FROM hits LIMIT 1`,
	} {
		relSel := parseTestSelect(t, relSQL)
		if conn.selectPlanCacheEligible(col, relSel, nil, ctx) {
			t.Fatalf("relative temporal cast %q must not be eligible for select plan cache", relSQL)
		}
	}
	selFixedDate := parseTestSelect(t, `SELECT DATE '2013-07-01' FROM hits LIMIT 1`)
	if !conn.selectPlanCacheEligible(col, selFixedDate, nil, ctx) {
		t.Fatalf("fixed ISO DATE literal should remain eligible for select plan cache")
	}

	// ParseUncached returns a caller-mutable AST and must never be cached by pointer.
	uncachedRaw, err := ParseUncached(`SELECT COUNT(*) FROM hits WHERE AdvEngineID = 1`)
	if err != nil {
		t.Fatalf("ParseUncached: %v", err)
	}
	uncachedSel := uncachedRaw.(*SelectStmt)
	hitsBeforeUncached, missesBeforeUncached := conn.SelectPlanCacheStats()
	if got := runCount(uncachedSel); got != 40 {
		t.Fatalf("ParseUncached count #1 = %d, want 40", got)
	}
	// Mutate literal predicate from 1 to 999 (which matches 0 rows).
	bin := uncachedSel.Where.(*BinaryExpr)
	bin.Right.(*LiteralExpr).Val = query.Int64Value(999)
	if got := runCount(uncachedSel); got != 0 {
		t.Fatalf("ParseUncached count #2 after AST mutation = %d, want 0 (must not reuse stale cached plan)", got)
	}
	hitsAfterUncached, missesAfterUncached := conn.SelectPlanCacheStats()
	if hitsAfterUncached != hitsBeforeUncached || missesAfterUncached != missesBeforeUncached {
		t.Fatalf("ParseUncached AST must not touch plan cache: before=(%d,%d) after=(%d,%d)",
			hitsBeforeUncached, missesBeforeUncached, hitsAfterUncached, missesAfterUncached)
	}

	// Mutating *collections.RowSchema inside validateCols callback must not corrupt CachedMeta.
	sqlDBSchema := OpenDB(mgr)
	defer sqlDBSchema.Close()
	if _, err := sqlDBSchema.ExecContext(ctx, `CREATE TABLE row_schema_guard (id BIGINT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE row_schema_guard: %v", err)
	}
	if _, err := sqlDBSchema.ExecContext(ctx, `INSERT INTO row_schema_guard (id, name) VALUES (1, 'alice')`); err != nil {
		t.Fatalf("INSERT row_schema_guard: %v", err)
	}
	selRS := parseTestSelect(t, `SELECT name FROM row_schema_guard WHERE name = 'alice'`)
	var origCol0 string
	_, handled, err = conn.StreamSelectParams(ctx, selRS, nil, func(_ []string, schema *collections.RowSchema) bool {
		if schema == nil || len(schema.Columns) == 0 {
			t.Errorf("expected non-nil RowSchema in validateCols")
			return false
		}
		origCol0 = schema.Columns[0].Name
		schema.Columns[0].Name = "CORRUPTED_BY_CALLBACK"
		return true
	}, func(_ []query.Value) error { return nil })
	if err != nil || !handled {
		t.Fatalf("row_schema_guard StreamSelectParams failed: handled=%v err=%v", handled, err)
	}
	rsCol, err := mgr.OpenCollection("row_schema_guard")
	if err != nil {
		t.Fatalf("OpenCollection row_schema_guard: %v", err)
	}
	if got := rsCol.CachedMeta().Options.RowSchema.Columns[0].Name; got != origCol0 {
		t.Fatalf("validateCols callback mutated shared CachedMeta RowSchema: got %q, want %q", got, origCol0)
	}
	hitsBeforeVol, missesBeforeVol := conn.SelectPlanCacheStats()
	var uuid1, uuid2 string
	_, handled, err = conn.StreamSelectParams(ctx, selUUID, nil, nil, func(row []query.Value) error {
		uuid1 = row[0].AsString()
		return nil
	})
	if err != nil || !handled || uuid1 == "" {
		t.Fatalf("GEN_RANDOM_UUID() query 1: handled=%v uuid=%q err=%v", handled, uuid1, err)
	}
	_, handled, err = conn.StreamSelectParams(ctx, selUUID, nil, nil, func(row []query.Value) error {
		uuid2 = row[0].AsString()
		return nil
	})
	if err != nil || !handled || uuid2 == "" || uuid1 == uuid2 {
		t.Fatalf("GEN_RANDOM_UUID() query 2: handled=%v uuid1=%q uuid2=%q err=%v", handled, uuid1, uuid2, err)
	}
	_, _, _ = conn.StreamSelectParams(ctx, selNow, nil, nil, func(_ []query.Value) error { return nil })
	_, _, _ = conn.StreamSelectParams(ctx, selRand, nil, nil, func(_ []query.Value) error { return nil })
	var dbName1, dbName2 string
	_, handled, err = conn.StreamSelectParams(WithDatabaseName(ctx, "db_alpha"), selCurDB, nil, nil, func(row []query.Value) error {
		dbName1 = row[0].AsString()
		return nil
	})
	if err != nil || !handled || dbName1 != "db_alpha" {
		t.Fatalf("CURRENT_DATABASE() alpha: handled=%v db=%q err=%v", handled, dbName1, err)
	}
	_, handled, err = conn.StreamSelectParams(WithDatabaseName(ctx, "db_beta"), selCurDB, nil, nil, func(row []query.Value) error {
		dbName2 = row[0].AsString()
		return nil
	})
	if err != nil || !handled || dbName2 != "db_beta" {
		t.Fatalf("CURRENT_DATABASE() beta: handled=%v db=%q err=%v", handled, dbName2, err)
	}
	hitsAfterVol, missesAfterVol := conn.SelectPlanCacheStats()
	if hitsAfterVol != hitsBeforeVol || missesAfterVol != missesBeforeVol {
		t.Fatalf("volatile/session queries must bypass plan cache: before=(%d,%d) after=(%d,%d)",
			hitsBeforeVol, missesBeforeVol, hitsAfterVol, missesAfterVol)
	}

	// Transactions (via database/sql BeginTx) must not share or pollute the autocommit plan cache.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "tx_items",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection tx_items: %v", err)
	}
	sqlDB := OpenDB(mgr)
	defer sqlDB.Close()
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO tx_items (_id, val) VALUES ('1', 10), ('2', 20)`); err != nil {
		t.Fatalf("INSERT tx_items: %v", err)
	}
	hitsBeforeTx, missesBeforeTx := conn.SelectPlanCacheStats()
	tx, err := sqlDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	var txCnt int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM tx_items WHERE val > 5`).Scan(&txCnt); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx QueryRow: %v", err)
	}
	if txCnt != 2 {
		_ = tx.Rollback()
		t.Fatalf("tx count = %d, want 2", txCnt)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	hitsAfterTx, missesAfterTx := conn.SelectPlanCacheStats()
	if hitsAfterTx != hitsBeforeTx || missesAfterTx != missesBeforeTx {
		t.Fatalf("transactional query must not touch autocommit plan cache: before=(%d,%d) after=(%d,%d)",
			hitsBeforeTx, missesBeforeTx, hitsAfterTx, missesAfterTx)
	}

	// Bounded cache capacity must never exceed maxSelectPlanCacheEntries.
	for i := 0; i < maxSelectPlanCacheEntries+40; i++ {
		q := fmt.Sprintf("SELECT COUNT(*) FROM hits WHERE RegionID = %d", 200+i)
		sel := parseTestSelect(t, q)
		_, _, _ = conn.StreamSelectParams(ctx, sel, nil, nil, func(_ []query.Value) error { return nil })
	}
	conn.selectPlanCacheMu.Lock()
	cacheLen := len(conn.selectPlanCache)
	conn.selectPlanCacheMu.Unlock()
	if cacheLen > maxSelectPlanCacheEntries {
		t.Fatalf("selectPlanCache len=%d exceeds max %d", cacheLen, maxSelectPlanCacheEntries)
	}
}

func TestSelectPlanCache_ConcurrentQueriesAndDDLRace(t *testing.T) {
	_, conn, col := newTestClickBenchHitsConnector(t, 400)
	ctx := context.Background()

	queries := []*SelectStmt{
		parseTestSelect(t, `SELECT COUNT(*) FROM hits`),
		parseTestSelect(t, `SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0`),
		parseTestSelect(t, `SELECT MIN(EventDate), MAX(EventDate) FROM hits`),
		parseTestSelect(t, `SELECT COUNT(*) FROM hits WHERE URL LIKE '%page/1%'`),
		parseTestSelect(t, `SELECT RegionID, COUNT(*) AS c FROM hits WHERE CounterID = 62 GROUP BY RegionID ORDER BY c DESC LIMIT 5`),
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	errCh := make(chan error, 32)

	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				sel := queries[(worker+i)%len(queries)]
				rowCount := 0
				_, handled, err := conn.StreamSelectParams(ctx, sel, nil, nil, func(_ []query.Value) error {
					rowCount++
					return nil
				})
				if err != nil {
					select {
					case errCh <- fmt.Errorf("worker %d query %d err: %w", worker, i, err):
					default:
					}
					return
				}
				if !handled {
					select {
					case errCh <- fmt.Errorf("worker %d query %d not handled", worker, i):
					default:
					}
					return
				}
				if rowCount == 0 {
					select {
					case errCh <- fmt.Errorf("worker %d query %d returned 0 rows", worker, i):
					default:
					}
					return
				}
			}
		}(g)
	}

	// Concurrently apply DDL index create/drop while queries execute in parallel.
	for i := 0; i < 4; i++ {
		idxName := fmt.Sprintf("idx_concurrent_%d", i)
		if _, err := col.CreateIndex(collections.IndexDefinition{
			Name:      idxName,
			Field:     "RegionID",
			ValueType: collections.IndexValueInt64,
		}); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("CreateIndex: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
		if _, err := col.DropIndex(idxName); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("DropIndex: %v", err)
		}
	}

	close(stop)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	hits, misses := conn.SelectPlanCacheStats()
	if hits == 0 || misses == 0 {
		t.Fatalf("expected both hits and misses under concurrent workload, got hits=%d misses=%d", hits, misses)
	}
}

func TestSelectPlanCache_ConcurrentCloseRace(t *testing.T) {
	mgr, _, _ := newTestClickBenchHitsConnector(t, 50)
	ctx := context.Background()
	sel := parseTestSelect(t, `SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0`)

	for round := 0; round < 5; round++ {
		c := NewConnector(mgr)
		var wg sync.WaitGroup
		for g := 0; g < 6; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 20; i++ {
					_, _, _ = c.StreamSelectParams(ctx, sel, nil, nil, func(_ []query.Value) error { return nil })
				}
			}()
		}
		time.Sleep(time.Millisecond)
		_ = c.Close()
		wg.Wait()
	}
}

func BenchmarkCachedTypedStorageLayout_And_SelectPlanCache_AB(b *testing.B) {
	_, conn, col := newTestClickBenchHitsConnector(b, 500)
	ctx := context.Background()

	shapes := []struct {
		name string
		sql  string
	}{
		{"Q1_CountAll", `SELECT COUNT(*) FROM hits`},
		{"Q2_CountFiltered", `SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0`},
		{"Q7_MinMaxEventDate", `SELECT MIN(EventDate), MAX(EventDate) FROM hits`},
		{"Q20_CountLikeURL", `SELECT COUNT(*) FROM hits WHERE URL LIKE '%page/1%'`},
		{"Q41_GroupByTopK", `SELECT RegionID, COUNT(*) AS c FROM hits WHERE CounterID = 62 GROUP BY RegionID ORDER BY c DESC LIMIT 10`},
	}

	qopts := conn.cfg.queryOpts
	qopts.OmitRowID = true
	qopts.SkipOrderByDocIDTieBreak = true

	for _, sh := range shapes {
		sel := parseTestSelect(b, sh.sql)

		b.Run(sh.name+"/CompileOnly_Uncached", func(b *testing.B) {
			b.ReportAllocs()
			var sink *CompiledSelect
			for i := 0; i < b.N; i++ {
				cs, err := compileSelectWithContext(ctx, col, conn.mgr, sel, nil, qopts, "postgres")
				if err != nil {
					b.Fatal(err)
				}
				sink = cs
			}
			_ = sink
		})

		// Warm cached plan for CompileOnly_Cached.
		if _, err := conn.lookupOrCompileSelectPlan(ctx, col, sel, nil, qopts, "postgres"); err != nil {
			b.Fatalf("warm lookup %s: %v", sh.name, err)
		}

		b.Run(sh.name+"/CompileOnly_Cached", func(b *testing.B) {
			b.ReportAllocs()
			var sink *CompiledSelect
			for i := 0; i < b.N; i++ {
				cs, err := conn.lookupOrCompileSelectPlan(ctx, col, sel, nil, qopts, "postgres")
				if err != nil {
					b.Fatal(err)
				}
				sink = cs
			}
			_ = sink
		})

		b.Run(sh.name+"/StreamSelect_UncachedCompile", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				conn.clearSelectPlanCache()
				_, handled, err := conn.StreamSelectParams(ctx, sel, nil, nil, func(_ []query.Value) error { return nil })
				if err != nil || !handled {
					b.Fatalf("%s: handled=%v err=%v", sh.name, handled, err)
				}
			}
		})

		// Warm cached plan via StreamSelectParams.
		_, handled, err := conn.StreamSelectParams(ctx, sel, nil, nil, func(_ []query.Value) error { return nil })
		if err != nil || !handled {
			b.Fatalf("warm %s: handled=%v err=%v", sh.name, handled, err)
		}

		b.Run(sh.name+"/StreamSelect_CachedPlan", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_, handled, err := conn.StreamSelectParams(ctx, sel, nil, nil, func(_ []query.Value) error { return nil })
				if err != nil || !handled {
					b.Fatalf("%s: handled=%v err=%v", sh.name, handled, err)
				}
			}
		})
	}
}
