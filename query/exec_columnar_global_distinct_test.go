package query_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func openGlobalIntDistinctTestDB(t testing.TB) (*collections.CollectionManager, func()) {
	t.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	return collections.NewCollectionManager(d), func() {
		_ = d.Close()
		cleanup()
	}
}

func createGlobalIntDistinctCollection(t testing.TB, mgr *collections.CollectionManager, name string, omitPK bool) *collections.Collection {
	t.Helper()
	cols := []collections.ColumnStoreColumn{
		{Name: "uid", Path: "uid", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "uid_nn", Path: "uid_nn", ValueType: collections.ColumnStoreValueInt64, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "tag", Path: "tag", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
	}
	opts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat:      collections.DocumentFormatJSON,
		Columns:             cols,
		RetainedPayload:     collections.ColumnRetainedPayloadNonColumn,
		ProfileSupport:      collections.ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: omitPK,
	})
	if err != nil {
		t.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name, Options: opts}); err != nil {
		t.Fatalf("CreateCollection %s: %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection %s: %v", name, err)
	}
	return col
}

func execGlobalCountDistinct(t testing.TB, mgr *collections.CollectionManager, col *collections.Collection, field string, opts query.QueryOptions) (int64, query.ExecutionStats, error) {
	t.Helper()
	plan := query.QueryPlan{
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{
				{Name: "cnt", Op: query.AggCountDistinct, Expr: query.Field(field)},
			},
		},
	}
	cp, err := query.Compile(col, mgr, plan, opts)
	if err != nil {
		return 0, query.ExecutionStats{}, err
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		return 0, query.ExecutionStats{}, err
	}
	if len(res.Rows) != 1 || len(res.Rows[0].Values) != 1 {
		t.Fatalf("unexpected result shape: %+v", res.Rows)
	}
	return res.Rows[0].Values[0].I64, res.Stats, nil
}

func TestColumnarGlobalInt64CountDistinct_ParityEdgeValuesNullsVisibility(t *testing.T) {
	mgr, cleanup := openGlobalIntDistinctTestDB(t)
	defer cleanup()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "row_gd"}); err != nil {
		t.Fatalf("CreateCollection row_gd: %v", err)
	}
	rowCol, err := mgr.OpenCollection("row_gd")
	if err != nil {
		t.Fatalf("OpenCollection row_gd: %v", err)
	}
	colCol := createGlobalIntDistinctCollection(t, mgr, "col_gd", false)

	// Insert multiple parts containing edge int64 values (0, -1, MinInt64, MaxInt64),
	// duplicates, NULLs, Missing fields, and enough distinct keys to hit all 512 partitions.
	edgeVals := []int64{0, 0, -1, -1, 1, math.MinInt64, math.MinInt64, math.MaxInt64, math.MaxInt64, -42, 42}
	const numParts = 8
	const rowsPerPart = 1500
	rowIdx := 0
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			id := []byte(fmt.Sprintf("gd-%06d", rowIdx))
			ids[i] = id
			var uidNN int64
			if i < len(edgeVals) {
				uidNN = edgeVals[i]
			} else {
				// ~3500 distinct values with skewed duplicates across parts
				uidNN = int64(((rowIdx * 2654435761) % 3500) - 1750)
			}
			doc := map[string]any{
				"uid_nn": uidNN,
				"tag":    fmt.Sprintf("t-%d", rowIdx%17),
			}
			switch rowIdx % 7 {
			case 0:
				doc["uid"] = nil // explicit NULL
			case 1:
				// omitted -> Missing
			default:
				doc["uid"] = uidNN
			}
			b, err := json.Marshal(doc)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			docs[i] = b
			rowIdx++
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("rowCol.InsertBatch p=%d: %v", p, err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("colCol.InsertBatch p=%d: %v", p, err)
		}
	}

	// Delete a subset of rows to exercise batch.Visible != nil.
	for i := 0; i < 400; i += 2 {
		id := []byte(fmt.Sprintf("gd-%06d", i))
		if err := rowCol.Delete(id); err != nil {
			t.Fatalf("rowCol.Delete %s: %v", id, err)
		}
		if err := colCol.Delete(id); err != nil {
			t.Fatalf("colCol.Delete %s: %v", id, err)
		}
	}

	for _, field := range []string{"uid_nn", "uid"} {
		t.Run(field, func(t *testing.T) {
			want, _, err := execGlobalCountDistinct(t, mgr, rowCol, field, query.QueryOptions{
				NullSemantics: query.NullSemanticsSQL,
				Workers:       4,
			})
			if err != nil {
				t.Fatalf("row baseline %s: %v", field, err)
			}
			for _, w := range []int{1, 4, 8} {
				got, stats, err := execGlobalCountDistinct(t, mgr, colCol, field, query.QueryOptions{
					NullSemantics: query.NullSemanticsSQL,
					Workers:       w,
				})
				if err != nil {
					t.Fatalf("col %s w=%d: %v", field, w, err)
				}
				if got != want {
					t.Fatalf("col %s w=%d: got=%d want=%d", field, w, got, want)
				}
				if stats.PrimaryDocsRead != 0 || stats.FullDocsMaterialized != 0 {
					t.Fatalf("col %s w=%d: PrimaryDocsRead=%d FullDocsMaterialized=%d want 0", field, w, stats.PrimaryDocsRead, stats.FullDocsMaterialized)
				}
			}
		})
	}

	// Concurrent -race execution check across 4 goroutines.
	wantNN, _, err := execGlobalCountDistinct(t, mgr, rowCol, "uid_nn", query.QueryOptions{NullSemantics: query.NullSemanticsSQL, Workers: 2})
	if err != nil {
		t.Fatalf("row baseline concurrent: %v", err)
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, _, err := execGlobalCountDistinct(t, mgr, colCol, "uid_nn", query.QueryOptions{
				NullSemantics: query.NullSemanticsSQL,
				Workers:       4,
			})
			if err != nil {
				errCh <- err
				return
			}
			if got != wantNN {
				errCh <- fmt.Errorf("concurrent got=%d want=%d", got, wantNN)
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent global int64 count distinct failed: %v", err)
	}
}

func TestColumnarGlobalInt64CountDistinct_EmptyAllNullAndLimits(t *testing.T) {
	mgr, cleanup := openGlobalIntDistinctTestDB(t)
	defer cleanup()

	// 1. All-NULL / Missing column must return 0.
	nullCol := createGlobalIntDistinctCollection(t, mgr, "col_allnull", true)
	ids := make([][]byte, 100)
	docs := make([][]byte, 100)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("n-%04d", i))
		if i%2 == 0 {
			docs[i] = []byte(`{"uid":null,"uid_nn":0,"tag":"x"}`)
		} else {
			docs[i] = []byte(`{"uid_nn":0,"tag":"x"}`)
		}
	}
	if _, err := nullCol.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch allnull: %v", err)
	}
	gotNull, _, err := execGlobalCountDistinct(t, mgr, nullCol, "uid", query.QueryOptions{
		NullSemantics: query.NullSemanticsSQL,
		Workers:       4,
	})
	if err != nil {
		t.Fatalf("allnull uid: %v", err)
	}
	if gotNull != 0 {
		t.Fatalf("allnull uid=%d want 0", gotNull)
	}
	// Single distinct value 0 must return 1 (verifies 0 sentinel + hasZero).
	gotZero, _, err := execGlobalCountDistinct(t, mgr, nullCol, "uid_nn", query.QueryOptions{
		NullSemantics: query.NullSemanticsSQL,
		Workers:       4,
	})
	if err != nil {
		t.Fatalf("zero-only uid_nn: %v", err)
	}
	if gotZero != 1 {
		t.Fatalf("zero-only uid_nn=%d want 1", gotZero)
	}

	// 2. MaxScanDocs enforcement.
	if _, _, err := execGlobalCountDistinct(t, mgr, nullCol, "uid_nn", query.QueryOptions{
		NullSemantics: query.NullSemanticsSQL,
		Workers:       4,
		MaxScanDocs:   10,
	}); !errors.Is(err, query.ErrScanLimitExceeded) {
		t.Fatalf("MaxScanDocs=10: got %v want ErrScanLimitExceeded", err)
	}

	// 3. Tight MaxMemoryBytes enforcement (both tiny <4 MiB path and partitioned path).
	bigCol := createGlobalIntDistinctCollection(t, mgr, "col_mem", true)
	for p := 0; p < 4; p++ {
		pIDs := make([][]byte, 500)
		pDocs := make([][]byte, 500)
		for i := range pIDs {
			idx := p*500 + i
			pIDs[i] = []byte(fmt.Sprintf("m-%06d", idx))
			pDocs[i] = []byte(fmt.Sprintf(`{"uid":%d,"uid_nn":%d,"tag":"a"}`, idx, idx))
		}
		if _, err := bigCol.InsertBatch(pIDs, pDocs); err != nil {
			t.Fatalf("InsertBatch mem p=%d: %v", p, err)
		}
	}
	if _, _, err := execGlobalCountDistinct(t, mgr, bigCol, "uid_nn", query.QueryOptions{
		NullSemantics:  query.NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 512,
	}); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("MaxMemoryBytes=512: got %v want ErrMemoryLimitExceeded", err)
	}
	gotTightOK, _, err := execGlobalCountDistinct(t, mgr, bigCol, "uid_nn", query.QueryOptions{
		NullSemantics:  query.NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 512 << 10, // 512 KiB -> tight-mem flat uint64 path
	})
	if err != nil {
		t.Fatalf("MaxMemoryBytes=512KiB: %v", err)
	}
	if gotTightOK != 2000 {
		t.Fatalf("MaxMemoryBytes=512KiB: got=%d want 2000", gotTightOK)
	}

	// 4. Duplicate-heavy Phase-1 compaction under bounded MaxMemoryBytes (4 MiB budget,
	//    >6 MiB raw int64 input across 12 parts, only 64 distinct keys -> must succeed!).
	dupCol := createGlobalIntDistinctCollection(t, mgr, "col_dup_compact", true)
	const dupParts = 12
	const dupRowsPerPart = 65000 // 780,000 rows * 8B = 6.24 MiB raw > 4 MiB budget
	for p := 0; p < dupParts; p++ {
		pIDs := make([][]byte, dupRowsPerPart)
		pDocs := make([][]byte, dupRowsPerPart)
		for i := 0; i < dupRowsPerPart; i++ {
			idx := p*dupRowsPerPart + i
			pIDs[i] = []byte(fmt.Sprintf("d-%07d", idx))
			pDocs[i] = []byte(fmt.Sprintf(`{"uid":%d,"uid_nn":%d,"tag":"z"}`, i%64, i%64))
		}
		if _, err := dupCol.InsertBatch(pIDs, pDocs); err != nil {
			t.Fatalf("InsertBatch dup p=%d: %v", p, err)
		}
	}
	gotDup, _, err := execGlobalCountDistinct(t, mgr, dupCol, "uid_nn", query.QueryOptions{
		NullSemantics:  query.NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 4 << 20, // 4 MiB < 6.24 MiB raw, triggers Phase-1 compaction
	})
	if err != nil {
		t.Fatalf("dup compact 4MiB: %v", err)
	}
	if gotDup != 64 {
		t.Fatalf("dup compact 4MiB: got=%d want 64", gotDup)
	}

	// 5. Memory limit error during partitioned execution must clean up pooled
	//    chunks cleanly (advancing partition heads before releasing) so
	//    subsequent/concurrent queries reusing the chunk pool stay exact.
	poolCol := createGlobalIntDistinctCollection(t, mgr, "col_p2_oom_pool", true)
	const poolParts = 10
	const poolRowsPerPart = 60000 // 600,000 unique int64s = 4.80 MiB raw > 4 MiB partitioned budget
	for p := 0; p < poolParts; p++ {
		pIDs := make([][]byte, poolRowsPerPart)
		pDocs := make([][]byte, poolRowsPerPart)
		for i := 0; i < poolRowsPerPart; i++ {
			idx := p*poolRowsPerPart + i
			pIDs[i] = []byte(fmt.Sprintf("p2-%07d", idx))
			pDocs[i] = []byte(fmt.Sprintf(`{"uid":%d,"uid_nn":%d,"tag":"z"}`, idx, idx))
		}
		if _, err := poolCol.InsertBatch(pIDs, pDocs); err != nil {
			t.Fatalf("InsertBatch pool p=%d: %v", p, err)
		}
	}
	// Budget large enough for partitioned mode (>= 4 MiB) but too small for all
	// 320,000 unique keys -> must return ErrMemoryLimitExceeded.
	if _, _, err := execGlobalCountDistinct(t, mgr, poolCol, "uid_nn", query.QueryOptions{
		NullSemantics:  query.NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 4 << 20,
	}); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("partitioned OOM test: got %v want ErrMemoryLimitExceeded", err)
	}
	// Immediately run concurrent generous-budget queries reusing the global chunk pool.
	var pwg sync.WaitGroup
	perrCh := make(chan error, 4)
	for g := 0; g < 4; g++ {
		pwg.Add(1)
		go func() {
			defer pwg.Done()
			got, _, err := execGlobalCountDistinct(t, mgr, poolCol, "uid_nn", query.QueryOptions{
				NullSemantics:  query.NullSemanticsSQL,
				Workers:        4,
				MaxMemoryBytes: 64 << 20,
			})
			if err != nil {
				perrCh <- err
				return
			}
			if got != poolParts*poolRowsPerPart {
				perrCh <- fmt.Errorf("post-OOM got=%d want %d", got, poolParts*poolRowsPerPart)
			}
		}()
	}
	pwg.Wait()
	close(perrCh)
	for err := range perrCh {
		t.Fatalf("post-OOM pool safety check failed: %v", err)
	}
}

func BenchmarkColumnarGlobalInt64CountDistinct(b *testing.B) {
	mgr, cleanup := openGlobalIntDistinctTestDB(b)
	defer cleanup()

	col := createGlobalIntDistinctCollection(b, mgr, "bench_gd", true)
	const numParts = 16
	const rowsPerPart = 100000 // 1,600,000 rows total
	const distinctMod = 1000000
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			idx := p*rowsPerPart + i
			v := int64((uint64(idx)*0x9e3779b97f4a7c15)>>20) % distinctMod
			ids[i] = []byte(fmt.Sprintf("b-%08d", idx))
			docs[i] = []byte(fmt.Sprintf(`{"uid":%d,"uid_nn":%d,"tag":"t"}`, v, v))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch p=%d: %v", p, err)
		}
	}

	plan := query.QueryPlan{
		GroupBy: &query.GroupBySpec{
			Aggs: []query.AggSpec{
				{Name: "cnt", Op: query.AggCountDistinct, Expr: query.Field("uid_nn")},
			},
		},
	}
	opts := query.QueryOptions{
		NullSemantics:  query.NullSemanticsSQL,
		Workers:        8,
		MaxMemoryBytes: 512 << 20,
	}
	cp, err := query.Compile(col, mgr, plan, opts)
	if err != nil {
		b.Fatalf("compile: %v", err)
	}
	ctx := context.Background()
	// Warm caches and verify count.
	warm, err := cp.Execute(ctx)
	if err != nil {
		b.Fatalf("warm exec: %v", err)
	}
	wantCount := warm.Rows[0].Values[0].I64

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("exec: %v", err)
		}
		if res.Rows[0].Values[0].I64 != wantCount {
			b.Fatalf("got=%d want=%d", res.Rows[0].Values[0].I64, wantCount)
		}
	}
}
