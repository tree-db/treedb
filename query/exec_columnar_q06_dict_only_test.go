package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func openQ06DictOnlyCollection(
	tb testing.TB,
	name string,
	nullable bool,
	retained collections.ColumnRetainedPayloadPolicy,
	rls *collections.RLSPolicy,
) (string, *collections.CollectionManager, *collections.Collection, func()) {
	tb.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("open: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	cols := []collections.ColumnStoreColumn{
		{Name: "SearchPhrase", Path: "SearchPhrase", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: nullable, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "CounterID", Path: "CounterID", ValueType: collections.ColumnStoreValueInt64, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
	}
	if rls != nil {
		cols = append(cols, collections.ColumnStoreColumn{
			Name: "tenant", Path: "tenant", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart,
		})
	}
	colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat:  collections.DocumentFormatJSON,
		Columns:         cols,
		RetainedPayload: retained,
		ProfileSupport:  collections.ColumnStoreProfileBenchmarkRelaxed,
	})
	if err != nil {
		_ = d.Close()
		_ = cleanup()
		tb.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name, Options: colOpts}); err != nil {
		_ = d.Close()
		_ = cleanup()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		_ = d.Close()
		_ = cleanup()
		tb.Fatalf("OpenCollection: %v", err)
	}
	return d.ColumnAssetRootDir(), mgr, col, func() {
		_ = d.Close()
		_ = cleanup()
	}
}

func q06CountDistinctPlan() QueryPlan {
	return QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")},
			},
		},
	}
}

func execQ06WithScanStats(
	t *testing.T,
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	plan QueryPlan,
	opts QueryOptions,
) (int64, collections.ColumnarBatchScanStats, error) {
	t.Helper()
	var captured collections.ColumnarBatchScanStats
	fn := func(st collections.ColumnarBatchScanStats) { captured = st }
	columnarPreFilterStatsHook.Store(&fn)
	defer columnarPreFilterStatsHook.Store(nil)

	cp, err := Compile(col, mgr, plan, opts)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	res, err := cp.Execute(ctx)
	if err != nil {
		return 0, captured, err
	}
	if len(res.Rows) != 1 || len(res.Rows[0].Values) != 1 {
		t.Fatalf("unexpected result shape: %+v", res.Rows)
	}
	return res.Rows[0].Values[0].I64, captured, nil
}

func TestQ06DictOnlyCountDistinct_ComprehensiveParityAndActivation(t *testing.T) {
	ctx := context.Background()
	plan := q06CountDistinctPlan()

	assertParity := func(t *testing.T, col *collections.Collection, mgr *collections.CollectionManager, execCtx context.Context, opts QueryOptions, want int64, expectDictOnly bool) {
		t.Helper()
		// BEFORE (row-code scan)
		globalStrDistinctDictOnlyForceDisable.Store(true)
		gotBefore, statsBefore, errBefore := execQ06WithScanStats(t, execCtx, col, mgr, plan, opts)
		globalStrDistinctDictOnlyForceDisable.Store(false)
		if errBefore != nil {
			t.Fatalf("before (code-scan) error: %v", errBefore)
		}
		if gotBefore != want {
			t.Fatalf("before (code-scan) got=%d want=%d", gotBefore, want)
		}

		// AFTER (dict-only eligible)
		gotAfter, statsAfter, errAfter := execQ06WithScanStats(t, execCtx, col, mgr, plan, opts)
		if errAfter != nil {
			t.Fatalf("after (dict-only) error: %v", errAfter)
		}
		if gotAfter != want {
			t.Fatalf("after (dict-only) got=%d want=%d", gotAfter, want)
		}
		if expectDictOnly {
			if statsAfter.PartsScanned == 0 {
				t.Fatalf("expected PartsScanned > 0 on dict-only fast path, got %+v", statsAfter)
			}
			if statsAfter.GranulesScanned != 0 {
				t.Fatalf("expected GranulesScanned == 0 on dict-only fast path (before=%d), got %+v", statsBefore.GranulesScanned, statsAfter)
			}
		} else if want > 0 && statsAfter.PartsScanned > 0 && statsAfter.GranulesScanned == 0 {
			t.Fatalf("expected fallback to scan row-code granules, got GranulesScanned=0 (%+v)", statsAfter)
		}
	}

	t.Run("empty_collection", func(t *testing.T) {
		_, mgr, col, cleanup := openQ06DictOnlyCollection(t, "q06_empty", false, collections.ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()
		got, _, err := execQ06WithScanStats(t, ctx, col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
		if err != nil {
			t.Fatalf("empty exec: %v", err)
		}
		if got != 0 {
			t.Fatalf("empty got=%d want 0", got)
		}
	})

	t.Run("single_part_without_empty_O1", func(t *testing.T) {
		_, mgr, col, cleanup := openQ06DictOnlyCollection(t, "q06_1p_no_empty", false, collections.ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()
		const n = 2000
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		want := make(map[string]struct{})
		for i := 0; i < n; i++ {
			s := fmt.Sprintf("search-%03d", i%137)
			want[s] = struct{}{}
			ids[i] = []byte(fmt.Sprintf("r%05d", i))
			docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q,"CounterID":%d}`, s, i))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		assertParity(t, col, mgr, ctx, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}, int64(len(want)), true)
	})

	t.Run("single_part_only_empty_string", func(t *testing.T) {
		_, mgr, col, cleanup := openQ06DictOnlyCollection(t, "q06_1p_only_empty", false, collections.ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()
		const n = 500
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			ids[i] = []byte(fmt.Sprintf("r%04d", i))
			docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":"","CounterID":%d}`, i))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		assertParity(t, col, mgr, ctx, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}, 1, true)
	})

	t.Run("single_part_with_empty_and_nonempty", func(t *testing.T) {
		_, mgr, col, cleanup := openQ06DictOnlyCollection(t, "q06_1p_mixed", false, collections.ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()
		const n = 1000
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		want := make(map[string]struct{})
		for i := 0; i < n; i++ {
			s := ""
			if i%3 != 0 {
				s = fmt.Sprintf("запрос-%03d", i%73)
			}
			want[s] = struct{}{}
			ids[i] = []byte(fmt.Sprintf("r%04d", i))
			docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q,"CounterID":%d}`, s, i))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		assertParity(t, col, mgr, ctx, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}, int64(len(want)), true)
	})

	t.Run("multi_part_overlapping_without_empty", func(t *testing.T) {
		_, mgr, col, cleanup := openQ06DictOnlyCollection(t, "q06_mp_overlap_no_empty", false, collections.ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()
		want := make(map[string]struct{})
		for p := 0; p < 6; p++ {
			ids := make([][]byte, 800)
			docs := make([][]byte, 800)
			for i := 0; i < 800; i++ {
				s := fmt.Sprintf("shared-%03d", (p*53+i)%310)
				if i%19 == 0 {
					s = fmt.Sprintf("part-%d-uniq-%04d", p, i)
				}
				want[s] = struct{}{}
				ids[i] = []byte(fmt.Sprintf("p%d_r%04d", p, i))
				docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q,"CounterID":%d}`, s, i))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch p%d: %v", p, err)
			}
		}
		for _, w := range []int{1, 4, 8} {
			assertParity(t, col, mgr, ctx, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: w}, int64(len(want)), true)
		}
	})

	t.Run("multi_part_asymmetric_empty_and_disjoint", func(t *testing.T) {
		_, mgr, col, cleanup := openQ06DictOnlyCollection(t, "q06_mp_asym_empty", false, collections.ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()
		want := make(map[string]struct{})
		for p := 0; p < 5; p++ {
			ids := make([][]byte, 400)
			docs := make([][]byte, 400)
			for i := 0; i < 400; i++ {
				var s string
				if p == 2 && i == 17 {
					// Empty string appears ONLY once in part 2.
					s = ""
				} else {
					// Disjoint across parts.
					s = fmt.Sprintf("disjoint-p%d-k%04d", p, i%150)
				}
				want[s] = struct{}{}
				ids[i] = []byte(fmt.Sprintf("p%d_r%04d", p, i))
				docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q,"CounterID":%d}`, s, i))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch p%d: %v", p, err)
			}
		}
		assertParity(t, col, mgr, ctx, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}, int64(len(want)), true)
	})

	t.Run("nullable_column_falls_back_and_matches", func(t *testing.T) {
		_, mgr, col, cleanup := openQ06DictOnlyCollection(t, "q06_nullable", true, collections.ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()
		want := make(map[string]struct{})
		for p := 0; p < 3; p++ {
			ids := make([][]byte, 300)
			docs := make([][]byte, 300)
			for i := 0; i < 300; i++ {
				ids[i] = []byte(fmt.Sprintf("p%d_r%04d", p, i))
				switch i % 5 {
				case 0:
					docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":null,"CounterID":%d}`, i))
				case 1:
					docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d}`, i))
				case 2:
					want[""] = struct{}{}
					docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":"","CounterID":%d}`, i))
				default:
					s := fmt.Sprintf("val-%02d", (p*17+i)%40)
					want[s] = struct{}{}
					docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q,"CounterID":%d}`, s, i))
				}
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch p%d: %v", p, err)
			}
		}
		assertParity(t, col, mgr, ctx, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}, int64(len(want)), false)
	})

	t.Run("mutations_fall_back_then_compaction_reactivates", func(t *testing.T) {
		_, mgr, col, cleanup := openQ06DictOnlyCollection(t, "q06_mutations", false, collections.ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()
		if _, err := col.InsertBatch(
			[][]byte{[]byte("k1"), []byte("k2"), []byte("k3"), []byte("k4")},
			[][]byte{
				[]byte(`{"SearchPhrase":"alpha","CounterID":1}`),
				[]byte(`{"SearchPhrase":"beta","CounterID":2}`),
				[]byte(`{"SearchPhrase":"gamma","CounterID":3}`),
				[]byte(`{"SearchPhrase":"delta","CounterID":4}`),
			},
		); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		// Delete "beta" and overwrite "gamma" -> "alpha" (so live set is {"alpha","delta"} => 2).
		if err := col.Delete([]byte("k2")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if _, _, err := col.Update([]byte("k3"), func(_ []byte) ([]byte, bool, error) {
			return []byte(`{"SearchPhrase":"alpha","CounterID":3}`), true, nil
		}); err != nil {
			t.Fatalf("Update: %v", err)
		}
		assertParity(t, col, mgr, ctx, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}, 2, false)

		// After compaction, MutationParts == 0 -> dict-only fast path reactivates!
		if _, err := col.ColumnStoreCompact(ctx, collections.ColumnStoreCompactOptions{Force: true}); err != nil {
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
		assertParity(t, col, mgr, ctx, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}, 2, true)
	})

	t.Run("rls_enforced_falls_back_and_bypass_activates", func(t *testing.T) {
		rls := &collections.RLSPolicy{Enabled: true, TenantField: "tenant"}
		_, mgr, col, cleanup := openQ06DictOnlyCollection(t, "q06_rls", false, collections.ColumnRetainedPayloadNonColumn, rls)
		defer cleanup()
		bypassCtx := collections.WithPrincipal(ctx, collections.Principal{AllowBypass: true})
		if _, err := col.InsertBatch(
			[][]byte{[]byte("1"), []byte("2"), []byte("3"), []byte("4")},
			[][]byte{
				[]byte(`{"tenant":"t1","SearchPhrase":"only-t1","CounterID":1}`),
				[]byte(`{"tenant":"t1","SearchPhrase":"shared","CounterID":2}`),
				[]byte(`{"tenant":"t2","SearchPhrase":"only-t2","CounterID":3}`),
				[]byte(`{"tenant":"t2","SearchPhrase":"shared","CounterID":4}`),
			},
		); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		col.SetRLSPolicy(*rls)
		t1Ctx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "t1"})
		assertParity(t, col, mgr, t1Ctx, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}, 2, false)
		assertParity(t, col, mgr, bypassCtx, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}, 3, true)
	})

	t.Run("max_scan_docs_and_filtered_query_fall_back", func(t *testing.T) {
		_, mgr, col, cleanup := openQ06DictOnlyCollection(t, "q06_limits_filter", false, collections.ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()
		ids := make([][]byte, 200)
		docs := make([][]byte, 200)
		for i := 0; i < 200; i++ {
			ids[i] = []byte(fmt.Sprintf("r%03d", i))
			docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":"s-%02d","CounterID":%d}`, i%25, i))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		// MaxScanDocs smaller than row count must return ErrScanLimitExceeded.
		_, _, err := execQ06WithScanStats(t, ctx, col, mgr, plan, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       2,
			MaxScanDocs:   50,
		})
		if !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("MaxScanDocs=50 err=%v want ErrScanLimitExceeded", err)
		}
		// Filtered COUNT(DISTINCT) must still fall back and match exactly.
		filtPlan := QueryPlan{
			Filter: Lt(Field("CounterID"), Lit(Int64Value(10))),
			GroupBy: &GroupBySpec{
				Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}},
			},
		}
		got, st, err := execQ06WithScanStats(t, ctx, col, mgr, filtPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
		if err != nil {
			t.Fatalf("filtered exec: %v", err)
		}
		if got != 10 {
			t.Fatalf("filtered got=%d want 10", got)
		}
		if st.GranulesScanned == 0 {
			t.Fatalf("filtered query expected GranulesScanned > 0, got %+v", st)
		}
	})

	t.Run("tight_memory_budget_parity_and_oom", func(t *testing.T) {
		_, mgr, col, cleanup := openQ06DictOnlyCollection(t, "q06_tight_mem", false, collections.ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()
		want := make(map[string]struct{})
		for p := 0; p < 4; p++ {
			ids := make([][]byte, 500)
			docs := make([][]byte, 500)
			for i := 0; i < 500; i++ {
				s := fmt.Sprintf("budget-str-p%d-k%04d-padding-payload", p, (p*19+i)%200)
				want[s] = struct{}{}
				ids[i] = []byte(fmt.Sprintf("p%d_r%04d", p, i))
				docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q,"CounterID":%d}`, s, i))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch p%d: %v", p, err)
			}
		}
		// Tight (tinyBudget < 1MiB) budget that still fits -> must match exactly on dict-only path.
		assertParity(t, col, mgr, ctx, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        4,
			MaxMemoryBytes: 512 << 10,
		}, int64(len(want)), true)

		// Impossibly tiny budget (2 KiB) -> must fail closed with ErrMemoryLimitExceeded.
		_, _, err := execQ06WithScanStats(t, ctx, col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 2 << 10,
		})
		if !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("MaxMemoryBytes=2KiB err=%v want ErrMemoryLimitExceeded", err)
		}
	})

	t.Run("corrupted_dictionary_crc_fails_closed", func(t *testing.T) {
		dbDir := t.TempDir()
		d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dbDir})
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
			DocumentFormat: collections.DocumentFormatJSON,
			Columns: []collections.ColumnStoreColumn{
				{Name: "SearchPhrase", Path: "SearchPhrase", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
				{Name: "CounterID", Path: "CounterID", ValueType: collections.ColumnStoreValueInt64, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
			},
			RetainedPayload: collections.ColumnRetainedPayloadNonColumn,
			ProfileSupport:  collections.ColumnStoreProfileBenchmarkRelaxed,
		})
		if err != nil {
			_ = d.Close()
			_ = cleanupDB()
			t.Fatalf("NewColumnCollectionOptions: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "q06_corrupt_crc", Options: colOpts}); err != nil {
			_ = d.Close()
			_ = cleanupDB()
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("q06_corrupt_crc")
		if err != nil {
			_ = d.Close()
			_ = cleanupDB()
			t.Fatalf("OpenCollection: %v", err)
		}
		const n = 2048
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			raw, _ := json.Marshal(map[string]any{
				"SearchPhrase": fmt.Sprintf("corrupt-target-%04d-%016x", i%512, uint64(i)*0x9e3779b97f4a7c15),
				"CounterID":    i,
			})
			ids[i] = []byte(fmt.Sprintf("r%04d", i))
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = d.Close()
			_ = cleanupDB()
			t.Fatalf("InsertBatch: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			_ = d.Close()
			_ = cleanupDB()
			t.Fatalf("Checkpoint: %v", err)
		}
		_ = d.Close()
		_ = cleanupDB()

		// Reopen the exact dbDir cleanly (no prior query caches populated), then
		// corrupt every .tca segment file payload on disk before querying so
		// typed_column_part metadata/dictionary CRCs must fail closed.
		d2, cleanup2, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dbDir})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() {
			_ = d2.Close()
			_ = cleanup2()
		}()
		mgr2 := collections.NewCollectionManager(d2)
		col2, err := mgr2.OpenCollection("q06_corrupt_crc")
		if err != nil {
			t.Fatalf("reopen collection: %v", err)
		}
		rootDir := d2.ColumnAssetRootDir()
		var tcaFiles []string
		_ = filepath.WalkDir(rootDir, func(path string, entry os.DirEntry, err error) error {
			if err == nil && !entry.IsDir() && strings.HasSuffix(path, ".tca") {
				tcaFiles = append(tcaFiles, path)
			}
			return nil
		})
		if len(tcaFiles) == 0 {
			t.Fatalf("expected at least one .tca file under %s", rootDir)
		}
		for _, p := range tcaFiles {
			data, err := os.ReadFile(p)
			if err != nil {
				t.Fatalf("ReadFile %s: %v", p, err)
			}
			if len(data) <= 64 {
				continue
			}
			for off := 64; off < len(data); off += 31 {
				data[off] ^= 0xff
			}
			if err := os.WriteFile(p, data, 0o600); err != nil {
				t.Fatalf("WriteFile %s: %v", p, err)
			}
		}

		got, st, err := execQ06WithScanStats(t, ctx, col2, mgr2, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
		if err == nil {
			t.Fatalf("expected corrupted dictionary/part query to fail closed, got nil error (got=%d stats=%+v)", got, st)
		}
	})
}

// BenchmarkQ06_DictOnlyCountDistinct_AB measures BEFORE (row-code scanning via
// ScanProjectedColumnsParallel) vs AFTER (zero-row-code dictionary-only fast
// path via ScanColumnStringDictionariesParallel) on SearchPhrase-like multi-part
// and single-part datasets.
func BenchmarkQ06_DictOnlyCountDistinct_AB(b *testing.B) {
	ctx := context.Background()
	plan := q06CountDistinctPlan()

	buildDataset := func(b *testing.B, name string, numParts, rowsPerPart, sharedDict, partUniqDict int) (*collections.CollectionManager, *collections.Collection, int64, func()) {
		b.Helper()
		_, mgr, col, cleanup := openQ06DictOnlyCollection(b, name, false, collections.ColumnRetainedPayloadNonColumn, nil)
		shared := make([]string, sharedDict)
		for i := range shared {
			if i == 0 {
				shared[i] = ""
			} else {
				shared[i] = fmt.Sprintf("яндекс поиск запрос %06d", i)
			}
		}
		want := make(map[string]struct{}, sharedDict+numParts*partUniqDict)
		for p := 0; p < numParts; p++ {
			partUniq := make([]string, partUniqDict)
			for i := range partUniq {
				partUniq[i] = fmt.Sprintf("p%02d-unique-phrase-%06d", p, i)
			}
			ids := make([][]byte, rowsPerPart)
			docs := make([][]byte, rowsPerPart)
			for r := 0; r < rowsPerPart; r++ {
				var s string
				switch {
				case r%10 < 7:
					// ~70% empty string (mirrors ClickBench SearchPhrase skew)
					s = shared[0]
				case r%10 < 9:
					s = shared[1+(r*17+p*31)%(sharedDict-1)]
				default:
					s = partUniq[(r*13)%partUniqDict]
				}
				want[s] = struct{}{}
				ids[r] = []byte(fmt.Sprintf("p%02d_r%07d", p, r))
				docs[r] = []byte(fmt.Sprintf(`{"SearchPhrase":%q,"CounterID":%d}`, s, r))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				cleanup()
				b.Fatalf("InsertBatch p%d: %v", p, err)
			}
		}
		return mgr, col, int64(len(want)), cleanup
	}

	b.Run("MultiPart_8x500K_4MRows_240KDistinct", func(b *testing.B) {
		mgr, col, wantDistinct, cleanup := buildDataset(b, "q06_bench_8x500k", 8, 500_000, 80_000, 20_000)
		defer cleanup()
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8})
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}

		for _, arm := range []struct {
			name            string
			disableDictOnly bool
		}{
			{"Before_CodeScan", true},
			{"After_DictOnly", false},
		} {
			b.Run(arm.name, func(b *testing.B) {
				globalStrDistinctDictOnlyForceDisable.Store(arm.disableDictOnly)
				defer globalStrDistinctDictOnlyForceDisable.Store(false)
				// Warmup + parity check outside timing.
				res, err := cp.Execute(ctx)
				if err != nil {
					b.Fatalf("warmup: %v", err)
				}
				if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != wantDistinct {
					b.Fatalf("warmup got=%+v want=%d", res.Rows, wantDistinct)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					r, err := cp.Execute(ctx)
					if err != nil {
						b.Fatalf("Execute: %v", err)
					}
					if r.Rows[0].Values[0].I64 != wantDistinct {
						b.Fatalf("got=%d want=%d", r.Rows[0].Values[0].I64, wantDistinct)
					}
				}
			})
		}
	})

	b.Run("SinglePart_1x1M_50KDistinct", func(b *testing.B) {
		mgr, col, wantDistinct, cleanup := buildDataset(b, "q06_bench_1x1m", 1, 1_000_000, 40_000, 10_000)
		defer cleanup()
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8})
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}

		for _, arm := range []struct {
			name            string
			disableDictOnly bool
		}{
			{"Before_CodeScan", true},
			{"After_DictOnly_O1", false},
		} {
			b.Run(arm.name, func(b *testing.B) {
				globalStrDistinctDictOnlyForceDisable.Store(arm.disableDictOnly)
				defer globalStrDistinctDictOnlyForceDisable.Store(false)
				res, err := cp.Execute(ctx)
				if err != nil {
					b.Fatalf("warmup: %v", err)
				}
				if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != wantDistinct {
					b.Fatalf("warmup got=%+v want=%d", res.Rows, wantDistinct)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					r, err := cp.Execute(ctx)
					if err != nil {
						b.Fatalf("Execute: %v", err)
					}
					if r.Rows[0].Values[0].I64 != wantDistinct {
						b.Fatalf("got=%d want=%d", r.Rows[0].Values[0].I64, wantDistinct)
					}
				}
			})
		}
	})
}
