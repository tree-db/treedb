package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"

	treedb "treedb.dev"
)

func openDictTopKTestCollection(t *testing.T, name string, nullableURL bool, withRLS bool) (*CollectionManager, *Collection, func()) {
	t.Helper()
	dir := t.TempDir()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	mgr := NewCollectionManager(d)
	var colOpts CollectionOptions
	cfg := fmt.Sprintf(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": %v, "owner": "typed_column_part"}
			]
		}
	}`, nullableURL)
	if err := json.Unmarshal([]byte(cfg), &colOpts); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name, Options: colOpts}); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("open col: %v", err)
	}
	if withRLS {
		col.SetRLSPolicy(RLSPolicy{
			Enabled:     true,
			TenantField: "EventDate",
		})
	}
	return mgr, col, func() {
		_ = d.Close()
		cleanup()
	}
}

func TestExecuteColumnarDictTopKFreq_MultiPartColdAndHotAndEmptyExclusion(t *testing.T) {
	ctx := context.Background()
	_, col, cleanup := openDictTopKTestCollection(t, "dict_topk_multi", true, false)
	defer cleanup()

	wantCounts := make(map[string]int64)
	var wantNulls int64

	// Insert 4 distinct parts with skewed heavy hitters, empty strings, NULLs,
	// cross-part split URLs (strong in part 0, weak in parts 1..3), and many
	// singletons so tau >= 2 prunes the long tail.
	for p := 0; p < 4; p++ {
		var ids, docs [][]byte
		add := func(url *string, counter int64, date string, n int) {
			for i := 0; i < n; i++ {
				ids = append(ids, []byte(fmt.Sprintf("p%d-%06d", p, len(ids))))
				if url == nil {
					docs = append(docs, []byte(fmt.Sprintf(`{"CounterID":%d,"EventDate":%q,"URL":null}`, counter, date)))
					wantNulls++
				} else {
					docs = append(docs, []byte(fmt.Sprintf(`{"CounterID":%d,"EventDate":%q,"URL":%q}`, counter, date, *url)))
					wantCounts[*url]++
				}
			}
		}
		empty := ""
		add(&empty, 62, "2013-07-05", 50)
		add(nil, 62, "2013-07-05", 12)
		for h := 0; h < 12; h++ {
			u := fmt.Sprintf("https://hot-%02d.example/index.html", h)
			// Vary per-part frequency so some heavy hitters are concentrated in
			// one part and only appear 1-2 times in others (tests Phase 3 lookup!).
			cnt := 25 - h
			if h == 7 {
				if p == 0 {
					cnt = 60
				} else {
					cnt = 2
				}
			}
			add(&u, 62, "2013-07-10", cnt)
		}
		// In parts 1..3, insert 64 part-local URLs with count=3 so that hot-07
		// (count=2 in parts 1..3, count=60 in part 0 -> exact global count 66)
		// falls strictly below both the top-64 seed cutoff and tau in parts 1..3,
		// proving Phase 3 cross-part lookup recovers its weak-part rows.
		if p > 0 {
			for l := 0; l < 64; l++ {
				u := fmt.Sprintf("https://local-p%d-%02d.example/page", p, l)
				add(&u, int64(100+p), "2013-07-12", 3)
			}
		}
		// 400 unique singletons per part (1600 singletons total).
		for s := 0; s < 400; s++ {
			u := fmt.Sprintf("https://tail-p%d-%04d.example/page", p, s)
			add(&u, int64(100+p), "2013-07-15", 1)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	// Clear block cache to force COLD dictionary path.
	if bc := activeColumnBlockCache(); bc != nil {
		bc.Clear()
	}

	resCold, err := col.ExecuteColumnarDictTopKFreq(ctx, ColumnarDictTopKFreqOptions{
		GroupColumn: "URL",
		TopK:        10,
		Workers:     4,
	})
	if err != nil {
		t.Fatalf("ExecuteColumnarDictTopKFreq cold: %v", err)
	}
	if !resCold.Used {
		t.Fatalf("expected cold ExecuteColumnarDictTopKFreq Used=true")
	}
	if resCold.ActiveParts != 4 || resCold.ColdDictParts != 4 || resCold.HotDictParts != 0 {
		t.Fatalf("unexpected cold part counts: active=%d hot=%d cold=%d", resCold.ActiveParts, resCold.HotDictParts, resCold.ColdDictParts)
	}
	if resCold.ThresholdTau < 2 {
		t.Fatalf("expected ThresholdTau >= 2, got %d", resCold.ThresholdTau)
	}
	if resCold.CandidatesEvaluated > 100 {
		t.Fatalf("expected singletons pruned, got CandidatesEvaluated=%d", resCold.CandidatesEvaluated)
	}
	verifyTopKGroupsExact(t, "cold", resCold.Groups, wantCounts, wantNulls, 10)
	assertGroupCount(t, "cold", resCold.Groups, "https://hot-07.example/index.html", 66)

	// Warm URL dictionary into columnBlockCache via ScanProjectedColumnsParallel,
	// then verify HOT cached dictionary path hits HotDictParts == 4.
	if _, err := col.ScanProjectedColumnsParallel(ctx, []string{"URL"}, ColumnarBatchScanOptions{
		Workers:                       2,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		ZeroCopyGranules:              true,
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil }); err != nil {
		t.Fatalf("warmup scan: %v", err)
	}

	resHot, err := col.ExecuteColumnarDictTopKFreq(ctx, ColumnarDictTopKFreqOptions{
		GroupColumn: "URL",
		TopK:        10,
		Workers:     4,
	})
	if err != nil {
		t.Fatalf("ExecuteColumnarDictTopKFreq hot: %v", err)
	}
	if !resHot.Used || resHot.HotDictParts != 4 || resHot.ColdDictParts != 0 {
		t.Fatalf("expected hot cached dict hit across all 4 parts, got used=%v hot=%d cold=%d", resHot.Used, resHot.HotDictParts, resHot.ColdDictParts)
	}
	verifyTopKGroupsExact(t, "hot", resHot.Groups, wantCounts, wantNulls, 10)
	assertGroupCount(t, "hot", resHot.Groups, "https://hot-07.example/index.html", 66)

	// ExcludeEmpty + ExcludeNull (Q13 shape: WHERE URL <> '').
	resNoEmpty, err := col.ExecuteColumnarDictTopKFreq(ctx, ColumnarDictTopKFreqOptions{
		GroupColumn:  "URL",
		ExcludeEmpty: true,
		ExcludeNull:  true,
		TopK:         10,
		Workers:      4,
	})
	if err != nil {
		t.Fatalf("ExecuteColumnarDictTopKFreq ExcludeEmpty: %v", err)
	}
	if !resNoEmpty.Used {
		t.Fatalf("expected ExcludeEmpty Used=true")
	}
	wantNoEmpty := make(map[string]int64, len(wantCounts))
	for k, v := range wantCounts {
		if k != "" {
			wantNoEmpty[k] = v
		}
	}
	for _, g := range resNoEmpty.Groups {
		if g.IsNull || g.Value == "" {
			t.Fatalf("ExcludeEmpty/ExcludeNull leaked forbidden group: %+v", g)
		}
	}
	verifyTopKGroupsExact(t, "no_empty", resNoEmpty.Groups, wantNoEmpty, 0, 10)

	// Filtered path (Q37 shape: CounterID = 62 AND URL <> '').
	resFiltered, err := col.ExecuteColumnarDictTopKFreq(ctx, ColumnarDictTopKFreqOptions{
		GroupColumn:   "URL",
		ExcludeEmpty:  true,
		ExcludeNull:   true,
		FilterColumns: []string{"CounterID"},
		ZonePredicates: []ColumnZonePredicate{
			{Column: "CounterID", Op: ColumnZoneOpEq, IntVal: 62},
		},
		FilterGranule: func(_ int, batch *ProjectedColumnBatch, selBuf []int, _ *[]uint8) ([]int, bool, error) {
			vals := batch.Columns[0].Int64s
			for r := 0; r < batch.Rows; r++ {
				if vals[r] == 62 {
					selBuf = append(selBuf, r)
				}
			}
			return selBuf, len(selBuf) == batch.Rows, nil
		},
		TopK:    10,
		Workers: 4,
	})
	if err != nil {
		t.Fatalf("ExecuteColumnarDictTopKFreq filtered: %v", err)
	}
	if !resFiltered.Used {
		t.Fatalf("expected filtered Used=true")
	}
	// Only heavy hitters had CounterID=62 (tail rows had CounterID=100+p).
	wantFiltered := make(map[string]int64)
	for k, v := range wantNoEmpty {
		if v >= 4 {
			wantFiltered[k] = v
		}
	}
	verifyTopKGroupsExact(t, "filtered", resFiltered.Groups, wantFiltered, 0, 10)
}

func TestExecuteColumnarDictTopKFreq_SinglePartTiesEmptyAndFallbacks(t *testing.T) {
	ctx := context.Background()

	// 1. Empty collection (no manifest yet -> graceful fallback, 0 groups).
	t.Run("EmptyCollection", func(t *testing.T) {
		_, col, cleanup := openDictTopKTestCollection(t, "dict_topk_empty", false, false)
		defer cleanup()
		res, err := col.ExecuteColumnarDictTopKFreq(ctx, ColumnarDictTopKFreqOptions{
			GroupColumn: "URL",
			TopK:        10,
		})
		if err != nil {
			t.Fatalf("empty: %v", err)
		}
		if res.Used || len(res.Groups) != 0 {
			t.Fatalf("expected Used=false len=0 on manifest-less empty collection, got used=%v len=%d", res.Used, len(res.Groups))
		}
	})

	// 2. Single part with huge tie group at boundary K using ColAsc & ColDesc shortcut.
	t.Run("SinglePartTieShortcut", func(t *testing.T) {
		_, col, cleanup := openDictTopKTestCollection(t, "dict_topk_single_tie", false, false)
		defer cleanup()
		var ids, docs [][]byte
		for i := 0; i < 2; i++ {
			u := fmt.Sprintf("https://top-%d.example/", i)
			for r := 0; r < 10; r++ {
				ids = append(ids, []byte(fmt.Sprintf("top-%d-%d", i, r)))
				docs = append(docs, []byte(fmt.Sprintf(`{"CounterID":1,"EventDate":"2013-07-01","URL":%q}`, u)))
			}
		}
		for i := 0; i < 50; i++ {
			u := fmt.Sprintf("https://tie-%03d.example/", i)
			for r := 0; r < 3; r++ {
				ids = append(ids, []byte(fmt.Sprintf("tie-%d-%d", i, r)))
				docs = append(docs, []byte(fmt.Sprintf(`{"CounterID":1,"EventDate":"2013-07-01","URL":%q}`, u)))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}

		// MaxCandidates=5 is smaller than the 50-way tie at count=3, so ColAsc/ColDesc
		// must take the exact sorted code shortcut while General falls back.
		resAsc, err := col.ExecuteColumnarDictTopKFreq(ctx, ColumnarDictTopKFreqOptions{
			GroupColumn:    "URL",
			TopK:           5,
			MaxCandidates:  5,
			SecondaryOrder: ColumnarDictTopKSecondaryColAsc,
		})
		if err != nil || !resAsc.Used || len(resAsc.Groups) != 5 {
			t.Fatalf("ColAsc shortcut: used=%v len=%d err=%v", resAsc.Used, len(resAsc.Groups), err)
		}
		// Must include top-0, top-1, and tie-000, tie-001, tie-002!
		gotVals := make([]string, len(resAsc.Groups))
		for i, g := range resAsc.Groups {
			gotVals[i] = g.Value
		}
		sort.Strings(gotVals)
		wantAsc := []string{
			"https://tie-000.example/",
			"https://tie-001.example/",
			"https://tie-002.example/",
			"https://top-0.example/",
			"https://top-1.example/",
		}
		for i := range wantAsc {
			if gotVals[i] != wantAsc[i] {
				t.Fatalf("ColAsc mismatch got=%v want=%v", gotVals, wantAsc)
			}
		}

		resGen, err := col.ExecuteColumnarDictTopKFreq(ctx, ColumnarDictTopKFreqOptions{
			GroupColumn:    "URL",
			TopK:           5,
			MaxCandidates:  5,
			SecondaryOrder: ColumnarDictTopKSecondaryGeneral,
		})
		if err != nil || resGen.Used {
			t.Fatalf("expected General secondary with >MaxCandidates ties to fallback cleanly, got used=%v err=%v", resGen.Used, err)
		}
	})

	// 3. Uniform flat multi-part data -> tau < 2 -> clean Used=false fallback.
	t.Run("UniformFlatFallback", func(t *testing.T) {
		_, col, cleanup := openDictTopKTestCollection(t, "dict_topk_uniform", false, false)
		defer cleanup()
		for p := 0; p < 3; p++ {
			var ids, docs [][]byte
			for i := 0; i < 300; i++ {
				u := fmt.Sprintf("https://uniq-p%d-%04d.example/", p, i)
				ids = append(ids, []byte(fmt.Sprintf("p%d-%04d", p, i)))
				docs = append(docs, []byte(fmt.Sprintf(`{"CounterID":1,"EventDate":"2013-07-01","URL":%q}`, u)))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch %d: %v", p, err)
			}
		}
		res, err := col.ExecuteColumnarDictTopKFreq(ctx, ColumnarDictTopKFreqOptions{
			GroupColumn: "URL",
			TopK:        10,
		})
		if err != nil {
			t.Fatalf("uniform err: %v", err)
		}
		if res.Used {
			t.Fatalf("expected uniform all-singleton multi-part data to fallback cleanly (Used=false)")
		}
	})

	// 4. Mutations -> clean Used=false fallback.
	t.Run("MutationsFallback", func(t *testing.T) {
		_, col, cleanup := openDictTopKTestCollection(t, "dict_topk_mut", false, false)
		defer cleanup()
		var ids, docs [][]byte
		for i := 0; i < 50; i++ {
			ids = append(ids, []byte(fmt.Sprintf("id-%03d", i)))
			docs = append(docs, []byte(`{"CounterID":1,"EventDate":"2013-07-01","URL":"https://a.example/"}`))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if err := col.Delete([]byte("id-000")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		res, err := col.ExecuteColumnarDictTopKFreq(ctx, ColumnarDictTopKFreqOptions{
			GroupColumn: "URL",
			TopK:        5,
		})
		if err != nil || res.Used {
			t.Fatalf("expected mutations fallback Used=false err=nil, got used=%v err=%v", res.Used, err)
		}
	})

	// 5. Non-bypass RLS -> clean Used=false fallback.
	t.Run("RLSFallback", func(t *testing.T) {
		_, col, cleanup := openDictTopKTestCollection(t, "dict_topk_rls", false, false)
		defer cleanup()
		if _, err := col.InsertBatch([][]byte{[]byte("id-1")}, [][]byte{[]byte(`{"CounterID":7,"EventDate":"2013-07-01","URL":"https://rls.example/"}`)}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "EventDate"})
		adminCtx := WithPrincipal(ctx, Principal{AllowBypass: true})
		tenantCtx := WithPrincipal(ctx, Principal{TenantID: "2013-07-01"})
		res, err := col.ExecuteColumnarDictTopKFreq(tenantCtx, ColumnarDictTopKFreqOptions{
			GroupColumn: "URL",
			TopK:        5,
		})
		if err != nil || res.Used {
			t.Fatalf("expected non-bypass RLS fallback Used=false err=nil, got used=%v err=%v", res.Used, err)
		}
		resBypass, err := col.ExecuteColumnarDictTopKFreq(adminCtx, ColumnarDictTopKFreqOptions{
			GroupColumn: "URL",
			TopK:        5,
		})
		if err != nil || !resBypass.Used {
			t.Fatalf("expected RLS bypass Used=true err=nil, got used=%v err=%v", resBypass.Used, err)
		}
	})

	// 6. MinDictEntries metadata-only pre-check skips Phase 1 row-code scans entirely.
	t.Run("MinDictEntriesMetadataPreCheckSkipsRowScan", func(t *testing.T) {
		_, col, cleanup := openDictTopKTestCollection(t, "dict_topk_min_meta", false, false)
		defer cleanup()
		var ids, docs [][]byte
		for i := 0; i < 100; i++ {
			ids = append(ids, []byte(fmt.Sprintf("id-%04d", i)))
			docs = append(docs, []byte(fmt.Sprintf(`{"CounterID":1,"EventDate":"2013-07-01","URL":"https://small-%02d.example/"}`, i%10)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		res, err := col.ExecuteColumnarDictTopKFreq(ctx, ColumnarDictTopKFreqOptions{
			GroupColumn:    "URL",
			TopK:           5,
			MinDictEntries: 512,
		})
		if err != nil || res.Used {
			t.Fatalf("expected MinDictEntries pre-check fallback Used=false err=nil, got used=%v err=%v", res.Used, err)
		}
		if res.ScanStats.RowsScanned != 0 || res.ScanStats.GranulesScanned != 0 {
			t.Fatalf("expected metadata-only pre-check to scan 0 rows/granules, got %+v", res.ScanStats)
		}
	})

	// 7. Candidate cap enforcement on single-part (K > MaxCandidates) & multi-part (numActive*K > MaxCandidates) & tight MaxMem seed decode.
	t.Run("CandidateCapAndTightMaxMemFallbacks", func(t *testing.T) {
		_, col, cleanup := openDictTopKTestCollection(t, "dict_topk_caps", false, false)
		defer cleanup()
		for p := 0; p < 3; p++ {
			var ids, docs [][]byte
			for i := 0; i < 120; i++ {
				ids = append(ids, []byte(fmt.Sprintf("p%d-%04d", p, i)))
				docs = append(docs, []byte(fmt.Sprintf(`{"CounterID":1,"EventDate":"2013-07-01","URL":"https://cap-p%d-%03d.example/%s"}`, p, i%40, "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch %d: %v", p, err)
			}
		}
		// MaxCandidates smaller than numActive -> fallback before seeding.
		resSmallCap, err := col.ExecuteColumnarDictTopKFreq(ctx, ColumnarDictTopKFreqOptions{
			GroupColumn:   "URL",
			TopK:          10,
			MaxCandidates: 2,
		})
		if err != nil || resSmallCap.Used {
			t.Fatalf("expected MaxCandidates < numActive fallback, got used=%v err=%v", resSmallCap.Used, err)
		}
		// Tight MaxMem allows Phase 1 counts (3 * 40 * 4 = 480 B) but rejects Phase 2 seed strings cleanly.
		resTightMem, err := col.ExecuteColumnarDictTopKFreq(ctx, ColumnarDictTopKFreqOptions{
			GroupColumn: "URL",
			TopK:        10,
			MaxMem:      768,
		})
		if err != nil || resTightMem.Used {
			t.Fatalf("expected tight MaxMem seed decode fallback, got used=%v err=%v", resTightMem.Used, err)
		}
	})
}

func TestExecuteColumnarDictTopKFreq_CorruptDictionaryFailsClosed(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := NewCollectionManager(d)
	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "dict_topk_corrupt", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("dict_topk_corrupt")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}
	var ids, docs [][]byte
	for i := 0; i < 64; i++ {
		ids = append(ids, []byte(fmt.Sprintf("id-%04d", i)))
		docs = append(docs, []byte(fmt.Sprintf(`{"URL":"https://corrupt-%02d.example/path"}`, i%8)))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// Corrupt a byte inside the .tca asset file and verify ExecuteColumnarDictTopKFreq
	// fails closed (non-nil error) instead of silently falling back or returning garbage.
	var tcaFiles []string
	_ = filepath.Walk(dir, func(p string, info os.FileInfo, walkErr error) error {
		if walkErr == nil && info != nil && !info.IsDir() && filepath.Ext(p) == ".tca" {
			tcaFiles = append(tcaFiles, p)
		}
		return nil
	})
	if len(tcaFiles) == 0 {
		t.Fatalf("expected at least one .tca file in %s", dir)
	}
	for _, p := range tcaFiles {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read %s: %v", p, err)
		}
		if len(b) > 64 {
			b[len(b)/2] ^= 0xff
			if err := os.WriteFile(p, b, 0o600); err != nil {
				t.Fatalf("write corrupt %s: %v", p, err)
			}
		}
	}
	if bc := activeColumnBlockCache(); bc != nil {
		bc.Clear()
	}
	resetColumnAssetVerifiedSectionCache()
	globalColumnPartHeaderCache.clear()

	res, err := col.ExecuteColumnarDictTopKFreq(ctx, ColumnarDictTopKFreqOptions{
		GroupColumn:   "URL",
		TopK:          5,
		ReadIntegrity: ColumnAssetReadIntegrityVerify,
	})
	if err == nil {
		t.Fatalf("expected corrupt .tca to fail closed with error, got res=%+v", res)
	}
}

func verifyTopKGroupsExact(t *testing.T, label string, got []ColumnarDictTopKGroup, wantCounts map[string]int64, wantNulls int64, k int) {
	t.Helper()
	type entry struct {
		val    string
		isNull bool
		cnt    int64
	}
	var want []entry
	for s, c := range wantCounts {
		want = append(want, entry{val: s, cnt: c})
	}
	if wantNulls > 0 {
		want = append(want, entry{isNull: true, cnt: wantNulls})
	}
	sort.Slice(want, func(i, j int) bool {
		if want[i].cnt != want[j].cnt {
			return want[i].cnt > want[j].cnt
		}
		if want[i].isNull != want[j].isNull {
			return !want[i].isNull
		}
		return want[i].val < want[j].val
	})
	gotSorted := make([]entry, len(got))
	for i, g := range got {
		gotSorted[i] = entry{val: g.Value, isNull: g.IsNull, cnt: g.Count}
	}
	sort.Slice(gotSorted, func(i, j int) bool {
		if gotSorted[i].cnt != gotSorted[j].cnt {
			return gotSorted[i].cnt > gotSorted[j].cnt
		}
		if gotSorted[i].isNull != gotSorted[j].isNull {
			return !gotSorted[i].isNull
		}
		return gotSorted[i].val < gotSorted[j].val
	})
	limit := min(k, len(want))
	if len(gotSorted) < limit {
		t.Fatalf("%s: got %d groups, want at least %d", label, len(gotSorted), limit)
	}
	for i := 0; i < limit; i++ {
		if gotSorted[i] != want[i] {
			t.Fatalf("%s rank %d: got %+v want %+v", label, i, gotSorted[i], want[i])
		}
	}
}

func assertGroupCount(t *testing.T, label string, groups []ColumnarDictTopKGroup, val string, want int64) {
	t.Helper()
	for _, g := range groups {
		if !g.IsNull && g.Value == val {
			if g.Count != want {
				t.Fatalf("%s: group %q count=%d, want %d", label, val, g.Count, want)
			}
			return
		}
	}
	t.Fatalf("%s: missing expected group %q (want count %d)", label, val, want)
}
