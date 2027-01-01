package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"sync"
	"testing"
	"unsafe"

	treedb "treedb.dev"
	"treedb.dev/internal/typedcolumn"
)

func TestColumnTopKBound_StringMonotonicAndConcurrent(t *testing.T) {
	// ASC: tightens strictly downward (smaller string is tighter).
	asc := &ColumnTopKBound{Column: "event_time", Desc: false, IsString: true}
	if _, ok := asc.StringCutoff(); ok {
		t.Fatalf("expected inactive initial ASC string cutoff")
	}
	if _, ok := asc.Current(); ok {
		t.Fatalf("expected inactive initial int64 cutoff on string bound")
	}
	if asc.hasActiveBound() {
		t.Fatalf("expected hasActiveBound=false initially")
	}

	// Verify defensive cloning against caller-mutated unsafe string backing bytes.
	buf := []byte("2013-07-15 12:00:00")
	asc.UpdateString(unsafe.String(unsafe.SliceData(buf), len(buf)))
	buf[0] = '9'
	got, ok := asc.StringCutoff()
	if !ok || got != "2013-07-15 12:00:00" {
		t.Fatalf("ASC cutoff=%q ok=%v want %q true", got, ok, "2013-07-15 12:00:00")
	}
	if !asc.hasActiveBound() {
		t.Fatalf("expected hasActiveBound=true after UpdateString")
	}
	// Larger or equal strings must NOT loosen ASC bound.
	asc.UpdateString("2013-07-20 00:00:00")
	asc.UpdateString("2013-07-15 12:00:00")
	if got, _ := asc.StringCutoff(); got != "2013-07-15 12:00:00" {
		t.Fatalf("ASC bound loosened to %q", got)
	}
	// Smaller string tightens ASC bound, including empty string "".
	asc.UpdateString("2013-07-02 00:00:00")
	if got, _ := asc.StringCutoff(); got != "2013-07-02 00:00:00" {
		t.Fatalf("ASC bound=%q want 2013-07-02 00:00:00", got)
	}
	asc.UpdateString("")
	if got, ok := asc.StringCutoff(); !ok || got != "" {
		t.Fatalf("ASC empty string cutoff=(%q,%v) want (\"\",true)", got, ok)
	}

	// DESC: tightens strictly upward (larger string is tighter).
	desc := &ColumnTopKBound{Column: "event_time", Desc: true, IsString: true}
	desc.UpdateString("")
	if got, ok := desc.StringCutoff(); !ok || got != "" {
		t.Fatalf("DESC empty string cutoff=(%q,%v) want (\"\",true)", got, ok)
	}
	desc.UpdateString("2013-07-10 00:00:00")
	desc.UpdateString("2013-07-05 00:00:00") // smaller must not loosen
	if got, _ := desc.StringCutoff(); got != "2013-07-10 00:00:00" {
		t.Fatalf("DESC bound=%q want 2013-07-10 00:00:00", got)
	}
	desc.UpdateString("2013-07-25 23:59:59")
	if got, _ := desc.StringCutoff(); got != "2013-07-25 23:59:59" {
		t.Fatalf("DESC bound=%q want 2013-07-25 23:59:59", got)
	}

	// Concurrent stress test under -race.
	for _, isDesc := range []bool{false, true} {
		b := &ColumnTopKBound{Column: "ts", Desc: isDesc, IsString: true}
		var wg sync.WaitGroup
		const workers = 8
		const iters = 200
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 0; i < iters; i++ {
					v := fmt.Sprintf("2013-07-%02d %02d:%02d:%02d", 1+(i+id)%28, id, i/60, i%60)
					b.UpdateString(v)
					_, _ = b.StringCutoff()
				}
			}(w)
		}
		wg.Wait()
		got, ok := b.StringCutoff()
		if !ok {
			t.Fatalf("desc=%v expected active bound after concurrent updates", isDesc)
		}
		wantMin := "2013-07-01 00:00:00"
		wantMax := ""
		for w := 0; w < workers; w++ {
			for i := 0; i < iters; i++ {
				v := fmt.Sprintf("2013-07-%02d %02d:%02d:%02d", 1+(i+w)%28, w, i/60, i%60)
				if v < wantMin {
					wantMin = v
				}
				if v > wantMax {
					wantMax = v
				}
			}
		}
		want := wantMin
		if isDesc {
			want = wantMax
		}
		if got != want {
			t.Fatalf("desc=%v concurrent final cutoff=%q want %q", isDesc, got, want)
		}
	}
}

func TestColumnarZoneOrderSupportsField_IntAndDictString(t *testing.T) {
	cases := []struct {
		name  string
		field TypedStorageField
		want  bool
	}{
		{name: "int64", field: TypedStorageField{ValueType: ColumnStoreValueInt64}, want: true},
		{name: "int32", field: TypedStorageField{ValueType: ColumnStoreValueInt32}, want: true},
		{name: "uint32", field: TypedStorageField{ValueType: ColumnStoreValueUint32}, want: true},
		{name: "uint64_unsupported", field: TypedStorageField{ValueType: ColumnStoreValueUint64}, want: false},
		{name: "dict_string_non_null", field: TypedStorageField{ValueType: ColumnStoreValueString, Dictionary: true, Nullable: false}, want: true},
		{name: "dict_string_nullable", field: TypedStorageField{ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true}, want: true},
		{name: "non_dict_string", field: TypedStorageField{ValueType: ColumnStoreValueString, Dictionary: false}, want: false},
		{name: "double", field: TypedStorageField{ValueType: ColumnStoreValueDouble}, want: false},
		{name: "bool", field: TypedStorageField{ValueType: ColumnStoreValueBool}, want: false},
		{name: "bytes", field: TypedStorageField{ValueType: ColumnStoreValueBytes}, want: false},
	}
	for _, tc := range cases {
		if got := ColumnarZoneOrderSupportsField(tc.field); got != tc.want {
			t.Errorf("%s: ColumnarZoneOrderSupportsField=%v want %v", tc.name, got, tc.want)
		}
	}
}

func openStringZoneOrderTestCollection(tb testing.TB, name string, numParts, rowsPerPart int, shuffle, withNullParts bool) *Collection {
	tb.Helper()
	dir := tb.TempDir()
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	tb.Cleanup(func() {
		_ = cleanup()
	})
	mgr := NewCollectionManager(backend)
	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"omit_primary_key_index": true,
			"columns": [
				{"name": "event_time", "path": "event_time", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "opt_event_time", "path": "opt_event_time", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "seq", "path": "seq", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "url", "path": "url", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name, Options: colOpts}); err != nil {
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		tb.Fatalf("OpenCollection: %v", err)
	}

	order := make([]int, numParts)
	for i := range order {
		order[i] = i
	}
	if shuffle {
		for i := range order {
			j := (i*7 + 5) % numParts
			order[i], order[j] = order[j], order[i]
		}
	}

	rowSeq := 0
	for _, p := range order {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("r-%08d", rowSeq))
			rowSeq++
			day := 1 + p
			sec := i
			ts := fmt.Sprintf("2013-07-%02d %02d:%02d:%02d", day, (sec/3600)%24, (sec/60)%60, sec%60)
			docs[i] = []byte(fmt.Sprintf(`{"event_time":%q,"opt_event_time":%q,"seq":%d,"url":"https://example.test/p%02d/%05d"}`, ts, ts, p*10000+i, p, i))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("InsertBatch p=%d: %v", p, err)
		}
	}

	if withNullParts {
		// All-NULL opt_event_time part.
		nullIDs := make([][]byte, rowsPerPart)
		nullDocs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			nullIDs[i] = []byte(fmt.Sprintf("r-%08d", rowSeq))
			rowSeq++
			ts := fmt.Sprintf("2013-08-01 00:%02d:%02d", (i/60)%60, i%60)
			nullDocs[i] = []byte(fmt.Sprintf(`{"event_time":%q,"opt_event_time":null,"seq":%d,"url":"https://null.example/%d"}`, ts, 900000+i, i))
		}
		if _, err := col.InsertBatch(nullIDs, nullDocs); err != nil {
			tb.Fatalf("InsertBatch all-null: %v", err)
		}

		// All-Missing (omitted JSON key) opt_event_time part.
		missIDs := make([][]byte, rowsPerPart)
		missDocs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			missIDs[i] = []byte(fmt.Sprintf("r-%08d", rowSeq))
			rowSeq++
			ts := fmt.Sprintf("2013-08-02 00:%02d:%02d", (i/60)%60, i%60)
			missDocs[i] = []byte(fmt.Sprintf(`{"event_time":%q,"seq":%d,"url":"https://missing.example/%d"}`, ts, 920000+i, i))
		}
		if _, err := col.InsertBatch(missIDs, missDocs); err != nil {
			tb.Fatalf("InsertBatch all-missing: %v", err)
		}

		// Partial-NULL/Missing + high timestamp part.
		partNullIDs := make([][]byte, rowsPerPart)
		partNullDocs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			partNullIDs[i] = []byte(fmt.Sprintf("r-%08d", rowSeq))
			rowSeq++
			ts := fmt.Sprintf("2013-08-05 00:%02d:%02d", (i/60)%60, i%60)
			switch {
			case i%10 == 0:
				partNullDocs[i] = []byte(fmt.Sprintf(`{"event_time":%q,"opt_event_time":null,"seq":%d,"url":"https://partnull.example/%d"}`, ts, 950000+i, i))
			case i%10 == 1:
				partNullDocs[i] = []byte(fmt.Sprintf(`{"event_time":%q,"seq":%d,"url":"https://partnull.example/%d"}`, ts, 950000+i, i))
			default:
				partNullDocs[i] = []byte(fmt.Sprintf(`{"event_time":%q,"opt_event_time":%q,"seq":%d,"url":"https://partnull.example/%d"}`, ts, ts, 950000+i, i))
			}
		}
		if _, err := col.InsertBatch(partNullIDs, partNullDocs); err != nil {
			tb.Fatalf("InsertBatch partial-null: %v", err)
		}
	}

	return col
}

func projectedStringAt(col ProjectedColumnSlice, r int) (string, bool) {
	if col.Valid != nil && !col.Valid[r] {
		return "", false
	}
	if col.Missing != nil && col.Missing[r] {
		return "", false
	}
	if col.DictCodes != nil {
		code := int(col.DictCodes[r])
		if len(col.Dict) > 0 {
			return col.Dict[code], true
		}
		if len(col.DictOffsets) > code+1 {
			return string(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]]), true
		}
		if len(col.DictBytes) > code {
			return string(col.DictBytes[code]), true
		}
	}
	if len(col.Strings) > r {
		return col.Strings[r], true
	}
	return "", false
}

func TestScanProjectedColumnsParallel_StringOrderByZoneAndNulls(t *testing.T) {
	const numDataParts = 12
	const rowsPerPart = 50
	col := openStringZoneOrderTestCollection(t, "str_zone_order_nulls", numDataParts, rowsPerPart, true, true)
	const totalParts = numDataParts + 3

	// 1. ASC ordering on non-nullable `event_time` (cold and warm cache).
	for pass := 0; pass < 2; pass++ {
		if pass == 0 {
			globalColumnMetaStringMinMaxCache.reset()
			globalColumnPartHeaderCache.clear()
		}
		var ascMins []string
		stats, err := col.ScanProjectedColumnsParallel(
			context.Background(),
			[]string{"event_time"},
			ColumnarBatchScanOptions{
				Workers:           1,
				OrderByZoneColumn: "event_time",
				OrderByZoneDesc:   false,
			},
			func(_ int, batch *ProjectedColumnBatch) error {
				minS, _ := projectedStringAt(batch.Columns[0], 0)
				for r := 1; r < batch.Rows; r++ {
					s, _ := projectedStringAt(batch.Columns[0], r)
					if s < minS {
						minS = s
					}
				}
				ascMins = append(ascMins, minS)
				return nil
			},
		)
		if err != nil {
			t.Fatalf("pass=%d ASC scan: %v", pass, err)
		}
		if stats.PartsScanned != totalParts {
			t.Fatalf("pass=%d ASC PartsScanned=%d want %d", pass, stats.PartsScanned, totalParts)
		}
		for i := 1; i < len(ascMins); i++ {
			if ascMins[i] < ascMins[i-1] {
				t.Fatalf("pass=%d ASC string part mins out of order at %d: %v", pass, i, ascMins)
			}
		}
	}

	// 2. DESC ordering on non-nullable `event_time`.
	var descMaxs []string
	_, err := col.ScanProjectedColumnsParallel(
		context.Background(),
		[]string{"event_time"},
		ColumnarBatchScanOptions{
			Workers:           1,
			OrderByZoneColumn: "event_time",
			OrderByZoneDesc:   true,
		},
		func(_ int, batch *ProjectedColumnBatch) error {
			maxS, _ := projectedStringAt(batch.Columns[0], 0)
			for r := 1; r < batch.Rows; r++ {
				s, _ := projectedStringAt(batch.Columns[0], r)
				if s > maxS {
					maxS = s
				}
			}
			descMaxs = append(descMaxs, maxS)
			return nil
		},
	)
	if err != nil {
		t.Fatalf("DESC scan: %v", err)
	}
	for i := 1; i < len(descMaxs); i++ {
		if descMaxs[i] > descMaxs[i-1] {
			t.Fatalf("DESC string part maxs out of order at %d: %v", i, descMaxs)
		}
	}

	// 3. NULLS FIRST on nullable `opt_event_time`: all 3 NULL/Missing parts must
	//    arrive FIRST and must NEVER be pruned even with an active string cutoff.
	//    Cutoff "2013-07-02 00:00:00" equals the exact Min of day-2 part -> tie-safe
	//    pruning MUST keep both day-1 and day-2 parts plus all 3 NULL/Missing parts (5 total)!
	topKFirst := &ColumnTopKBound{Column: "opt_event_time", Desc: false, IsString: true}
	topKFirst.UpdateString("2013-07-02 00:00:00")
	var nullArrival []bool
	stats, err := col.ScanProjectedColumnsParallel(
		context.Background(),
		[]string{"opt_event_time"},
		ColumnarBatchScanOptions{
			Workers:              1,
			TopKBound:            topKFirst,
			OrderByZoneColumn:    "opt_event_time",
			OrderByZoneDesc:      false,
			OrderByZoneNullsLast: false,
		},
		func(_ int, batch *ProjectedColumnBatch) error {
			hasNull := false
			for r := 0; r < batch.Rows; r++ {
				if _, valid := projectedStringAt(batch.Columns[0], r); !valid {
					hasNull = true
					break
				}
			}
			nullArrival = append(nullArrival, hasNull)
			return nil
		},
	)
	if err != nil {
		t.Fatalf("NULLS FIRST scan: %v", err)
	}
	nullPartsSeen := 0
	seenNonNull := false
	for idx, hasNull := range nullArrival {
		if hasNull {
			if seenNonNull {
				t.Fatalf("NULLS FIRST dispatched NULL/Missing part after non-null part at %d: %v", idx, nullArrival)
			}
			nullPartsSeen++
		} else {
			seenNonNull = true
		}
	}
	if nullPartsSeen != 3 {
		t.Fatalf("NULLS FIRST saw %d null/missing parts, want 3 (arrival=%v)", nullPartsSeen, nullArrival)
	}
	if stats.PartsScanned != 5 || stats.PartsPruned != totalParts-5 {
		t.Fatalf("NULLS FIRST stats=%+v want PartsScanned=5 PartsPruned=%d", stats, totalParts-5)
	}

	// 4. NULLS LAST on nullable `opt_event_time` with tie boundary "2013-07-02 00:00:00":
	//    prunes all-NULL, all-Missing, high partial-NULL, and all parts with Min > cutoff;
	//    keeps ONLY day-1 and day-2 (tie-safe Min == cutoff)!
	topKLast := &ColumnTopKBound{Column: "opt_event_time", Desc: false, IsString: true}
	topKLast.UpdateString("2013-07-02 00:00:00")
	stats, err = col.ScanProjectedColumnsParallel(
		context.Background(),
		[]string{"opt_event_time"},
		ColumnarBatchScanOptions{
			Workers:              4,
			TopKBound:            topKLast,
			OrderByZoneColumn:    "opt_event_time",
			OrderByZoneDesc:      false,
			OrderByZoneNullsLast: true,
		},
		func(_ int, _ *ProjectedColumnBatch) error { return nil },
	)
	if err != nil {
		t.Fatalf("NULLS LAST scan: %v", err)
	}
	if stats.PartsScanned != 2 || stats.PartsPruned != totalParts-2 {
		t.Fatalf("NULLS LAST stats=%+v want PartsScanned=2 PartsPruned=%d", stats, totalParts-2)
	}

	// 5. ReadIntegrityVerify disables pre-read pruning, yet post-dict TopK pruning
	//    still skips payload decode for pruned parts and keeps tie-safe parity.
	topKVerify := &ColumnTopKBound{Column: "opt_event_time", Desc: false, IsString: true}
	topKVerify.UpdateString("2013-07-02 00:00:00")
	statsVerify, err := col.ScanProjectedColumnsParallel(
		context.Background(),
		[]string{"opt_event_time"},
		ColumnarBatchScanOptions{
			Workers:              2,
			ReadIntegrity:        ColumnAssetReadIntegrityVerify,
			TopKBound:            topKVerify,
			OrderByZoneColumn:    "opt_event_time",
			OrderByZoneDesc:      false,
			OrderByZoneNullsLast: true,
		},
		func(_ int, _ *ProjectedColumnBatch) error { return nil },
	)
	if err != nil {
		t.Fatalf("ReadIntegrityVerify scan: %v", err)
	}
	if statsVerify.PartsScanned != 2 || statsVerify.PartsPruned != totalParts-2 {
		t.Fatalf("ReadIntegrityVerify stats=%+v want PartsScanned=2 PartsPruned=%d", statsVerify, totalParts-2)
	}
}

func TestScanProjectedColumnsParallel_StringDynamicTopKPrunesOver90PctParts(t *testing.T) {
	const numParts = 24
	const rowsPerPart = 100
	const k = 10
	col := openStringZoneOrderTestCollection(t, "str_dynamic_topk_90pct", numParts, rowsPerPart, true, false)

	for _, desc := range []bool{false, true} {
		dirName := "ASC"
		if desc {
			dirName = "DESC"
		}
		t.Run(dirName, func(t *testing.T) {
			cache := newColumnBlockCache(32 << 20)
			restoreCache := setGlobalColumnBlockCacheForTest(cache)
			t.Cleanup(restoreCache)
			for pass := 0; pass < 2; pass++ {
				if pass == 0 {
					globalColumnMetaStringMinMaxCache.reset()
					globalColumnPartHeaderCache.clear()
				}
				topK := &ColumnTopKBound{Column: "event_time", Desc: desc, IsString: true}
				var mu sync.Mutex
				var top []string
				var stats ColumnarBatchScanStats
				var scanErr error

				dictDecodes := i1DictPruneDeltaDictDecodes(func() {
					stats, scanErr = col.ScanProjectedColumnsParallel(
						context.Background(),
						[]string{"event_time", "url"},
						ColumnarBatchScanOptions{
							Workers:                       8,
							TopKBound:                     topK,
							OrderByZoneColumn:             "event_time",
							OrderByZoneDesc:               desc,
							SkipStringDictMaterialization: true,
							SkipDictBytesMaterialization:  true,
						},
						func(_ int, batch *ProjectedColumnBatch) error {
							local := make([]string, batch.Rows)
							for r := 0; r < batch.Rows; r++ {
								local[r], _ = projectedStringAt(batch.Columns[0], r)
							}
							mu.Lock()
							top = append(top, local...)
							if desc {
								sort.Slice(top, func(i, j int) bool { return top[i] > top[j] })
							} else {
								sort.Slice(top, func(i, j int) bool { return top[i] < top[j] })
							}
							if len(top) > k {
								top = top[:k]
							}
							if len(top) == k {
								topK.UpdateString(top[k-1])
							}
							mu.Unlock()
							return nil
						},
					)
				})
				if scanErr != nil {
					t.Fatalf("pass=%d ScanProjectedColumnsParallel(%s): %v", pass, dirName, scanErr)
				}
				if stats.PartsTotal != numParts {
					t.Fatalf("pass=%d PartsTotal=%d want %d", pass, stats.PartsTotal, numParts)
				}
				if stats.PartsPruned < 22 || stats.PartsScanned > 2 {
					t.Fatalf("pass=%d %s stats=%+v want PartsPruned>=22 PartsScanned<=2", pass, dirName, stats)
				}
				// With canDeferEarlyDicts, each scanned part decodes event_time early
				// for string TopK pruning and url lazily after surviving (at most 2
				// per-column dictionary decode calls per scanned part; pruned parts
				// must decode 0 dicts, and warm pass > 0 must hit cache with 0 decodes).
				maxDictDecodes := int64(2 * stats.PartsScanned)
				if pass > 0 {
					maxDictDecodes = 0
				}
				if dictDecodes > maxDictDecodes {
					t.Fatalf("pass=%d %s dictDecodes=%d > maxDictDecodes=%d (PartsScanned=%d; pruned parts must not decode dicts)", pass, dirName, dictDecodes, maxDictDecodes, stats.PartsScanned)
				}
				if len(top) != k {
					t.Fatalf("pass=%d %s got %d top values, want %d", pass, dirName, len(top), k)
				}
				for i := 0; i < k; i++ {
					var want string
					if desc {
						sec := rowsPerPart - 1 - i
						want = fmt.Sprintf("2013-07-%02d %02d:%02d:%02d", numParts, (sec/3600)%24, (sec/60)%60, sec%60)
					} else {
						sec := i
						want = fmt.Sprintf("2013-07-01 %02d:%02d:%02d", (sec/3600)%24, (sec/60)%60, sec%60)
					}
					if top[i] != want {
						t.Fatalf("pass=%d %s top[%d]=%q want %q", pass, dirName, i, top[i], want)
					}
				}
			}
		})
	}
}

func TestTypedColumnAdapterComputeBlockMaskWithTopK_IntAndStringExactParity(t *testing.T) {
	// Build a single 8-granule part (64 rows/granule = 512 rows):
	// Granule g has:
	//   ts         = g*100 .. g*100+63
	//   opt_ts     = NULL for g==2 (all-null), Missing for g==3 (all-missing),
	//                1 NULL + g*100.. for g==5 (partial-null), non-null g*100.. otherwise
	//   event_time = "2013-07-0{g+1}"
	//   opt_time   = NULL for g==2 (all-null), Missing for g==3 (all-missing),
	//                1 NULL + "2013-07-06" for g==5 (partial-null), "2013-07-0{g+1}" otherwise
	const numGranules = 8
	const rowsPerGranule = 64
	const totalRows = numGranules * rowsPerGranule

	fields := []TypedStorageField{
		{Name: "ts", Path: "ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart, Nullable: false},
		{Name: "opt_ts", Path: "opt_ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart, Nullable: true},
		{Name: "event_time", Path: "event_time", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true, Nullable: false},
		{Name: "opt_time", Path: "opt_time", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true, Nullable: true},
	}
	rows := make([]typedColumnAdapterRow, totalRows)
	for g := 0; g < numGranules; g++ {
		tsStr := fmt.Sprintf("2013-07-%02d", g+1)
		for j := 0; j < rowsPerGranule; j++ {
			r := g*rowsPerGranule + j
			vInt := int64(g*100 + j)
			vals := map[string]columnDeclaredValue{
				"ts":         {Type: ColumnStoreValueInt64, Present: true, Int64: vInt},
				"event_time": {Type: ColumnStoreValueString, Present: true, String: tsStr},
			}
			switch g {
			case 2:
				vals["opt_ts"] = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Null: true}
				vals["opt_time"] = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, Null: true}
			case 3:
				// Omit opt_ts and opt_time -> Missing (DefaultCount).
			case 5:
				if j == 0 {
					vals["opt_ts"] = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Null: true}
					vals["opt_time"] = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, Null: true}
				} else {
					vals["opt_ts"] = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: vInt}
					vals["opt_time"] = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: tsStr}
				}
			default:
				vals["opt_ts"] = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: vInt}
				vals["opt_time"] = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: tsStr}
			}
			rows[r] = typedColumnAdapterRow{PrimaryID: int64(r), Values: vals}
		}
	}

	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: rowsPerGranule,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"event_time": {ValuesByCode: true},
			"opt_time":   {ValuesByCode: true},
		},
	}
	built, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	img, err := typedcolumn.BuildColumnPartImage(built.Part, typedcolumn.ColumnPartImageOptions{
		Dictionaries: typedColumnAdapterDictionaries(built.Columns),
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	makeIntBound := func(col string, desc bool, val int64) *ColumnTopKBound {
		b := &ColumnTopKBound{Column: col, Desc: desc}
		b.Update(val)
		return b
	}
	makeStrBound := func(col string, desc bool, val string) *ColumnTopKBound {
		b := &ColumnTopKBound{Column: col, Desc: desc, IsString: true}
		b.UpdateString(val)
		return b
	}

	type testCase struct {
		name      string
		preds     []ColumnZonePredicate
		bound     *ColumnTopKBound
		nullsLast bool
		wantKept  []int
	}
	cases := []testCase{
		// Int64 non-nullable ASC/DESC + exact tie safety:
		{name: "int_asc_tie_exact_min", bound: makeIntBound("ts", false, 200), wantKept: []int{0, 1, 2}},
		{name: "int_asc_between_granules", bound: makeIntBound("ts", false, 199), wantKept: []int{0, 1}},
		{name: "int_asc_all_pruned", bound: makeIntBound("ts", false, -1), wantKept: nil},
		{name: "int_desc_tie_exact_max", bound: makeIntBound("ts", true, 563), wantKept: []int{5, 6, 7}},
		{name: "int_desc_between_granules", bound: makeIntBound("ts", true, 564), wantKept: []int{6, 7}},
		{name: "int_desc_all_pruned", bound: makeIntBound("ts", true, 9999), wantKept: nil},

		// Int64 nullable NULLS FIRST vs NULLS LAST:
		{name: "opt_int_asc_nulls_first", bound: makeIntBound("opt_ts", false, 150), nullsLast: false, wantKept: []int{0, 1, 2, 3, 5}},
		{name: "opt_int_asc_nulls_last", bound: makeIntBound("opt_ts", false, 150), nullsLast: true, wantKept: []int{0, 1}},
		{name: "opt_int_desc_nulls_first", bound: makeIntBound("opt_ts", true, 600), nullsLast: false, wantKept: []int{2, 3, 5, 6, 7}},
		{name: "opt_int_desc_nulls_last", bound: makeIntBound("opt_ts", true, 600), nullsLast: true, wantKept: []int{6, 7}},

		// String non-nullable ASC/DESC + exact tie safety:
		{name: "str_asc_tie_exact", bound: makeStrBound("event_time", false, "2013-07-03"), wantKept: []int{0, 1, 2}},
		{name: "str_asc_between", bound: makeStrBound("event_time", false, "2013-07-02z"), wantKept: []int{0, 1}},
		{name: "str_asc_all_pruned", bound: makeStrBound("event_time", false, "2013-06-30"), wantKept: nil},
		{name: "str_desc_tie_exact", bound: makeStrBound("event_time", true, "2013-07-06"), wantKept: []int{5, 6, 7}},
		{name: "str_desc_between", bound: makeStrBound("event_time", true, "2013-07-06a"), wantKept: []int{6, 7}},
		{name: "str_desc_all_pruned", bound: makeStrBound("event_time", true, "2013-07-99"), wantKept: nil},

		// String nullable NULLS FIRST vs NULLS LAST:
		{name: "opt_str_asc_nulls_first", bound: makeStrBound("opt_time", false, "2013-07-02"), nullsLast: false, wantKept: []int{0, 1, 2, 3, 5}},
		{name: "opt_str_asc_nulls_last", bound: makeStrBound("opt_time", false, "2013-07-02"), nullsLast: true, wantKept: []int{0, 1}},
		{name: "opt_str_desc_nulls_first", bound: makeStrBound("opt_time", true, "2013-07-07"), nullsLast: false, wantKept: []int{2, 3, 5, 6, 7}},
		{name: "opt_str_desc_nulls_last", bound: makeStrBound("opt_time", true, "2013-07-07"), nullsLast: true, wantKept: []int{6, 7}},

		// Intersection of ZonePredicate + TopKBound:
		{
			name:     "pred_intersect_str_topk",
			preds:    []ColumnZonePredicate{{Column: "ts", Op: ColumnZoneOpGte, IntVal: 200}},
			bound:    makeStrBound("event_time", false, "2013-07-04"),
			wantKept: []int{2, 3},
		},
		{
			name:     "pred_intersect_str_topk_disjoint",
			preds:    []ColumnZonePredicate{{Column: "ts", Op: ColumnZoneOpGte, IntVal: 500}},
			bound:    makeStrBound("event_time", false, "2013-07-04"),
			wantKept: nil,
		},
	}

	dictModesList := []struct {
		label    string
		useCache bool
		fwdOnly  bool
	}{
		{label: "cached_flat", useCache: true},
		{label: "uncached_slice", useCache: false},
		{label: "forward_map_only", useCache: false, fwdOnly: true},
	}

	for _, dm := range dictModesList {
		t.Run(dm.label, func(t *testing.T) {
			opts := adapterOpts
			if dm.fwdOnly {
				opts.DictionaryModes = map[string]typedColumnAdapterDictionaryMode{
					"event_time": {Forward: true},
					"opt_time":   {Forward: true},
				}
			}
			var cache *columnBlockCache
			if dm.useCache {
				cache = newColumnBlockCache(8 << 20)
				defer cache.Close()
			}
			pk := i5BlockCachePartKey("/tmp/topk_granule_prune", "ns", 1, 0)
			parsed, err := typedColumnAdapterParseProjectedPartMetadata(opts, img.Bytes, false)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, opts, cache, pk, dm.useCache); err != nil {
				t.Fatalf("decode dicts: %v", err)
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					mask, kept, total, active := typedColumnAdapterComputeBlockMaskWithTopK(parsed.part, tc.preds, tc.bound, tc.nullsLast)
					var gotKept []int
					if !active {
						for g := 0; g < numGranules; g++ {
							gotKept = append(gotKept, g)
						}
					} else {
						if total != numGranules {
							t.Fatalf("total=%d want %d", total, numGranules)
						}
						for g, keep := range mask {
							if keep {
								gotKept = append(gotKept, g)
							}
						}
						if kept != len(gotKept) {
							t.Fatalf("kept=%d != mask true count %d", kept, len(gotKept))
						}
					}
					if !slices.Equal(gotKept, tc.wantKept) {
						t.Fatalf("kept granules=%v want %v (active=%v)", gotKept, tc.wantKept, active)
					}
				})
			}
		})
	}
}

func openOverlappingGranuleTopKCollection(tb testing.TB, name string, numParts, granulesPerPart int) *Collection {
	tb.Helper()
	dir := tb.TempDir()
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	tb.Cleanup(func() {
		_ = cleanup()
	})
	mgr := NewCollectionManager(backend)
	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"omit_primary_key_index": true,
			"columns": [
				{"name": "ts", "path": "ts", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "event_time", "path": "event_time", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "opt_time", "path": "opt_time", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "row_seq", "path": "row_seq", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "payload", "path": "payload", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name, Options: colOpts}); err != nil {
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		tb.Fatalf("OpenCollection: %v", err)
	}

	const rowsPerGranule = typedcolumn.DefaultRowsPerGranule // 8192
	rowsPerPart := granulesPerPart * rowsPerGranule

	// Every part spans the FULL timestamp/int range across its clustered granules
	// so parts 100% overlap at the part level (0 parts prunable at part level!),
	// while each 8192-row granule covers only a narrow slice of the range!
	// Granule g in part p has:
	//   - ts in [g*100000 + p*10 .. g*100000 + p*10 + 9999]
	//   - event_time in ["2013-07-{g+1:02d} 00:00:00" .. "2013-07-{g+1:02d} ..."]
	//   - Exact tie rows at the boundary across parts (row 0 of granule 0 has ts=0,
	//     event_time="2013-07-01 00:00:00" in EVERY part!).
	//   - opt_time: granule granulesPerPart/2 is all-NULL in part 0 and all-Missing
	//     in part 1, and every other granule matches event_time.
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for g := 0; g < granulesPerPart; g++ {
			for j := 0; j < rowsPerGranule; j++ {
				r := g*rowsPerGranule + j
				seq := int64(p*rowsPerPart + r)
				tsVal := int64(g*100000 + j + p)
				if g == 0 && j < 4 {
					tsVal = 0 // cross-part tie at minimum
				}
				if g == granulesPerPart-1 && j >= rowsPerGranule-4 {
					tsVal = int64(granulesPerPart * 100000) // cross-part tie at maximum
				}
				tsStr := fmt.Sprintf("2013-07-%02d %02d:%02d:%02d", g+1, (j/3600)%24, (j/60)%60, j%60)
				if g == 0 && j < 4 {
					tsStr = "2013-07-01 00:00:00" // cross-part string tie at minimum
				}
				if g == granulesPerPart-1 && j >= rowsPerGranule-4 {
					tsStr = fmt.Sprintf("2013-07-%02d 23:59:59", granulesPerPart) // cross-part string tie at maximum
				}
				payload := fmt.Sprintf("pay-p%d-g%02d-m%03d", p, g, j%64)
				ids[r] = []byte(fmt.Sprintf("p%02d-r%06d", p, r))
				switch {
				case p == 0 && g == granulesPerPart/2:
					docs[r] = []byte(fmt.Sprintf(`{"ts":%d,"event_time":%q,"opt_time":null,"row_seq":%d,"payload":%q}`, tsVal, tsStr, seq, payload))
				case p == 1 && g == granulesPerPart/2:
					docs[r] = []byte(fmt.Sprintf(`{"ts":%d,"event_time":%q,"row_seq":%d,"payload":%q}`, tsVal, tsStr, seq, payload))
				default:
					docs[r] = []byte(fmt.Sprintf(`{"ts":%d,"event_time":%q,"opt_time":%q,"row_seq":%d,"payload":%q}`, tsVal, tsStr, tsStr, seq, payload))
				}
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("InsertBatch p=%d: %v", p, err)
		}
	}
	return col
}

func TestScanProjectedColumnsParallel_GranuleLevelTopKPruningOverlappingParts(t *testing.T) {
	// 10 overlapping parts x 10 granules/part = 100 granules (819,200 rows).
	// Every part spans the full [min, max] range, so 0 parts are pruned at part level,
	// while granule-level Top-K pruning skips >=81% of granules dynamically!
	const numParts = 10
	const granulesPerPart = 10
	const k = 12
	col := openOverlappingGranuleTopKCollection(t, "overlapping_granule_topk", numParts, granulesPerPart)

	type intWinner struct {
		ts         int64
		seq        int64
		generation uint64
		partID     uint64
		physRow    int
		payload    string
	}
	type strWinner struct {
		ts         string
		isNull     bool
		seq        int64
		generation uint64
		partID     uint64
		physRow    int
		payload    string
	}

	mapPhysicalRow := func(batch *ProjectedColumnBatch, r int) int {
		if len(batch.GranulePhysicalFirstRows) == 0 {
			return r
		}
		// Binary search GranuleRowOffsets for block g containing r.
		g := sort.Search(len(batch.GranuleRowOffsets)-1, func(i int) bool {
			return batch.GranuleRowOffsets[i+1] > r
		})
		return batch.GranulePhysicalFirstRows[g] + (r - batch.GranuleRowOffsets[g])
	}

	// 1. Int64 overlapping parts: ASC and DESC, verifying >80% granule pruning,
	//    exact Top-K tie parity, GranulePhysicalFirstRows exactness vs FetchProjectedPartRows,
	//    and default EnableTopKGranulePruning=false safety!
	for _, desc := range []bool{false, true} {
		dirName := "ASC"
		if desc {
			dirName = "DESC"
		}
		t.Run("Int64_"+dirName, func(t *testing.T) {
			runIntScan := func(enableGranulePrune bool) ([]intWinner, ColumnarBatchScanStats) {
				topK := &ColumnTopKBound{Column: "ts", Desc: desc}
				var mu sync.Mutex
				var winners []intWinner
				stats, err := col.ScanProjectedColumnsParallel(
					context.Background(),
					[]string{"ts", "row_seq", "payload"},
					ColumnarBatchScanOptions{
						Workers:                       4,
						TopKBound:                     topK,
						EnableTopKGranulePruning:      enableGranulePrune,
						OrderByZoneColumn:             "ts",
						OrderByZoneDesc:               desc,
						SkipStringDictMaterialization: true,
						SkipDictBytesMaterialization:  true,
					},
					func(_ int, batch *ProjectedColumnBatch) error {
						if !enableGranulePrune && len(batch.GranulePhysicalFirstRows) != 0 {
							return fmt.Errorf("expected nil GranulePhysicalFirstRows when EnableTopKGranulePruning=false")
						}
						tsCol := batch.Columns[0].Int64s
						seqCol := batch.Columns[1].Int64s
						payCol := batch.Columns[2]
						local := make([]intWinner, 0, k)
						for r := 0; r < batch.Rows; r++ {
							if boundVal, active := topK.Current(); active {
								if (desc && tsCol[r] < boundVal) || (!desc && tsCol[r] > boundVal) {
									continue
								}
							}
							pay, _ := projectedStringAt(payCol, r)
							local = append(local, intWinner{
								ts:         tsCol[r],
								seq:        seqCol[r],
								generation: batch.Generation,
								partID:     batch.PartID,
								physRow:    mapPhysicalRow(batch, r),
								payload:    pay,
							})
						}
						if len(local) == 0 {
							return nil
						}
						mu.Lock()
						winners = append(winners, local...)
						sort.Slice(winners, func(i, j int) bool {
							if winners[i].ts != winners[j].ts {
								if desc {
									return winners[i].ts > winners[j].ts
								}
								return winners[i].ts < winners[j].ts
							}
							return winners[i].seq < winners[j].seq
						})
						if len(winners) > k {
							winners = winners[:k]
						}
						if len(winners) == k {
							topK.Update(winners[k-1].ts)
						}
						mu.Unlock()
						return nil
					},
				)
				if err != nil {
					t.Fatalf("int scan (granulePrune=%v): %v", enableGranulePrune, err)
				}
				return winners, stats
			}

			wantWinners, unprunedStats := runIntScan(false)
			if unprunedStats.GranulesPruned != 0 {
				t.Fatalf("EnableTopKGranulePruning=false unexpectedly pruned %d granules", unprunedStats.GranulesPruned)
			}

			gotWinners, prunedStats := runIntScan(true)
			if prunedStats.PartsPruned != 0 {
				t.Fatalf("expected 0 part-level prunes on overlapping parts, got %+v", prunedStats)
			}
			totalGranules := int64(numParts * granulesPerPart)
			// Part 0 seeds (10 granules), remaining 9 parts prune 9/10 granules = 81/100 = 81% (>80%!).
			if prunedStats.GranulesPruned*100 <= totalGranules*80 {
				t.Fatalf("Int64 %s GranulesPruned=%d/%d (%.1f%%), want >80%% (stats=%+v)",
					dirName, prunedStats.GranulesPruned, totalGranules,
					100*float64(prunedStats.GranulesPruned)/float64(totalGranules), prunedStats)
			}
			if !slices.Equal(gotWinners, wantWinners) {
				t.Fatalf("Int64 %s winners mismatch:\ngot:  %+v\nwant: %+v", dirName, gotWinners, wantWinners)
			}

			// Verify every winner's mapped physical row matches FetchProjectedColumnRows!
			for i, w := range gotWinners {
				fetched, _, err := col.FetchProjectedColumnRows(context.Background(), []string{"ts", "row_seq", "payload"}, []ColumnarPartRowRequest{{
					Generation: w.generation,
					PartID:     w.partID,
					Rows:       []int{w.physRow},
				}}, ColumnarRowFetchOptions{})
				if err != nil {
					t.Fatalf("FetchProjectedColumnRows winner[%d]: %v", i, err)
				}
				if len(fetched) != 1 || fetched[0].Rows != 1 {
					t.Fatalf("FetchProjectedColumnRows winner[%d] unexpected shape", i)
				}
				gotTS := fetched[0].Columns[0].Int64s[0]
				gotSeq := fetched[0].Columns[1].Int64s[0]
				gotPay, _ := projectedStringAt(fetched[0].Columns[2], 0)
				if gotTS != w.ts || gotSeq != w.seq || gotPay != w.payload {
					t.Fatalf("winner[%d] physical row %d mismatch: fetched=(%d,%d,%q) want=(%d,%d,%q)",
						i, w.physRow, gotTS, gotSeq, gotPay, w.ts, w.seq, w.payload)
				}
			}
		})
	}

	// 2. String/Timestamp overlapping parts: ASC and DESC, verifying >80% granule pruning,
	//    exact Top-K tie parity, and GranulePhysicalFirstRows exactness vs FetchProjectedPartRows!
	for _, desc := range []bool{false, true} {
		dirName := "ASC"
		if desc {
			dirName = "DESC"
		}
		t.Run("String_"+dirName, func(t *testing.T) {
			runStrScan := func(enableGranulePrune bool) ([]strWinner, ColumnarBatchScanStats) {
				topK := &ColumnTopKBound{Column: "event_time", Desc: desc, IsString: true}
				var mu sync.Mutex
				var winners []strWinner
				stats, err := col.ScanProjectedColumnsParallel(
					context.Background(),
					[]string{"event_time", "row_seq", "payload"},
					ColumnarBatchScanOptions{
						Workers:                       4,
						TopKBound:                     topK,
						EnableTopKGranulePruning:      enableGranulePrune,
						OrderByZoneColumn:             "event_time",
						OrderByZoneDesc:               desc,
						SkipStringDictMaterialization: true,
						SkipDictBytesMaterialization:  true,
					},
					func(_ int, batch *ProjectedColumnBatch) error {
						etCol := batch.Columns[0]
						seqCol := batch.Columns[1].Int64s
						payCol := batch.Columns[2]
						local := make([]strWinner, 0, k)
						for r := 0; r < batch.Rows; r++ {
							s, _ := projectedStringAt(etCol, r)
							if boundStr, active := topK.StringCutoff(); active {
								if (desc && s < boundStr) || (!desc && s > boundStr) {
									continue
								}
							}
							pay, _ := projectedStringAt(payCol, r)
							local = append(local, strWinner{
								ts:         s,
								seq:        seqCol[r],
								generation: batch.Generation,
								partID:     batch.PartID,
								physRow:    mapPhysicalRow(batch, r),
								payload:    pay,
							})
						}
						if len(local) == 0 {
							return nil
						}
						mu.Lock()
						winners = append(winners, local...)
						sort.Slice(winners, func(i, j int) bool {
							if winners[i].ts != winners[j].ts {
								if desc {
									return winners[i].ts > winners[j].ts
								}
								return winners[i].ts < winners[j].ts
							}
							return winners[i].seq < winners[j].seq
						})
						if len(winners) > k {
							winners = winners[:k]
						}
						if len(winners) == k {
							topK.UpdateString(winners[k-1].ts)
						}
						mu.Unlock()
						return nil
					},
				)
				if err != nil {
					t.Fatalf("string scan (granulePrune=%v): %v", enableGranulePrune, err)
				}
				return winners, stats
			}

			wantWinners, _ := runStrScan(false)
			gotWinners, prunedStats := runStrScan(true)
			if prunedStats.PartsPruned != 0 {
				t.Fatalf("expected 0 part-level prunes on overlapping string parts, got %+v", prunedStats)
			}
			totalGranules := int64(numParts * granulesPerPart)
			if prunedStats.GranulesPruned*100 <= totalGranules*80 {
				t.Fatalf("String %s GranulesPruned=%d/%d (%.1f%%), want >80%% (stats=%+v)",
					dirName, prunedStats.GranulesPruned, totalGranules,
					100*float64(prunedStats.GranulesPruned)/float64(totalGranules), prunedStats)
			}
			if !slices.Equal(gotWinners, wantWinners) {
				t.Fatalf("String %s winners mismatch:\ngot:  %+v\nwant: %+v", dirName, gotWinners, wantWinners)
			}

			// Verify physical row coordinates for string winners too!
			for i, w := range gotWinners {
				fetched, _, err := col.FetchProjectedColumnRows(context.Background(), []string{"event_time", "row_seq", "payload"}, []ColumnarPartRowRequest{{
					Generation: w.generation,
					PartID:     w.partID,
					Rows:       []int{w.physRow},
				}}, ColumnarRowFetchOptions{})
				if err != nil {
					t.Fatalf("FetchProjectedColumnRows string winner[%d]: %v", i, err)
				}
				gotET, _ := projectedStringAt(fetched[0].Columns[0], 0)
				gotSeq := fetched[0].Columns[1].Int64s[0]
				gotPay, _ := projectedStringAt(fetched[0].Columns[2], 0)
				if gotET != w.ts || gotSeq != w.seq || gotPay != w.payload {
					t.Fatalf("string winner[%d] physical row %d mismatch: fetched=(%q,%d,%q) want=(%q,%d,%q)",
						i, w.physRow, gotET, gotSeq, gotPay, w.ts, w.seq, w.payload)
				}
			}
		})
	}

	// 3. Nullable string overlapping parts: NULLS FIRST vs NULLS LAST parity!
	//    Part 0 has an all-NULL granule at g=5; Part 1 has an all-Missing granule at g=5.
	for _, nullsLast := range []bool{false, true} {
		label := "NullsFirst"
		if nullsLast {
			label = "NullsLast"
		}
		t.Run("NullableString_ASC_"+label, func(t *testing.T) {
			runNullableScan := func(enableGranulePrune bool) ([]strWinner, ColumnarBatchScanStats) {
				topK := &ColumnTopKBound{Column: "opt_time", Desc: false, IsString: true}
				var mu sync.Mutex
				var winners []strWinner
				stats, err := col.ScanProjectedColumnsParallel(
					context.Background(),
					[]string{"opt_time", "row_seq"},
					ColumnarBatchScanOptions{
						Workers:                       4,
						TopKBound:                     topK,
						EnableTopKGranulePruning:      enableGranulePrune,
						OrderByZoneColumn:             "opt_time",
						OrderByZoneDesc:               false,
						OrderByZoneNullsLast:          nullsLast,
						SkipStringDictMaterialization: true,
						SkipDictBytesMaterialization:  true,
					},
					func(_ int, batch *ProjectedColumnBatch) error {
						otCol := batch.Columns[0]
						seqCol := batch.Columns[1].Int64s
						local := make([]strWinner, 0, k)
						for r := 0; r < batch.Rows; r++ {
							s, valid := projectedStringAt(otCol, r)
							if boundStr, active := topK.StringCutoff(); active {
								if !valid && nullsLast {
									continue
								}
								if valid && s > boundStr {
									continue
								}
							}
							local = append(local, strWinner{
								ts:         s,
								isNull:     !valid,
								seq:        seqCol[r],
								generation: batch.Generation,
								partID:     batch.PartID,
								physRow:    mapPhysicalRow(batch, r),
							})
						}
						if len(local) == 0 {
							return nil
						}
						mu.Lock()
						winners = append(winners, local...)
						sort.Slice(winners, func(i, j int) bool {
							if winners[i].isNull != winners[j].isNull {
								if nullsLast {
									return !winners[i].isNull
								}
								return winners[i].isNull
							}
							if winners[i].ts != winners[j].ts {
								return winners[i].ts < winners[j].ts
							}
							return winners[i].seq < winners[j].seq
						})
						if len(winners) > k {
							winners = winners[:k]
						}
						// Only publish non-null boundary values to TopKBound.
						if len(winners) == k && !winners[k-1].isNull {
							topK.UpdateString(winners[k-1].ts)
						}
						mu.Unlock()
						return nil
					},
				)
				if err != nil {
					t.Fatalf("nullable string scan (%s, granulePrune=%v): %v", label, enableGranulePrune, err)
				}
				return winners, stats
			}

			wantWinners, _ := runNullableScan(false)
			gotWinners, prunedStats := runNullableScan(true)
			if !slices.Equal(gotWinners, wantWinners) {
				t.Fatalf("NullableString %s winners mismatch:\ngot:  %+v\nwant: %+v", label, gotWinners, wantWinners)
			}
			if nullsLast {
				totalGranules := int64(numParts * granulesPerPart)
				if prunedStats.GranulesPruned*100 <= totalGranules*80 {
					t.Fatalf("NullableString NULLS LAST GranulesPruned=%d/%d want >80%%", prunedStats.GranulesPruned, totalGranules)
				}
			} else {
				// Under NULLS FIRST, all k winners are NULL from part 0's g=5 granule,
				// so TopKBound stays inactive (since boundary is NULL) and exact NULL rows survive.
				for i, w := range gotWinners {
					if !w.isNull {
						t.Fatalf("NullableString NULLS FIRST winner[%d] expected NULL, got %+v", i, w)
					}
				}
			}
		})
	}
}

func BenchmarkScanProjectedColumnsParallel_StringTopKZonePrune(b *testing.B) {
	const numParts = 32
	const rowsPerPart = 500
	const k = 10
	col := openStringZoneOrderTestCollection(b, "bench_str_topk_zone", numParts, rowsPerPart, true, false)

	for _, tc := range []struct {
		name      string
		desc      bool
		zonePrune bool
	}{
		{name: "ASC_ZonePruned", desc: false, zonePrune: true},
		{name: "ASC_Unpruned", desc: false, zonePrune: false},
		{name: "DESC_ZonePruned", desc: true, zonePrune: true},
		{name: "DESC_Unpruned", desc: true, zonePrune: false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var topK *ColumnTopKBound
				scanOpts := ColumnarBatchScanOptions{
					Workers:                       4,
					SkipStringDictMaterialization: true,
					SkipDictBytesMaterialization:  true,
				}
				if tc.zonePrune {
					topK = &ColumnTopKBound{Column: "event_time", Desc: tc.desc, IsString: true}
					scanOpts.TopKBound = topK
					scanOpts.OrderByZoneColumn = "event_time"
					scanOpts.OrderByZoneDesc = tc.desc
				}
				var mu sync.Mutex
				top := make([]string, 0, k*2)
				stats, err := col.ScanProjectedColumnsParallel(
					context.Background(),
					[]string{"event_time", "url"},
					scanOpts,
					func(_ int, batch *ProjectedColumnBatch) error {
						local := make([]string, 0, k)
						etCol := batch.Columns[0]
						for r := 0; r < batch.Rows; r++ {
							s, _ := projectedStringAt(etCol, r)
							if topK != nil {
								if cut, active := topK.StringCutoff(); active {
									if (tc.desc && s < cut) || (!tc.desc && s > cut) {
										continue
									}
								}
							}
							local = append(local, s)
						}
						if len(local) == 0 {
							return nil
						}
						mu.Lock()
						top = append(top, local...)
						if tc.desc {
							sort.Slice(top, func(a, c int) bool { return top[a] > top[c] })
						} else {
							sort.Slice(top, func(a, c int) bool { return top[a] < top[c] })
						}
						if len(top) > k {
							top = top[:k]
						}
						if topK != nil && len(top) == k {
							topK.UpdateString(top[k-1])
						}
						mu.Unlock()
						return nil
					},
				)
				if err != nil {
					b.Fatalf("scan: %v", err)
				}
				if tc.zonePrune && stats.PartsPruned < 30 {
					b.Fatalf("expected >=30 parts pruned, got %+v", stats)
				}
				if len(top) != k {
					b.Fatalf("got %d winners, want %d", len(top), k)
				}
			}
		})
	}
}

func BenchmarkScanProjectedColumnsParallel_OverlappingGranuleTopKPrune(b *testing.B) {
	const numParts = 10
	const granulesPerPart = 10
	const k = 10
	col := openOverlappingGranuleTopKCollection(b, "bench_overlap_granule_topk", numParts, granulesPerPart)

	for _, tc := range []struct {
		name         string
		isString     bool
		desc         bool
		granulePrune bool
	}{
		{name: "Int64_ASC_GranulePruned", isString: false, desc: false, granulePrune: true},
		{name: "Int64_ASC_PartOnly", isString: false, desc: false, granulePrune: false},
		{name: "String_ASC_GranulePruned", isString: true, desc: false, granulePrune: true},
		{name: "String_ASC_PartOnly", isString: true, desc: false, granulePrune: false},
		{name: "String_DESC_GranulePruned", isString: true, desc: true, granulePrune: true},
		{name: "String_DESC_PartOnly", isString: true, desc: true, granulePrune: false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				colName := "ts"
				if tc.isString {
					colName = "event_time"
				}
				topK := &ColumnTopKBound{Column: colName, Desc: tc.desc, IsString: tc.isString}
				var mu sync.Mutex
				var topInt []int64
				var topStr []string
				stats, err := col.ScanProjectedColumnsParallel(
					context.Background(),
					[]string{colName, "row_seq", "payload"},
					ColumnarBatchScanOptions{
						Workers:                       4,
						TopKBound:                     topK,
						EnableTopKGranulePruning:      tc.granulePrune,
						OrderByZoneColumn:             colName,
						OrderByZoneDesc:               tc.desc,
						SkipStringDictMaterialization: true,
						SkipDictBytesMaterialization:  true,
					},
					func(_ int, batch *ProjectedColumnBatch) error {
						if tc.isString {
							etCol := batch.Columns[0]
							var local []string
							for r := 0; r < batch.Rows; r++ {
								s, _ := projectedStringAt(etCol, r)
								if cut, active := topK.StringCutoff(); active {
									if (tc.desc && s < cut) || (!tc.desc && s > cut) {
										continue
									}
								}
								local = append(local, s)
							}
							if len(local) == 0 {
								return nil
							}
							mu.Lock()
							topStr = append(topStr, local...)
							if tc.desc {
								sort.Slice(topStr, func(a, c int) bool { return topStr[a] > topStr[c] })
							} else {
								sort.Slice(topStr, func(a, c int) bool { return topStr[a] < topStr[c] })
							}
							if len(topStr) > k {
								topStr = topStr[:k]
							}
							if len(topStr) == k {
								topK.UpdateString(topStr[k-1])
							}
							mu.Unlock()
							return nil
						}
						tsCol := batch.Columns[0].Int64s
						var local []int64
						for r := 0; r < batch.Rows; r++ {
							v := tsCol[r]
							if cut, active := topK.Current(); active {
								if (tc.desc && v < cut) || (!tc.desc && v > cut) {
									continue
								}
							}
							local = append(local, v)
						}
						if len(local) == 0 {
							return nil
						}
						mu.Lock()
						topInt = append(topInt, local...)
						if tc.desc {
							sort.Slice(topInt, func(a, c int) bool { return topInt[a] > topInt[c] })
						} else {
							sort.Slice(topInt, func(a, c int) bool { return topInt[a] < topInt[c] })
						}
						if len(topInt) > k {
							topInt = topInt[:k]
						}
						if len(topInt) == k {
							topK.Update(topInt[k-1])
						}
						mu.Unlock()
						return nil
					},
				)
				if err != nil {
					b.Fatalf("scan: %v", err)
				}
				if tc.granulePrune && stats.GranulesPruned < 80 {
					b.Fatalf("expected >=80 granules pruned, got %+v", stats)
				}
			}
		})
	}
}
