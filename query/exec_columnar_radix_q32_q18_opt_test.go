package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func buildQ32Q18RealisticFixture(tb testing.TB, numParts, rowsPerPart int, zipfHeavy bool) (*collections.Collection, *collections.CollectionManager, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "k_unique", "path": "k_unique", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "k_ip", "path": "k_ip", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "k_user", "path": "k_user", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "v_flag", "path": "v_flag", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "v_width", "path": "v_width", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "ts_str", "path": "ts_str", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "ts_i64", "path": "ts_i64", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "phrase", "path": "phrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("unmarshal opts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "q32_q18_bench", Options: colOpts}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create col: %v", err)
	}
	col, err := mgr.OpenCollection("q32_q18_bench")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open col: %v", err)
	}

	tsStrs := make([]string, 86400)
	for s := 0; s < 86400; s++ {
		h := s / 3600
		m := (s % 3600) / 60
		sec := s % 60
		tsStrs[s] = fmt.Sprintf("2013-07-15 %02d:%02d:%02d", h, m, sec)
	}
	phrases := make([]string, 4096)
	phrases[0] = ""
	for i := 1; i < len(phrases); i++ {
		phrases[i] = fmt.Sprintf("search-term-%04d", i)
	}

	// Cumulative weights for 15 distinct-count heavy hitters (Zipf-like).
	var hhBounds [15]int
	cum := 0
	for k := 0; k < 15; k++ {
		cum += 30 - k*2
		hhBounds[k] = cum
	}
	hhTotal := cum

	const baseEpoch int64 = 1373846400 // 2013-07-15 00:00:00 UTC
	var gid int64
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		idBuf := make([]byte, 0, rowsPerPart*12)
		docBuf := make([]byte, 0, rowsPerPart*180)
		for i := 0; i < rowsPerPart; i++ {
			gid++
			idStart := len(idBuf)
			idBuf = append(idBuf, 'r')
			idBuf = strconv.AppendInt(idBuf, gid, 10)
			ids[i] = idBuf[idStart:len(idBuf)]

			kUnique := int64(uint64(gid)*0x9e3779b97f4a7c15 ^ (uint64(gid) >> 17))
			kIP := int64(167772160 + (gid % 65536))
			var kUser int64
			tsIdx := int((gid / 7) % 86400)
			phrase := ""
			if i%5 == 0 {
				phrase = phrases[1+int(gid%4095)]
			}
			if i%50 == 0 {
				if zipfHeavy {
					slot := (i / 50) % hhTotal
					hhIdx := 0
					for hhIdx < len(hhBounds)-1 && slot >= hhBounds[hhIdx] {
						hhIdx++
					}
					kUser = int64(1000 + hhIdx)
					tsIdx = hhIdx * 60
					phrase = ""
				} else {
					hhIdx := (i / 50) % 20
					kUser = int64(1000 + hhIdx)
					tsIdx = hhIdx * 60
					phrase = ""
				}
			} else {
				kUser = int64(100000 + (gid/3)%250000)
			}
			vFlag := gid & 1
			vWidth := int64(1024 + (gid%8)*128)
			tsEpoch := baseEpoch + int64(tsIdx)

			docStart := len(docBuf)
			docBuf = append(docBuf, `{"k_unique":`...)
			docBuf = strconv.AppendInt(docBuf, kUnique, 10)
			docBuf = append(docBuf, `,"k_ip":`...)
			docBuf = strconv.AppendInt(docBuf, kIP, 10)
			docBuf = append(docBuf, `,"k_user":`...)
			docBuf = strconv.AppendInt(docBuf, kUser, 10)
			docBuf = append(docBuf, `,"v_flag":`...)
			docBuf = strconv.AppendInt(docBuf, vFlag, 10)
			docBuf = append(docBuf, `,"v_width":`...)
			docBuf = strconv.AppendInt(docBuf, vWidth, 10)
			docBuf = append(docBuf, `,"ts_str":"`...)
			docBuf = append(docBuf, tsStrs[tsIdx]...)
			docBuf = append(docBuf, `","ts_i64":`...)
			docBuf = strconv.AppendInt(docBuf, tsEpoch, 10)
			docBuf = append(docBuf, `,"phrase":"`...)
			docBuf = append(docBuf, phrase...)
			docBuf = append(docBuf, `"}`...)
			docs[i] = docBuf[docStart:len(docBuf)]
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			tb.Fatalf("InsertBatch(part=%d): %v", p, err)
		}
	}
	return col, mgr, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func q32Q18FormatRowKey(row []Value, numKeys int) string {
	b := make([]byte, 0, 64)
	for i := 0; i < numKeys; i++ {
		if i > 0 {
			b = append(b, '\x1f')
		}
		v := row[i]
		switch {
		case v.IsNullOrMissing():
			b = append(b, "NULL"...)
		case v.Kind == KindInt64:
			b = append(b, "i:"...)
			b = strconv.AppendInt(b, v.I64, 10)
		case v.Kind == KindUint64:
			b = append(b, "u:"...)
			b = strconv.AppendUint(b, v.U64, 10)
		case v.Kind == KindString:
			b = append(b, "s:"...)
			b = append(b, v.Bytes...)
		default:
			b = append(b, fmt.Sprintf("%d:%v", v.Kind, v)...)
		}
	}
	return string(b)
}

func q32Q18ValuesEqual(a, b Value) bool {
	if a.IsNullOrMissing() && b.IsNullOrMissing() {
		return true
	}
	if a.Kind != b.Kind {
		return false
	}
	switch a.Kind {
	case KindInt64:
		return a.I64 == b.I64
	case KindUint64:
		return a.U64 == b.U64
	case KindFloat64:
		if math.IsNaN(a.F64) && math.IsNaN(b.F64) {
			return true
		}
		return math.Abs(a.F64-b.F64) <= 1e-9*math.Max(1, math.Abs(b.F64))
	case KindString:
		return bytes.Equal(a.Bytes, b.Bytes)
	case KindBool:
		return a.Bool == b.Bool
	default:
		return fmt.Sprint(a) == fmt.Sprint(b)
	}
}

func assertQ32Q18TopKParity(t *testing.T, name string, got, ref, fullRef *QueryResult, numKeys, orderColIdx int) {
	t.Helper()
	if len(got.Rows) != len(ref.Rows) {
		t.Fatalf("%s: row count mismatch: got=%d ref=%d", name, len(got.Rows), len(ref.Rows))
	}
	if got.Stats.GroupsCreated != ref.Stats.GroupsCreated {
		t.Fatalf("%s: GroupsCreated mismatch: got=%d ref=%d", name, got.Stats.GroupsCreated, ref.Stats.GroupsCreated)
	}
	fullMap := make(map[string][]Value, len(fullRef.Rows))
	for _, r := range fullRef.Rows {
		fullMap[q32Q18FormatRowKey(r.Values, numKeys)] = r.Values
	}
	seen := make(map[string]struct{}, len(got.Rows))
	for i := range got.Rows {
		gr := got.Rows[i].Values
		rr := ref.Rows[i].Values
		if len(gr) != len(rr) {
			t.Fatalf("%s: row %d width mismatch: got=%d ref=%d", name, i, len(gr), len(rr))
		}
		if !q32Q18ValuesEqual(gr[orderColIdx], rr[orderColIdx]) {
			t.Fatalf("%s: row %d order col mismatch: got=%v ref=%v (gotRow=%v refRow=%v)", name, i, gr[orderColIdx], rr[orderColIdx], gr, rr)
		}
		k := q32Q18FormatRowKey(gr, numKeys)
		if _, dup := seen[k]; dup {
			t.Fatalf("%s: duplicate group key at row %d: %v", name, i, gr[:numKeys])
		}
		seen[k] = struct{}{}
		wantRow, ok := fullMap[k]
		if !ok {
			t.Fatalf("%s: row %d key %v not present in full generic reference", name, i, gr[:numKeys])
		}
		for c := range gr {
			if !q32Q18ValuesEqual(gr[c], wantRow[c]) {
				t.Fatalf("%s: row %d col %d value mismatch for key %v: got=%v want=%v", name, i, c, gr[:numKeys], gr[c], wantRow[c])
			}
		}
	}
}

func TestRadixFastInt64Extract_MatchesTimeUnixUTC(t *testing.T) {
	fields := []extractFieldKind{
		extractFieldSecond,
		extractFieldMinute,
		extractFieldHour,
		extractFieldDOW,
		extractFieldISODOW,
	}
	edgeSecs := []int64{
		0, 1, -1, 59, -59, 60, -60, 61, -61,
		3599, -3599, 3600, -3600, 3601, -3601,
		86399, -86399, 86400, -86400, 86401, -86401,
		7*86400 - 1, 7 * 86400, 7*86400 + 1,
		-7*86400 - 1, -7 * 86400, -7*86400 + 1,
		951782399, 951782400, 951868799, // 2000-02-29 leap day
		1709164800, -58060800, // 2024-02-29, 1968-02-29
		1373846400, 1373932799,
		radixDateTruncMinUnix - 1, radixDateTruncMinUnix, radixDateTruncMinUnix + 1,
		radixDateTruncMaxUnix - 1, radixDateTruncMaxUnix, radixDateTruncMaxUnix + 1,
		math.MinInt64, math.MaxInt64,
	}
	for i := -500; i <= 500; i++ {
		edgeSecs = append(edgeSecs, int64(i)*1234567+int64(i*37))
	}

	for _, f := range fields {
		if !isRadixFastInt64ExtractField(f) {
			t.Fatalf("expected isRadixFastInt64ExtractField(%v)=true", f)
		}
		for _, sec := range edgeSecs {
			want := extractFromTime(f, time.Unix(sec, 0).UTC())
			if want.Kind != KindInt64 {
				t.Fatalf("field=%v sec=%d unexpected non-int64 want=%v", f, sec, want)
			}
			got, isNull := evalRadixExtractInt64(f, sec)
			if isNull {
				t.Fatalf("field=%v sec=%d unexpected null", f, sec)
			}
			if got != want.I64 {
				t.Fatalf("field=%v sec=%d: evalRadixExtractInt64=%d want=%d", f, sec, got, want.I64)
			}
			gotDirect := evalRadixFastInt64Extract(f, sec)
			if gotDirect != want.I64 {
				t.Fatalf("field=%v sec=%d: evalRadixFastInt64Extract=%d want=%d", f, sec, gotDirect, want.I64)
			}
		}
	}
}

func TestRadixQ32Class_AllCountOneEarlyStopAndPackedI32Parity(t *testing.T) {
	buildCol := func(t *testing.T, rows int, mode string) (*collections.Collection, *collections.CollectionManager, func()) {
		t.Helper()
		opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		var colOpts collections.CollectionOptions
		if err := json.Unmarshal([]byte(`{
			"document_format": "json",
			"primary_layout": "column_shredded",
			"column_store": {
				"enabled": true,
				"retained_payload": "non-column",
				"profile_support": "benchmark-relaxed",
				"columns": [
					{"name": "k0", "path": "k0", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
					{"name": "k1", "path": "k1", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
					{"name": "v0", "path": "v0", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
					{"name": "v1", "path": "v1", "value_type": "int64", "nullable": true, "owner": "typed_column_part"}
				]
			}
		}`), &colOpts); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			t.Fatalf("unmarshal: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "q32_" + mode, Options: colOpts}); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			t.Fatalf("create: %v", err)
		}
		col, err := mgr.OpenCollection("q32_" + mode)
		if err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			t.Fatalf("open: %v", err)
		}
		if rows > 0 {
			ids := make([][]byte, rows)
			docs := make([][]byte, rows)
			for i := 0; i < rows; i++ {
				ids[i] = []byte(fmt.Sprintf("r%d", i))
				k0 := int64(uint64(i+1)*0x9e3779b97f4a7c15 ^ (uint64(i+1) >> 17))
				k1 := int64(100000 + (i % 4096))
				v0 := int64(i & 1)
				v1 := int64(1024 + (i%8)*128)
				switch mode {
				case "mixed_overflow":
					// First 128 rows stay in int32 so sampleFitsI32=true enters the 32B stage4
					// loop; later rows trigger per-row 40B int64 overflow fallback.
					if i >= 128 && i%7 == 0 {
						v0 = int64(math.MaxInt32) + int64(i)
						v1 = int64(math.MinInt32) - int64(i)
					}
				case "wide_first":
					v0 = int64(math.MaxInt32) + 500 + int64(i)
					v1 = int64(math.MinInt32) - 500 - int64(i)
				case "nulls":
					if i%11 == 0 {
						docs[i] = []byte(fmt.Sprintf(`{"k0":null,"k1":%d,"v0":null,"v1":%d}`, k1, v1))
						continue
					}
					if i%13 == 0 {
						docs[i] = []byte(fmt.Sprintf(`{"k0":%d,"k1":null,"v0":%d,"v1":null}`, k0, v0))
						continue
					}
				}
				docs[i] = []byte(fmt.Sprintf(`{"k0":%d,"k1":%d,"v0":%d,"v1":%d}`, k0, k1, v0, v1))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				_ = mgr.Close()
				_ = cleanupDB()
				t.Fatalf("insert: %v", err)
			}
		}
		return col, mgr, func() {
			_ = mgr.Close()
			_ = cleanupDB()
		}
	}

	makePlan := func(limit, offset int) QueryPlan {
		return QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "k0", Expr: Field("k0")},
					{Name: "k1", Expr: Field("k1")},
				},
				Aggs: []AggSpec{
					{Name: "c", Op: AggCountStar},
					{Name: "s", Op: AggSum, Expr: Field("v0")},
					{Name: "a", Op: AggAvg, Expr: Field("v1")},
				},
			},
			OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
			Limit:   limit,
			Offset:  offset,
		}
	}

	ctx := context.Background()
	cases := []struct {
		name      string
		rows      int
		mode      string
		limit     int
		offset    int
		maxMem    int64
		workers   int
		wantNoMFB bool
	}{
		{"all_unique_int32_512M_w4", 40000, "int32", 10, 0, 512 << 20, 4, true},
		{"all_unique_int32_unlimited_w1", 12000, "int32", 10, 0, 0, 1, true},
		{"mixed_int32_and_int64_overflow", 40000, "mixed_overflow", 10, 0, 256 << 20, 4, true},
		{"wide_int64_first_rows", 20000, "wide_first", 10, 0, 256 << 20, 4, true},
		{"nulls_with_offset", 10000, "nulls", 7, 3, 256 << 20, 4, true},
		{"fewer_rows_than_limit", 5, "int32", 10, 0, 64 << 20, 2, true},
		{"empty_table", 0, "int32", 10, 0, 64 << 20, 2, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			col, mgr, cleanup := buildCol(t, tc.rows, tc.mode)
			defer cleanup()

			plan := makePlan(tc.limit, tc.offset)
			fullPlan := makePlan(0, 0)

			// Ground-truth full generic execution (radix disabled).
			radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
			cpFull, err := Compile(col, mgr, fullPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
			if err != nil {
				radixTestHooks.Store(nil)
				t.Fatalf("compile full: %v", err)
			}
			fullRes, err := cpFull.Execute(ctx)
			if err != nil {
				radixTestHooks.Store(nil)
				t.Fatalf("exec full: %v", err)
			}
			cpGen, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
			if err != nil {
				radixTestHooks.Store(nil)
				t.Fatalf("compile generic: %v", err)
			}
			genRes, err := cpGen.Execute(ctx)
			radixTestHooks.Store(nil)
			if err != nil {
				t.Fatalf("exec generic: %v", err)
			}

			opts := QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        tc.workers,
				MaxMemoryBytes: tc.maxMem,
			}

			// Radix reference with census disabled.
			radixTopKCensusForceDisable.Store(true)
			cpRef, err := Compile(col, mgr, plan, opts)
			if err != nil {
				radixTopKCensusForceDisable.Store(false)
				t.Fatalf("compile ref: %v", err)
			}
			refRes, err := cpRef.Execute(ctx)
			radixTopKCensusForceDisable.Store(false)
			if err != nil {
				t.Fatalf("exec ref: %v", err)
			}

			// Optimized radix + census fast path.
			cpGot, err := Compile(col, mgr, plan, opts)
			if err != nil {
				t.Fatalf("compile got: %v", err)
			}
			mf0 := radixTopKCensusLastMemFallbacks.Load()
			gotRes, err := cpGot.Execute(ctx)
			if err != nil {
				t.Fatalf("exec got: %v", err)
			}
			if tc.wantNoMFB && radixTopKCensusLastMemFallbacks.Load()-mf0 != 0 {
				t.Fatalf("%s: expected 0 census mem fallbacks, got %d", tc.name, radixTopKCensusLastMemFallbacks.Load()-mf0)
			}

			assertQ32Q18TopKParity(t, tc.name+"/vs_nocensus", gotRes, refRes, fullRes, 2, 2)
			assertQ32Q18TopKParity(t, tc.name+"/vs_generic", gotRes, genRes, fullRes, 2, 2)
		})
	}
}

func TestRadixQ18Class_WaveSentinel_L2Census_SharedLUT_And_Int64ExtractParity(t *testing.T) {
	ctx := context.Background()

	t.Run("wave_sentinel_ties_no_mem_fallback", func(t *testing.T) {
		// zipfHeavy=false creates 20 tied heavy hitters so the 10th-11th cutoff is
		// a tie (triggering wave-by-wave sentinel aggregation under MaxMemoryBytes>0).
		col, mgr, cleanup := buildQ32Q18RealisticFixture(t, 1, 80000, false)
		defer cleanup()

		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "k_user", Expr: Field("k_user")},
					{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("ts_str"))},
					{Name: "phrase", Expr: Field("phrase")},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
			Limit:   10,
		}
		fullPlan := plan
		fullPlan.Limit = 0

		radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
		cpFull, err := Compile(col, mgr, fullPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
		if err != nil {
			radixTestHooks.Store(nil)
			t.Fatalf("compile full: %v", err)
		}
		fullRes, err := cpFull.Execute(ctx)
		radixTestHooks.Store(nil)
		if err != nil {
			t.Fatalf("exec full: %v", err)
		}

		opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxMemoryBytes: 64 << 20}
		radixTopKCensusForceDisable.Store(true)
		cpRef, err := Compile(col, mgr, plan, opts)
		if err != nil {
			radixTopKCensusForceDisable.Store(false)
			t.Fatalf("compile ref: %v", err)
		}
		refRes, err := cpRef.Execute(ctx)
		radixTopKCensusForceDisable.Store(false)
		if err != nil {
			t.Fatalf("exec ref: %v", err)
		}

		cpGot, err := Compile(col, mgr, plan, opts)
		if err != nil {
			t.Fatalf("compile got: %v", err)
		}
		mf0 := radixTopKCensusLastMemFallbacks.Load()
		gotRes, err := cpGot.Execute(ctx)
		if err != nil {
			t.Fatalf("exec got: %v", err)
		}
		if mf := radixTopKCensusLastMemFallbacks.Load() - mf0; mf != 0 {
			t.Fatalf("expected 0 census mem fallbacks on wave sentinel path, got %d", mf)
		}
		assertQ32Q18TopKParity(t, "wave_sentinel", gotRes, refRes, fullRes, 3, 3)

		// Tight budgets with 200k rows and forcePartitions=2 deterministically
		// trigger the wave restart path after discarding the census heap, pass
		// the original partBudget, and preserve exact row-by-row tie-break order.
		colBig, mgrBig, cleanupBig := buildQ32Q18RealisticFixture(t, 1, 200000, false)
		defer cleanupBig()
		radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
		cpFullBig, err := Compile(colBig, mgrBig, fullPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
		if err != nil {
			radixTestHooks.Store(nil)
			t.Fatalf("compile full big: %v", err)
		}
		fullBigRes, err := cpFullBig.Execute(ctx)
		radixTestHooks.Store(nil)
		if err != nil {
			t.Fatalf("exec full big: %v", err)
		}
		radixTestHooks.Store(&radixSpillTestHooks{forcePartitions: 2})
		defer radixTestHooks.Store(nil)
		defer radixTopKCensusWaveRestartHook.Store(nil)
		for _, budgetMB := range []int64{4, 8} {
			// Use Workers: 1 so Phase-1 chunk append order (and thus entryIdx
			// tie-breaks) is deterministic across the ref and got runs.
			tightOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxMemoryBytes: budgetMB << 20}
			radixTopKCensusForceDisable.Store(true)
			cpTightRef, err := Compile(colBig, mgrBig, plan, tightOpts)
			if err != nil {
				radixTopKCensusForceDisable.Store(false)
				t.Fatalf("compile tight ref (%dMiB): %v", budgetMB, err)
			}
			tightRefRes, err := cpTightRef.Execute(ctx)
			radixTopKCensusForceDisable.Store(false)
			if err != nil {
				t.Fatalf("exec tight ref (%dMiB): %v", budgetMB, err)
			}
			var (
				sawWaveRestart bool
				gotTopKMem     int64 = -1
				gotUseBudget   int64
				gotOrigBudget  int64
			)
			waveHook := func(topKMemAfterReset, useBudget, origPartBudget int64) {
				sawWaveRestart = true
				gotTopKMem = topKMemAfterReset
				gotUseBudget = useBudget
				gotOrigBudget = origPartBudget
			}
			radixTopKCensusWaveRestartHook.Store(&waveHook)
			mfTight0 := radixTopKCensusLastMemFallbacks.Load()
			cpTightGot, err := Compile(colBig, mgrBig, plan, tightOpts)
			if err != nil {
				radixTopKCensusWaveRestartHook.Store(nil)
				t.Fatalf("compile tight got (%dMiB): %v", budgetMB, err)
			}
			tightGotRes, err := cpTightGot.Execute(ctx)
			radixTopKCensusWaveRestartHook.Store(nil)
			if err != nil {
				t.Fatalf("exec tight got (%dMiB): %v", budgetMB, err)
			}
			if mf := radixTopKCensusLastMemFallbacks.Load() - mfTight0; mf != 0 {
				t.Fatalf("budget=%dMiB: expected 0 census mem fallbacks on tight wave sentinel path, got %d", budgetMB, mf)
			}
			if !sawWaveRestart {
				t.Fatalf("budget=%dMiB: expected tight-budget run to enter wave restart path", budgetMB)
			}
			if gotTopKMem != 0 || gotUseBudget != gotOrigBudget {
				t.Fatalf("budget=%dMiB: wave restart budget mismatch: topKMemAfterReset=%d useBudget=%d origPartBudget=%d",
					budgetMB, gotTopKMem, gotUseBudget, gotOrigBudget)
			}
			assertQ32Q18TopKParity(t, fmt.Sprintf("wave_sentinel_tight_%dMiB", budgetMB), tightGotRes, tightRefRes, fullBigRes, 3, 3)
			if len(tightGotRes.Rows) != len(tightRefRes.Rows) {
				t.Fatalf("budget=%dMiB: row count=%d want %d", budgetMB, len(tightGotRes.Rows), len(tightRefRes.Rows))
			}
			for i := range tightRefRes.Rows {
				gotRow := canonicalRowsKey(tightGotRes.Rows[i])
				wantRow := canonicalRowsKey(tightRefRes.Rows[i])
				if gotRow != wantRow {
					t.Fatalf("budget=%dMiB: rank %d mismatch:\n  got:  %s\n  want: %s", budgetMB, i, gotRow, wantRow)
				}
			}
		}
	})

	t.Run("l2_subbucket_census_parity_all_shapes", func(t *testing.T) {
		// 80,000 rows with forcePartitions=2 gives ~40,000 rows/partition (>= 32,768),
		// exercising the L2-resident sub-bucketed Phase-2a census across all three
		// shapes (Int64Pair, Int64String, Int64Int64String with mixed raw+preAgg chunks).
		col, mgr, cleanup := buildQ32Q18RealisticFixture(t, 1, 80000, true)
		defer cleanup()

		plans := []struct {
			name     string
			plan     QueryPlan
			numKeys  int
			orderCol int
		}{
			{
				name: "Int64Pair",
				plan: QueryPlan{
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{
							{Name: "k_unique", Expr: Field("k_unique")},
							{Name: "k_ip", Expr: Field("k_ip")},
						},
						Aggs: []AggSpec{
							{Name: "c", Op: AggCountStar},
							{Name: "s", Op: AggSum, Expr: Field("v_flag")},
							{Name: "a", Op: AggAvg, Expr: Field("v_width")},
						},
					},
					OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
					Limit:   10,
				},
				numKeys:  2,
				orderCol: 2,
			},
			{
				name: "Int64String",
				plan: QueryPlan{
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{
							{Name: "k_user", Expr: Field("k_user")},
							{Name: "phrase", Expr: Field("phrase")},
						},
						Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
					},
					OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
					Limit:   10,
				},
				numKeys:  2,
				orderCol: 2,
			},
			{
				name: "Int64Int64String",
				plan: QueryPlan{
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{
							{Name: "k_user", Expr: Field("k_user")},
							{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("ts_str"))},
							{Name: "phrase", Expr: Field("phrase")},
						},
						Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
					},
					OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
					Limit:   10,
				},
				numKeys:  3,
				orderCol: 3,
			},
			{
				name: "Int64Int64String_Keep25",
				plan: QueryPlan{
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{
							{Name: "k_user", Expr: Field("k_user")},
							{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("ts_str"))},
							{Name: "phrase", Expr: Field("phrase")},
						},
						Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
					},
					OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
					Limit:   25,
				},
				numKeys:  3,
				orderCol: 3,
			},
		}

		for _, tc := range plans {
			t.Run(tc.name, func(t *testing.T) {
				fullPlan := tc.plan
				fullPlan.Limit = 0
				radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
				cpFull, err := Compile(col, mgr, fullPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
				if err != nil {
					radixTestHooks.Store(nil)
					t.Fatalf("compile full: %v", err)
				}
				fullRes, err := cpFull.Execute(ctx)
				radixTestHooks.Store(nil)
				if err != nil {
					t.Fatalf("exec full: %v", err)
				}

				opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxMemoryBytes: 256 << 20}
				radixTestHooks.Store(&radixSpillTestHooks{forcePartitions: 2})
				radixTopKCensusForceDisable.Store(true)
				cpRef, err := Compile(col, mgr, tc.plan, opts)
				if err != nil {
					radixTopKCensusForceDisable.Store(false)
					radixTestHooks.Store(nil)
					t.Fatalf("compile ref: %v", err)
				}
				refRes, err := cpRef.Execute(ctx)
				radixTopKCensusForceDisable.Store(false)
				if err != nil {
					radixTestHooks.Store(nil)
					t.Fatalf("exec ref: %v", err)
				}

				cpGot, err := Compile(col, mgr, tc.plan, opts)
				if err != nil {
					radixTestHooks.Store(nil)
					t.Fatalf("compile got: %v", err)
				}
				gotRes, err := cpGot.Execute(ctx)
				radixTestHooks.Store(nil)
				if err != nil {
					t.Fatalf("exec got: %v", err)
				}
				assertQ32Q18TopKParity(t, tc.name, gotRes, refRes, fullRes, tc.numKeys, tc.orderCol)
			})
		}
	})

	t.Run("shared_computed_lut_cache_single_build", func(t *testing.T) {
		col, mgr, cleanup := buildQ32Q18RealisticFixture(t, 1, 60000, true)
		defer cleanup()

		for _, tc := range []struct {
			name string
			expr *Expr
		}{
			{"extract_minute", Call("EXTRACT", Lit(StringValue("minute")), Field("ts_str"))},
			{"date_trunc_hour", Call("DATE_TRUNC", Lit(StringValue("hour")), Field("ts_str"))},
		} {
			t.Run(tc.name, func(t *testing.T) {
				plan := QueryPlan{
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{
							{Name: "k_user", Expr: Field("k_user")},
							{Name: "t", Expr: tc.expr},
							{Name: "phrase", Expr: Field("phrase")},
						},
						Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
					},
					OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
					Limit:   10,
				}
				fullPlan := plan
				fullPlan.Limit = 0

				radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
				cpFull, err := Compile(col, mgr, fullPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
				if err != nil {
					radixTestHooks.Store(nil)
					t.Fatalf("compile full: %v", err)
				}
				fullRes, err := cpFull.Execute(ctx)
				cpGen, err2 := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
				if err2 != nil {
					radixTestHooks.Store(nil)
					t.Fatalf("compile gen: %v", err2)
				}
				genRes, err2 := cpGen.Execute(ctx)
				radixTestHooks.Store(nil)
				if err != nil || err2 != nil {
					t.Fatalf("exec generic: %v / %v", err, err2)
				}

				var lutBuilds atomic.Int64
				radixTestHooks.Store(&radixSpillTestHooks{
					onComputedLUTBuild: func() { lutBuilds.Add(1) },
				})
				cpGot, err := Compile(col, mgr, plan, QueryOptions{
					NullSemantics:  NullSemanticsSQL,
					Workers:        8,
					MaxMemoryBytes: 256 << 20,
				})
				if err != nil {
					radixTestHooks.Store(nil)
					t.Fatalf("compile got: %v", err)
				}
				gotRes, err := cpGot.Execute(ctx)
				radixTestHooks.Store(nil)
				if err != nil {
					t.Fatalf("exec got: %v", err)
				}
				if gotBuilds := lutBuilds.Load(); gotBuilds != 1 {
					t.Fatalf("%s: expected shared computed LUT cache to build once across 8 workers, got %d builds", tc.name, gotBuilds)
				}
				assertQ32Q18TopKParity(t, tc.name, gotRes, genRes, fullRes, 3, 3)
			})
		}
	})

	t.Run("int64_extract_negative_nulls_and_filtered_parity", func(t *testing.T) {
		opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		defer cleanupDB()
		mgr := collections.NewCollectionManager(d)
		defer mgr.Close()

		var colOpts collections.CollectionOptions
		if err := json.Unmarshal([]byte(`{
			"document_format": "json",
			"primary_layout": "column_shredded",
			"column_store": {
				"enabled": true,
				"retained_payload": "non-column",
				"profile_support": "benchmark-relaxed",
				"columns": [
					{"name": "k_user", "path": "k_user", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
					{"name": "ts_i64", "path": "ts_i64", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
					{"name": "phrase", "path": "phrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
				]
			}
		}`), &colOpts); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "q18_i64_edge", Options: colOpts}); err != nil {
			t.Fatalf("create: %v", err)
		}
		col, err := mgr.OpenCollection("q18_i64_edge")
		if err != nil {
			t.Fatalf("open: %v", err)
		}

		// Mix pre-1970 negative timestamps, positive timestamps, and NULLs.
		tsPool := []int64{-86401, -3601, -3600, -61, -60, -1, 0, 1, 59, 60, 3599, 1373846400, 1709164800}
		const nRows = 25000
		ids := make([][]byte, nRows)
		docs := make([][]byte, nRows)
		for i := 0; i < nRows; i++ {
			ids[i] = []byte(fmt.Sprintf("r%d", i))
			kUser := int64((i % 200) - 20) // includes negative users for WHERE filtering
			ts := tsPool[i%len(tsPool)] + int64((i/len(tsPool))%120)*60
			phrase := ""
			if i%4 == 0 {
				phrase = fmt.Sprintf("p%d", i%32)
			}
			if i%17 == 0 {
				docs[i] = []byte(fmt.Sprintf(`{"k_user":%d,"ts_i64":null,"phrase":"%s"}`, kUser, phrase))
			} else if i%19 == 0 {
				docs[i] = []byte(fmt.Sprintf(`{"k_user":null,"ts_i64":%d,"phrase":null}`, ts))
			} else {
				docs[i] = []byte(fmt.Sprintf(`{"k_user":%d,"ts_i64":%d,"phrase":"%s"}`, kUser, ts, phrase))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("insert: %v", err)
		}

		for _, tc := range []struct {
			name   string
			field  string
			filter *Expr
			offset int
		}{
			{"minute_unfiltered", "minute", nil, 0},
			{"minute_filtered_offset", "minute", Gte(Field("k_user"), Lit(Int64Value(0))), 2},
			{"hour_unfiltered", "hour", nil, 0},
			{"dow_filtered", "dow", Gte(Field("k_user"), Lit(Int64Value(0))), 0},
			{"isodow_unfiltered", "isodow", nil, 0},
			{"second_unfiltered", "second", nil, 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				plan := QueryPlan{
					Filter: tc.filter,
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{
							{Name: "k_user", Expr: Field("k_user")},
							{Name: "ex", Expr: Call("EXTRACT", Lit(StringValue(tc.field)), Field("ts_i64"))},
							{Name: "phrase", Expr: Field("phrase")},
						},
						Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
					},
					OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
					Limit:   10,
					Offset:  tc.offset,
				}
				fullPlan := plan
				fullPlan.Limit = 0
				fullPlan.Offset = 0

				radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
				cpFull, err := Compile(col, mgr, fullPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
				if err != nil {
					radixTestHooks.Store(nil)
					t.Fatalf("compile full: %v", err)
				}
				fullRes, err := cpFull.Execute(ctx)
				cpGen, err2 := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
				if err2 != nil {
					radixTestHooks.Store(nil)
					t.Fatalf("compile gen: %v", err2)
				}
				genRes, err2 := cpGen.Execute(ctx)
				radixTestHooks.Store(nil)
				if err != nil || err2 != nil {
					t.Fatalf("exec gen: %v / %v", err, err2)
				}

				cpGot, err := Compile(col, mgr, plan, QueryOptions{
					NullSemantics:  NullSemanticsSQL,
					Workers:        4,
					MaxMemoryBytes: 128 << 20,
				})
				if err != nil {
					t.Fatalf("compile got: %v", err)
				}
				gotRes, err := cpGot.Execute(ctx)
				if err != nil {
					t.Fatalf("exec got: %v", err)
				}
				assertQ32Q18TopKParity(t, tc.name, gotRes, genRes, fullRes, 3, 3)
			})
		}
	})
}

func TestRadixComputedLUTCache_AccountsPinnedDictBackingAndRejectsOverBudget(t *testing.T) {
	makeSlice := func(arenaBytes int) *collections.ProjectedColumnSlice {
		arena := make([]byte, arenaBytes)
		copy(arena, "2013-07-15 00:01:02")
		offs := []uint32{0, 19, uint32(arenaBytes)}
		return &collections.ProjectedColumnSlice{
			DictImmutable: true,
			DictArena:     arena,
			DictOffsets:   offs,
		}
	}

	s1 := makeSlice(64 << 10)
	ck1I8, dictBytes1, ok := makeRadixComputedLUTKey(s1, false, extractFieldMinute, 0, true)
	if !ok {
		t.Fatalf("expected valid key for immutable dict")
	}
	wantDictBytes1 := int64(cap(s1.DictArena)) + int64(cap(s1.DictOffsets))*4
	if dictBytes1 != wantDictBytes1 {
		t.Fatalf("dictRetainedBytes=%d want=%d", dictBytes1, wantDictBytes1)
	}

	// Budget of 4 KiB fits a 2-byte LUT + 128B overhead, but MUST reject because
	// retaining s1's 64 KiB arena+offsets via map keys exceeds the cache cap.
	tight := newRadixComputedLUTCache(4 << 10)
	if ent, admitted, built := tight.getOrBuild(ck1I8, 2, dictBytes1, func(e *radixComputedLUTEntry) {
		t.Fatalf("build callback must not run when admission is rejected")
	}); admitted || built || ent != nil {
		t.Fatalf("expected rejection on tight budget, got admitted=%v built=%v ent=%v", admitted, built, ent)
	}
	if len(tight.entries) != 0 || len(tight.pinnedDicts) != 0 || tight.usedBytes != 0 {
		t.Fatalf("rejected admission must retain zero entries/dicts/bytes: entries=%d pinned=%d used=%d",
			len(tight.entries), len(tight.pinnedDicts), tight.usedBytes)
	}

	// Budget of 100 KiB fits s1's 64 KiB backing + two LUT variants on s1 (dict
	// charged ONCE), then rejects a second distinct 64 KiB dictionary s2.
	cache := newRadixComputedLUTCache(100 << 10)
	ent1, admitted, built := cache.getOrBuild(ck1I8, 2, dictBytes1, func(e *radixComputedLUTEntry) {
		e.hasLUT = true
	})
	if !admitted || !built || ent1 == nil {
		t.Fatalf("expected first admission to succeed")
	}
	usedAfterFirst := cache.usedBytes
	if usedAfterFirst < wantDictBytes1 {
		t.Fatalf("usedBytes=%d must include pinned dict backing %d", usedAfterFirst, wantDictBytes1)
	}

	// Second variant on the SAME dictionary must NOT double-charge dictBytes1.
	ck1I64, dictBytes1Again, ok := makeRadixComputedLUTKey(s1, false, extractFieldMinute, 0, false)
	if !ok || dictBytes1Again != dictBytes1 {
		t.Fatalf("expected matching key/bytes for second variant")
	}
	ent2, admitted, built := cache.getOrBuild(ck1I64, 18, dictBytes1Again, func(e *radixComputedLUTEntry) {
		e.hasLUT = true
	})
	if !admitted || !built || ent2 == nil {
		t.Fatalf("expected second variant on already-pinned dict to succeed")
	}
	if delta := cache.usedBytes - usedAfterFirst; delta != 18+128 {
		t.Fatalf("second variant delta=%d want=%d (must not double-charge dict)", delta, 18+128)
	}

	// Second distinct 64 KiB dictionary pushes total over 100 KiB -> rejected.
	s2 := makeSlice(64 << 10)
	ck2I8, dictBytes2, ok := makeRadixComputedLUTKey(s2, false, extractFieldMinute, 0, true)
	if !ok {
		t.Fatalf("expected valid key for s2")
	}
	if ent, admitted, built := cache.getOrBuild(ck2I8, 2, dictBytes2, func(e *radixComputedLUTEntry) {
		t.Fatalf("s2 build callback must not run when combined pinned dicts exceed cap")
	}); admitted || built || ent != nil {
		t.Fatalf("expected s2 rejection, got admitted=%v built=%v ent=%v", admitted, built, ent)
	}
	if len(cache.pinnedDicts) != 1 {
		t.Fatalf("expected only 1 pinned dict after s2 rejection, got %d", len(cache.pinnedDicts))
	}
}

func TestRadixComputedLUTCache_CachedCompactI8RejectionSkipsLocalRebuild(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer cleanupDB()
	mgr := collections.NewCollectionManager(d)
	defer mgr.Close()

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "k_user", "path": "k_user", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "ts_str", "path": "ts_str", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "phrase", "path": "phrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "q18_bad_ts", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("q18_bad_ts")
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	// Single 40K-row part split across 8 workers; includes an unparseable timestamp
	// so prepareExtractLUTI8 returns hasNull=true (compact i8 LUT rejected and cached).
	const nRows = 40000
	ids := make([][]byte, nRows)
	docs := make([][]byte, nRows)
	for i := 0; i < nRows; i++ {
		ids[i] = []byte(fmt.Sprintf("r%d", i))
		ts := fmt.Sprintf("2013-07-15 00:%02d:00", i%60)
		if i%1000 == 0 {
			ts = "not-a-timestamp"
		}
		docs[i] = []byte(fmt.Sprintf(`{"k_user":%d,"ts_str":"%s","phrase":"p%d"}`, i%50, ts, i%8))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("insert: %v", err)
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k_user", Expr: Field("k_user")},
				{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("ts_str"))},
				{Name: "phrase", Expr: Field("phrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
		Limit:   10,
	}
	fullPlan := plan
	fullPlan.Limit = 0

	ctx := context.Background()
	radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
	cpFull, err := Compile(col, mgr, fullPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
	if err != nil {
		radixTestHooks.Store(nil)
		t.Fatalf("compile full: %v", err)
	}
	fullRes, err := cpFull.Execute(ctx)
	cpGen, err2 := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
	if err2 != nil {
		radixTestHooks.Store(nil)
		t.Fatalf("compile gen: %v", err2)
	}
	genRes, err2 := cpGen.Execute(ctx)
	radixTestHooks.Store(nil)
	if err != nil || err2 != nil {
		t.Fatalf("exec generic: %v / %v", err, err2)
	}

	var (
		cachedI8Builds  atomic.Int64
		localI8Builds   atomic.Int64
		cachedI64Builds atomic.Int64
		localI64Builds  atomic.Int64
	)
	radixTestHooks.Store(&radixSpillTestHooks{
		onComputedLUTCacheBuild: func(isI8, cached bool) {
			switch {
			case isI8 && cached:
				cachedI8Builds.Add(1)
			case isI8 && !cached:
				localI8Builds.Add(1)
			case !isI8 && cached:
				cachedI64Builds.Add(1)
			default:
				localI64Builds.Add(1)
			}
		},
	})
	cpGot, err := Compile(col, mgr, plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        8,
		MaxMemoryBytes: 256 << 20,
	})
	if err != nil {
		radixTestHooks.Store(nil)
		t.Fatalf("compile got: %v", err)
	}
	gotRes, err := cpGot.Execute(ctx)
	radixTestHooks.Store(nil)
	if err != nil {
		t.Fatalf("exec got: %v", err)
	}
	// Each shared cache key (rejected i8 entry and fallback i64 LUT) must build
	// exactly once across all 8 workers regardless of goroutine interleaving,
	// with zero local rebuilds.
	if ci8, li8, ci64, li64 := cachedI8Builds.Load(), localI8Builds.Load(), cachedI64Builds.Load(), localI64Builds.Load(); ci8 != 1 || li8 != 0 || ci64 != 1 || li64 != 0 {
		t.Fatalf("unexpected LUT builds across 8 workers: cachedI8=%d localI8=%d cachedI64=%d localI64=%d (want 1, 0, 1, 0)",
			ci8, li8, ci64, li64)
	}
	assertQ32Q18TopKParity(t, "bad_ts_cached_i8_reject", gotRes, genRes, fullRes, 3, 3)
}

func TestRadixQ32Class_WaveRestartBand1PrefixAndHasTiePrunedRestartParity(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "WatchID", "path": "WatchID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "ClientIP", "path": "ClientIP", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "ResolutionWidth", "path": "ResolutionWidth", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "q32_wave_hastie", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("q32_wave_hastie")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Build a realistic ClickBench Q32-like distribution: ~24,000 unique
	// (WatchID, ClientIP) pairs with COUNT(*)=1 plus exactly 4 pairs with
	// COUNT(*)=2 (so Top-10 counts are 2,2,2,2,1,1,1,1,1,1), plus NULL keys
	// and int32-overflowing agg payloads to exercise every record encoding.
	const numParts = 16
	const shift = uint(64 - 4) // 16 partitions
	// Pick 4 duplicate keys landing in non-zero partitions (for wave restart)
	// AND separately test when one duplicate lands in partition 0 (hasTie).
	findKeyInPart := func(targetPart int, start int64) (int64, int64) {
		for k0 := start; ; k0++ {
			k1 := int64(1000 + (k0 % 97))
			if int(radixHashInt64Pair0(k0, k1)>>shift) == targetPart {
				return k0, k1
			}
		}
	}
	var ids, docs [][]byte
	addRow := func(wNil bool, w int64, ipNil bool, ip int64, ref, width int64) {
		ids = append(ids, []byte(fmt.Sprintf("r-%06d", len(ids))))
		ws := fmt.Sprintf("%d", w)
		if wNil {
			ws = "null"
		}
		ips := fmt.Sprintf("%d", ip)
		if ipNil {
			ips = "null"
		}
		docs = append(docs, []byte(fmt.Sprintf(
			`{"WatchID":%s,"ClientIP":%s,"IsRefresh":%d,"ResolutionWidth":%d}`,
			ws, ips, ref, width,
		)))
	}
	for i := int64(0); i < 24000; i++ {
		w := int64(1_000_000) + i
		ip := int64(167772160) + (i % 4096)
		ref := i & 1
		width := 800 + (i%5)*160
		if i == 17 {
			// Exceed int32 to force 40-byte wide record path alongside 32-byte packed.
			width = int64(math.MaxInt32) + 42
		}
		addRow(false, w, false, ip, ref, width)
	}
	// Add 1 NULL WatchID row and 1 NULL ClientIP row.
	addRow(true, 0, false, 777, 1, 1024)
	addRow(false, 888, true, 0, 0, 1280)
	// Add 4 count=2 keys in high partitions (8, 10, 12, 14) so partition 0 has maxUpper=1.
	for idx, tp := range []int{8, 10, 12, 14} {
		k0, k1 := findKeyInPart(tp, int64(9_000_000+idx*1000))
		addRow(false, k0, false, k1, 1, 1920)
		addRow(false, k0, false, k1, 0, 1080)
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "SingleOrderBy_Limit10",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
				Limit:   10,
			},
		},
		{
			name: "SingleOrderBy_Offset2_Limit8",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
				Offset:  2,
				Limit:   8,
			},
		},
		{
			name: "TieBreakOrderBy_Limit10",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("WatchID"), Desc: false},
					{Expr: Field("ClientIP"), Desc: false},
				},
				Limit: 10,
			},
		},
	}

	radixTestHooks.Store(&radixSpillTestHooks{forcePartitions: numParts})
	defer radixTestHooks.Store(nil)

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			for _, maxMem := range []int64{0, 64 << 20} {
				// Workers=1 guarantees deterministic chunk append order so we can
				// assert exact row-by-row parity (including tie-break order) vs census_disabled.
				opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxMemoryBytes: maxMem}
				radixTopKCensusForceDisable.Store(true)
				cpRef, err := Compile(col, mgr, tc.plan, opts)
				if err != nil {
					radixTopKCensusForceDisable.Store(false)
					t.Fatalf("compile ref: %v", err)
				}
				refRes, err := cpRef.Execute(ctx)
				radixTopKCensusForceDisable.Store(false)
				if err != nil {
					t.Fatalf("exec ref: %v", err)
				}

				cpGot, err := Compile(col, mgr, tc.plan, opts)
				if err != nil {
					t.Fatalf("compile got: %v", err)
				}
				gotRes, err := cpGot.Execute(ctx)
				if err != nil {
					t.Fatalf("exec got: %v", err)
				}
				if gotRes.Stats.GroupsCreated != refRes.Stats.GroupsCreated {
					t.Fatalf("maxMem=%d GroupsCreated got=%d want=%d", maxMem, gotRes.Stats.GroupsCreated, refRes.Stats.GroupsCreated)
				}
				if len(gotRes.Rows) != len(refRes.Rows) {
					t.Fatalf("maxMem=%d rows got=%d want=%d", maxMem, len(gotRes.Rows), len(refRes.Rows))
				}
				for i := range refRes.Rows {
					gr := canonicalRowsKey(gotRes.Rows[i])
					wr := canonicalRowsKey(refRes.Rows[i])
					if gr != wr {
						t.Fatalf("maxMem=%d rank %d mismatch:\n  got:  %s\n  want: %s", maxMem, i, gr, wr)
					}
				}
			}
		})
	}

	// Now also add a count=2 key directly in partition 0 so Phase 2b verifies
	// partition 0 with serialSentinels==0 and enters the hasTie pruned restart.
	k0p0, k1p0 := findKeyInPart(0, 9_900_000)
	if _, err := col.InsertBatch(
		[][]byte{[]byte("p0-dup-a"), []byte("p0-dup-b")},
		[][]byte{
			[]byte(fmt.Sprintf(`{"WatchID":%d,"ClientIP":%d,"IsRefresh":1,"ResolutionWidth":1600}`, k0p0, k1p0)),
			[]byte(fmt.Sprintf(`{"WatchID":%d,"ClientIP":%d,"IsRefresh":1,"ResolutionWidth":1600}`, k0p0, k1p0)),
		},
	); err != nil {
		t.Fatalf("InsertBatch p0 dup: %v", err)
	}
	t.Run("HasTie_SerialSentinelsZero_PrunedRestartParity", func(t *testing.T) {
		for _, maxMem := range []int64{0, 64 << 20} {
			opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxMemoryBytes: maxMem}
			radixTopKCensusForceDisable.Store(true)
			cpRef, err := Compile(col, mgr, plans[0].plan, opts)
			if err != nil {
				radixTopKCensusForceDisable.Store(false)
				t.Fatalf("compile ref: %v", err)
			}
			refRes, err := cpRef.Execute(ctx)
			radixTopKCensusForceDisable.Store(false)
			if err != nil {
				t.Fatalf("exec ref: %v", err)
			}
			cpGot, err := Compile(col, mgr, plans[0].plan, opts)
			if err != nil {
				t.Fatalf("compile got: %v", err)
			}
			gotRes, err := cpGot.Execute(ctx)
			if err != nil {
				t.Fatalf("exec got: %v", err)
			}
			if gotRes.Stats.GroupsCreated != refRes.Stats.GroupsCreated {
				t.Fatalf("maxMem=%d GroupsCreated got=%d want=%d", maxMem, gotRes.Stats.GroupsCreated, refRes.Stats.GroupsCreated)
			}
			for i := range refRes.Rows {
				if gr, wr := canonicalRowsKey(gotRes.Rows[i]), canonicalRowsKey(refRes.Rows[i]); gr != wr {
					t.Fatalf("maxMem=%d rank %d mismatch:\n  got:  %s\n  want: %s", maxMem, i, gr, wr)
				}
			}
		}
	})
}

func TestRadixCensusL2SubTable_Uint32AndWide64OverflowFallbackParity(t *testing.T) {
	store := newRadixSpillStore(1, 0, "")
	defer store.Close()
	collector := &radixPhase2Collector{maxMem: 4 << 20, store: store}
	mem := &radixCensusMemTracker{collector: collector, store: store}
	defer func() {
		mem.releaseAll()
		if got := collector.activeHTMem.Load(); got != 0 {
			t.Fatalf("activeHTMem leak: %d", got)
		}
	}()

	raw := make([]uint64, 0, 5000)
	for i := uint64(1); i <= 4000; i++ {
		raw = append(raw, i*0x9e3779b97f4a7c15&radixCensusKeyMask)
	}
	// Duplicate a few keys so top-K counts are > 1.
	for rep := 0; rep < 7; rep++ {
		raw = append(raw, raw[10])
	}
	for rep := 0; rep < 4; rep++ {
		raw = append(raw, raw[20])
	}
	pre := []radixFlatK64Slot{
		{key: raw[30], count: 15},
		{key: 0x123456789abc, count: 25},
	}

	subTbl, ok := acquireRadixCensusL2SubTableWithMem(256, 2<<20, mem)
	if !ok {
		t.Fatal("acquireRadixCensusL2SubTableWithMem failed")
	}
	if err := subTbl.consumeL2SubBucket(raw, pre, 2<<20); err != nil {
		t.Fatalf("consumeL2SubBucket: %v", err)
	}
	var topSub []radixFlatK64Slot
	var nuSub uint64
	subTbl.mergeTopKInto(10, &topSub, &nuSub)

	refTbl, ok := acquireRadixPartCensusTableWithMem(256, 2<<20, mem)
	if !ok {
		t.Fatal("acquireRadixPartCensusTableWithMem failed")
	}
	if err := refTbl.consumeL2SubBucket(raw, pre, 2<<20); err != nil {
		t.Fatalf("ref consumeL2SubBucket: %v", err)
	}
	var topRef []radixFlatK64Slot
	var nuRef uint64
	refTbl.mergeTopKInto(10, &topRef, &nuRef)

	if subTbl.count != refTbl.count {
		t.Fatalf("distinct count mismatch: sub=%d ref=%d", subTbl.count, refTbl.count)
	}
	if nuSub != nuRef {
		t.Fatalf("nextU mismatch: sub=%d ref=%d", nuSub, nuRef)
	}
	sort.Slice(topSub, func(i, j int) bool {
		if topSub[i].count != topSub[j].count {
			return topSub[i].count > topSub[j].count
		}
		return topSub[i].key < topSub[j].key
	})
	sort.Slice(topRef, func(i, j int) bool {
		if topRef[i].count != topRef[j].count {
			return topRef[i].count > topRef[j].count
		}
		return topRef[i].key < topRef[j].key
	})
	if len(topSub) != len(topRef) {
		t.Fatalf("top len mismatch: sub=%d ref=%d", len(topSub), len(topRef))
	}
	for i := range topRef {
		if topSub[i].count != topRef[i].count {
			t.Fatalf("top[%d] count mismatch: sub=%+v ref=%+v", i, topSub[i], topRef[i])
		}
	}

	// Reset must clear counts while safely ignoring stale keys in reused backing slice.
	if !subTbl.reset(128, 2<<20) {
		t.Fatal("reset failed")
	}
	if err := subTbl.consumeL2SubBucket(raw[:5], nil, 2<<20); err != nil {
		t.Fatalf("consume after reset: %v", err)
	}
	if subTbl.count != 5 {
		t.Fatalf("count after reset=%d want 5", subTbl.count)
	}

	// uint32 overflow must return errCensusWide64 cleanly.
	if !subTbl.reset(64, 2<<20) {
		t.Fatal("reset for wide64 failed")
	}
	widePre := []radixFlatK64Slot{
		{key: 0xabc1, count: uint64(math.MaxUint32) - 2},
		{key: 0xabc1, count: 5},
	}
	if err := subTbl.consumeL2SubBucket(nil, widePre, 2<<20); !errors.Is(err, errCensusWide64) {
		t.Fatalf("expected errCensusWide64 on uint32 sum overflow, got %v", err)
	}
	if !subTbl.reset(64, 2<<20) {
		t.Fatal("reset for wide64 direct failed")
	}
	if err := subTbl.consumeL2SubBucket(nil, []radixFlatK64Slot{{key: 0xabc2, count: uint64(math.MaxUint32)}}, 2<<20); !errors.Is(err, errCensusWide64) {
		t.Fatalf("expected errCensusWide64 on uint32 direct overflow, got %v", err)
	}

	releaseRadixCensusL2SubTable(subTbl)
	releaseRadixPartCensusTable(refTbl)
}

func TestRadixCensusL2Scratch_ContiguousBackingAndSkewedGrowMemAccounting(t *testing.T) {
	store := newRadixSpillStore(1, 0, "")
	defer store.Close()
	collector := &radixPhase2Collector{maxMem: 16 << 20, store: store}
	mem := &radixCensusMemTracker{collector: collector, store: store}
	l2 := acquireRadixCensusL2Scratch()

	if !l2.prepare(8, 32768, 8<<20, mem) {
		t.Fatal("l2.prepare failed")
	}
	// Force all keys into sub-bucket 0 to trigger multiple grows out of rawBacking.
	chunk := make([]byte, 0, 20000*32)
	var rec [32]byte
	for i := 0; i < 20000; i++ {
		key := uint64(i) & ((uint64(1) << radixCensusL2SubShift) - 1) // sub-bucket 0
		hdr := (uint64(radixPackedI32PairFlag) << 56) | key
		binary.LittleEndian.PutUint64(rec[0:8], hdr)
		binary.LittleEndian.PutUint64(rec[8:16], uint64(i))
		binary.LittleEndian.PutUint64(rec[16:24], uint64(i*3))
		binary.LittleEndian.PutUint64(rec[24:32], 1)
		chunk = append(chunk, rec[:]...)
	}
	if err := l2.scatterChunkInt64Pair(context.Background(), chunk, 5, 0, 0, true, mem); err != nil {
		t.Fatalf("scatterChunkInt64Pair: %v", err)
	}
	if got := len(l2.rawSubs[0]); got != 20000 {
		t.Fatalf("rawSubs[0] len=%d want 20000", got)
	}
	if !l2.rawOwned[0] {
		t.Fatal("expected skewed sub-bucket 0 to promote to rawOwned")
	}
	releaseRadixCensusL2Scratch(l2, mem)
	if got := collector.activeHTMem.Load(); got != 0 {
		t.Fatalf("activeHTMem leak after releaseRadixCensusL2Scratch: %d", got)
	}
}

func TestRadixPhase1L1StagePoolAndBitFilterCensus(t *testing.T) {
	// Verify pooled L1 stage words maintain exact budget accounting.
	var oversize atomic.Int64
	w := &radixPhase1Worker{oversizeMem: &oversize, oversizeCap: 1 << 20}
	if !w.tryEnsureL1StageWords(radixL1StageWords32K, nil) {
		t.Fatal("tryEnsureL1StageWords(32K) failed")
	}
	if got := oversize.Load(); got != radixL1StageWords32K*8 {
		t.Fatalf("oversize=%d want %d", got, radixL1StageWords32K*8)
	}
	w.releaseL1StageScratch()
	if got := oversize.Load(); got != 0 {
		t.Fatalf("oversize after release=%d want 0", got)
	}

	// Verify radixCensusBitFilter exact parity on mixed unique + duplicate + preAgg chunks
	// and exact memory reservation accounting.
	store := newRadixSpillStore(1, 0, "")
	defer store.Close()
	collector := &radixPhase2Collector{maxMem: 8 << 20, store: store}
	mem := &radixCensusMemTracker{collector: collector, store: store}
	bf := acquireRadixCensusBitFilter()
	if !bf.prepare(40000, 4<<20, mem) {
		t.Fatal("bf.prepare failed")
	}
	// Build chunk with 20,000 unique packed Int64Pair records + 5 duplicate keys (counts 2..6).
	chunk := make([]byte, 0, 20020*32)
	var rec [32]byte
	putRec := func(key uint64) {
		hdr := (uint64(radixPackedI32PairFlag) << 56) | (key & radixHashPayloadMask)
		binary.LittleEndian.PutUint64(rec[0:8], hdr)
		binary.LittleEndian.PutUint64(rec[8:16], key)
		binary.LittleEndian.PutUint64(rec[16:24], key*3)
		binary.LittleEndian.PutUint64(rec[24:32], 1)
		chunk = append(chunk, rec[:]...)
	}
	var mul uint64 = 0x9e3779b97f4a7c15
	for i := uint64(1); i <= 20000; i++ {
		putRec(i * mul)
	}
	for rep := 0; rep < 5; rep++ {
		putRec(100 * mul)
	}
	for rep := 0; rep < 2; rep++ {
		putRec(200 * mul)
	}
	var samples []uint64
	if err := bf.markChunkInt64Pair(context.Background(), chunk, 5, 0, 0, true, 10, &samples, mem); err != nil {
		t.Fatalf("markChunkInt64Pair: %v", err)
	}
	if bf.seen2Bits == 0 {
		t.Fatal("expected seen2Bits > 0 with duplicates")
	}
	subTbl, ok := acquireRadixCensusL2SubTableWithMem(int(bf.seen2Bits*2+64), 2<<20, mem)
	if !ok {
		t.Fatal("acquireRadixCensusL2SubTableWithMem failed")
	}
	samples = samples[:0]
	bf.singletonCnt = 0
	if err := bf.filterChunkInt64Pair(context.Background(), chunk, 5, 0, 0, true, 10, &samples, subTbl, nil, 2<<20, mem); err != nil {
		t.Fatalf("filterChunkInt64Pair: %v", err)
	}
	if got := int64(subTbl.count) + bf.singletonCnt; got != 20000 {
		t.Fatalf("distinct=%d want 20000 (subTbl=%d singletons=%d)", got, subTbl.count, bf.singletonCnt)
	}
	var top []radixFlatK64Slot
	var nextU uint64
	subTbl.mergeTopKInto(10, &top, &nextU)
	var maxCnt uint64
	for _, it := range top {
		if it.count > maxCnt {
			maxCnt = it.count
		}
	}
	if maxCnt != 6 {
		t.Fatalf("maxCnt=%d want 6", maxCnt)
	}
	releaseRadixCensusL2SubTable(subTbl)
	releaseRadixCensusBitFilter(bf, mem)
	if got := collector.activeHTMem.Load(); got != 0 {
		t.Fatalf("activeHTMem leak: %d", got)
	}

	// Verify errCensusBitFilterDense early-abort when duplicate density exceeds radixCensusBitFilterMaxSeen2Bits.
	bfDense := acquireRadixCensusBitFilter()
	if !bfDense.prepare(65536, 4<<20, mem) {
		t.Fatal("bfDense.prepare failed")
	}
	denseChunk := make([]byte, 0, (radixCensusBitFilterMaxSeen2Bits+100)*2*32)
	for i := uint64(1); i <= radixCensusBitFilterMaxSeen2Bits+100; i++ {
		k := (i * mul) & radixHashPayloadMask
		hdr := (uint64(radixPackedI32PairFlag) << 56) | k
		binary.LittleEndian.PutUint64(rec[0:8], hdr)
		binary.LittleEndian.PutUint64(rec[8:16], k)
		binary.LittleEndian.PutUint64(rec[16:24], k*3)
		binary.LittleEndian.PutUint64(rec[24:32], 1)
		denseChunk = append(denseChunk, rec[:]...)
		denseChunk = append(denseChunk, rec[:]...)
	}
	samples = samples[:0]
	if err := bfDense.markChunkInt64Pair(context.Background(), denseChunk, 5, 0, 0, true, 10, &samples, mem); !errors.Is(err, errCensusBitFilterDense) {
		t.Fatalf("expected errCensusBitFilterDense on duplicate-heavy chunk, got %v", err)
	}
	releaseRadixCensusBitFilter(bfDense, mem)
	if got := collector.activeHTMem.Load(); got != 0 {
		t.Fatalf("activeHTMem leak after dense abort: %d", got)
	}
}

func BenchmarkQ32Q18Realistic_1M(b *testing.B) {
	col, mgr, cleanup := buildQ32Q18RealisticFixture(b, 1, 1000000, true)
	defer cleanup()

	q32 := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k_unique", Expr: Field("k_unique")},
				{Name: "k_ip", Expr: Field("k_ip")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("v_flag")},
				{Name: "a", Op: AggAvg, Expr: Field("v_width")},
			},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
		Limit:   10,
	}
	q18Str := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k_user", Expr: Field("k_user")},
				{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("ts_str"))},
				{Name: "phrase", Expr: Field("phrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
		Limit:   10,
	}
	q18I64 := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k_user", Expr: Field("k_user")},
				{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("ts_i64"))},
				{Name: "phrase", Expr: Field("phrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
		Limit:   10,
	}

	ctx := context.Background()
	for _, tc := range []struct {
		name       string
		plan       QueryPlan
		maxMem     int64
		forceParts int
	}{
		{"Q32_MaxMem512M", q32, 512 << 20, 0},
		{"Q32_HighPartRows_250kPerPart", q32, 512 << 20, 4},
		{"Q18Str_Zipf_MaxMem512M", q18Str, 512 << 20, 0},
		{"Q18Str_Zipf_HighPartRows", q18Str, 512 << 20, 4},
		{"Q18I64_Zipf_MaxMem512M", q18I64, 512 << 20, 0},
	} {
		b.Run(tc.name, func(b *testing.B) {
			if tc.forceParts > 0 {
				radixTestHooks.Store(&radixSpillTestHooks{forcePartitions: tc.forceParts})
				defer radixTestHooks.Store(nil)
			}
			opts := QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        16,
				MaxMemoryBytes: tc.maxMem,
			}
			cp, err := Compile(col, mgr, tc.plan, opts)
			if err != nil {
				b.Fatalf("compile: %v", err)
			}
			if _, err := cp.Execute(ctx); err != nil {
				b.Fatalf("warmup: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(ctx)
				if err != nil {
					b.Fatalf("exec: %v", err)
				}
				if len(res.Rows) != 10 {
					b.Fatalf("got %d rows", len(res.Rows))
				}
			}
		})
	}
}
