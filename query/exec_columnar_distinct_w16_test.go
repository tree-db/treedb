package query

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func openW16DistinctTestCol(t testing.TB, name string, colsJSON string) (*collections.CollectionManager, *collections.Collection, func()) {
	t.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colsJSON), &colOpts); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("unmarshal opts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name, Options: colOpts}); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("create %s: %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("open %s: %v", name, err)
	}
	return mgr, col, func() {
		_ = d.Close()
		cleanup()
	}
}

func TestW16_Distinct_Int64_Parity(t *testing.T) {
	ctx := context.Background()
	const optsJSON = `{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "uid_nn", "path": "uid_nn", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "uid_null", "path": "uid_null", "value_type": "int64", "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`
	mgr, col, cleanup := openW16DistinctTestCol(t, "w16_int64_parity", optsJSON)
	defer cleanup()

	expectedNN := make(map[int64]struct{})
	expectedNull := make(map[int64]struct{})
	var deleteIDs [][]byte
	rowID := 0

	insertPart := func(rows []struct {
		nn      int64
		nullVal *int64
		missing bool
		del     bool
	}) {
		ids := make([][]byte, len(rows))
		docs := make([][]byte, len(rows))
		for i, r := range rows {
			id := []byte(fmt.Sprintf("r-%06d", rowID))
			rowID++
			ids[i] = id
			doc := map[string]any{"uid_nn": r.nn}
			if !r.missing {
				if r.nullVal == nil {
					doc["uid_null"] = nil
				} else {
					doc["uid_null"] = *r.nullVal
				}
			}
			b, err := json.Marshal(doc)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			docs[i] = b
			if r.del {
				deleteIDs = append(deleteIDs, id)
			} else {
				expectedNN[r.nn] = struct{}{}
				if !r.missing && r.nullVal != nil {
					expectedNull[*r.nullVal] = struct{}{}
				}
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
	}

	i64Ptr := func(v int64) *int64 { return &v }

	type rowSpec = struct {
		nn      int64
		nullVal *int64
		missing bool
		del     bool
	}

	// Part 1: Runs of edge values (0, MinInt64, MaxInt64, -1, 1).
	var p1 []rowSpec
	for _, v := range []int64{0, math.MinInt64, math.MaxInt64, -1, 1} {
		for k := 0; k < 25; k++ {
			p1 = append(p1, rowSpec{nn: v, nullVal: i64Ptr(v)})
		}
	}
	insertPart(p1)

	// Part 2: Alternating pairs (A, B, A, B, ...) including edge values + NULL/Missing/deleted.
	var p2 []rowSpec
	pairs := [][2]int64{
		{0, math.MinInt64},
		{math.MaxInt64, -1},
		{42, -42},
		{100001, 100002},
	}
	for _, pr := range pairs {
		for k := 0; k < 40; k++ {
			v := pr[k&1]
			switch k % 7 {
			case 0:
				p2 = append(p2, rowSpec{nn: v, nullVal: nil})
			case 1:
				p2 = append(p2, rowSpec{nn: v, missing: true})
			case 2:
				// Mark a unique value as deleted so Visible mask is exercised.
				delV := int64(9000000 + len(p2))
				p2 = append(p2, rowSpec{nn: delV, nullVal: i64Ptr(delV), del: true})
			default:
				p2 = append(p2, rowSpec{nn: v, nullVal: i64Ptr(v)})
			}
		}
	}
	insertPart(p2)

	// Part 3: All-unique high-cardinality sequence across all 512 radix partitions.
	var p3 []rowSpec
	for k := 0; k < 3000; k++ {
		v := int64(k*7919 - 500000)
		p3 = append(p3, rowSpec{nn: v, nullVal: i64Ptr(v)})
	}
	insertPart(p3)

	// Part 4: Single-row part with 0 to test single-element unmasked/masked batch.
	insertPart([]rowSpec{{nn: 0, nullVal: i64Ptr(0)}})

	for _, id := range deleteIDs {
		if err := col.Delete(id); err != nil {
			t.Fatalf("Delete %s: %v", id, err)
		}
	}
	totalVisible := int64(rowID - len(deleteIDs))

	runQuery := func(field string, opts QueryOptions) (int64, ExecutionStats, error) {
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field(field)}},
			},
		}
		cp, err := Compile(col, mgr, plan, opts)
		if err != nil {
			return 0, ExecutionStats{}, err
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			return 0, ExecutionStats{}, err
		}
		return res.Rows[0].Values[0].I64, res.Stats, nil
	}

	for _, disableCoalesce := range []bool{false, true} {
		globalIntDistinctDisableCoalesce.Store(disableCoalesce)
		for _, field := range []string{"uid_nn", "uid_null"} {
			want := int64(len(expectedNN))
			if field == "uid_null" {
				want = int64(len(expectedNull))
			}
			for _, tc := range []struct {
				name    string
				workers int
				maxMem  int64
			}{
				{name: "w1_unbounded", workers: 1, maxMem: 0},
				{name: "w4_unbounded", workers: 4, maxMem: 0},
				{name: "w4_tight_mem", workers: 4, maxMem: 128 << 10},
				{name: "w2_partitioned_compact", workers: 2, maxMem: 600 << 10},
			} {
				got, stats, err := runQuery(field, QueryOptions{
					NullSemantics:  NullSemanticsSQL,
					Workers:        tc.workers,
					MaxMemoryBytes: tc.maxMem,
				})
				if err != nil {
					globalIntDistinctDisableCoalesce.Store(false)
					t.Fatalf("disable=%v field=%s %s: err=%v", disableCoalesce, field, tc.name, err)
				}
				if got != want {
					globalIntDistinctDisableCoalesce.Store(false)
					t.Fatalf("disable=%v field=%s %s: got=%d want=%d", disableCoalesce, field, tc.name, got, want)
				}
				if stats.RowsExamined != totalVisible {
					globalIntDistinctDisableCoalesce.Store(false)
					t.Fatalf("disable=%v field=%s %s: RowsExamined=%d want=%d", disableCoalesce, field, tc.name, stats.RowsExamined, totalVisible)
				}
				if tc.maxMem > 0 && stats.MemoryBytesUsed > tc.maxMem {
					globalIntDistinctDisableCoalesce.Store(false)
					t.Fatalf("disable=%v field=%s %s: MemoryBytesUsed=%d > maxMem=%d", disableCoalesce, field, tc.name, stats.MemoryBytesUsed, tc.maxMem)
				}
			}
		}
	}
	globalIntDistinctDisableCoalesce.Store(false)

	// Verify MaxScanDocs counts EVERY visible row BEFORE coalescing/dedup.
	if _, _, err := runQuery("uid_nn", QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       4,
		MaxScanDocs:   totalVisible / 2,
	}); !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("expected ErrScanLimitExceeded for MaxScanDocs=%d, got %v", totalVisible/2, err)
	}
	got, stats, err := runQuery("uid_nn", QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       4,
		MaxScanDocs:   totalVisible,
	})
	if err != nil {
		t.Fatalf("exact MaxScanDocs=%d failed: %v", totalVisible, err)
	}
	if got != int64(len(expectedNN)) || stats.RowsExamined != totalVisible {
		t.Fatalf("exact MaxScanDocs: got=%d want=%d examined=%d wantExamined=%d", got, len(expectedNN), stats.RowsExamined, totalVisible)
	}
}

func TestW16_Distinct_String_256Part_Parity(t *testing.T) {
	if globalStrDistinctPartCount != 256 || globalStrDistinctPartShift != 56 {
		t.Fatalf("expected 256 partitions (shift 56), got %d (shift %d)", globalStrDistinctPartCount, globalStrDistinctPartShift)
	}

	ctx := context.Background()
	const optsJSON = `{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "Tag", "path": "Tag", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "ShortStr", "path": "ShortStr", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "LongStr", "path": "LongStr", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`
	mgr, col, cleanup := openW16DistinctTestCol(t, "w16_str_256_parity", optsJSON)
	defer cleanup()

	longPad := string(bytes.Repeat([]byte("z"), 48))
	expectedShortAll := make(map[string]struct{})
	expectedLongAll := make(map[string]struct{})
	expectedShortFilt := make(map[string]struct{})
	expectedLongFilt := make(map[string]struct{})

	const (
		numParts    = 12
		rowsPerPart = 400
	)
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("s-%03d-%04d", p, i))
			tag := int64(i % 4)
			var sVal, lVal string
			var isNull, isMissing bool
			switch {
			case i < 80:
				// Long run of empty strings to exercise 1-register RLE + hasEmpty.
				sVal = ""
				lVal = ""
			case i < 160:
				// Clustered runs of repeated dictionary codes.
				k := (p*20 + (i-80)/8) % 240
				sVal = fmt.Sprintf("c-%03d", k)
				lVal = fmt.Sprintf("clustered-%03d-%s", k, longPad)
			case i%31 == 0:
				isNull = true
			case i%37 == 0:
				isMissing = true
			default:
				// High-cardinality values across all 256 partitions.
				k := p*150 + i
				sVal = fmt.Sprintf("u-%05d", k)
				lVal = fmt.Sprintf("unique-%05d-%s", k, longPad)
			}

			doc := map[string]any{"Tag": tag}
			if !isMissing {
				if isNull {
					doc["ShortStr"] = nil
					doc["LongStr"] = nil
				} else {
					doc["ShortStr"] = sVal
					doc["LongStr"] = lVal
					expectedShortAll[sVal] = struct{}{}
					expectedLongAll[lVal] = struct{}{}
					if tag >= 1 {
						expectedShortFilt[sVal] = struct{}{}
						expectedLongFilt[lVal] = struct{}{}
					}
				}
			}
			b, err := json.Marshal(doc)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			docs[i] = b
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	type modeCase struct {
		name         string
		forceDisable bool
		mixedHook    bool
	}
	modes := []modeCase{
		{name: "auto"},
		{name: "inline_only", forceDisable: true},
		{name: "mixed", mixedHook: true},
	}

	for _, mode := range modes {
		globalStrDistinctDictRefForceDisable.Store(mode.forceDisable)
		if mode.mixedHook {
			fn := func(b *collections.ProjectedColumnBatch) bool { return b.PartIdx%2 == 0 }
			globalStrDistinctDictRefAllowPartHook.Store(&fn)
		} else {
			globalStrDistinctDictRefAllowPartHook.Store(nil)
		}

		for _, field := range []string{"ShortStr", "LongStr"} {
			for _, filtered := range []bool{false, true} {
				want := int64(len(expectedShortAll))
				if field == "ShortStr" && filtered {
					want = int64(len(expectedShortFilt))
				} else if field == "LongStr" && !filtered {
					want = int64(len(expectedLongAll))
				} else if field == "LongStr" && filtered {
					want = int64(len(expectedLongFilt))
				}

				plan := QueryPlan{
					GroupBy: &GroupBySpec{
						Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field(field)}},
					},
				}
				if filtered {
					plan.Filter = Gte(Field("Tag"), Lit(Int64Value(1)))
				}

				for _, tc := range []struct {
					workers int
					maxMem  int64
				}{
					{workers: 1, maxMem: 0},
					{workers: 4, maxMem: 0},
					{workers: 8, maxMem: 0},
					{workers: 4, maxMem: 256 << 10},
				} {
					cp, err := Compile(col, mgr, plan, QueryOptions{
						NullSemantics:  NullSemanticsSQL,
						Workers:        tc.workers,
						MaxMemoryBytes: tc.maxMem,
					})
					if err != nil {
						globalStrDistinctDictRefForceDisable.Store(false)
						globalStrDistinctDictRefAllowPartHook.Store(nil)
						t.Fatalf("compile mode=%s field=%s filt=%v w=%d: %v", mode.name, field, filtered, tc.workers, err)
					}
					res, err := cp.Execute(ctx)
					if err != nil {
						globalStrDistinctDictRefForceDisable.Store(false)
						globalStrDistinctDictRefAllowPartHook.Store(nil)
						t.Fatalf("exec mode=%s field=%s filt=%v w=%d mem=%d: %v", mode.name, field, filtered, tc.workers, tc.maxMem, err)
					}
					got := res.Rows[0].Values[0].I64
					if got != want {
						globalStrDistinctDictRefForceDisable.Store(false)
						globalStrDistinctDictRefAllowPartHook.Store(nil)
						t.Fatalf("mode=%s field=%s filt=%v w=%d mem=%d: got=%d want=%d", mode.name, field, filtered, tc.workers, tc.maxMem, got, want)
					}
					if tc.maxMem > 0 && res.Stats.MemoryBytesUsed > tc.maxMem {
						globalStrDistinctDictRefForceDisable.Store(false)
						globalStrDistinctDictRefAllowPartHook.Store(nil)
						t.Fatalf("mode=%s field=%s filt=%v w=%d: MemoryBytesUsed=%d > maxMem=%d", mode.name, field, filtered, tc.workers, res.Stats.MemoryBytesUsed, tc.maxMem)
					}
				}
			}
		}
	}
	globalStrDistinctDictRefForceDisable.Store(false)
	globalStrDistinctDictRefAllowPartHook.Store(nil)
}

func BenchmarkW16_Distinct(b *testing.B) {
	ctx := context.Background()
	const optsJSON = `{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"omit_primary_key_index": true,
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "uid_clustered", "path": "uid_clustered", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "uid_random", "path": "uid_random", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "phrase_clustered", "path": "phrase_clustered", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "phrase_highcard", "path": "phrase_highcard", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`
	mgr, col, cleanup := openW16DistinctTestCol(b, "w16_distinct_bench", optsJSON)
	defer cleanup()

	rng := rand.New(rand.NewSource(42))
	const (
		numParts    = 8
		rowsPerPart = 131072 // 1,048,576 rows total
	)
	pad := string(bytes.Repeat([]byte("a"), 40))
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		var curUID int64 = int64(p * 10000)
		var altUID int64 = curUID + 1
		var curPhrase string
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("b-%02d-%06d", p, i))
			// Q04-like clustered UserIDs: runs of ~12 + occasional alternating pairs.
			if i%12 == 0 {
				altUID = curUID
				curUID = int64(rng.Intn(100000))
			}
			uidClust := curUID
			if i%12 == 4 || i%12 == 8 {
				uidClust = altUID
			}
			uidRand := rng.Int63n(500000)

			// Q05-like clustered string column: 60% empty string runs, 40% clustered phrases.
			if i%16 == 0 {
				if rng.Intn(10) < 6 {
					curPhrase = ""
				} else {
					curPhrase = fmt.Sprintf("search-query-%06d-%s", rng.Intn(60000), pad)
				}
			}
			highCard := fmt.Sprintf("hc-%06d-%s", (p*rowsPerPart+i)%250000, pad)

			docs[i] = []byte(fmt.Sprintf(
				`{"uid_clustered":%d,"uid_random":%d,"phrase_clustered":%q,"phrase_highcard":%q}`,
				uidClust, uidRand, curPhrase, highCard,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	benchField := func(b *testing.B, field string, workers int) {
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field(field)}},
			},
		}
		cp, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        workers,
			MaxMemoryBytes: 512 << 20,
		})
		if err != nil {
			b.Fatalf("compile %s: %v", field, err)
		}
		// Warmup
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatalf("warmup %s: %v", field, err)
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil || len(res.Rows) != 1 {
				b.Fatalf("exec %s: %v", field, err)
			}
		}
	}

	b.Run("Int64_Clustered_CoalesceOff", func(b *testing.B) {
		globalIntDistinctDisableCoalesce.Store(true)
		defer globalIntDistinctDisableCoalesce.Store(false)
		benchField(b, "uid_clustered", 4)
	})
	b.Run("Int64_Clustered_CoalesceOn", func(b *testing.B) {
		globalIntDistinctDisableCoalesce.Store(false)
		benchField(b, "uid_clustered", 4)
	})
	b.Run("Int64_Random_CoalesceOff", func(b *testing.B) {
		globalIntDistinctDisableCoalesce.Store(true)
		defer globalIntDistinctDisableCoalesce.Store(false)
		benchField(b, "uid_random", 4)
	})
	b.Run("Int64_Random_CoalesceOn", func(b *testing.B) {
		globalIntDistinctDisableCoalesce.Store(false)
		benchField(b, "uid_random", 4)
	})
	b.Run("String_Clustered_Q05", func(b *testing.B) {
		benchField(b, "phrase_clustered", 4)
	})
	b.Run("String_HighCard_256Part", func(b *testing.B) {
		benchField(b, "phrase_highcard", 4)
	})
}
