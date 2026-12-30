package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/bits"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestPhase2PartitionScaling_AllExecutors(t *testing.T) {
	const (
		unbounded int64 = 0
		mem64GiB  int64 = 64 << 30
		mem64MiB  int64 = DefaultMaxMemoryBytes
		mem8MiB   int64 = 8 << 20
		memTiny   int64 = 256
	)

	isPow2 := func(n int) bool { return n > 0 && n&(n-1) == 0 }
	wantShift := func(n int) uint { return uint(64 - bits.TrailingZeros(uint(n))) }

	t.Run("phase1ScatterWorkers", func(t *testing.T) {
		for _, tc := range []struct {
			workers int
			want    int
		}{
			{0, 1},
			{1, 1},
			{16, 16},
			{32, 32},
			{48, 48},
			{64, phase1ScatterMaxWorkers},
			{128, phase1ScatterMaxWorkers},
			{192, phase1ScatterMaxWorkers},
		} {
			if got := phase1ScatterWorkers(tc.workers); got != tc.want {
				t.Fatalf("phase1ScatterWorkers(%d) = %d, want %d", tc.workers, got, tc.want)
			}
		}
	})

	t.Run("chooseDictEvalParts", func(t *testing.T) {
		wantUnbounded := []struct {
			workers int
			parts   int
		}{
			{0, 64},
			{1, 64},
			{4, 64},
			{8, 64},
			{16, 64},
			{32, 64},
			{64, 128},
			{128, 256},
			{192, 512},
			{256, 512},
			{512, 1024},
		}
		for _, tc := range wantUnbounded {
			for _, maxMem := range []int64{unbounded, mem64GiB} {
				np, sh := chooseDictEvalParts(tc.workers, maxMem)
				if np != tc.parts || sh != wantShift(tc.parts) {
					t.Fatalf("chooseDictEvalParts(w=%d, mem=%d) = (%d, %d), want (%d, %d)",
						tc.workers, maxMem, np, sh, tc.parts, wantShift(tc.parts))
				}
			}
		}

		// With Phase-1 scatter capped at 48 workers, default 64 MiB budget at 192
		// workers keeps all 512 partitions (48*512 = 24,576 <= 32,768 slots).
		if npDef, shDef := chooseDictEvalParts(192, mem64MiB); npDef != 512 || shDef != wantShift(512) {
			t.Fatalf("default 64MiB chooseDictEvalParts(w=192) = (%d, %d), want (512, %d)", npDef, shDef, wantShift(512))
		}

		for _, w := range []int{1, 4, 8, 16, 64, 128, 192} {
			np, sh := chooseDictEvalParts(w, mem8MiB)
			if !isPow2(np) || np < 1 || np > dictEvalMaxParts || sh != wantShift(np) {
				t.Fatalf("tight 8MiB chooseDictEvalParts(w=%d) invalid (%d, %d)", w, np, sh)
			}
			if w == 192 && np >= 512 {
				t.Fatalf("tight 8MiB chooseDictEvalParts(w=192) did not shrink: got %d", np)
			}
			npTiny, shTiny := chooseDictEvalParts(w, memTiny)
			if npTiny != 1 || shTiny != 64 || uint64(0xdeadbeefcafebabe)>>shTiny != 0 {
				t.Fatalf("tiny 256B chooseDictEvalParts(w=%d) = (%d, %d), want (1, 64)", w, npTiny, shTiny)
			}
		}
	})

	t.Run("chooseDictDistinctParts", func(t *testing.T) {
		wantUnbounded := []struct {
			workers int
			parts   int
		}{
			{0, 128},
			{1, 128},
			{4, 128},
			{8, 128},
			{16, 128},
			{32, 128},
			{64, 128},
			{128, 256},
			{192, 512},
			{256, 512},
			{512, 1024},
		}
		for _, tc := range wantUnbounded {
			for _, maxMem := range []int64{unbounded, mem64GiB} {
				np, sh := chooseDictDistinctParts(tc.workers, maxMem)
				if np != tc.parts || sh != wantShift(tc.parts) {
					t.Fatalf("chooseDictDistinctParts(w=%d, mem=%d) = (%d, %d), want (%d, %d)",
						tc.workers, maxMem, np, sh, tc.parts, wantShift(tc.parts))
				}
			}
		}

		if npDef, shDef := chooseDictDistinctParts(192, mem64MiB); npDef != 512 || shDef != wantShift(512) {
			t.Fatalf("default 64MiB chooseDictDistinctParts(w=192) = (%d, %d), want (512, %d)", npDef, shDef, wantShift(512))
		}

		for _, w := range []int{1, 4, 8, 16, 64, 128, 192} {
			np, sh := chooseDictDistinctParts(w, mem8MiB)
			if !isPow2(np) || np < 1 || np > dictDistinctMaxParts || sh != wantShift(np) {
				t.Fatalf("tight 8MiB chooseDictDistinctParts(w=%d) invalid (%d, %d)", w, np, sh)
			}
			if w == 192 && np >= 512 {
				t.Fatalf("tight 8MiB chooseDictDistinctParts(w=192) did not shrink: got %d", np)
			}
			npTiny, shTiny := chooseDictDistinctParts(w, memTiny)
			if npTiny != 1 || shTiny != 64 {
				t.Fatalf("tiny 256B chooseDictDistinctParts(w=%d) = (%d, %d), want (1, 64)", w, npTiny, shTiny)
			}
		}
	})

	t.Run("choosePairL2Layout", func(t *testing.T) {
		wantUnbounded := []struct {
			workers int
			parts   int
		}{
			{0, 512},
			{1, 512},
			{4, 512},
			{8, 512},
			{16, 512},
			{32, 512},
			{64, 512},
			{128, 512},
			{192, 512},
			{256, 512},
			{512, 1024},
		}
		for _, tc := range wantUnbounded {
			for _, maxMem := range []int64{unbounded, mem64GiB} {
				np, sc, cc := choosePairL2Layout(tc.workers, maxMem)
				if np != tc.parts || sc != pairL2DefaultStage || cc != pairL2DefaultChunk {
					t.Fatalf("choosePairL2Layout(w=%d, mem=%d) = (%d, %d, %d), want (%d, %d, %d)",
						tc.workers, maxMem, np, sc, cc, tc.parts, pairL2DefaultStage, pairL2DefaultChunk)
				}
			}
		}

		if npDef, scDef, ccDef := choosePairL2Layout(192, mem64MiB); npDef != 512 || ccDef < scDef {
			t.Fatalf("default 64MiB choosePairL2Layout(w=192) = (%d, %d, %d), want numParts=512", npDef, scDef, ccDef)
		}

		for _, w := range []int{1, 4, 8, 16, 64, 128, 192} {
			np, sc, cc := choosePairL2Layout(w, mem8MiB)
			if !isPow2(np) || np < 1 || np > pairL2MaxParts || cc < sc {
				t.Fatalf("tight 8MiB choosePairL2Layout(w=%d) invalid (%d, %d, %d)", w, np, sc, cc)
			}
			if int64(w)*int64(np)*int64(sc)*16 > mem8MiB {
				t.Fatalf("tight 8MiB choosePairL2Layout(w=%d) stage bytes exceed budget: (%d, %d, %d)", w, np, sc, cc)
			}
			if w == 192 && np >= 512 {
				t.Fatalf("tight 8MiB choosePairL2Layout(w=192) did not shrink: got %d", np)
			}
			npTiny, scTiny, ccTiny := choosePairL2Layout(w, memTiny)
			if npTiny != 1 || ccTiny < scTiny {
				t.Fatalf("tiny 256B choosePairL2Layout(w=%d) = (%d, %d, %d)", w, npTiny, scTiny, ccTiny)
			}
		}
	})

	t.Run("chooseMKParts", func(t *testing.T) {
		wantUnbounded := []struct {
			workers int
			parts   int
		}{
			{0, 64},
			{1, 64},
			{4, 64},
			{8, 64},
			{16, 64},
			{32, 64},
			{64, 128},
			{128, 256},
			{192, 512},
			{256, 512},
			{512, 1024},
		}
		for _, tc := range wantUnbounded {
			for _, maxMem := range []int64{unbounded, mem64GiB} {
				np, sh := chooseMKParts(tc.workers, maxMem)
				if np != tc.parts || sh != wantShift(tc.parts) {
					t.Fatalf("chooseMKParts(w=%d, mem=%d) = (%d, %d), want (%d, %d)",
						tc.workers, maxMem, np, sh, tc.parts, wantShift(tc.parts))
				}
			}
		}

		// With Phase-1 scatter capped at 48 workers and 4 KiB first-slab accounting
		// within maxMem/2 (32 MiB), default 64 MiB budget at 192 workers keeps 128
		// partitions (48*128*4 KiB = 24 MiB <= 32 MiB) well above the 64-part floor,
		// and 8 MiB shrinks cleanly to 16 partitions (48*16*4 KiB = 3 MiB <= 4 MiB).
		if npDef, shDef := chooseMKParts(192, mem64MiB); npDef != 128 || shDef != wantShift(128) {
			t.Fatalf("default 64MiB chooseMKParts(w=192) = (%d, %d), want (128, %d)", npDef, shDef, wantShift(128))
		}
		if np8, _ := chooseMKParts(192, mem8MiB); np8 != 16 {
			t.Fatalf("tight 8MiB chooseMKParts(w=192) = %d, want 16 (first-slab footprint 3 MiB <= 4 MiB)", np8)
		}
		// 16 workers at 192 KiB has slabBudget = 96 KiB -> 24 first slabs -> must
		// shrink all the way to 1 partition (16 * 4 KiB = 64 KiB <= 96 KiB).
		if npTight16, shTight16 := chooseMKParts(16, 192<<10); npTight16 != 1 || shTight16 != 64 {
			t.Fatalf("tight 192KiB chooseMKParts(w=16) = (%d, %d), want (1, 64)", npTight16, shTight16)
		}

		for _, w := range []int{1, 4, 8, 16, 64, 128, 192} {
			np, sh := chooseMKParts(w, mem8MiB)
			if !isPow2(np) || np < 1 || np > mkMaxParts || sh != wantShift(np) {
				t.Fatalf("tight 8MiB chooseMKParts(w=%d) invalid (%d, %d)", w, np, sh)
			}
			if w == 192 && np >= 512 {
				t.Fatalf("tight 8MiB chooseMKParts(w=192) did not shrink: got %d", np)
			}
			npTiny, shTiny := chooseMKParts(w, memTiny)
			if npTiny != 1 || shTiny != 64 {
				t.Fatalf("tiny 256B chooseMKParts(w=%d) = (%d, %d), want (1, 64)", w, npTiny, shTiny)
			}
		}
	})

	t.Run("PoolTierIsolation", func(t *testing.T) {
		var cur atomic.Int64

		// Dict-eval: 1024-part pool must not inflate 64-part default pool.
		wpEval1024 := acquireDictEvalWorkerParts(1024, dictSlabTier2Size, 0)
		if len(wpEval1024.parts) != 1024 {
			t.Fatalf("wpEval1024 len=%d want 1024", len(wpEval1024.parts))
		}
		releaseDictEvalWorkerParts(wpEval1024, &cur)
		wpEval64 := acquireDictEvalWorkerParts(64, dictSlabTier2Size, 0)
		if len(wpEval64.parts) != 64 || cap(wpEval64.parts) != 64 {
			t.Fatalf("wpEval64 len=%d cap=%d want (64, 64)", len(wpEval64.parts), cap(wpEval64.parts))
		}
		releaseDictEvalWorkerParts(wpEval64, &cur)

		// Dict-distinct: 1024-part pool must not inflate 128-part default pool.
		wpDist1024 := acquireDictDistinctWorkerParts(1024, dictSlabTier2Size, 0)
		if len(wpDist1024.parts) != 1024 {
			t.Fatalf("wpDist1024 len=%d want 1024", len(wpDist1024.parts))
		}
		releaseDictDistinctWorkerParts(wpDist1024, 1024, &cur)
		wpDist128 := acquireDictDistinctWorkerParts(128, dictSlabTier2Size, 0)
		if len(wpDist128.parts) != 128 || cap(wpDist128.parts) != 128 {
			t.Fatalf("wpDist128 len=%d cap=%d want (128, 128)", len(wpDist128.parts), cap(wpDist128.parts))
		}
		releaseDictDistinctWorkerParts(wpDist128, 128, &cur)

		// Pair-L2 stage pools must keep 512-part and 1024-part buffers isolated.
		p512 := pairL2StagePool.Get().(*[]pairHashKV)
		if len(*p512) != pairL2DefaultParts*pairL2DefaultStage {
			t.Fatalf("pairL2StagePool len=%d want %d", len(*p512), pairL2DefaultParts*pairL2DefaultStage)
		}
		pairL2StagePool.Put(p512)
		p1024 := pairL2StagePool1024.Get().(*[]pairHashKV)
		if len(*p1024) != pairL2MaxParts*pairL2DefaultStage {
			t.Fatalf("pairL2StagePool1024 len=%d want %d", len(*p1024), pairL2MaxParts*pairL2DefaultStage)
		}
		pairL2StagePool1024.Put(p1024)

		// Multi-key phase-1 worker pools must keep 64-part and 1024-part tiers isolated.
		wsMK1024 := acquireMKPhase1Worker(1024, 4, 2, 1)
		if len(wsMK1024.parts) != 1024 || len(wsMK1024.wordParts) != 1024 || len(wsMK1024.wordPartCur) != 1024 {
			t.Fatalf("wsMK1024 lens=(%d,%d,%d) want 1024", len(wsMK1024.parts), len(wsMK1024.wordParts), len(wsMK1024.wordPartCur))
		}
		releaseMKPhase1Worker(wsMK1024)
		wsMK64 := acquireMKPhase1Worker(64, 4, 2, 1)
		if len(wsMK64.parts) != 64 || cap(wsMK64.parts) != 64 || len(wsMK64.wordParts) != 64 || len(wsMK64.wordPartCur) != 64 {
			t.Fatalf("wsMK64 lens/cap=(%d/%d,%d,%d) want 64", len(wsMK64.parts), cap(wsMK64.parts), len(wsMK64.wordParts), len(wsMK64.wordPartCur))
		}
		releaseMKPhase1Worker(wsMK64)
	})
}

func openPhase2PartitionTestCollection(t *testing.T, name string, numParts, rowsPerPart int) (*collections.CollectionManager, *collections.Collection, func()) {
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
				{"name": "Referer", "path": "Referer", "value_type": "string", "nullable": true, "dictionary": true, "owner": "typed_column_part"},
				{"name": "Host", "path": "Host", "value_type": "string", "nullable": true, "dictionary": true, "owner": "typed_column_part"},
				{"name": "Src", "path": "Src", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "IntKey", "path": "IntKey", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "Metric", "path": "Metric", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "Tag", "path": "Tag", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    name,
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		t.Fatalf("open collection: %v", err)
	}

	for part := 0; part < numParts; part++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for j := 0; j < rowsPerPart; j++ {
			i := part*rowsPerPart + j
			var host, ref string
			switch {
			case i%97 == 0:
				host = ""
				ref = ""
			case i%3 == 0:
				// Hot skewed hosts to exercise heavy partition stragglers & local pre-agg.
				h := i % 11
				host = fmt.Sprintf("hot-%02d.example.com", h)
				ref = fmt.Sprintf("https://www.%s/path/%03d?q=%d", host, i%41, i%7)
			default:
				// High-cardinality hosts across all 1024 hash partitions.
				h := (i * 37) % 700
				host = fmt.Sprintf("site-%04d.example.org", h)
				ref = fmt.Sprintf("http://%s/article/%05d", host, i)
			}
			src := fmt.Sprintf("src-%03d", (i*29)%211)
			intKey := int64((i * 17) % 180)
			if i%5 == 0 {
				intKey = int64(i % 7) // hot skewed int keys
			}
			userID := int64((i * 131) % 520)
			metric := int64((i%53)*10 - 100)
			tag := int64(i % 5)

			var raw []byte
			if i%101 == 0 {
				// Exercise NULL group key and NULL metric paths while keeping Src non-null.
				raw, err = json.Marshal(map[string]any{
					"Referer": nil,
					"Host":    nil,
					"Src":     src,
					"IntKey":  intKey,
					"UserID":  userID,
					"Metric":  nil,
					"Tag":     tag,
				})
			} else {
				raw, err = json.Marshal(map[string]any{
					"Referer": ref,
					"Host":    host,
					"Src":     src,
					"IntKey":  intKey,
					"UserID":  userID,
					"Metric":  metric,
					"Tag":     tag,
				})
			}
			if err != nil {
				_ = mgr.Close()
				_ = cleanupDB()
				t.Fatalf("marshal row %d: %v", i, err)
			}
			ids[j] = []byte(fmt.Sprintf("r-%06d", i))
			docs[j] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			t.Fatalf("InsertBatch part %d: %v", part, err)
		}
	}

	return mgr, col, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func TestPhase2PartitionParity_192CoreAndTightBudget_AllExecutors(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := openPhase2PartitionTestCollection(t, "p02_phase2_parts", 5, 640)
	defer cleanup()

	hostKeyExpr := Call("REGEXP_REPLACE",
		Field("Referer"),
		Lit(StringValue(clickBenchURLHostPattern)),
		Lit(StringValue(`\1`)),
	)
	lenRefExpr := Call("LENGTH", Field("Referer"))

	type execKind int
	const (
		execKindDictEval execKind = iota
		execKindDictDistinct
		execKindPairHash
		execKindMKWordFast
		execKindMKGeneral
	)

	type execCase struct {
		name           string
		kind           execKind
		plan           QueryPlan
		strictOrder    bool
		tightMaxMemory int64
	}
	cases := []execCase{
		{
			name: "DictEval_TransformedRegexpHost",
			kind: execKindDictEval,
			plan: QueryPlan{
				Filter: Neq(Field("Referer"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "min_r", Op: AggMin, Expr: Field("Referer")},
					},
				},
				Having:  Gt(Field("c"), Lit(Int64Value(1))),
				OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "k", Desc: false}},
				Limit:   50,
			},
			strictOrder:    true,
			tightMaxMemory: 8 << 20,
		},
		{
			name: "DictDistinct_StringKeyCountDistinctWithSiblings",
			kind: execKindDictDistinct,
			plan: QueryPlan{
				Filter: Gte(Field("Tag"), Lit(Int64Value(1))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "h", Expr: Field("Host")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("Metric")},
						{Name: "min_r", Op: AggMin, Expr: Field("Referer")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "h", Desc: false}},
				Limit:   60,
			},
			strictOrder:    true,
			tightMaxMemory: 8 << 20,
		},
		{
			name: "PairHash_Int64KeyCountDistinctWithSiblings",
			kind: execKindPairHash,
			plan: QueryPlan{
				Filter: Gte(Field("Tag"), Lit(Int64Value(1))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "ik", Expr: Field("IntKey")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("Metric")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "ik", Desc: false}},
			},
			strictOrder:    true,
			tightMaxMemory: 8 << 20,
		},
		{
			name: "MultiKey_WordFastCountStar",
			kind: execKindMKWordFast,
			plan: QueryPlan{
				Filter: Gte(Field("Tag"), Lit(Int64Value(1))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "ik", Expr: Field("IntKey")},
						{Name: "t", Expr: Field("Tag")},
						{Name: "u", Expr: Field("UserID")},
						{Name: "src", Expr: Field("Src")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "ik", Desc: false}, {Field: "t", Desc: false}, {Field: "u", Desc: false}, {Field: "src", Desc: false}},
				Limit:   80,
			},
			strictOrder:    true,
			tightMaxMemory: 8 << 20,
		},
		{
			name: "MultiKey_GeneralNumericAndStringAggs",
			kind: execKindMKGeneral,
			plan: QueryPlan{
				Filter: Gte(Field("Tag"), Lit(Int64Value(1))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "ik", Expr: Field("IntKey")},
						{Name: "h", Expr: Field("Host")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("Metric")},
						{Name: "min_r", Op: AggMin, Expr: Field("Referer")},
						{Name: "max_r", Op: AggMax, Expr: Field("Referer")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "ik", Desc: false}, {Field: "h", Desc: false}},
				Limit:   80,
			},
			strictOrder:    true,
			tightMaxMemory: 8 << 20,
		},
	}

	wantPartsFor := func(kind execKind, workers int, maxMem int64) int {
		effMem := maxMem
		if effMem <= 0 {
			effMem = DefaultMaxMemoryBytes
		}
		switch kind {
		case execKindDictEval:
			np, _ := chooseDictEvalParts(workers, effMem)
			return np
		case execKindDictDistinct:
			np, _ := chooseDictDistinctParts(workers, effMem)
			return np
		case execKindPairHash:
			np, _, _ := choosePairL2Layout(workers, effMem)
			return np
		case execKindMKWordFast, execKindMKGeneral:
			np, _ := chooseMKParts(workers, effMem)
			return np
		default:
			panic("unknown execKind")
		}
	}

	readHooks := func(kind execKind) (hits, wordHits, lastParts int64) {
		switch kind {
		case execKindDictEval:
			return dictEvalPartExecHits.Load(), 0, dictEvalPartLastNumParts.Load()
		case execKindDictDistinct:
			return dictDistinctPartExecHits.Load(), 0, dictDistinctPartLastNumParts.Load()
		case execKindPairHash:
			return pairHashL2ExecHits.Load(), 0, pairHashL2LastNumParts.Load()
		case execKindMKWordFast, execKindMKGeneral:
			return multiKeyFastExecHits.Load(), mkWordFastExecHits.Load(), mkFastLastNumParts.Load()
		default:
			panic("unknown execKind")
		}
	}

	type runCfg struct {
		label       string
		workers     int
		maxMem      int64
		iters       int
		checkBudget bool
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Warm reference run also warms the block cache (DictImmutable=true).
			refCP, err := Compile(col, mgr, tc.plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        1,
				MaxMemoryBytes: 64 << 30,
			})
			if err != nil {
				t.Fatalf("compile ref: %v", err)
			}
			refRes, err := refCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec ref: %v", err)
			}
			if len(refRes.Rows) == 0 {
				t.Fatalf("expected non-empty reference result")
			}

			configs := []runCfg{
				{label: "w16_default_tier", workers: 16, maxMem: 64 << 30, iters: 2},
				{label: "w128_512_parts", workers: 128, maxMem: 64 << 30, iters: 1},
				{label: "w192_1024_parts", workers: 192, maxMem: 64 << 30, iters: 2},
				{label: "w192_default_64MiB", workers: 192, maxMem: 0, iters: 1, checkBudget: true},
				{label: "w192_tight_8MiB_partitioned", workers: 192, maxMem: tc.tightMaxMemory, iters: 1, checkBudget: true},
			}
			for _, cfg := range configs {
				t.Run(cfg.label, func(t *testing.T) {
					cp, err := Compile(col, mgr, tc.plan, QueryOptions{
						NullSemantics:  NullSemanticsSQL,
						Workers:        cfg.workers,
						MaxMemoryBytes: cfg.maxMem,
					})
					if err != nil {
						t.Fatalf("compile %s: %v", cfg.label, err)
					}
					wantParts := int64(wantPartsFor(tc.kind, cfg.workers, cfg.maxMem))
					effMem := cfg.maxMem
					if effMem <= 0 {
						effMem = DefaultMaxMemoryBytes
					}
					for iter := 0; iter < cfg.iters; iter++ {
						beforeHits, beforeWordHits, _ := readHooks(tc.kind)
						gotRes, err := cp.Execute(ctx)
						if err != nil {
							t.Fatalf("exec %s iter=%d: %v", cfg.label, iter, err)
						}
						afterHits, afterWordHits, gotParts := readHooks(tc.kind)
						if afterHits <= beforeHits {
							t.Fatalf("%s iter=%d: expected partitioned executor hit (kind=%d, route=%v)", cfg.label, iter, tc.kind, gotRes.Stats.Route)
						}
						if tc.kind == execKindMKWordFast && !columnBlockCacheDisabledByEnv() && afterWordHits <= beforeWordHits {
							t.Fatalf("%s iter=%d: expected word-mode Phase-2 hit (mkWordFastExecHits did not increment)", cfg.label, iter)
						}
						if gotParts != wantParts {
							t.Fatalf("%s iter=%d: partition count=%d want=%d", cfg.label, iter, gotParts, wantParts)
						}
						assertRowsExactMatch(t, fmt.Sprintf("%s/%s/iter%d", tc.name, cfg.label, iter), gotRes.Rows, refRes.Rows, tc.strictOrder)
						if cfg.checkBudget && gotRes.Stats.MemoryBytesUsed > effMem {
							t.Fatalf("%s: MemoryBytesUsed=%d exceeds MaxMemoryBytes=%d", cfg.label, gotRes.Stats.MemoryBytesUsed, effMem)
						}
					}
				})
			}
		})
	}

	// Separate intentional ultra-tight budget boundary check for multi-key:
	// when a budget is too tight for Phase-1/2 slabs at 192 workers, execution
	// must either succeed with exact parity inside the budget (via 1-part or
	// fallback) or fail cleanly with ErrMemoryLimitExceeded.
	t.Run("MultiKey_UltraTightBudgetEnforcement", func(t *testing.T) {
		mkPlan := cases[4].plan
		refCP, err := Compile(col, mgr, mkPlan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        1,
			MaxMemoryBytes: 64 << 30,
		})
		if err != nil {
			t.Fatalf("compile ref: %v", err)
		}
		refRes, err := refCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec ref: %v", err)
		}

		// 128 KiB is smaller than the grouped output table -> must reject cleanly
		// with ErrMemoryLimitExceeded (no panic, no silent OOM overrun).
		impossibleCP, err := Compile(col, mgr, mkPlan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        192,
			MaxMemoryBytes: 128 << 10,
		})
		if err != nil {
			t.Fatalf("compile impossible: %v", err)
		}
		if _, err := impossibleCP.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("128 KiB budget err=%v want ErrMemoryLimitExceeded", err)
		}

		// 2 MiB forces 1-partition / tight-budget execution at 192 workers while
		// still fitting the result set -> must produce exact parity within budget.
		tightCP, err := Compile(col, mgr, mkPlan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        192,
			MaxMemoryBytes: 2 << 20,
		})
		if err != nil {
			t.Fatalf("compile tight: %v", err)
		}
		gotRes, err := tightCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec 2MiB tight: %v", err)
		}
		assertRowsExactMatch(t, "MultiKey_UltraTightBudgetEnforcement", gotRes.Rows, refRes.Rows, true)
		if gotRes.Stats.MemoryBytesUsed > 2<<20 {
			t.Fatalf("MemoryBytesUsed=%d exceeds 2 MiB budget", gotRes.Stats.MemoryBytesUsed)
		}
	})
}

func TestPhase2PartitionLazyWorkerInit_192WorkersSinglePart(t *testing.T) {
	ctx := context.Background()
	// Single-part collection: even when 192 workers are requested, only 1 scan
	// worker executes and only that worker should initialize workerParts.
	mgr, col, cleanup := openPhase2PartitionTestCollection(t, "p02_lazy_1part", 1, 400)
	defer cleanup()

	hostKeyExpr := Call("REGEXP_REPLACE",
		Field("Referer"),
		Lit(StringValue(clickBenchURLHostPattern)),
		Lit(StringValue(`\1`)),
	)
	lenRefExpr := Call("LENGTH", Field("Referer"))

	t.Run("DictEval_192Workers_1Part", func(t *testing.T) {
		plan := QueryPlan{
			Filter: Neq(Field("Referer"), Lit(StringValue(""))),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
				Aggs: []AggSpec{
					{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
					{Name: "c", Op: AggCountStar},
					{Name: "min_r", Op: AggMin, Expr: Field("Referer")},
				},
			},
			OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "k", Desc: false}},
			Limit:   25,
		}
		refCP, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxMemoryBytes: 64 << 30})
		if err != nil {
			t.Fatalf("compile ref: %v", err)
		}
		refRes, err := refCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec ref: %v", err)
		}

		cp192, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 192, MaxMemoryBytes: 64 << 30})
		if err != nil {
			t.Fatalf("compile 192: %v", err)
		}
		beforeHits := dictEvalPartExecHits.Load()
		gotRes, err := cp192.Execute(ctx)
		if err != nil {
			t.Fatalf("exec 192: %v", err)
		}
		if dictEvalPartExecHits.Load() <= beforeHits {
			t.Fatalf("expected tryExecColumnarDictEvalPartitioned hit")
		}
		if gotParts := dictEvalPartLastNumParts.Load(); gotParts != 512 {
			t.Fatalf("dictEvalPartLastNumParts=%d want 512", gotParts)
		}
		if initW := dictEvalPartLastInitWorkers.Load(); initW != 1 {
			t.Fatalf("dictEvalPartLastInitWorkers=%d want 1 (idle workers must not eagerly allocate 512-part buffers)", initW)
		}
		assertRowsExactMatch(t, "DictEval_192Workers_1Part", gotRes.Rows, refRes.Rows, true)
	})

	t.Run("DictDistinct_192Workers_1Part", func(t *testing.T) {
		plan := QueryPlan{
			Filter: Gte(Field("Tag"), Lit(Int64Value(1))),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "h", Expr: Field("Host")}},
				Aggs: []AggSpec{
					{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					{Name: "c", Op: AggCountStar},
					{Name: "s", Op: AggSum, Expr: Field("Metric")},
				},
			},
			OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "h", Desc: false}},
			Limit:   25,
		}
		refCP, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxMemoryBytes: 64 << 30})
		if err != nil {
			t.Fatalf("compile ref: %v", err)
		}
		refRes, err := refCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec ref: %v", err)
		}

		cp192, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 192, MaxMemoryBytes: 64 << 30})
		if err != nil {
			t.Fatalf("compile 192: %v", err)
		}
		beforeHits := dictDistinctPartExecHits.Load()
		gotRes, err := cp192.Execute(ctx)
		if err != nil {
			t.Fatalf("exec 192: %v", err)
		}
		if dictDistinctPartExecHits.Load() <= beforeHits {
			t.Fatalf("expected execColumnarDictKeyPartitionedCountDistinct hit")
		}
		if gotParts := dictDistinctPartLastNumParts.Load(); gotParts != 512 {
			t.Fatalf("dictDistinctPartLastNumParts=%d want 512", gotParts)
		}
		if initW := dictDistinctPartLastInitWorkers.Load(); initW != 1 {
			t.Fatalf("dictDistinctPartLastInitWorkers=%d want 1 (idle workers must not eagerly allocate 512-part buffers)", initW)
		}
		assertRowsExactMatch(t, "DictDistinct_192Workers_1Part", gotRes.Rows, refRes.Rows, true)
	})

	t.Run("MultiKey_TightBudget_SerialFlushFallbackParity", func(t *testing.T) {
		// Multi-part collection with repeated (Host, Src) keys (48 distinct pairs
		// across 6 parts x 500 rows) keeps adaptive Phase-1 local pre-aggregation
		// active on multiple workers all the way to post-Phase-1 flush; under a
		// tight finite MaxMemoryBytes budget where headroom < worst-case concurrent
		// destination slab reservations, verify the serial flush branch runs and
		// the multikey fast path completes with exact row parity.
		opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		defer cleanupDB()
		mgrMK := collections.NewCollectionManager(d)
		defer func() { _ = mgrMK.Close() }()

		var colOpts collections.CollectionOptions
		if err := json.Unmarshal([]byte(`{
			"document_format": "json",
			"primary_layout": "column_shredded",
			"column_store": {
				"enabled": true,
				"retained_payload": "non-column",
				"profile_support": "benchmark-relaxed",
				"columns": [
					{"name": "Host", "path": "Host", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
					{"name": "Src", "path": "Src", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
					{"name": "Metric", "path": "Metric", "value_type": "int64", "owner": "typed_column_part"},
					{"name": "Tag", "path": "Tag", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}`), &colOpts); err != nil {
			t.Fatalf("unmarshal colOpts: %v", err)
		}
		if _, err := mgrMK.CreateCollection(&collections.CollectionMeta{Name: "p2_mk_tight", Options: colOpts}); err != nil {
			t.Fatalf("create collection: %v", err)
		}
		colMK, err := mgrMK.OpenCollection("p2_mk_tight")
		if err != nil {
			t.Fatalf("open collection: %v", err)
		}
		for part := 0; part < 8; part++ {
			ids := make([][]byte, 500)
			docs := make([][]byte, 500)
			for j := 0; j < 500; j++ {
				i := part*500 + j
				ids[j] = []byte(fmt.Sprintf("p%02d_%05d", part, j))
				docs[j] = []byte(fmt.Sprintf(`{"Host":"host-%02d.example.com","Src":"src-%d","Metric":%d,"Tag":%d}`, i%12, i%4, (i%31)+1, (i%4)+1))
			}
			if _, err := colMK.InsertBatch(ids, docs); err != nil {
				t.Fatalf("insert part %d: %v", part, err)
			}
		}

		plan := QueryPlan{
			Filter: Gte(Field("Tag"), Lit(Int64Value(1))),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "h", Expr: Field("Host")},
					{Name: "src", Expr: Field("Src")},
				},
				Aggs: []AggSpec{
					{Name: "c", Op: AggCountStar},
					{Name: "s", Op: AggSum, Expr: Field("Metric")},
				},
			},
			OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "h", Desc: false}, {Field: "src", Desc: false}},
			Limit:   60,
		}
		refCP, err := Compile(colMK, mgrMK, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxMemoryBytes: 64 << 30})
		if err != nil {
			t.Fatalf("compile ref: %v", err)
		}
		refRes, err := refCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec ref: %v", err)
		}

		// With 8 parts, 8 workers, and a 1 MiB budget, verify the multikey fast
		// path still completes with exact parity (the finite-budget serial flush
		// guard decision itself is unit-tested deterministically below).
		var obs mkFlushTestObserver
		mkFlushObserver.Store(&obs)
		defer mkFlushObserver.Store(nil)

		cpTight, err := Compile(colMK, mgrMK, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8, MaxMemoryBytes: 1 << 20})
		if err != nil {
			t.Fatalf("compile tight: %v", err)
		}
		beforeHits := multiKeyFastExecHits.Load()
		gotRes, err := cpTight.Execute(ctx)
		if err != nil {
			t.Fatalf("exec tight: %v", err)
		}
		if multiKeyFastExecHits.Load() <= beforeHits {
			t.Fatalf("expected tryExecColumnarMultiKeyGroupBy fast path to complete under 1 MiB budget")
		}
		if !obs.hadPendingLocal.Load() {
			t.Fatalf("expected workers to reach post-Phase-1 flush with pending local state")
		}
		assertRowsExactMatch(t, "MultiKey_Tight_1MiB", gotRes.Rows, refRes.Rows, true)

		// End-to-end parity check for #1995 with oversized legal pooled local
		// tables (rejection itself is tested deterministically in
		// TestAcquireMKLocalTable_RespectsMaxBudget without depending on sync.Pool
		// surviving GC or P scheduling).
		var prevPool []*mkLocalTable
		for {
			p := mkLocalTablePool.Get()
			if p == nil {
				break
			}
			prevPool = append(prevPool, p.(*mkLocalTable))
		}
		seeded := make(map[*mkLocalTable]struct{}, 8)
		for i := 0; i < 8; i++ {
			st := newMKLocalTable(4, 0)
			st.keyArena = make([]byte, 0, 512<<10)
			st.strArena = make([]byte, 0, 192<<10)
			seeded[st] = struct{}{}
			mkLocalTablePool.Put(st)
		}
		t.Cleanup(func() {
			var keep []*mkLocalTable
			for {
				p := mkLocalTablePool.Get()
				if p == nil {
					break
				}
				lt := p.(*mkLocalTable)
				if _, isSeeded := seeded[lt]; !isSeeded {
					keep = append(keep, lt)
				}
			}
			for _, lt := range prevPool {
				mkLocalTablePool.Put(lt)
			}
			for _, lt := range keep {
				mkLocalTablePool.Put(lt)
			}
		})
		var obsSeeded mkFlushTestObserver
		mkFlushObserver.Store(&obsSeeded)
		beforeSeededHits := multiKeyFastExecHits.Load()
		seededRes, err := cpTight.Execute(ctx)
		if err != nil {
			t.Fatalf("exec tight with oversized pooled local tables: %v", err)
		}
		if multiKeyFastExecHits.Load() <= beforeSeededHits {
			t.Fatalf("expected tryExecColumnarMultiKeyGroupBy fast path to complete with oversized pooled local tables")
		}
		if !obsSeeded.hadPendingLocal.Load() {
			t.Fatalf("expected workers to reach post-Phase-1 flush with pending local state (oversized pool)")
		}
		assertRowsExactMatch(t, "MultiKey_Tight_1MiB_OversizedPool", seededRes.Rows, refRes.Rows, true)
	})
}

func TestAcquireMKLocalTable_RespectsMaxBudget(t *testing.T) {
	t.Run("ByteLocalTable", func(t *testing.T) {
		for _, tc := range []struct {
			stride     int
			numStrAggs int
		}{
			{0, 0},
			{4, 0},
			{4, 2},
		} {
			fresh := newMKLocalTable(tc.stride, tc.numStrAggs)
			if got, want := mkLocalTableFreshBytes(tc.stride, tc.numStrAggs), fresh.approxBytes(); got != want {
				t.Fatalf("mkLocalTableFreshBytes(%d,%d)=%d want %d", tc.stride, tc.numStrAggs, got, want)
			}
		}

		var obs mkFlushTestObserver
		mkFlushObserver.Store(&obs)
		defer mkFlushObserver.Store(nil)

		// Oversized retained arenas are rejected by the acquisition path and
		// replaced without mutating the candidate.
		big := newMKLocalTable(0, 0)
		big.keyArena = make([]byte, 0, 512<<10)
		big.strArena = make([]byte, 0, 192<<10)
		gotBig := acquireMKLocalTableWithCandidate(big, 4, 2, 64<<10)
		if gotBig == big {
			t.Fatalf("expected oversized byte local table to be replaced under 64 KiB budget")
		}
		if obs.rejectedLocalTables.Load() != 1 {
			t.Fatalf("rejectedLocalTables=%d want 1", obs.rejectedLocalTables.Load())
		}
		if big.stride != 0 || big.numStrAggs != 0 || cap(big.aggWords) != 0 || cap(big.strAggs) != 0 {
			t.Fatalf("rejected oversized candidate was mutated: stride=%d numStrAggs=%d capAggWords=%d capStrAggs=%d",
				big.stride, big.numStrAggs, cap(big.aggWords), cap(big.strAggs))
		}

		// Candidate small enough before growth but oversized after required growth
		// must be rejected before allocating aggregate storage.
		growOver := newMKLocalTable(0, 0)
		growOver.strArena = make([]byte, 0, 32<<10)
		if growOver.approxBytes() > mkLocalTableFreshBytes(4, 0) {
			t.Fatalf("expected pre-growth bytes %d <= fresh(4,0) %d", growOver.approxBytes(), mkLocalTableFreshBytes(4, 0))
		}
		gotGrow := acquireMKLocalTableWithCandidate(growOver, 4, 0, 64<<10)
		if gotGrow == growOver {
			t.Fatalf("expected candidate exceeding limit after growth (%d > %d) to be replaced",
				growOver.approxBytesAfterGrow(4, 0), mkLocalTableFreshBytes(4, 0))
		}
		if obs.rejectedLocalTables.Load() != 2 {
			t.Fatalf("rejectedLocalTables=%d want 2", obs.rejectedLocalTables.Load())
		}
		if growOver.stride != 0 || growOver.numStrAggs != 0 || cap(growOver.aggWords) != 0 {
			t.Fatalf("rejected post-growth candidate was mutated: stride=%d numStrAggs=%d capAggWords=%d",
				growOver.stride, growOver.numStrAggs, cap(growOver.aggWords))
		}

		// An exact fresh-footprint table is still reused even when maxBudget is lower.
		exact := newMKLocalTable(4, 0)
		if gotExact := acquireMKLocalTableWithCandidate(exact, 4, 0, 64<<10); gotExact != exact {
			t.Fatalf("expected fresh-sized byte local table (%d bytes) to be reused under 64 KiB budget", exact.approxBytes())
		}
		if obs.rejectedLocalTables.Load() != 2 {
			t.Fatalf("rejectedLocalTables=%d want 2 after exact reuse", obs.rejectedLocalTables.Load())
		}

		// Unbounded budget reuses even oversized tables.
		if gotUnbounded := acquireMKLocalTableWithCandidate(big, 4, 0, 0); gotUnbounded != big {
			t.Fatalf("expected unbounded reuse to accept oversized byte local table")
		}
	})

	t.Run("WordLocalTable", func(t *testing.T) {
		for _, k := range []int{1, 2, mkWordMaxKeys} {
			fresh := &mkWordLocalTable{
				buckets: make([]uint32, mkWordLocalBuckets),
				keys:    make([]uint64, 0, mkWordLocalMaxEntries*k),
				counts:  make([]uint64, 0, mkWordLocalMaxEntries),
				k:       k,
			}
			if got, want := mkWordLocalTableFreshBytes(k), fresh.approxBytes(); got != want {
				t.Fatalf("mkWordLocalTableFreshBytes(%d)=%d want %d", k, got, want)
			}
		}

		var obs mkFlushTestObserver
		mkFlushObserver.Store(&obs)
		defer mkFlushObserver.Store(nil)

		big := &mkWordLocalTable{
			buckets: make([]uint32, mkWordLocalBuckets),
			keys:    make([]uint64, 0, mkWordLocalMaxEntries*mkWordMaxKeys),
			counts:  make([]uint64, 0, mkWordLocalMaxEntries),
			k:       mkWordMaxKeys,
		}
		if gotBig := acquireMKWordLocalTableWithCandidate(big, 2, 160<<10); gotBig == big {
			t.Fatalf("expected oversized word local table (%d bytes) to be replaced under 160 KiB budget", big.approxBytes())
		}
		if obs.rejectedWordLocalTables.Load() != 1 {
			t.Fatalf("rejectedWordLocalTables=%d want 1", obs.rejectedWordLocalTables.Load())
		}
		if big.k != mkWordMaxKeys {
			t.Fatalf("rejected oversized word candidate was mutated: k=%d want %d", big.k, mkWordMaxKeys)
		}

		exact := &mkWordLocalTable{
			buckets: make([]uint32, mkWordLocalBuckets),
			keys:    make([]uint64, 0, mkWordLocalMaxEntries*2),
			counts:  make([]uint64, 0, mkWordLocalMaxEntries),
			k:       2,
		}
		if gotExact := acquireMKWordLocalTableWithCandidate(exact, 2, 64<<10); gotExact != exact {
			t.Fatalf("expected fresh-sized word local table (%d bytes) to be reused under 64 KiB budget", exact.approxBytes())
		}
		if obs.rejectedWordLocalTables.Load() != 1 {
			t.Fatalf("rejectedWordLocalTables=%d want 1 after exact reuse", obs.rejectedWordLocalTables.Load())
		}

		if gotUnbounded := acquireMKWordLocalTableWithCandidate(big, 2, 0); gotUnbounded != big {
			t.Fatalf("expected unbounded reuse to accept oversized word local table")
		}
	})
}

func TestDecideMultiKeyParallelFlush_BudgetGuard(t *testing.T) {
	t.Run("ByteMode_HeadroomBelowAndAtWorstDestBytes", func(t *testing.T) {
		workers := []*mkPhase1Worker{
			{local: &mkLocalTable{accounted: 4096}},
			{local: &mkLocalTable{accounted: 8192}},
		}
		const numParts = 16
		wantWorst := int64((4096+8192)*2) + int64(2*numParts*mkSlabSmallCap)

		// Headroom 1 byte below worstDestBytes must force serial flush.
		canPar, hadLocal, byGuard, worst := decideMultiKeyParallelFlush(workers, numParts, false, false, false, 1<<20, (1<<20)-(wantWorst-1))
		if worst != wantWorst {
			t.Fatalf("worstDestBytes=%d want %d", worst, wantWorst)
		}
		if canPar || !hadLocal || !byGuard {
			t.Fatalf("tight headroom: canParallel=%v hadPendingLocal=%v serialByGuard=%v, want false/true/true", canPar, hadLocal, byGuard)
		}

		// Headroom exactly equal to worstDestBytes permits parallel flush.
		canPar, hadLocal, byGuard, _ = decideMultiKeyParallelFlush(workers, numParts, false, false, false, 1<<20, (1<<20)-wantWorst)
		if !canPar || !hadLocal || byGuard {
			t.Fatalf("exact headroom: canParallel=%v hadPendingLocal=%v serialByGuard=%v, want true/true/false", canPar, hadLocal, byGuard)
		}

		// Non-positive headroom forces serial flush.
		canPar, hadLocal, byGuard, _ = decideMultiKeyParallelFlush(workers, numParts, false, false, false, 1<<20, 1<<20)
		if canPar || !hadLocal || !byGuard {
			t.Fatalf("zero headroom: canParallel=%v hadPendingLocal=%v serialByGuard=%v, want false/true/true", canPar, hadLocal, byGuard)
		}
	})

	t.Run("WordMode_LargeSlabAndUnbounded", func(t *testing.T) {
		workers := []*mkPhase1Worker{
			{wordLocal: &mkWordLocalTable{accounted: 16384}},
			{wordLocal: &mkWordLocalTable{accounted: 16384}},
		}
		const numParts = 8
		wantWorst := int64((16384+16384)*2) + int64(2*numParts*mkWordSlabLargeWords*8*2)
		maxMem := wantWorst + 1024

		canPar, hadLocal, byGuard, worst := decideMultiKeyParallelFlush(workers, numParts, true, true, true, maxMem, 1025)
		if worst != wantWorst {
			t.Fatalf("word mode worstDestBytes=%d want %d", worst, wantWorst)
		}
		if canPar || !hadLocal || !byGuard {
			t.Fatalf("word mode tight: canParallel=%v hadPendingLocal=%v serialByGuard=%v, want false/true/true", canPar, hadLocal, byGuard)
		}

		// Unbounded memory (maxMem == 0) always allows parallel flush for >=2 workers.
		canPar, hadLocal, byGuard, _ = decideMultiKeyParallelFlush(workers, numParts, true, true, true, 0, 1<<30)
		if !canPar || !hadLocal || byGuard {
			t.Fatalf("unbounded: canParallel=%v hadPendingLocal=%v serialByGuard=%v, want true/true/false", canPar, hadLocal, byGuard)
		}
	})

	t.Run("ByteMode_WordPartsDrainAndSingleWorker", func(t *testing.T) {
		wp0 := make([]mkWordPartBuf, 4)
		wp0[1].accounted = 2048
		wp1 := make([]mkWordPartBuf, 4)
		wp1[3].accounted = 4096
		workers := []*mkPhase1Worker{
			{wordParts: wp0},
			{wordParts: wp1},
		}
		wantWorst := int64((2048+4096)*2) + int64(2*4*mkSlabSmallCap)
		canPar, hadLocal, byGuard, worst := decideMultiKeyParallelFlush(workers, 4, false, true, false, wantWorst+100, 101)
		if worst != wantWorst {
			t.Fatalf("wordParts drain worstDestBytes=%d want %d", worst, wantWorst)
		}
		if canPar || hadLocal || !byGuard {
			t.Fatalf("wordParts drain tight: canParallel=%v hadPendingLocal=%v serialByGuard=%v, want false/false/true", canPar, hadLocal, byGuard)
		}

		// Single worker never triggers the parallel-flush budget guard.
		canPar, _, byGuard, _ = decideMultiKeyParallelFlush(workers[:1], 4, false, true, false, 1024, 2048)
		if canPar || byGuard {
			t.Fatalf("single worker: canParallel=%v serialByGuard=%v, want false/false", canPar, byGuard)
		}
	})
}
