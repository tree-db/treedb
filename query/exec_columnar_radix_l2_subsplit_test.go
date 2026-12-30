package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"testing"
	"unsafe"
)

func TestChooseRadixL2SubPartitions_SizingAndBudgets(t *testing.T) {
	radixTestHooks.Store(nil)
	defer radixTestHooks.Store(nil)

	q32Plan := &radixGroupByPlan{
		shape: radixShapeInt64Pair,
		aggs: []radixAggSpec{
			{op: AggCountStar},
			{op: AggSum},
			{op: AggAvg},
		},
	}
	q18Plan := &radixGroupByPlan{
		shape:         radixShapeInt64Int64String,
		hasStrKey:     true,
		countStarOnly: true,
	}
	q33Plan := &radixGroupByPlan{
		shape:         radixShapeString,
		hasStrKey:     true,
		countStarOnly: true,
	}

	// Small partitions stay single-pass (0 sub-splits).
	if k := chooseRadixL2SubPartitions(q32Plan, 1000, 40_000, 0); k != 0 {
		t.Fatalf("small Q32 part: got k=%d want 0", k)
	}
	if k := chooseRadixL2SubPartitions(q33Plan, 4096, 200_000, 0); k != 0 {
		t.Fatalf("small Q33 part: got k=%d want 0", k)
	}

	// 100M / 1024 = ~98k unique rows/part must sub-split compact fixed-width
	// numeric shapes into 8 or 16 L2-resident sub-partitions, while variable-
	// length string shapes stay direct (0) to avoid redundant string copying.
	if k := chooseRadixL2SubPartitions(q32Plan, 98_000, 98_000*40, 0); k != 16 {
		t.Fatalf("Q32 98k part: got k=%d want 16", k)
	}
	i64Plan := &radixGroupByPlan{
		shape:         radixShapeInt64,
		countStarOnly: true,
	}
	if k := chooseRadixL2SubPartitions(i64Plan, 98_000, 98_000*16, 0); k != 8 {
		t.Fatalf("Int64 98k part: got k=%d want 8", k)
	}
	i64StrPlan := &radixGroupByPlan{
		shape:         radixShapeInt64String,
		hasStrKey:     true,
		countStarOnly: true,
	}
	if k := chooseRadixL2SubPartitions(i64StrPlan, 98_000, 98_000*48, 0); k != 0 {
		t.Fatalf("Int64String 98k part: got k=%d want 0", k)
	}
	if k := chooseRadixL2SubPartitions(q18Plan, 98_000, 98_000*36, 0); k != 0 {
		t.Fatalf("Q18 98k part: got k=%d want 0", k)
	}
	if k := chooseRadixL2SubPartitions(q33Plan, 98_000, 98_000*56, 0); k != 0 {
		t.Fatalf("Q33 98k part: got k=%d want 0", k)
	}

	// Tight budget must disable L2 sub-split so disk-backed recursive spill handles it.
	if k := chooseRadixL2SubPartitions(q32Plan, 98_000, 98_000*40, 2<<20); k != 0 {
		t.Fatalf("tight budget Q32: got k=%d want 0", k)
	}
	// Generous budget (e.g. 256 MiB per worker) enables L2 sub-split.
	if k := chooseRadixL2SubPartitions(q32Plan, 98_000, 98_000*40, 256<<20); k != 16 {
		t.Fatalf("generous budget Q32: got k=%d want 16", k)
	}

	// forceL2SubParts < 0 disables sub-splitting even on huge partitions.
	radixTestHooks.Store(&radixSpillTestHooks{forceL2SubParts: -1})
	if k := chooseRadixL2SubPartitions(q32Plan, 98_000, 98_000*40, 0); k != 0 {
		t.Fatalf("force disable: got k=%d want 0", k)
	}
	// forceL2SubParts > 0 forces K on small partitions and string shapes (for test coverage).
	radixTestHooks.Store(&radixSpillTestHooks{forceL2SubParts: 8})
	if k := chooseRadixL2SubPartitions(q32Plan, 500, 20_000, 0); k != 8 {
		t.Fatalf("force 8: got k=%d want 8", k)
	}
	if k := chooseRadixL2SubPartitions(q33Plan, 500, 20_000, 0); k != 8 {
		t.Fatalf("force 8 string: got k=%d want 8", k)
	}
}

func TestRadixL2SubSplit_AllShapesAndOutputModes(t *testing.T) {
	const numRows = 6000
	rows := make([]map[string]any, numRows)
	for i := 0; i < numRows; i++ {
		var sp any = fmt.Sprintf("phrase-%04d", i%1709)
		if i%5 == 0 {
			sp = ""
		} else if i%31 == 0 {
			sp = nil
		}
		var url any = fmt.Sprintf("https://example.org/p/%04d", i%1907)
		if i%29 == 0 {
			url = ""
		} else if i%37 == 0 {
			url = nil
		}
		rec := map[string]any{
			"WatchID":         int64(100000 + (i % 2111)),
			"UserID":          int64(20000 + (i % 1303)),
			"ClientIP":        int64(500 + (i % 97)),
			"SearchEngineID":  int64(i % 7),
			"IsRefresh":       int64((i % 5) - 2),
			"ResolutionWidth": int64(800 + (i%5)*160),
			"BigVal":          int64(i * 13),
			"Score":           float64((i%19)-9) * 0.5,
			"EventTime":       fmt.Sprintf("2013-07-15 %02d:%02d:%02d", (i/3600)%24, (i/60)%60, i%60),
			"SearchPhrase":    sp,
			"URL":             url,
		}
		if i%23 == 0 {
			rec["WatchID"] = nil
		}
		if i%41 == 0 {
			rec["ClientIP"] = nil
		}
		if i%43 == 0 {
			rec["ResolutionWidth"] = nil
			rec["Score"] = nil
		}
		rows[i] = rec
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	plans := []struct {
		name      string
		ordered   bool
		unordered bool
		plan      QueryPlan
	}{
		{
			name:    "Int64_CountStar_TopK",
			ordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "WatchID", Expr: Field("WatchID")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("WatchID"), NullsLast: true},
				},
				Limit: 25,
			},
		},
		{
			name:    "Int64_WideUnpackedMask_TopK",
			ordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "WatchID", Expr: Field("WatchID")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "c1", Op: AggCount, Expr: Field("UserID")},
						{Name: "c2", Op: AggCount, Expr: Field("ClientIP")},
						{Name: "c3", Op: AggCount, Expr: Field("SearchEngineID")},
						{Name: "s1", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "s2", Op: AggSum, Expr: Field("ResolutionWidth")},
						{Name: "s3", Op: AggSum, Expr: Field("BigVal")},
						{Name: "a1", Op: AggAvg, Expr: Field("Score")},
						{Name: "c4", Op: AggCount, Expr: Field("URL")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("WatchID"), NullsLast: true},
				},
				Limit: 20,
			},
		},
		{
			name:    "Int64Pair_Q32MultiAgg_TopK",
			ordered: true,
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
					{Expr: Field("WatchID"), NullsLast: true},
					{Expr: Field("ClientIP"), NullsLast: true},
				},
				Limit: 25,
			},
		},
		{
			name:    "String_CountStar_ZeroCopy_TopK",
			ordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), NullsLast: true},
				},
				Limit: 25,
			},
		},
		{
			name:    "String_MultiAgg_ZeroCopy_All",
			ordered: false,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("ResolutionWidth")},
						{Name: "mx", Op: AggMax, Expr: Field("Score")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), NullsLast: true},
				},
			},
		},
		{
			name:    "Int64String_Q16_TopK",
			ordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("UserID"), NullsLast: true},
					{Expr: Field("SearchPhrase"), NullsLast: true},
				},
				Limit: 25,
			},
		},
		{
			name:    "Int64Int64String_Q18Extract_TopK",
			ordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("UserID"), NullsLast: true},
					{Expr: Field("m"), NullsLast: true},
					{Expr: Field("SearchPhrase"), NullsLast: true},
				},
				Limit: 25,
			},
		},
		{
			name:      "Int64Pair_UnorderedLimit_EarlyStop",
			unordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
					},
				},
				Limit: 15,
			},
		},
	}

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			if tc.unordered {
				// Ground truth over full non-radix execution; verify every returned group matches exact global agg.
				fullPlan := tc.plan
				fullPlan.Limit = 0
				wantAll, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, fullPlan, QueryOptions{
					NullSemantics: NullSemanticsSQL,
					Workers:       4,
				}, true)
				truth := make(map[string]Row, len(wantAll))
				for _, r := range wantAll {
					truth[fmt.Sprintf("%v|%v", r.Values[0], r.Values[1])] = r
				}

				var tel radixExecTelemetry
				radixTestHooks.Store(&radixSpillTestHooks{
					forcePartitions: 8,
					forceL2SubParts: 8,
					onComplete:      func(s radixExecTelemetry) { tel = s },
				})
				defer radixTestHooks.Store(nil)

				cp, err := Compile(fx.colCol, fx.mgr, tc.plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
				if err != nil {
					t.Fatalf("Compile: %v", err)
				}
				res, err := cp.Execute(context.Background())
				if err != nil {
					t.Fatalf("Execute: %v", err)
				}
				if !tel.usedRadix || tel.l2SubSplits == 0 {
					t.Fatalf("expected radix with L2 sub-splits, got telemetry=%+v", tel)
				}
				if len(res.Rows) != tc.plan.Limit {
					t.Fatalf("got %d rows want %d", len(res.Rows), tc.plan.Limit)
				}
				seen := make(map[string]bool, len(res.Rows))
				for _, r := range res.Rows {
					k := fmt.Sprintf("%v|%v", r.Values[0], r.Values[1])
					if seen[k] {
						t.Fatalf("duplicate group %s", k)
					}
					seen[k] = true
					wr, ok := truth[k]
					if !ok {
						t.Fatalf("unexpected group %s", k)
					}
					assertRowsExactMatch(t, tc.name, []Row{r}, []Row{wr}, true)
				}
				return
			}

			want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, QueryOptions{
				NullSemantics: NullSemanticsSQL,
				Workers:       4,
			}, true)

			for _, subParts := range []int{8, 16} {
				t.Run(fmt.Sprintf("Sub%d", subParts), func(t *testing.T) {
					var tel radixExecTelemetry
					radixTestHooks.Store(&radixSpillTestHooks{
						forcePartitions: 8,
						forceL2SubParts: subParts,
						onComplete:      func(s radixExecTelemetry) { tel = s },
					})
					defer radixTestHooks.Store(nil)

					cp, err := Compile(fx.colCol, fx.mgr, tc.plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
					if err != nil {
						t.Fatalf("Compile: %v", err)
					}
					res, err := cp.Execute(context.Background())
					if err != nil {
						t.Fatalf("Execute: %v", err)
					}
					if !tel.usedRadix || tel.l2SubSplits == 0 {
						t.Fatalf("expected radix with L2 sub-splits, got telemetry=%+v", tel)
					}
					assertRowsExactMatch(t, tc.name, res.Rows, want, tc.ordered)
				})
			}
		})
	}
}

func TestRadixL2SubSplit_BudgetGuardsAndSpillFallback(t *testing.T) {
	const numRows = 5000
	rows := make([]map[string]any, numRows)
	for i := 0; i < numRows; i++ {
		rows[i] = map[string]any{
			"WatchID":         int64(100000 + i),
			"ClientIP":        int64(i % 251),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": int64(1024 + (i%4)*256),
			"URL":             fmt.Sprintf("https://budget.example/path/%05d", i%3500),
		}
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	plan := QueryPlan{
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
		},
		Limit: 20,
	}

	want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       2,
	}, true)

	// 1. Tight budget (96 KiB) with forced L2 sub-parts: budget guard must cleanly
	// defer to disk-backed recursive spill with zero errors and zero leaked dirs.
	var dirMu sync.Mutex
	var spillDirs []string
	var telTight radixExecTelemetry
	radixTestHooks.Store(&radixSpillTestHooks{
		forceL2SubParts: 8,
		onSpillDir: func(dir string) {
			dirMu.Lock()
			spillDirs = append(spillDirs, dir)
			dirMu.Unlock()
		},
		onComplete: func(s radixExecTelemetry) { telTight = s },
	})
	cpTight, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        2,
		MaxMemoryBytes: 96 * 1024,
	})
	if err != nil {
		t.Fatalf("Compile tight: %v", err)
	}
	resTight, err := cpTight.Execute(context.Background())
	radixTestHooks.Store(nil)
	if err != nil {
		t.Fatalf("Execute tight: %v", err)
	}
	assertRowsExactMatch(t, "tight", resTight.Rows, want, true)
	for _, d := range spillDirs {
		if _, statErr := os.Stat(d); !os.IsNotExist(statErr) {
			t.Fatalf("leaked spill dir: %s", d)
		}
	}
	if !telTight.usedRadix {
		t.Fatalf("expected radix path on tight budget")
	}

	// 2. Generous budget (64 MiB) with forced L2 sub-parts must run L2 sub-splits cleanly.
	var telGen radixExecTelemetry
	radixTestHooks.Store(&radixSpillTestHooks{
		forcePartitions: 8,
		forceL2SubParts: 8,
		onComplete:      func(s radixExecTelemetry) { telGen = s },
	})
	cpGen, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 64 << 20,
	})
	if err != nil {
		t.Fatalf("Compile generous: %v", err)
	}
	resGen, err := cpGen.Execute(context.Background())
	radixTestHooks.Store(nil)
	if err != nil {
		t.Fatalf("Execute generous: %v", err)
	}
	if !telGen.usedRadix || telGen.l2SubSplits == 0 {
		t.Fatalf("expected L2 sub-splits on generous budget, got tel=%+v", telGen)
	}
	assertRowsExactMatch(t, "generous", resGen.Rows, want, true)
}

func TestRadixNativeFixedStride_AlignedAndMisalignedFallback(t *testing.T) {
	// Verify writeRadixRec{2,3,4,5}U64 match binary.LittleEndian.PutUint64 byte-for-byte.
	w := [5]uint64{
		0x0123456789ABCDEF,
		0xFEDCBA9876543210,
		0xDEADBEEFCAFEBABE,
		0x1122334455667788,
		0x99AABBCCDDEEFF00,
	}
	buf := acquireRadixSpillChunk(radixMemSlabTinyBytes)[:40]
	defer releaseRadixSpillChunk(buf)
	want := make([]byte, 40)
	for i := 0; i < 5; i++ {
		binary.LittleEndian.PutUint64(want[i*8:], w[i])
	}

	writeRadixRec2U64(buf, 0, w[0], w[1])
	if !bytes.Equal(buf[:16], want[:16]) {
		t.Fatalf("writeRadixRec2U64 mismatch")
	}
	writeRadixRec3U64(buf, 0, w[0], w[1], w[2])
	if !bytes.Equal(buf[:24], want[:24]) {
		t.Fatalf("writeRadixRec3U64 mismatch")
	}
	writeRadixRec4U64(buf, 0, w[0], w[1], w[2], w[3])
	if !bytes.Equal(buf[:32], want[:32]) {
		t.Fatalf("writeRadixRec4U64 mismatch")
	}
	writeRadixRec5U64(buf, 0, w[0], w[1], w[2], w[3], w[4])
	if !bytes.Equal(buf[:40], want[:40]) {
		t.Fatalf("writeRadixRec5U64 mismatch")
	}

	// Verify chunkAsUint64Words returns zero-copy slice when aligned on little-endian
	// and safely decodes into scratch when misaligned (buf[1:]).
	var scratch []uint64
	alignedWords := chunkAsUint64Words(buf, &scratch)
	if len(alignedWords) != 5 {
		t.Fatalf("aligned len=%d want 5", len(alignedWords))
	}
	for i := 0; i < 5; i++ {
		if alignedWords[i] != w[i] {
			t.Fatalf("aligned word[%d]=%#x want %#x", i, alignedWords[i], w[i])
		}
	}
	if radixNativeLE && unsafe.Pointer(&alignedWords[0]) != unsafe.Pointer(&buf[0]) {
		t.Fatalf("expected zero-copy view on aligned LE buffer")
	}

	unalignedBacking := make([]byte, 41)
	copy(unalignedBacking[1:], buf)
	unaligned := unalignedBacking[1:]
	fallbackWords := chunkAsUint64Words(unaligned, &scratch)
	if len(fallbackWords) != 5 {
		t.Fatalf("unaligned len=%d want 5", len(fallbackWords))
	}
	for i := 0; i < 5; i++ {
		if fallbackWords[i] != w[i] {
			t.Fatalf("unaligned word[%d]=%#x want %#x", i, fallbackWords[i], w[i])
		}
	}

	// Feed both aligned and misaligned chunks to consumeChunkInt64Pair and verify identical aggregates.
	plan := &radixGroupByPlan{
		shape:         radixShapeInt64Pair,
		numIntKeys:    2,
		packHashMask:  true,
		keyOffset:     8,
		fixedBytes:    40,
		valInputCount: 2,
		aggs: []radixAggSpec{
			{op: AggCountStar, inputIdx: -1, valPos: -1},
			{op: AggSum, inputIdx: 0, valPos: 0, nullBit: 1 << 3},
			{op: AggAvg, inputIdx: 1, valPos: 1, nullBit: 1 << 4},
		},
		aggFastKind:    radixAggFastCountStar2IntSumAvg,
		allAggNullMask: (1 << 3) | (1 << 4),
		fastValPos:     [4]int{-1, 0, 1, -1},
	}
	const numRecs = 64
	chunkAligned := make([]byte, numRecs*40)
	for i := 0; i < numRecs; i++ {
		k0 := int64(i % 13)
		k1 := int64(i % 7)
		h := radixHashInt64Pair(k0, k1, 0, 0)
		writeRadixRec5U64(chunkAligned, i*40, packRadixHdr(h, 0), uint64(k0), uint64(k1), uint64(i), uint64(i*10))
	}
	chunkMisalignedBacking := make([]byte, len(chunkAligned)+3)
	copy(chunkMisalignedBacking[3:], chunkAligned)
	chunkMisaligned := chunkMisalignedBacking[3:]

	t1, err := newRadixPartTable(plan, 0, numRecs, 0, NullSemanticsSQL, false)
	if err != nil {
		t.Fatalf("newRadixPartTable t1: %v", err)
	}
	t2, err := newRadixPartTable(plan, 0, numRecs, 0, NullSemanticsSQL, false)
	if err != nil {
		t.Fatalf("newRadixPartTable t2: %v", err)
	}
	if err := t1.consumeChunk(context.Background(), chunkAligned); err != nil {
		t.Fatalf("consumeChunk aligned: %v", err)
	}
	if err := t2.consumeChunk(context.Background(), chunkMisaligned); err != nil {
		t.Fatalf("consumeChunk misaligned: %v", err)
	}
	if t1.count != t2.count || !bytes.Equal(
		unsafe.Slice((*byte)(unsafe.Pointer(&t1.aggs[0])), len(t1.aggs)*radixAggStateBytes),
		unsafe.Slice((*byte)(unsafe.Pointer(&t2.aggs[0])), len(t2.aggs)*radixAggStateBytes),
	) {
		t.Fatalf("aligned vs misaligned mismatch: count %d vs %d", t1.count, t2.count)
	}
}

func TestRadixLocalPreAgg_MarginalHitRateFastBailAndDictHashConsistency(t *testing.T) {
	// 1. Verify radixHashInt64String and radixHashInt64Int64String match across
	// bytes, string, empty string, and NULL keys.
	for _, s := range []string{"", "a", "hello world", "https://example.org/very/long/url/with/query?a=1&b=2"} {
		for _, k0 := range []int64{-1, 0, 42, 1 << 50} {
			for _, k1 := range []int64{-7, 0, 59} {
				h1Bytes := radixHashInt64String(k0, []byte(s), 0, 0)
				h1Str := radixCombineInt64StrHash(k0, radixHashStrString(s), 0, 0)
				if h1Bytes != h1Str {
					t.Fatalf("Int64Str hash mismatch for %q: %#x vs %#x", s, h1Bytes, h1Str)
				}
				h2Bytes := radixHashInt64Int64String(k0, k1, []byte(s), 0, 0)
				h2Str := radixCombineInt64Int64StrHash(k0, k1, radixHashStrString(s), 0, 0)
				if h2Bytes != h2Str {
					t.Fatalf("Int64Int64Str hash mismatch for %q: %#x vs %#x", s, h2Bytes, h2Str)
				}
			}
		}
	}

	// 2. Verify moderate-hit streams (~17% hit rate = 1.2x reduction, above the
	// ~11-12.5% local pre-agg cutoff) execute accurately with local pre-agg active.
	const nRows = 12000
	rows := make([]map[string]any, nRows)
	for i := 0; i < nRows; i++ {
		// Produce ~1.2x repetition (~16.7% hit rate).
		gid := int64(i - (i / 6))
		rows[i] = map[string]any{
			"UserID":       gid,
			"EventTime":    fmt.Sprintf("2013-07-15 12:%02d:00", i%60),
			"SearchPhrase": fmt.Sprintf("sp-%05d", gid%4000),
		}
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("c"), Desc: true},
			{Expr: Field("UserID"), Desc: false},
			{Expr: Field("m"), Desc: false},
		},
		Limit: 20,
	}
	want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}, true)
	got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}, false)
	if !tel.usedRadix {
		t.Fatalf("expected radix path")
	}
	assertRowsExactMatch(t, "marginal_hit_q18", got, want, true)
}

func makeRadixLargeL2BenchFixture(b *testing.B, nRows int) cb4TestFixture {
	b.Helper()
	rows := make([]map[string]any, nRows)
	for i := 0; i < nRows; i++ {
		sp := ""
		if i%5 == 0 {
			sp = fmt.Sprintf("search-phrase-%05d", i%5000)
		}
		rows[i] = map[string]any{
			"WatchID":         int64(10_000_000 + i),
			"UserID":          int64(5_000_000 + (i - i/6)), // ~1.2x marginal repetition (Q18-like)
			"ClientIP":        int64(167772160 + (i % 65536)),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": int64(800 + (i%5)*160),
			"EventTime":       fmt.Sprintf("2013-07-15 %02d:%02d:%02d", (i/3600)%24, (i/60)%60, i%60),
			"SearchPhrase":    sp,
			"URL":             fmt.Sprintf("https://example.org/item/%07d/index.html", i),
		}
	}
	return openCB4TestFixture(b, rows)
}

// BenchmarkRadixGroupBy_L2SubSplit_Q32_Int64Pair_800k reproduces Q32's 100M/1024
// per-partition L2 overflow (~100k unique pairs/partition = ~11 MiB working set
// with forcePartitions=8) and compares NoL2Split vs AdaptiveL2Split.
func BenchmarkRadixGroupBy_L2SubSplit_Q32_Int64Pair_800k(b *testing.B) {
	fx := makeRadixLargeL2BenchFixture(b, 800_000)
	defer fx.close()

	plan := QueryPlan{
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
	}

	for _, tc := range []struct {
		name     string
		l2SubCfg int
	}{
		{"NoL2Split", -1},
		{"AdaptiveL2Split", 0},
	} {
		b.Run(tc.name, func(b *testing.B) {
			radixTestHooks.Store(&radixSpillTestHooks{
				forcePartitions: 8,
				forceL2SubParts: tc.l2SubCfg,
			})
			defer radixTestHooks.Store(nil)
			cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8, MaxMemoryBytes: 1 << 30})
			if err != nil {
				b.Fatalf("Compile: %v", err)
			}
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(ctx)
				if err != nil {
					b.Fatalf("Execute: %v", err)
				}
				if len(res.Rows) != 10 {
					b.Fatalf("rows=%d want 10", len(res.Rows))
				}
			}
		})
	}
}

// BenchmarkRadixGroupBy_L2SubSplit_Q18_I64I64Str_800k reproduces Q18's 3-key
// (UserID, EXTRACT(MINUTE FROM EventTime), SearchPhrase) shape with ~100k rows/part.
func BenchmarkRadixGroupBy_L2SubSplit_Q18_I64I64Str_800k(b *testing.B) {
	fx := makeRadixLargeL2BenchFixture(b, 800_000)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
		Limit:   10,
	}

	for _, tc := range []struct {
		name     string
		l2SubCfg int
	}{
		{"NoL2Split", -1},
		{"AdaptiveL2Split", 0},
	} {
		b.Run(tc.name, func(b *testing.B) {
			radixTestHooks.Store(&radixSpillTestHooks{
				forcePartitions: 8,
				forceL2SubParts: tc.l2SubCfg,
			})
			defer radixTestHooks.Store(nil)
			cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8, MaxMemoryBytes: 1 << 30})
			if err != nil {
				b.Fatalf("Compile: %v", err)
			}
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(ctx)
				if err != nil {
					b.Fatalf("Execute: %v", err)
				}
				if len(res.Rows) != 10 {
					b.Fatalf("rows=%d want 10", len(res.Rows))
				}
			}
		})
	}
}

// BenchmarkRadixGroupBy_L2SubSplit_Q33_String_800k reproduces Q33/Q34's
// single-string high-cardinality shape with ~100k unique URLs/part.
func BenchmarkRadixGroupBy_L2SubSplit_Q33_String_800k(b *testing.B) {
	fx := makeRadixLargeL2BenchFixture(b, 800_000)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
		Limit:   10,
	}

	for _, tc := range []struct {
		name     string
		l2SubCfg int
	}{
		{"NoL2Split", -1},
		{"AdaptiveL2Split", 0},
	} {
		b.Run(tc.name, func(b *testing.B) {
			radixTestHooks.Store(&radixSpillTestHooks{
				forcePartitions: 8,
				forceL2SubParts: tc.l2SubCfg,
			})
			defer radixTestHooks.Store(nil)
			cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8, MaxMemoryBytes: 1 << 30})
			if err != nil {
				b.Fatalf("Compile: %v", err)
			}
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(ctx)
				if err != nil {
					b.Fatalf("Execute: %v", err)
				}
				if len(res.Rows) != 10 {
					b.Fatalf("rows=%d want 10", len(res.Rows))
				}
			}
		})
	}
}

// BenchmarkRadixPhase2_ConsumeChunk_Int64Pair_98k isolates Phase-2 probing on a
// single 98,000-unique-pair partition (exact 100M / 1024 Q32 partition working set).
func BenchmarkRadixPhase2_ConsumeChunk_Int64Pair_98k(b *testing.B) {
	const numRecs = 98_000
	plan := &radixGroupByPlan{
		shape:         radixShapeInt64Pair,
		numIntKeys:    2,
		packHashMask:  true,
		keyOffset:     8,
		fixedBytes:    40,
		valInputCount: 2,
		aggs: []radixAggSpec{
			{op: AggCountStar, inputIdx: -1, valPos: -1},
			{op: AggSum, inputIdx: 0, valPos: 0, nullBit: 1 << 3},
			{op: AggAvg, inputIdx: 1, valPos: 1, nullBit: 1 << 4},
		},
		aggFastKind:    radixAggFastCountStar2IntSumAvg,
		allAggNullMask: (1 << 3) | (1 << 4),
		fastValPos:     [4]int{-1, 0, 1, -1},
	}

	chunk := make([]byte, numRecs*40)
	for i := 0; i < numRecs; i++ {
		k0 := int64(10_000_000 + i)
		k1 := int64(167772160 + (i % 65536))
		h := radixHashInt64Pair(k0, k1, 0, 0)
		writeRadixRec5U64(chunk, i*40, packRadixHdr(h, 0), uint64(k0), uint64(k1), uint64(i&1), uint64(800+(i%5)*160))
	}
	ctx := context.Background()

	b.Run("DirectSingleTable", func(b *testing.B) {
		tbl, err := newRadixPartTable(plan, 0, numRecs, 0, NullSemanticsSQL, false)
		if err != nil {
			b.Fatalf("newRadixPartTable: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tbl.resetForNextPartition(0, numRecs, 0)
			if err := tbl.consumeChunk(ctx, chunk); err != nil {
				b.Fatalf("consumeChunk: %v", err)
			}
			if tbl.count != numRecs {
				b.Fatalf("count=%d want %d", tbl.count, numRecs)
			}
		}
	})

	b.Run("L2SubSplit32", func(b *testing.B) {
		const subParts = 32
		splitter := &radixL2SubSplitter{}
		tbl, err := newRadixPartTable(plan, 0, numRecs/subParts+512, 0, NullSemanticsSQL, false)
		if err != nil {
			b.Fatalf("newRadixPartTable: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			splitter.prepare(subParts, len(chunk)/subParts+len(chunk)/(subParts*4)+4096)
			if err := splitter.scatterChunk(ctx, plan, chunk, subParts-1); err != nil {
				b.Fatalf("scatterChunk: %v", err)
			}
			total := 0
			for sp := 0; sp < subParts; sp++ {
				if splitter.counts[sp] == 0 {
					continue
				}
				tbl.resetForNextPartition(0, splitter.counts[sp], 0)
				if err := tbl.consumeChunk(ctx, splitter.bufs[sp]); err != nil {
					b.Fatalf("consumeChunk sub %d: %v", sp, err)
				}
				total += tbl.count
			}
			if total != numRecs {
				b.Fatalf("total=%d want %d", total, numRecs)
			}
		}
	})
}

func TestRadixSpillReadBudgetDeniedMatchesOOMAndSharedBudgetCountsCollectedMem(t *testing.T) {
	// 1. ForEachChunkWithHeld returns errRadixSpillReadBudgetDenied (matching
	// both errRadixSpillReadBudgetDenied and ErrMemoryLimitExceeded) when the
	// spill-read buffer cannot fit alongside already-held memory.
	store := newRadixSpillStore(2, 4096, t.TempDir())
	defer store.Close()
	payload := make([]byte, 128<<10)
	if err := store.AppendChunk(0, payload, 1); err != nil {
		t.Fatalf("AppendChunk: %v", err)
	}
	if !store.parts[0].spilled {
		t.Fatalf("expected partition 0 to spill to disk")
	}
	collector := &radixPhase2Collector{
		maxMem: 4096,
		store:  store,
	}
	store.readBudget = collector
	var scratch []byte
	err := store.ForEachChunkWithHeld(context.Background(), 0, &scratch, 1, 4096, func([]byte) error {
		t.Fatalf("callback should not run when spill-read reservation is denied")
		return nil
	})
	if !errors.Is(err, errRadixSpillReadBudgetDenied) || !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("ForEachChunkWithHeld err = %v, want errRadixSpillReadBudgetDenied wrapping ErrMemoryLimitExceeded", err)
	}

	// 2. Non-Top-K retained collectedMem is counted against subsequent shared
	// memory reservations (tryReserveActiveMem and acquireActiveMemWait).
	c2 := &radixPhase2Collector{maxMem: 1024}
	if !c2.tryReserveActiveMemHeld(600) {
		t.Fatalf("expected initial 600B reservation to succeed")
	}
	c2.commitCollectedMem(600, true, 600)
	if got := c2.collectedMemAtomic.Load(); got != 600 {
		t.Fatalf("collectedMemAtomic = %d, want 600", got)
	}
	if c2.tryReserveActiveMem(500) {
		t.Fatalf("expected 500B reservation to fail with 600B collectedMem against 1024B maxMem")
	}
	if !c2.tryReserveActiveMem(400) {
		t.Fatalf("expected 400B reservation to fit alongside 600B collectedMem against 1024B maxMem")
	}
	c2.releaseActiveMem(400)
}

func TestRadixDecodeChunkWords_ChargesScratchBudgetOnUnalignedInput(t *testing.T) {
	// Construct a misaligned 8 KiB chunk (offset by 1 byte) and an aligned chunk.
	raw := make([]byte, 8192+16)
	for i := 0; i < len(raw); i++ {
		raw[i] = byte(i)
	}
	unaligned := raw[1 : 1+8192]
	if uintptr(unsafe.Pointer(unsafe.SliceData(unaligned)))&7 == 0 {
		unaligned = raw[2 : 2+8192]
	}

	// 1. radixL2SubSplitter charges unaligned decode scratch and rejects when over budget.
	splitter := &radixL2SubSplitter{budgetMax: 4096}
	if _, err := splitter.decodeChunkWords(unaligned); !errors.Is(err, errRadixL2BudgetExceeded) {
		t.Fatalf("L2 decodeChunkWords over budget err = %v, want errRadixL2BudgetExceeded", err)
	}
	if splitter.chargedBytes != 0 || cap(splitter.wordsSc) != 0 {
		t.Fatalf("L2 splitter leaked state on denied scratch: charged=%d cap=%d", splitter.chargedBytes, cap(splitter.wordsSc))
	}
	splitter.budgetMax = 16384
	words, err := splitter.decodeChunkWords(unaligned)
	if err != nil || len(words) != 1024 {
		t.Fatalf("L2 decodeChunkWords within budget = (len=%d, err=%v), want (1024, nil)", len(words), err)
	}
	if splitter.totalCapBytes() < 8192 || splitter.chargedBytes < 8192 {
		t.Fatalf("L2 decodeChunkWords did not charge scratch: totalCap=%d charged=%d", splitter.totalCapBytes(), splitter.chargedBytes)
	}
	// Aligned LE chunk remains zero-copy without growing scratch.
	if radixNativeLE {
		alignedSplitter := &radixL2SubSplitter{budgetMax: 16}
		aligned := raw[:8192]
		if uintptr(unsafe.Pointer(unsafe.SliceData(aligned)))&7 == 0 {
			w, err := alignedSplitter.decodeChunkWords(aligned)
			if err != nil || len(w) != 1024 || cap(alignedSplitter.wordsSc) != 0 {
				t.Fatalf("aligned L2 decodeChunkWords not zero-copy: len=%d cap=%d err=%v", len(w), cap(alignedSplitter.wordsSc), err)
			}
		}
	}

	// 2. radixPartTable charges unaligned decode scratch in memBytes() and rejects when over budget.
	plan := &radixGroupByPlan{shape: radixShapeInt64, countStarOnly: true}
	tbl, err := newRadixPartTable(plan, 0, 16, 4096, NullSemanticsSQL, false)
	if err != nil {
		t.Fatalf("newRadixPartTable: %v", err)
	}
	baseMem := tbl.memBytes()
	if _, err := tbl.decodeChunkWords(unaligned); !errors.Is(err, errRadixPartitionTooLarge) {
		t.Fatalf("radixPartTable decodeChunkWords over budget err = %v, want errRadixPartitionTooLarge", err)
	}
	tbl.budgetBytes = baseMem + 16384
	words, err = tbl.decodeChunkWords(unaligned)
	if err != nil || len(words) != 1024 {
		t.Fatalf("radixPartTable decodeChunkWords within budget = (len=%d, err=%v), want (1024, nil)", len(words), err)
	}
	if tbl.memBytes() < baseMem+8192 {
		t.Fatalf("radixPartTable.memBytes() did not include wordsScratch: got=%d want>=%d", tbl.memBytes(), baseMem+8192)
	}
}

func TestRadixTopK_ContendedLocalHeapSpillsAndReplaysWithoutAbort(t *testing.T) {
	ctx := context.Background()
	store := newRadixSpillStore(2, 64<<20, t.TempDir())
	defer store.Close()

	plan := &radixGroupByPlan{
		shape:         radixShapeInt64,
		countStarOnly: true,
		numIntKeys:    1,
		origKeyRole:   []uint8{radixKeyRoleInt0},
		aggs:          []radixAggSpec{{op: AggCountStar}},
	}
	cp := &CompiledPlan{
		opts: QueryOptions{NullSemantics: NullSemanticsSQL},
		groupKeys: []compiledNamedExpr{
			{name: "k", expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}},
		},
		groupAggs: []compiledAggSpec{{op: AggCountStar, name: "c"}},
		orderBy: []compiledOrderBy{
			{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 1}, desc: true},
		},
	}

	makeTbl := func(baseKey int64, n int) *radixPartTable {
		tbl, err := newRadixPartTable(plan, 0, int64(n), 0, NullSemanticsSQL, false)
		if err != nil {
			t.Fatalf("newRadixPartTable: %v", err)
		}
		tbl.entI64 = make([]radixEntryI64, n)
		tbl.counts = make([]int64, n)
		tbl.count = n
		for i := 0; i < n; i++ {
			tbl.entI64[i] = radixEntryI64{key: baseKey + int64(i)}
			tbl.counts[i] = baseKey + int64(i) + 1
		}
		return tbl
	}

	tbl0 := makeTbl(100, 32)
	tbl1 := makeTbl(200, 32)

	// Set maxMem tight enough that BOTH tables held concurrently leave room for
	// neither worker to grow its local heap without spilling, while releasing one
	// table via onTableDone frees ample headroom for both workers to complete!
	const perTblReserve = int64(4096)
	collector := &radixPhase2Collector{
		cp:     cp,
		mode:   radixOutTopK,
		keep:   8,
		maxMem: perTblReserve*2 + 64, // 2 tables fit, but localTopK slice growth (8*48=384B) contends!
		store:  store,
	}
	if !collector.tryReserveActiveMemHeld(perTblReserve) || !collector.tryReserveActiveMemHeld(perTblReserve) {
		t.Fatalf("failed to pre-reserve two simulated concurrent partition tables")
	}

	var wg sync.WaitGroup
	errs := make([]error, 2)
	tbls := []*radixPartTable{tbl0, tbl1}
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			scr := AcquireExecutorScratch(0)
			defer scr.Release()
			released := false
			onDone := func() (int32, int64) {
				if !released {
					released = true
					collector.releaseActiveMemHolder(perTblReserve)
				}
				return 0, 0
			}
			errs[idx] = collector.harvestTableWithRelease(ctx, tbls[idx], int64(idx), scr, onDone, 1, perTblReserve)
			if !released {
				onDone()
			}
		}(w)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("worker %d aborted under local-heap contention: %v", i, err)
		}
	}
	if len(collector.topKHeap) != 8 {
		t.Fatalf("topKHeap len = %d, want 8", len(collector.topKHeap))
	}
	// Top 8 key/count pairs across [101..132] and [201..232] must be keys 224..231 with counts 225..232.
	type kcPair struct{ key, cnt int64 }
	gotPairs := make([]kcPair, len(collector.topKHeap))
	for i, item := range collector.topKHeap {
		gotPairs[i] = kcPair{key: item.row[0].I64, cnt: item.row[1].I64}
	}
	sort.Slice(gotPairs, func(i, j int) bool { return gotPairs[i].key < gotPairs[j].key })
	for i := 0; i < 8; i++ {
		wantKey := int64(224 + i)
		wantCnt := int64(225 + i)
		if gotPairs[i].key != wantKey || gotPairs[i].cnt != wantCnt {
			t.Fatalf("top-8 pair[%d] = %+v, want {key:%d cnt:%d} (all=%+v)", i, gotPairs[i], wantKey, wantCnt, gotPairs)
		}
	}
}
