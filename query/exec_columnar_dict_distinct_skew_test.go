package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sort"
	"sync/atomic"
	"testing"

	"github.com/zeebo/xxh3"
	treedb "treedb.dev"
	"treedb.dev/collections"
)

func openSkewedDictDistinctTestCollection(
	tb testing.TB,
	nullable bool,
	parts int,
	partRows int,
	uniqueModels int,
	genRow func(partIdx, rowInPart, globalIdx int) (model string, modelNull bool, userID int64, userNull bool),
) (*collections.Collection, *collections.CollectionManager, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	nullStr := "false"
	if nullable {
		nullStr = "true"
	}
	colSpecJSON := fmt.Sprintf(`{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": %s, "owner": "typed_column_part"},
				{"name": "MobilePhoneModel", "path": "MobilePhoneModel", "value_type": "string", "dictionary": true, "nullable": %s, "owner": "typed_column_part"}
			]
		}
	}`, nullStr, nullStr)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "skew_hits",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("skew_hits")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open collection: %v", err)
	}

	_ = uniqueModels
	for p := 0; p < parts; p++ {
		ids := make([][]byte, 0, partRows)
		docs := make([][]byte, 0, partRows)
		for j := 0; j < partRows; j++ {
			idx := p*partRows + j
			model, modelNull, uid, userNull := genRow(p, j, idx)
			ids = append(ids, []byte(fmt.Sprintf("r_%08d", idx)))
			var doc string
			switch {
			case modelNull && userNull:
				doc = `{"MobilePhoneModel":null,"UserID":null}`
			case modelNull:
				doc = fmt.Sprintf(`{"MobilePhoneModel":null,"UserID":%d}`, uid)
			case userNull:
				doc = fmt.Sprintf(`{"MobilePhoneModel":%q,"UserID":null}`, model)
			default:
				doc = fmt.Sprintf(`{"MobilePhoneModel":%q,"UserID":%d}`, model, uid)
			}
			docs = append(docs, []byte(doc))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			tb.Fatalf("InsertBatch %d: %v", p, err)
		}
	}
	return col, mgr, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func formatDistinctGroupRows(rows []Row, sortRows bool) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		kStr := "<MISSING>"
		if len(r.Values) > 0 {
			kv := r.Values[0]
			if kv.Kind == KindNull {
				kStr = "<NULL>"
			} else {
				kStr = fmt.Sprintf("%q", string(kv.Bytes))
			}
		}
		aStr := "<MISSING>"
		if len(r.Values) > 1 {
			av := r.Values[1]
			if av.Kind == KindNull {
				aStr = "<NULL>"
			} else {
				aStr = fmt.Sprintf("%d", av.I64)
			}
		}
		out = append(out, kStr+"="+aStr)
	}
	if sortRows {
		sort.Strings(out)
	}
	return out
}

func assertSkewRowsEqual(t *testing.T, label string, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count mismatch: got %d want %d\ngot:  %v\nwant: %v", label, len(got), len(want), got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s: row[%d] mismatch: got %s want %s", label, i, got[i], want[i])
		}
	}
}

func TestDictDistinctPhase2Skew_ChooseShardsPolicy(t *testing.T) {
	t.Run("uniform_16w_no_sharding", func(t *testing.T) {
		const n = 128
		nonEmpty := make([]int, n)
		recs := make([]int, n)
		vals := make([]int, n)
		bytes := make([]int, n)
		var total int64
		for i := 0; i < n; i++ {
			nonEmpty[i] = i
			recs[i] = 1000
			vals[i] = 100000
			bytes[i] = 800 << 10
			total += int64(bytes[i])
		}
		shards, tasks, sharded, maxS := chooseDictDistinctPhase2Shards(
			nonEmpty, recs, vals, bytes, total, 16, 0, 0, dictDistinctSkewMinPartBytes, false,
		)
		if sharded != 0 || maxS != 1 || tasks != n {
			t.Fatalf("uniform 16w: got sharded=%d maxS=%d tasks=%d, want 0/1/%d", sharded, maxS, tasks, n)
		}
		for i, s := range shards {
			if s != 1 {
				t.Fatalf("shard[%d]=%d want 1", i, s)
			}
		}
	})

	t.Run("uniform_192w_below_min_bytes", func(t *testing.T) {
		const n = 512
		nonEmpty := make([]int, n)
		recs := make([]int, n)
		vals := make([]int, n)
		bytes := make([]int, n)
		var total int64
		for i := 0; i < n; i++ {
			nonEmpty[i] = i
			recs[i] = 500
			vals[i] = 20000
			bytes[i] = 200 << 10
			total += int64(bytes[i])
		}
		_, tasks, sharded, maxS := chooseDictDistinctPhase2Shards(
			nonEmpty, recs, vals, bytes, total, 192, 0, 0, dictDistinctSkewMinPartBytes, false,
		)
		if sharded != 0 || maxS != 1 || tasks != n {
			t.Fatalf("uniform 192w: got sharded=%d maxS=%d tasks=%d, want 0/1/%d", sharded, maxS, tasks, n)
		}
	})

	t.Run("q10_skewed_192w", func(t *testing.T) {
		const n = 100
		nonEmpty := make([]int, n)
		recs := make([]int, n)
		vals := make([]int, n)
		bytes := make([]int, n)
		var total int64
		for i := 0; i < n; i++ {
			nonEmpty[i] = i
			recs[i] = 100
			switch {
			case i == 0:
				bytes[i] = 40 << 20
				vals[i] = 5_000_000
			case i == 1:
				bytes[i] = 25 << 20
				vals[i] = 3_000_000
			case i < 7:
				bytes[i] = 5 << 20
				vals[i] = 600_000
			default:
				bytes[i] = 100 << 10
				vals[i] = 12_000
			}
			total += int64(bytes[i])
		}
		shards, tasks, sharded, maxS := chooseDictDistinctPhase2Shards(
			nonEmpty, recs, vals, bytes, total, 192, 0, 0, dictDistinctSkewMinPartBytes, false,
		)
		if sharded != 7 || maxS != 64 || shards[0] != 64 {
			t.Fatalf("q10 skewed 192w: sharded=%d maxS=%d shards[:8]=%v", sharded, maxS, shards[:8])
		}
		if shards[1] < 32 || shards[2] < 8 || shards[7] != 1 {
			t.Fatalf("unexpected shard distribution: shards[:10]=%v tasks=%d", shards[:10], tasks)
		}
		for i, s := range shards {
			if s < 1 || s&(s-1) != 0 {
				t.Fatalf("shard[%d]=%d is not a power of 2", i, s)
			}
		}
	})

	t.Run("two_hot_64w_full_utilization", func(t *testing.T) {
		nonEmpty := []int{0, 1, 2}
		recs := []int{200, 200, 20}
		vals := []int{2_000_000, 2_000_000, 500}
		bytes := []int{20 << 20, 20 << 20, 8 << 10}
		total := int64(bytes[0] + bytes[1] + bytes[2])
		shards, tasks, sharded, maxS := chooseDictDistinctPhase2Shards(
			nonEmpty, recs, vals, bytes, total, 64, 0, 0, dictDistinctSkewMinPartBytes, false,
		)
		if sharded != 2 || shards[0] != 32 || shards[1] != 32 || shards[2] != 1 || maxS != 32 || tasks != 65 {
			t.Fatalf("two_hot_64w: shards=%v sharded=%d maxS=%d tasks=%d", shards, sharded, maxS, tasks)
		}
	})

	t.Run("tight_max_mem_falls_back_to_s1", func(t *testing.T) {
		nonEmpty := []int{0}
		recs := []int{200}
		vals := []int{1_000_000}
		bytes := []int{10 << 20}
		shards, tasks, sharded, maxS := chooseDictDistinctPhase2Shards(
			nonEmpty, recs, vals, bytes, int64(bytes[0]), 64, 1<<20, 700<<10, dictDistinctSkewMinPartBytes, false,
		)
		if sharded != 0 || maxS != 1 || shards[0] != 1 || tasks != 1 {
			t.Fatalf("tight maxMem should fall back to S=1: shards=%v sharded=%d maxS=%d tasks=%d", shards, sharded, maxS, tasks)
		}
	})
}

func TestDictDistinctPhase2Skew_UnitShardedConsumeAndMerge(t *testing.T) {
	ctx := context.Background()

	// Build a dictionary registry with 2 dictionaries so we exercise both
	// dictRef keys and inline zero-copy keys (including identical strings
	// represented via both encodings across chunks!).
	reg := newRadixDictRefRegistry(0)
	arena1 := []byte("iPhoneGalaxy Snull_only_ref")
	offs1 := []uint32{0, 6, 14, 27}
	refID1, ok := registerDictRefCharged(reg, arena1, offs1, 0, nil, nil)
	if !ok {
		t.Fatalf("registerDictRefCharged 1 failed")
	}
	arena2 := []byte("iPhoneempty_next")
	offs2 := []uint32{0, 6, 6, 16}
	refID2, ok := registerDictRefCharged(reg, arena2, offs2, 0, nil, nil)
	if !ok {
		t.Fatalf("registerDictRefCharged 2 failed")
	}
	dictRefs := reg.snapshot()

	// Pack 2 chunks with mixed inline, dictRef, empty, NULL key, NULL-only
	// distinct value groups, extreme int64s, and cross-chunk duplicates.
	var pb1, pb2 dictDistinctPartBuf
	appendInline := func(pb *dictDistinctPartBuf, key string, isNull bool, vals []int64) {
		var kb []byte
		var h uint64
		if isNull {
			h = bytesKeyNullHash
		} else {
			kb = []byte(key)
			h = xxh3.Hash(kb)
		}
		recSize := 16 + len(kb) + len(vals)*8
		pb.appendSliceValsFast(h, kb, isNull, vals, nil, nil, nil, nil, recSize)
	}
	appendRef := func(pb *dictDistinctPartBuf, refID, code uint32, s string, vals []int64) {
		h := xxh3.Hash([]byte(s))
		refCode := (uint64(refID) << 32) | uint64(code)
		recSize := 16 + 8 + len(vals)*8
		pb.appendSliceValsRefChunked(h, refCode, uint32(len(s)), vals, nil, nil, nil, nil, recSize, 0)
	}

	// Chunk 1:
	hotVals1 := make([]int64, 256)
	for i := range hotVals1 {
		hotVals1[i] = int64(i - 50)
	}
	appendRef(&pb1, refID1, 0, "iPhone", hotVals1)
	appendRef(&pb1, refID1, 1, "Galaxy S", []int64{math.MinInt64, -1, 0, 1, math.MaxInt64, 0, -1})
	appendRef(&pb1, refID1, 2, "null_only_ref", nil)
	appendInline(&pb1, "null_only_inline", false, nil)
	appendInline(&pb1, "", false, []int64{7, 8, 7})
	appendInline(&pb1, "", true, []int64{100, 200, 100})

	// Chunk 2: cross-encoding overlap ("iPhone" via refID2 and inline, "" via refID2)
	hotVals2 := make([]int64, 256)
	for i := range hotVals2 {
		hotVals2[i] = int64(i + 100) // overlaps [100..205] with hotVals1
	}
	appendRef(&pb2, refID2, 0, "iPhone", hotVals2)
	appendInline(&pb2, "iPhone", false, []int64{math.MaxInt64, -50, 999999})
	appendRef(&pb2, refID2, 1, "", []int64{8, 9})
	appendInline(&pb2, "", true, nil) // NULL key with 0 vals in chunk 2
	appendInline(&pb2, "solo_val", false, []int64{42})
	appendInline(&pb2, "null_only_inline", false, nil)

	// Reference baseline: single-shard consumeChunkZeroCopy.
	var refCur, refPeak atomic.Int64
	refTbl := newDictDistinctPhase2Table(64, 0)
	refTbl.dictRefs = dictRefs
	var refSetHeld int64
	refSet := &pairFlatSet{}
	defer releasePairFlatSet(refSet, &refCur, &refSetHeld)
	refSetReady := false
	refTbl.zeroCopyChunks = append(refTbl.zeroCopyChunks, pb1.buf, pb2.buf)
	if safe, err := refTbl.consumeChunkZeroCopy(0, pb1.buf, pb1.recCount, nil, nil, NullSemanticsSQL, refSet, &refSetReady, 64, &refSetHeld, 0, &refCur, &refPeak); err != nil || !safe {
		t.Fatalf("ref chunk 1: safe=%v err=%v", safe, err)
	}
	if safe, err := refTbl.consumeChunkZeroCopy(1, pb2.buf, pb2.recCount, nil, nil, NullSemanticsSQL, refSet, &refSetReady, 64, &refSetHeld, 0, &refCur, &refPeak); err != nil || !safe {
		t.Fatalf("ref chunk 2: safe=%v err=%v", safe, err)
	}
	wantMap := make(map[string]int64, len(refTbl.keys))
	for gi, km := range refTbl.keys {
		k := "<NULL>"
		if km.length != dictDistinctNullKeyLen {
			k = fmt.Sprintf("%q", string(refTbl.keyBytesAt(gi, km)))
		}
		wantMap[k] = refTbl.distinctCounts[gi]
	}
	if wantMap[`"null_only_ref"`] != 0 || wantMap[`"null_only_inline"`] != 0 {
		t.Fatalf("expected 0 distinct counts for null-only groups, got %v", wantMap)
	}

	for _, S := range []int{2, 4, 8, 16, 64} {
		t.Run(fmt.Sprintf("S=%d", S), func(t *testing.T) {
			var cur, peak atomic.Int64
			var cancelBool atomic.Bool
			shardTbls := make([]*dictDistinctPhase2Table, S)
			mask := uint64(S - 1)
			for s := 0; s < S; s++ {
				st := newDictDistinctPhase2Table(64, 0)
				st.dictRefs = dictRefs
				st.accounted = st.approxBytes()
				cur.Add(st.accounted)
				var sHeld int64
				sSet := &pairFlatSet{}
				sReady := false
				st.zeroCopyChunks = append(st.zeroCopyChunks, pb1.buf, pb2.buf)
				if err := st.consumeChunkZeroCopySharded(ctx, &cancelBool, 0, pb1.buf, pb1.recCount, uint64(s), mask, sSet, &sReady, 64, &sHeld, 0, &cur, &peak); err != nil {
					t.Fatalf("shard %d chunk 1: %v", s, err)
				}
				if err := st.consumeChunkZeroCopySharded(ctx, &cancelBool, 1, pb2.buf, pb2.recCount, uint64(s), mask, sSet, &sReady, 64, &sHeld, 0, &cur, &peak); err != nil {
					t.Fatalf("shard %d chunk 2: %v", s, err)
				}
				releasePairFlatSet(sSet, &cur, &sHeld)
				if s > 0 {
					// Shards s > 0 must NOT register null-only groups.
					for gi, km := range st.keys {
						if km.length != dictDistinctNullKeyLen {
							ks := string(st.keyBytesAt(gi, km))
							if ks == "null_only_ref" || ks == "null_only_inline" {
								t.Fatalf("shard %d unexpectedly registered null-only key %q", s, ks)
							}
						}
					}
				}
				shardTbls[s] = st
			}

			dst := shardTbls[0]
			for s := 1; s < S; s++ {
				if err := dst.mergeShardedDistinctCounts(shardTbls[s], 0, &cur, &peak); err != nil {
					t.Fatalf("merge shard %d: %v", s, err)
				}
				cur.Add(-shardTbls[s].accounted)
				shardTbls[s].accounted = 0
			}

			gotMap := make(map[string]int64, len(dst.keys))
			for gi, km := range dst.keys {
				k := "<NULL>"
				if km.length != dictDistinctNullKeyLen {
					k = fmt.Sprintf("%q", string(dst.keyBytesAt(gi, km)))
				}
				gotMap[k] = dst.distinctCounts[gi]
			}
			cur.Add(-dst.accounted)
			dst.accounted = 0
			if cur.Load() != 0 {
				t.Fatalf("memory accounting leaked: cur=%d", cur.Load())
			}

			if len(gotMap) != len(wantMap) {
				t.Fatalf("group count=%d want %d (got=%v want=%v)", len(gotMap), len(wantMap), gotMap, wantMap)
			}
			for k, wv := range wantMap {
				if gv, ok := gotMap[k]; !ok || gv != wv {
					t.Fatalf("key %s: got %d (ok=%v) want %d", k, gv, ok, wv)
				}
			}
		})
	}
}

func TestDictDistinctPhase2Skew_Q10SkewedParity(t *testing.T) {
	ctx := context.Background()
	const (
		parts        = 16
		partRows     = 1024
		uniqueModels = 120
	)
	models := make([]string, uniqueModels)
	models[0] = "iPhone"
	models[1] = "Galaxy S"
	for i := 2; i < uniqueModels; i++ {
		models[i] = fmt.Sprintf("PhoneModel_%03d", i)
	}

	col, mgr, cleanup := openSkewedDictDistinctTestCollection(t, false, parts, partRows, uniqueModels, func(p, j, idx int) (string, bool, int64, bool) {
		// ~10% empty string (filtered out by MobilePhoneModel <> ''),
		// ~90% of surviving rows concentrated in 2 hot keys ("iPhone", "Galaxy S"),
		// remaining ~10% spread across 118 tail models with duplicates across parts.
		if j%10 == 0 {
			return "", false, int64(idx % 500), false
		}
		var model string
		var uid int64
		switch r := j % 100; {
		case r < 50:
			model = models[0]
			uid = int64((idx*2654435761)>>12) % 3500
		case r < 90:
			model = models[1]
			uid = int64((idx*2246822519)>>12) % 2800
		default:
			mIdx := 2 + ((idx / 7) % (uniqueModels - 2))
			model = models[mIdx]
			uid = int64((idx*3266489917)>>16) % int64(15+(mIdx%40))
		}
		return model, false, uid, false
	})
	defer cleanup()

	plans := []struct {
		name     string
		plan     QueryPlan
		sortRows bool
	}{
		{
			name: "Q10_Top10_Desc",
			plan: QueryPlan{
				Filter: Neq(Field("MobilePhoneModel"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "MobilePhoneModel", Expr: Field("MobilePhoneModel")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
				OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "MobilePhoneModel"}},
				Limit:   10,
			},
		},
		{
			name: "Q10_OffsetLimit",
			plan: QueryPlan{
				Filter: Neq(Field("MobilePhoneModel"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "MobilePhoneModel", Expr: Field("MobilePhoneModel")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
				OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "MobilePhoneModel"}},
				Offset:  3,
				Limit:   12,
			},
		},
		{
			name: "Q10_Having_And_Asc",
			plan: QueryPlan{
				Filter: Neq(Field("MobilePhoneModel"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "MobilePhoneModel", Expr: Field("MobilePhoneModel")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
				Having:  Gte(Field("u"), Lit(Int64Value(10))),
				OrderBy: []OrderBySpec{{Field: "u", Desc: false}, {Field: "MobilePhoneModel"}},
				Limit:   25,
			},
		},
		{
			name: "FullUnfiltered_NoLimit",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "MobilePhoneModel", Expr: Field("MobilePhoneModel")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
			},
			sortRows: true,
		},
	}

	defer func() {
		dictDistinctPartForceDisable.Store(false)
		dictDistinctPhase2SkewForceDisable.Store(false)
		dictDistinctPhase2SkewMinBytesOverride.Store(0)
		radixDictRefForceDisable.Store(false)
	}()

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			// 1. Legacy general path baseline.
			dictDistinctPartForceDisable.Store(true)
			dictDistinctPhase2SkewForceDisable.Store(false)
			dictDistinctPhase2SkewMinBytesOverride.Store(0)
			radixDictRefForceDisable.Store(false)
			cpLegacy, err := Compile(col, mgr, tc.plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8})
			if err != nil {
				t.Fatalf("compile legacy: %v", err)
			}
			resLegacy, err := cpLegacy.Execute(ctx)
			if err != nil {
				t.Fatalf("exec legacy: %v", err)
			}
			want := formatDistinctGroupRows(resLegacy.Rows, tc.sortRows)
			if len(want) == 0 {
				t.Fatalf("expected non-empty baseline results")
			}

			// 2. S=1 L2-partitioned baseline.
			dictDistinctPartForceDisable.Store(false)
			dictDistinctPhase2SkewForceDisable.Store(true)
			cpS1, err := Compile(col, mgr, tc.plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 16})
			if err != nil {
				t.Fatalf("compile S=1: %v", err)
			}
			resS1, err := cpS1.Execute(ctx)
			if err != nil {
				t.Fatalf("exec S=1: %v", err)
			}
			assertSkewRowsEqual(t, "S=1_vs_legacy", formatDistinctGroupRows(resS1.Rows, tc.sortRows), want)

			// 3. Sub-sharded Phase 2 at Workers=64 and Workers=192 with both
			//    dictRef and inline zero-copy key encodings.
			dictDistinctPhase2SkewForceDisable.Store(false)
			dictDistinctPhase2SkewMinBytesOverride.Store(1)
			for _, disableDictRef := range []bool{false, true} {
				radixDictRefForceDisable.Store(disableDictRef)
				for _, workers := range []int{64, 192} {
					label := fmt.Sprintf("w=%d_dictRef=%v", workers, !disableDictRef)
					hitsBefore := dictDistinctPartExecHits.Load()
					cpSkew, err := Compile(col, mgr, tc.plan, QueryOptions{
						NullSemantics: NullSemanticsSQL,
						Workers:       workers,
					})
					if err != nil {
						t.Fatalf("compile %s: %v", label, err)
					}
					resSkew, err := cpSkew.Execute(ctx)
					if err != nil {
						t.Fatalf("exec %s: %v", label, err)
					}
					if dictDistinctPartExecHits.Load() == hitsBefore {
						t.Fatalf("%s: expected partitioned dict-distinct executor hit", label)
					}
					if sp := dictDistinctPhase2SkewLastShardedParts.Load(); sp <= 0 {
						t.Fatalf("%s: expected sub-sharding activation (shardedParts=%d)", label, sp)
					}
					if ms := dictDistinctPhase2SkewLastMaxShards.Load(); ms < 2 {
						t.Fatalf("%s: expected maxShards >= 2, got %d", label, ms)
					}
					got := formatDistinctGroupRows(resSkew.Rows, tc.sortRows)
					assertSkewRowsEqual(t, label, got, want)
				}
			}
		})
	}
}

func TestDictDistinctPhase2Skew_NullKeysNullValsAndZeroDistinct(t *testing.T) {
	ctx := context.Background()
	const (
		parts    = 8
		partRows = 512
	)
	extremeVals := []int64{math.MinInt64, -1000000, -1, 0, 1, 42, math.MaxInt64}

	col, mgr, cleanup := openSkewedDictDistinctTestCollection(t, true, parts, partRows, 32, func(p, j, idx int) (string, bool, int64, bool) {
		switch {
		case j%40 == 0:
			// Group with ONLY NULL distinct values across all parts (must emit u == 0).
			return fmt.Sprintf("only_null_vals_%d", j%3), false, 0, true
		case j%40 == 1:
			// NULL group key with mix of non-null and NULL distinct values.
			if p%2 == 0 && j%80 == 1 {
				return "", true, 0, true
			}
			return "", true, extremeVals[idx%len(extremeVals)], false
		case j%40 == 2:
			// Empty string key with duplicates and NULL values.
			if j%80 == 2 {
				return "", false, 0, true
			}
			return "", false, int64(idx % 5), false
		case j%10 < 7:
			// Super-hot skewed key with mix of extreme values, duplicates, and NULL values.
			if j%17 == 0 {
				return "HotNullMix", false, 0, true
			}
			if j%23 == 0 {
				return "HotNullMix", false, extremeVals[idx%len(extremeVals)], false
			}
			return "HotNullMix", false, int64((idx * 1315423911) % 600), false
		default:
			// Tail keys, some with 1 distinct value, some with multiple.
			k := fmt.Sprintf("tail_%02d", idx%25)
			if idx%25 < 3 {
				// Tail keys 0..2 also have ONLY NULL distinct values!
				return k, false, 0, true
			}
			return k, false, int64(idx % (1 + (idx % 25))), false
		}
	})
	defer cleanup()

	// Second collection where EVERY row has UserID = NULL (tests pure 0-value partition sharding).
	colAllNullVals, mgrAllNullVals, cleanupAllNull := openSkewedDictDistinctTestCollection(t, true, 4, 256, 8, func(p, j, idx int) (string, bool, int64, bool) {
		if j%16 == 0 {
			return "", true, 0, true
		}
		if j%16 == 1 {
			return "", false, 0, true
		}
		return fmt.Sprintf("all_null_%d", j%6), false, 0, true
	})
	defer cleanupAllNull()

	defer func() {
		dictDistinctPartForceDisable.Store(false)
		dictDistinctPhase2SkewForceDisable.Store(false)
		dictDistinctPhase2SkewMinBytesOverride.Store(0)
		radixDictRefForceDisable.Store(false)
	}()

	plans := []struct {
		name     string
		col      *collections.Collection
		mgr      *collections.CollectionManager
		plan     QueryPlan
		sortRows bool
	}{
		{
			name: "AllGroups_NullsAndZeroDistinct",
			col:  col,
			mgr:  mgr,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "MobilePhoneModel", Expr: Field("MobilePhoneModel")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
			},
			sortRows: true,
		},
		{
			name: "HavingZeroDistinctOnly",
			col:  col,
			mgr:  mgr,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "MobilePhoneModel", Expr: Field("MobilePhoneModel")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
				Having:  Eq(Field("u"), Lit(Int64Value(0))),
				OrderBy: []OrderBySpec{{Field: "MobilePhoneModel"}},
			},
		},
		{
			name: "OrderByAscLimitOffset_IncludesZeroDistinct",
			col:  col,
			mgr:  mgr,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "MobilePhoneModel", Expr: Field("MobilePhoneModel")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
				OrderBy: []OrderBySpec{{Field: "u", Desc: false}, {Field: "MobilePhoneModel"}},
				Offset:  1,
				Limit:   10,
			},
		},
		{
			name: "OrderByDescLimitOffset",
			col:  col,
			mgr:  mgr,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "MobilePhoneModel", Expr: Field("MobilePhoneModel")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
				OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "MobilePhoneModel"}},
				Offset:  2,
				Limit:   8,
			},
		},
		{
			name: "EveryRowHasNullDistinctVal",
			col:  colAllNullVals,
			mgr:  mgrAllNullVals,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "MobilePhoneModel", Expr: Field("MobilePhoneModel")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
			},
			sortRows: true,
		},
	}

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			dictDistinctPartForceDisable.Store(true)
			dictDistinctPhase2SkewForceDisable.Store(false)
			dictDistinctPhase2SkewMinBytesOverride.Store(0)
			cpLegacy, err := Compile(tc.col, tc.mgr, tc.plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8})
			if err != nil {
				t.Fatalf("compile legacy: %v", err)
			}
			resLegacy, err := cpLegacy.Execute(ctx)
			if err != nil {
				t.Fatalf("exec legacy: %v", err)
			}
			want := formatDistinctGroupRows(resLegacy.Rows, tc.sortRows)
			if len(want) == 0 {
				t.Fatalf("expected non-empty baseline results for %s", tc.name)
			}

			dictDistinctPartForceDisable.Store(false)
			dictDistinctPhase2SkewForceDisable.Store(false)
			dictDistinctPhase2SkewMinBytesOverride.Store(1)
			for _, disableDictRef := range []bool{false, true} {
				radixDictRefForceDisable.Store(disableDictRef)
				cpSkew, err := Compile(tc.col, tc.mgr, tc.plan, QueryOptions{
					NullSemantics: NullSemanticsSQL,
					Workers:       64,
				})
				if err != nil {
					t.Fatalf("compile skew (dictRef=%v): %v", !disableDictRef, err)
				}
				resSkew, err := cpSkew.Execute(ctx)
				if err != nil {
					t.Fatalf("exec skew (dictRef=%v): %v", !disableDictRef, err)
				}
				if sp := dictDistinctPhase2SkewLastShardedParts.Load(); sp <= 0 {
					t.Fatalf("expected sharding activation for %s (dictRef=%v), got shardedParts=%d", tc.name, !disableDictRef, sp)
				}
				got := formatDistinctGroupRows(resSkew.Rows, tc.sortRows)
				assertSkewRowsEqual(t, fmt.Sprintf("%s_dictRef=%v", tc.name, !disableDictRef), got, want)
			}
		})
	}
}

func TestDictDistinctPhase2Skew_TightMemoryBudgetFallbackAndCancel(t *testing.T) {
	ctx := context.Background()
	col, mgr, cleanup := openSkewedDictDistinctTestCollection(t, false, 8, 1024, 32, func(p, j, idx int) (string, bool, int64, bool) {
		if j%10 < 9 {
			if j%2 == 0 {
				return "HotA", false, int64((idx * 2654435761) % 2500), false
			}
			return "HotB", false, int64((idx * 2246822519) % 2000), false
		}
		return fmt.Sprintf("Cold_%02d", idx%30), false, int64(idx % 50), false
	})
	defer cleanup()

	plan := QueryPlan{
		Filter: Neq(Field("MobilePhoneModel"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "MobilePhoneModel", Expr: Field("MobilePhoneModel")}},
			Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
		},
		OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "MobilePhoneModel"}},
		Limit:   10,
	}

	defer func() {
		dictDistinctPartForceDisable.Store(false)
		dictDistinctPhase2SkewForceDisable.Store(false)
		dictDistinctPhase2SkewMinBytesOverride.Store(0)
	}()

	dictDistinctPartForceDisable.Store(true)
	cpRef, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8})
	if err != nil {
		t.Fatalf("compile ref: %v", err)
	}
	resRef, err := cpRef.Execute(ctx)
	if err != nil {
		t.Fatalf("exec ref: %v", err)
	}
	want := formatDistinctGroupRows(resRef.Rows, false)

	dictDistinctPartForceDisable.Store(false)
	dictDistinctPhase2SkewMinBytesOverride.Store(1)

	budgets := []struct {
		name      string
		maxMem    int64
		mustNoS2  bool
		mustPass  bool
	}{
		{name: "tiny_128KiB", maxMem: 128 << 10, mustNoS2: true},
		{name: "tiny_512KiB", maxMem: 512 << 10, mustNoS2: true},
		{name: "tight_1MiB", maxMem: 1 << 20},
		{name: "moderate_4MiB", maxMem: 4 << 20, mustPass: true},
		{name: "generous_32MiB", maxMem: 32 << 20, mustPass: true},
	}

	for _, b := range budgets {
		t.Run(b.name, func(t *testing.T) {
			cp, err := Compile(col, mgr, plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        64,
				MaxMemoryBytes: b.maxMem,
			})
			if err != nil {
				t.Fatalf("compile %s: %v", b.name, err)
			}
			res, err := cp.Execute(ctx)
			if err != nil {
				if b.mustPass || !errors.Is(err, ErrMemoryLimitExceeded) {
					t.Fatalf("exec %s unexpected err: %v", b.name, err)
				}
				return
			}
			if b.mustNoS2 && dictDistinctPhase2SkewLastShardedParts.Load() != 0 {
				t.Fatalf("%s: expected fallback to S=1 under tiny budget, got shardedParts=%d", b.name, dictDistinctPhase2SkewLastShardedParts.Load())
			}
			if res.Stats.MemoryBytesUsed > b.maxMem {
				t.Fatalf("%s: MemoryBytesUsed=%d exceeded maxMem=%d", b.name, res.Stats.MemoryBytesUsed, b.maxMem)
			}
			got := formatDistinctGroupRows(res.Rows, false)
			assertSkewRowsEqual(t, b.name, got, want)
		})
	}

	t.Run("cancelled_context", func(t *testing.T) {
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		cp, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       64,
		})
		if err != nil {
			t.Fatalf("compile cancel: %v", err)
		}
		if _, err := cp.Execute(cctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})
}

func BenchmarkDictDistinctPhase2Skew_Q10(b *testing.B) {
	// 32 parts x 32,768 rows = 1,048,576 rows: Q10 skew shape where 2 hot
	// MobilePhoneModel keys receive ~90% of non-empty rows with high UserID
	// cardinality across parts.
	const (
		parts        = 32
		partRows     = 32768
		uniqueModels = 128
	)
	models := make([]string, uniqueModels)
	models[0] = "iPhone"
	models[1] = "Galaxy S"
	for i := 2; i < uniqueModels; i++ {
		models[i] = fmt.Sprintf("Model_%03d", i)
	}
	col, mgr, cleanup := openSkewedDictDistinctTestCollection(b, false, parts, partRows, uniqueModels, func(p, j, idx int) (string, bool, int64, bool) {
		if j%5 == 0 {
			return "", false, int64(idx % 50000), false
		}
		switch r := j % 100; {
		case r < 55:
			return models[0], false, int64((uint64(idx)*0x9e3779b97f4a7c15)>>20) % 250000, false
		case r < 90:
			return models[1], false, int64((uint64(idx)*0xbf58476d1ce4e5b9)>>20) % 200000, false
		default:
			mIdx := 2 + (idx % (uniqueModels - 2))
			return models[mIdx], false, int64(idx % 1000), false
		}
	})
	defer cleanup()

	ctx := context.Background()
	plan := QueryPlan{
		Filter: Neq(Field("MobilePhoneModel"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "MobilePhoneModel", Expr: Field("MobilePhoneModel")}},
			Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
		},
		OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "MobilePhoneModel"}},
		Limit:   10,
	}

	workers := runtime.GOMAXPROCS(0)
	if workers < 8 {
		workers = 8
	}

	for _, mode := range []struct {
		name        string
		disableSkew bool
	}{
		{name: "S1_NoSubShard", disableSkew: true},
		{name: "SubSharded", disableSkew: false},
	} {
		b.Run(fmt.Sprintf("Q10_1M_w%d/%s", workers, mode.name), func(b *testing.B) {
			dictDistinctPartForceDisable.Store(false)
			dictDistinctPhase2SkewForceDisable.Store(mode.disableSkew)
			dictDistinctPhase2SkewMinBytesOverride.Store(0)
			defer func() {
				dictDistinctPhase2SkewForceDisable.Store(false)
			}()

			cp, err := Compile(col, mgr, plan, QueryOptions{
				Workers:        workers,
				NullSemantics:  NullSemanticsSQL,
				MaxMemoryBytes: 256 << 20,
			})
			if err != nil {
				b.Fatalf("Compile: %v", err)
			}
			if _, err := cp.Execute(ctx); err != nil {
				b.Fatalf("warmup Execute: %v", err)
			}
			if !mode.disableSkew && dictDistinctPhase2SkewLastShardedParts.Load() == 0 {
				b.Fatalf("expected Phase-2 skew sub-sharding to activate in SubSharded benchmark")
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(ctx)
				if err != nil {
					b.Fatalf("Execute: %v", err)
				}
				if len(res.Rows) != 10 {
					b.Fatalf("expected 10 rows, got %d", len(res.Rows))
				}
			}
		})
	}
}
