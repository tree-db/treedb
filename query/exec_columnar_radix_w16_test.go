package query

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/zeebo/xxh3"
	"treedb.dev/collections"
)

func makeRadixW16FlatDictSlice(strs []string, codes []int64, withHashes bool) collections.ProjectedColumnSlice {
	var arena []byte
	offsets := make([]uint32, len(strs)+1)
	var hashes []uint64
	if withHashes {
		hashes = make([]uint64, len(strs))
	}
	for i, s := range strs {
		offsets[i] = uint32(len(arena))
		arena = append(arena, s...)
		if withHashes {
			hashes[i] = xxh3.HashString(s)
		}
	}
	offsets[len(strs)] = uint32(len(arena))
	return collections.ProjectedColumnSlice{
		Kind:        collections.ProjectedColumnString,
		DictArena:   arena,
		DictOffsets: offsets,
		DictHashes:  hashes,
		DictCodes:   codes,
	}
}

func makeRadixW16StringPlan() *radixGroupByPlan {
	p := &radixGroupByPlan{
		shape:         radixShapeString,
		hasStrKey:     true,
		strKeySlot:    0,
		countStarOnly: true,
		dictPreAggStr: true,
		packHashMask:  true,
		keyOffset:     8,
		fixedBytes:    20,
		aggs:          []radixAggSpec{{op: AggCountStar, inputIdx: -1, valPos: -1, wireBytes: 8}},
	}
	return p
}

func makeRadixW16Int64StringPlan() *radixGroupByPlan {
	p := &radixGroupByPlan{
		shape:               radixShapeInt64String,
		numIntKeys:          1,
		hasStrKey:           true,
		strKeySlot:          1,
		countStarOnly:       true,
		supportsLocalPreAgg: true,
		preAggBit:           1 << 2,
		aggNullBase:         3,
		nullMaskBytes:       1,
		packHashMask:        true,
		keyOffset:           8,
		fixedBytes:          20,
		preAggFixedBytes:    28,
		aggs:                []radixAggSpec{{op: AggCountStar, inputIdx: -1, valPos: -1, wireBytes: 8}},
	}
	p.intKeys[0] = radixIntKeySource{colSlot: 0}
	return p
}

func makeRadixW16Int64PairCountStarPlan() *radixGroupByPlan {
	p := &radixGroupByPlan{
		shape:               radixShapeInt64Pair,
		numIntKeys:          2,
		countStarOnly:       true,
		supportsLocalPreAgg: true,
		preAggBit:           1 << 2,
		aggNullBase:         3,
		nullMaskBytes:       1,
		packHashMask:        true,
		keyOffset:           8,
		fixedBytes:          24,
		preAggFixedBytes:    32,
		aggs:                []radixAggSpec{{op: AggCountStar, inputIdx: -1, valPos: -1, wireBytes: 8}},
	}
	p.intKeys[0] = radixIntKeySource{colSlot: 0}
	p.intKeys[1] = radixIntKeySource{colSlot: 1}
	return p
}

func newRadixW16Worker(numParts int, reg *radixDictRefRegistry) *radixPhase1Worker {
	zc := acquireRadixPhase1ZeroCopyBufs(numParts)
	return &radixPhase1Worker{
		zcMeta:   zc,
		zeroCopy: true,
		maxSlab:  radixMemSlabTinyBytes,
		bufs:     zc.bufs,
		counts:   zc.counts,
		flushes:  zc.flushes,
		dictReg:  reg,
	}
}

func makeRadixW16Int64PairSumAvg2Plan(reordered bool) *radixGroupByPlan {
	p := &radixGroupByPlan{
		shape:               radixShapeInt64Pair,
		numIntKeys:          2,
		supportsLocalPreAgg: true,
		preAggBit:           1 << 2,
		aggNullBase:         3,
		nullMaskBytes:       1,
		packHashMask:        true,
		keyOffset:           8,
		valInputCount:       2,
		aggWireBytes:        56,
		fixedBytes:          40,
		preAggFixedBytes:    80,
		aggInputs: []radixAggInput{
			{colSlot: 2, needVal: true, valPos: 0},
			{colSlot: 3, needVal: true, valPos: 1},
		},
	}
	p.intKeys[0] = radixIntKeySource{colSlot: 0}
	p.intKeys[1] = radixIntKeySource{colSlot: 1}
	if reordered {
		p.aggFastKind = radixAggFastAllInt
		p.aggs = []radixAggSpec{
			{op: AggSum, colSlot: 2, inputIdx: 0, valPos: 0, nullBit: 1 << 3, wireBytes: 24},
			{op: AggAvg, colSlot: 3, inputIdx: 1, valPos: 1, nullBit: 1 << 4, wireBytes: 24},
			{op: AggCountStar, inputIdx: -1, valPos: -1, wireBytes: 8},
		}
		p.fastValPos = [4]int{0, 1, -1, -1}
	} else {
		p.aggFastKind = radixAggFastCountStar2IntSumAvg
		p.aggs = []radixAggSpec{
			{op: AggCountStar, inputIdx: -1, valPos: -1, wireBytes: 8},
			{op: AggSum, colSlot: 2, inputIdx: 0, valPos: 0, nullBit: 1 << 3, wireBytes: 24},
			{op: AggAvg, colSlot: 3, inputIdx: 1, valPos: 1, nullBit: 1 << 4, wireBytes: 24},
		}
		p.fastValPos = [4]int{-1, 0, 1, -1}
	}
	p.allAggNullMask = (1 << 3) | (1 << 4)
	return p
}

func TestRadixW16_RLE_StringDictParity(t *testing.T) {
	ctx := context.Background()
	plan := makeRadixW16StringPlan()
	cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
	dict := []string{"", "alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta"}

	type tc struct {
		name      string
		codes     []int64
		valid     []bool
		missing   []bool
		visible   []bool
		filtered  bool
		matched   []int
		filterLUT []uint8
		dictExtra int // extra unused dict entries to trigger useSparse
	}

	makeClustered := func(n int) []int64 {
		out := make([]int64, n)
		for i := 0; i < n; i++ {
			if i < 4500 {
				out[i] = 0 // long empty-string run crossing 4096
			} else {
				out[i] = int64((i / 7) % len(dict))
			}
		}
		return out
	}

	cases := []tc{
		{name: "empty", codes: nil},
		{name: "single_row", codes: []int64{3}},
		{name: "single_invalid_code", codes: []int64{-1}},
		{name: "clustered_dense", codes: makeClustered(6000)},
		{name: "alternating_dense", codes: func() []int64 {
			out := make([]int64, 500)
			for i := range out {
				out[i] = int64(i % len(dict))
			}
			return out
		}()},
		{name: "dense_with_nulls_and_invalid", codes: func() []int64 {
			out := makeClustered(1200)
			for i := 100; i < 140; i++ {
				out[i] = -1
			}
			return out
		}(), valid: func() []bool {
			v := make([]bool, 1200)
			for i := range v {
				v[i] = i%11 != 0
			}
			return v
		}(), missing: func() []bool {
			m := make([]bool, 1200)
			for i := range m {
				m[i] = i%17 == 0
			}
			return m
		}()},
		{name: "visible_mask_runs", codes: makeClustered(1000), visible: func() []bool {
			v := make([]bool, 1000)
			for i := range v {
				v[i] = (i/5)%2 == 0
			}
			return v
		}()},
		{name: "filtered_dense_nonnull", codes: makeClustered(1000), filtered: true, matched: func() []int {
			var m []int
			for i := 0; i < 1000; i++ {
				if i%3 != 0 {
					m = append(m, i)
				}
			}
			return m
		}()},
		{name: "filtered_sparse_nonnull", codes: makeClustered(1000), dictExtra: 500, filtered: true, matched: []int{0, 1, 2, 3, 4, 50, 51, 52, 500, 501, 502, 503}},
		{name: "filtered_sparse_nullable", codes: func() []int64 {
			out := makeClustered(1000)
			out[501] = 99999 // invalid dict code -> null
			return out
		}(), dictExtra: 500, filtered: true, matched: []int{0, 1, 2, 3, 4, 5, 500, 501, 502, 503}, valid: func() []bool {
			v := make([]bool, 1000)
			for i := range v {
				v[i] = i != 2 && i != 502
			}
			return v
		}()},
		{name: "dict_filter_lut", codes: makeClustered(1000), filterLUT: []uint8{1, 0, 1, 0, 1, 0, 0, 1}},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := append([]string(nil), dict...)
			for i := 0; i < c.dictExtra; i++ {
				d = append(d, fmt.Sprintf("extra_%d", i))
			}
			sc := makeRadixW16FlatDictSlice(d, c.codes, true)
			sc.Valid = c.valid
			sc.Missing = c.missing
			batch := &collections.ProjectedColumnBatch{
				Rows:    len(c.codes),
				Visible: c.visible,
				Columns: []collections.ProjectedColumnSlice{sc},
			}

			// Compute ground truth.
			want := make(map[string]int64)
			var wantNull int64
			addRow := func(r int) {
				if !c.filtered && c.visible != nil && !c.visible[r] {
					return
				}
				if (c.missing != nil && c.missing[r]) || (c.valid != nil && !c.valid[r]) {
					if c.filterLUT == nil {
						wantNull++
					}
					return
				}
				code := c.codes[r]
				if code < 0 || int(code) >= len(d) {
					if c.filterLUT == nil {
						wantNull++
					}
					return
				}
				if c.filterLUT != nil && c.filterLUT[code] == 0 {
					return
				}
				want[d[code]]++
			}
			if c.filtered {
				for _, r := range c.matched {
					addRow(r)
				}
			} else {
				for r := 0; r < len(c.codes); r++ {
					addRow(r)
				}
			}

			const numParts = 16
			shift := uint(64 - 4)
			store := newRadixSpillStore(numParts, 0, "")
			defer store.Close()
			reg := newRadixDictRefRegistry(8 << 20)
			w := newRadixW16Worker(numParts, reg)
			defer w.release()

			if err := cp.partitionBatchRadix(ctx, plan, batch, w, store, shift, numParts, false, -1, c.filtered, c.matched, c.filterLUT); err != nil {
				t.Fatalf("partitionBatchRadix: %v", err)
			}
			if err := w.flushAll(store); err != nil {
				t.Fatalf("flushAll: %v", err)
			}
			if err := store.SealForRead(); err != nil {
				t.Fatalf("SealForRead: %v", err)
			}

			got := make(map[string]int64)
			var gotNull int64
			dictRefs := reg.snapshot()
			var scratch []byte
			for p := 0; p < numParts; p++ {
				if store.PartitionRowCount(p) == 0 {
					continue
				}
				tbl, err := newRadixPartTableWithOpts(plan, 0, store.PartitionRowCount(p), 0, 0, NullSemanticsSQL, false, false)
				if err != nil {
					t.Fatalf("newRadixPartTableWithOpts: %v", err)
				}
				tbl.dictRefs = dictRefs
				if err := store.ForEachChunk(p, &scratch, func(ch []byte) error {
					return tbl.consumeChunk(ctx, ch)
				}); err != nil {
					releaseRadixPartTable(tbl)
					t.Fatalf("consumeChunk part %d: %v", p, err)
				}
				for i := 0; i < tbl.count; i++ {
					e := &tbl.entStr[i]
					if e.isNull != 0 {
						gotNull += tbl.counts[i]
					} else {
						s := string(tbl.entryStrBytes(e.off, e.length, e.isDictRef))
						got[s] += tbl.counts[i]
					}
				}
				releaseRadixPartTable(tbl)
			}

			if gotNull != wantNull {
				t.Fatalf("null count got=%d want=%d", gotNull, wantNull)
			}
			if len(got) != len(want) {
				t.Fatalf("distinct groups got=%d want=%d", len(got), len(want))
			}
			for k, wv := range want {
				if gv := got[k]; gv != wv {
					t.Fatalf("key %q got=%d want=%d", k, gv, wv)
				}
			}
		})
	}
}

func TestRadixW16_RLE_Int64StringParity(t *testing.T) {
	ctx := context.Background()
	plan := makeRadixW16Int64StringPlan()
	cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}

	dict := make([]string, 300)
	dict[0] = ""
	for i := 1; i < len(dict); i++ {
		dict[i] = fmt.Sprintf("phrase_%03d", i)
	}

	type pairKey struct {
		k0     int64
		s      string
		isNull bool
	}

	cases := []struct {
		name           string
		n              int
		mode           string // "clustered", "highcard", "single", "empty", "invalid_code"
		filtered       bool
		useDictBytes   bool
		disablePreAgg  bool
		withDictHashes bool
		partLimit      int
	}{
		{name: "empty", n: 0, mode: "empty", withDictHashes: true},
		{name: "single_row", n: 1, mode: "single", withDictHashes: true},
		{name: "clustered_preagg_dictref", n: 12000, mode: "clustered", withDictHashes: true},
		{name: "clustered_preagg_filtered", n: 12000, mode: "clustered", filtered: true, withDictHashes: true},
		{name: "highcard_bailout_handoff_dictref", n: 12000, mode: "highcard", withDictHashes: true},
		{name: "highcard_bailout_handoff_filtered", n: 12000, mode: "highcard", filtered: true, withDictHashes: true},
		{name: "scatter_clustered_dictref", n: 10000, mode: "clustered", disablePreAgg: true, withDictHashes: true},
		{name: "scatter_clustered_flat_nohash", n: 10000, mode: "clustered", disablePreAgg: true, withDictHashes: false},
		{name: "scatter_clustered_flat_filtered", n: 10000, mode: "clustered", filtered: true, disablePreAgg: true, withDictHashes: false},
		{name: "scatter_clustered_dictbytes", n: 6000, mode: "clustered", disablePreAgg: true, useDictBytes: true},
		{name: "scatter_invalid_codes", n: 2000, mode: "invalid_code", disablePreAgg: true, withDictHashes: true},
		{name: "preagg_invalid_codes", n: 2000, mode: "invalid_code", withDictHashes: true},
		{name: "sampled_partlimit", n: 8000, mode: "clustered", disablePreAgg: true, withDictHashes: true, partLimit: 4},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			k0s := make([]int64, tc.n)
			codes := make([]int64, tc.n)
			switch tc.mode {
			case "single":
				k0s[0] = 42
				codes[0] = 5
			case "clustered":
				for i := 0; i < tc.n; i++ {
					k0s[i] = int64(i / 11)
					codes[i] = int64((i / 11) % len(dict))
				}
			case "highcard":
				// Mostly unique keys to trigger earlyCheck bailout at 256 keys, followed by runs.
				for i := 0; i < tc.n; i++ {
					if i < 4000 {
						k0s[i] = int64(i)
						codes[i] = int64(i % len(dict))
					} else {
						k0s[i] = int64(i / 5)
						codes[i] = int64((i / 5) % len(dict))
					}
				}
			case "invalid_code":
				for i := 0; i < tc.n; i++ {
					k0s[i] = int64(i / 7)
					if (i/7)%3 == 0 {
						codes[i] = -1
					} else {
						codes[i] = int64((i / 7) % len(dict))
					}
				}
			}

			var matched []int
			if tc.filtered {
				for i := 0; i < tc.n; i++ {
					if i%4 != 1 {
						matched = append(matched, i)
					}
				}
			}

			var sc collections.ProjectedColumnSlice
			if tc.useDictBytes {
				db := make([][]byte, len(dict))
				for i, s := range dict {
					db[i] = []byte(s)
				}
				sc = collections.ProjectedColumnSlice{
					Kind:      collections.ProjectedColumnString,
					DictBytes: db,
					DictCodes: codes,
				}
			} else {
				sc = makeRadixW16FlatDictSlice(dict, codes, tc.withDictHashes)
			}

			batch := &collections.ProjectedColumnBatch{
				Rows: tc.n,
				Columns: []collections.ProjectedColumnSlice{
					{Kind: collections.ProjectedColumnInt64, Int64s: k0s},
					sc,
				},
			}

			const numParts = 16
			shift := uint(64 - 4)
			partLimit := numParts
			if tc.partLimit > 0 {
				partLimit = tc.partLimit
			}
			store := newRadixSpillStore(numParts, 0, "")
			defer store.Close()
			reg := newRadixDictRefRegistry(8 << 20)
			w := newRadixW16Worker(numParts, reg)
			defer w.release()
			if tc.disablePreAgg {
				w.localPreAgg = &radixLocalPreAgg{plan: plan, sem: NullSemanticsSQL, disabled: true}
			}

			if err := cp.partitionBatchRadix(ctx, plan, batch, w, store, shift, partLimit, tc.partLimit > 0, -1, tc.filtered, matched, nil); err != nil {
				t.Fatalf("partitionBatchRadix: %v", err)
			}
			if err := w.flushAll(store); err != nil {
				t.Fatalf("flushAll: %v", err)
			}
			if err := store.SealForRead(); err != nil {
				t.Fatalf("SealForRead: %v", err)
			}

			// Ground truth (filtered by partLimit if sampled).
			want := make(map[pairKey]int64)
			addRow := func(r int) {
				k0 := k0s[r]
				c := codes[r]
				var pk pairKey
				var h uint64
				if c < 0 || int(c) >= len(dict) {
					pk = pairKey{k0: k0, isNull: true}
					h = radixHashInt64String(k0, nil, 2, 0)
				} else {
					pk = pairKey{k0: k0, s: dict[c]}
					h = radixHashInt64String(k0, []byte(dict[c]), 0, 0)
				}
				if int(h>>shift) >= partLimit {
					return
				}
				want[pk]++
			}
			if tc.filtered {
				for _, r := range matched {
					addRow(r)
				}
			} else {
				for r := 0; r < tc.n; r++ {
					addRow(r)
				}
			}

			got := make(map[pairKey]int64)
			dictRefs := reg.snapshot()
			var scratch []byte
			for p := 0; p < partLimit; p++ {
				if store.PartitionRowCount(p) == 0 {
					continue
				}
				tbl, err := newRadixPartTableWithOpts(plan, 0, store.PartitionRowCount(p), 0, 0, NullSemanticsSQL, false, false)
				if err != nil {
					t.Fatalf("newRadixPartTableWithOpts: %v", err)
				}
				tbl.dictRefs = dictRefs
				if err := store.ForEachChunk(p, &scratch, func(ch []byte) error {
					return tbl.consumeChunk(ctx, ch)
				}); err != nil {
					releaseRadixPartTable(tbl)
					t.Fatalf("consumeChunk part %d: %v", p, err)
				}
				for i := 0; i < tbl.count; i++ {
					e := &tbl.entI64Str[i]
					var pk pairKey
					if e.nullMask&2 != 0 {
						pk = pairKey{k0: e.k0, isNull: true}
					} else {
						pk = pairKey{k0: e.k0, s: string(tbl.entryStrBytes(e.off, e.length, e.isDictRef))}
					}
					got[pk] += tbl.counts[i]
				}
				releaseRadixPartTable(tbl)
			}

			if len(got) != len(want) {
				t.Fatalf("distinct groups got=%d want=%d", len(got), len(want))
			}
			for k, wv := range want {
				if gv := got[k]; gv != wv {
					t.Fatalf("key %+v got=%d want=%d", k, gv, wv)
				}
			}
		})
	}
}

func TestRadixW16_RLE_Int64PairParityAndOverflow(t *testing.T) {
	ctx := context.Background()
	cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}

	type pairK struct{ k0, k1 int64 }
	type pairAgg struct {
		cnt  int64
		sum0 radixAggState
		sum1 radixAggState
	}

	add128 := func(st *radixAggState, v int64) {
		prev := uint64(st.i64)
		next := prev + uint64(v)
		st.i64 = int64(next)
		if next < prev {
			st.hi++
		}
		if v < 0 {
			st.hi--
		}
		st.count++
	}

	t.Run("CountStar", func(t *testing.T) {
		plan := makeRadixW16Int64PairCountStarPlan()
		subcases := []struct {
			name          string
			n             int
			mode          string
			filtered      bool
			disablePreAgg bool
			partLimit     int
		}{
			{name: "empty", n: 0, mode: "empty"},
			{name: "single", n: 1, mode: "single"},
			{name: "clustered_preagg", n: 12000, mode: "clustered"},
			{name: "clustered_preagg_filtered", n: 12000, mode: "clustered", filtered: true},
			{name: "highcard_bailout_handoff", n: 12000, mode: "highcard"},
			{name: "highcard_bailout_filtered", n: 12000, mode: "highcard", filtered: true},
			{name: "scatter_clustered", n: 10000, mode: "clustered", disablePreAgg: true},
			{name: "scatter_clustered_filtered", n: 10000, mode: "clustered", filtered: true, disablePreAgg: true},
			{name: "scatter_sampled", n: 8000, mode: "clustered", disablePreAgg: true, partLimit: 4},
		}
		for _, sc := range subcases {
			t.Run(sc.name, func(t *testing.T) {
				k0s := make([]int64, sc.n)
				k1s := make([]int64, sc.n)
				switch sc.mode {
				case "single":
					k0s[0], k1s[0] = math.MinInt64, math.MaxInt64
				case "clustered":
					for i := 0; i < sc.n; i++ {
						k0s[i] = int64(i / 9)
						k1s[i] = int64((i / 9) * 3)
					}
				case "highcard":
					for i := 0; i < sc.n; i++ {
						if i < 4000 {
							k0s[i] = int64(i)
							k1s[i] = int64(-i)
						} else {
							k0s[i] = int64(i / 6)
							k1s[i] = int64((i / 6) + 1)
						}
					}
				}
				var matched []int
				if sc.filtered {
					for i := 0; i < sc.n; i++ {
						if i%5 != 2 {
							matched = append(matched, i)
						}
					}
				}
				batch := &collections.ProjectedColumnBatch{
					Rows: sc.n,
					Columns: []collections.ProjectedColumnSlice{
						{Kind: collections.ProjectedColumnInt64, Int64s: k0s},
						{Kind: collections.ProjectedColumnInt64, Int64s: k1s},
					},
				}
				const numParts = 16
				shift := uint(64 - 4)
				partLimit := numParts
				if sc.partLimit > 0 {
					partLimit = sc.partLimit
				}
				store := newRadixSpillStore(numParts, 0, "")
				defer store.Close()
				w := newRadixW16Worker(numParts, nil)
				defer w.release()
				if sc.disablePreAgg {
					w.localPreAgg = &radixLocalPreAgg{plan: plan, sem: NullSemanticsSQL, disabled: true}
				}
				if err := cp.partitionBatchRadix(ctx, plan, batch, w, store, shift, partLimit, sc.partLimit > 0, -1, sc.filtered, matched, nil); err != nil {
					t.Fatalf("partitionBatchRadix: %v", err)
				}
				if w.localPreAgg != nil && !w.localPreAgg.disabled {
					if err := w.flushLocalPreAggCrossPart(ctx, store, shift); err != nil {
						t.Fatalf("flushLocalPreAggCrossPart: %v", err)
					}
				}
				if err := w.flushAll(store); err != nil {
					t.Fatalf("flushAll: %v", err)
				}
				if err := store.SealForRead(); err != nil {
					t.Fatalf("SealForRead: %v", err)
				}

				want := make(map[pairK]int64)
				add := func(r int) {
					h := radixHashInt64Pair0(k0s[r], k1s[r])
					if int(h>>shift) >= partLimit {
						return
					}
					want[pairK{k0s[r], k1s[r]}]++
				}
				if sc.filtered {
					for _, r := range matched {
						add(r)
					}
				} else {
					for r := 0; r < sc.n; r++ {
						add(r)
					}
				}

				got := make(map[pairK]int64)
				var scratch []byte
				for p := 0; p < partLimit; p++ {
					if store.PartitionRowCount(p) == 0 {
						continue
					}
					tbl, err := newRadixPartTableWithOpts(plan, 0, store.PartitionRowCount(p), 0, 0, NullSemanticsSQL, false, false)
					if err != nil {
						t.Fatalf("newRadixPartTableWithOpts: %v", err)
					}
					if err := store.ForEachChunk(p, &scratch, func(ch []byte) error {
						return tbl.consumeChunk(ctx, ch)
					}); err != nil {
						releaseRadixPartTable(tbl)
						t.Fatalf("consumeChunk part %d: %v", p, err)
					}
					for i := 0; i < tbl.count; i++ {
						e := &tbl.entPair[i]
						got[pairK{e.k0, e.k1}] += tbl.counts[i]
					}
					releaseRadixPartTable(tbl)
				}
				if len(got) != len(want) {
					t.Fatalf("distinct groups got=%d want=%d", len(got), len(want))
				}
				for k, wv := range want {
					if gv := got[k]; gv != wv {
						t.Fatalf("key %+v got=%d want=%d", k, gv, wv)
					}
				}
			})
		}
	})

	t.Run("CountStar2IntSumAvg_OverflowAndParity", func(t *testing.T) {
		subcases := []struct {
			name          string
			reordered     bool
			filtered      bool
			disablePreAgg bool
			mode          string // "overflow_extremes", "highcard_bailout", "single", "empty"
		}{
			{name: "empty", mode: "empty"},
			{name: "single", mode: "single"},
			{name: "overflow_preagg_canonical", mode: "overflow_extremes"},
			{name: "overflow_preagg_reordered", mode: "overflow_extremes", reordered: true},
			{name: "overflow_preagg_filtered", mode: "overflow_extremes", filtered: true},
			{name: "overflow_scatter_canonical", mode: "overflow_extremes", disablePreAgg: true},
			{name: "overflow_scatter_filtered", mode: "overflow_extremes", filtered: true, disablePreAgg: true},
			{name: "highcard_bailout_handoff", mode: "highcard_bailout"},
			{name: "highcard_bailout_filtered", mode: "highcard_bailout", filtered: true},
		}

		for _, sc := range subcases {
			t.Run(sc.name, func(t *testing.T) {
				plan := makeRadixW16Int64PairSumAvg2Plan(sc.reordered)
				var k0s, k1s, v0s, v1s []int64
				appendRow := func(k0, k1, v0, v1 int64) {
					k0s = append(k0s, k0)
					k1s = append(k1s, k1)
					v0s = append(v0s, v0)
					v1s = append(v1s, v1)
				}
				switch sc.mode {
				case "single":
					appendRow(7, 9, math.MaxInt64, math.MinInt64)
				case "overflow_extremes":
					// 1. Positive overflow on v0 only (run of 5).
					for i := 0; i < 5; i++ {
						appendRow(1, 1, math.MaxInt64, 10)
					}
					// 2. Negative overflow on v1 only (run of 5).
					for i := 0; i < 5; i++ {
						appendRow(1, 2, -10, math.MinInt64)
					}
					// 3. Simultaneous positive + negative overflow on v0 and v1.
					for i := 0; i < 6; i++ {
						appendRow(2, 1, math.MaxInt64-1, math.MinInt64+1)
					}
					// 4. Exact boundary: MaxInt64 + 0 (no overflow), then +1 (overflow!), then -MaxInt64.
					appendRow(3, 3, math.MaxInt64, math.MinInt64)
					appendRow(3, 3, 0, 0)
					appendRow(3, 3, 1, -1)
					appendRow(3, 3, math.MaxInt64, math.MinInt64)
					appendRow(3, 3, -math.MaxInt64, math.MaxInt64)
					// 5. Large normal clustered runs crossing 4096 rows.
					for i := 0; i < 5000; i++ {
						k := int64(100 + i/13)
						appendRow(k, k*2, int64(i-2500), int64((i%19)-9))
					}
					// 6. Revisit overflow keys later in the batch.
					appendRow(1, 1, math.MaxInt64, -5)
					appendRow(1, 2, 5, math.MinInt64)
				case "highcard_bailout":
					// Trigger earlyCheck bailout then mix overflow runs in scatter handoff.
					for i := 0; i < 4000; i++ {
						appendRow(int64(i), int64(i*7), int64(i), int64(-i))
					}
					for i := 0; i < 10; i++ {
						appendRow(99999, 88888, math.MaxInt64, math.MinInt64)
					}
					for i := 0; i < 3000; i++ {
						k := int64(50000 + i/8)
						appendRow(k, k+1, int64(i%100), int64(-(i % 100)))
					}
				}

				n := len(k0s)
				var matched []int
				if sc.filtered {
					for i := 0; i < n; i++ {
						if i%7 != 3 {
							matched = append(matched, i)
						}
					}
				}

				batch := &collections.ProjectedColumnBatch{
					Rows: n,
					Columns: []collections.ProjectedColumnSlice{
						{Kind: collections.ProjectedColumnInt64, Int64s: k0s},
						{Kind: collections.ProjectedColumnInt64, Int64s: k1s},
						{Kind: collections.ProjectedColumnInt64, Int64s: v0s},
						{Kind: collections.ProjectedColumnInt64, Int64s: v1s},
					},
				}

				const numParts = 16
				shift := uint(64 - 4)
				store := newRadixSpillStore(numParts, 0, "")
				defer store.Close()
				w := newRadixW16Worker(numParts, nil)
				defer w.release()
				if sc.disablePreAgg {
					w.localPreAgg = &radixLocalPreAgg{plan: plan, sem: NullSemanticsSQL, disabled: true}
				}

				if err := cp.partitionBatchRadix(ctx, plan, batch, w, store, shift, numParts, false, -1, sc.filtered, matched, nil); err != nil {
					t.Fatalf("partitionBatchRadix: %v", err)
				}
				if w.localPreAgg != nil && !w.localPreAgg.disabled {
					if err := w.flushLocalPreAggCrossPart(ctx, store, shift); err != nil {
						t.Fatalf("flushLocalPreAggCrossPart: %v", err)
					}
				}
				if err := w.flushAll(store); err != nil {
					t.Fatalf("flushAll: %v", err)
				}
				if err := store.SealForRead(); err != nil {
					t.Fatalf("SealForRead: %v", err)
				}

				want := make(map[pairK]*pairAgg)
				add := func(r int) {
					pk := pairK{k0s[r], k1s[r]}
					pa := want[pk]
					if pa == nil {
						pa = &pairAgg{}
						want[pk] = pa
					}
					pa.cnt++
					add128(&pa.sum0, v0s[r])
					add128(&pa.sum1, v1s[r])
				}
				if sc.filtered {
					for _, r := range matched {
						add(r)
					}
				} else {
					for r := 0; r < n; r++ {
						add(r)
					}
				}

				cIdx, s0Idx, s1Idx := 0, 1, 2
				if sc.reordered {
					cIdx, s0Idx, s1Idx = 2, 0, 1
				}

				got := make(map[pairK]*pairAgg)
				var scratch []byte
				for p := 0; p < numParts; p++ {
					if store.PartitionRowCount(p) == 0 {
						continue
					}
					tbl, err := newRadixPartTableWithOpts(plan, 0, store.PartitionRowCount(p), 0, 0, NullSemanticsSQL, false, false)
					if err != nil {
						t.Fatalf("newRadixPartTableWithOpts: %v", err)
					}
					if err := store.ForEachChunk(p, &scratch, func(ch []byte) error {
						return tbl.consumeChunk(ctx, ch)
					}); err != nil {
						releaseRadixPartTable(tbl)
						t.Fatalf("consumeChunk part %d: %v", p, err)
					}
					for i := 0; i < tbl.count; i++ {
						e := &tbl.entPair[i]
						base := i * 3
						got[pairK{e.k0, e.k1}] = &pairAgg{
							cnt:  tbl.aggs[base+cIdx].count,
							sum0: tbl.aggs[base+s0Idx],
							sum1: tbl.aggs[base+s1Idx],
						}
					}
					releaseRadixPartTable(tbl)
				}

				if len(got) != len(want) {
					t.Fatalf("distinct groups got=%d want=%d", len(got), len(want))
				}
				for k, wv := range want {
					gv := got[k]
					if gv == nil {
						t.Fatalf("missing key %+v", k)
					}
					if gv.cnt != wv.cnt || gv.sum0 != wv.sum0 || gv.sum1 != wv.sum1 {
						t.Fatalf("key %+v mismatch:\ngot =%+v\nwant=%+v", k, *gv, *wv)
					}
				}
			})
		}
	})
}

func TestRadixW16_RLE_EndToEndSQLParity(t *testing.T) {
	rows := make([]map[string]any, 0, 4500)
	phrases := []string{"", "click", "search", "news", "shop", "video"}
	urls := []string{"", "https://example.com/", "https://example.com/a", "https://example.com/b", "https://example.com/c"}

	for i := 0; i < 4500; i++ {
		runGrp := i / 12 // clustered runs of length 12
		rec := map[string]any{
			"WatchID":         int64(runGrp % 90),
			"UserID":          int64(runGrp % 75),
			"ClientIP":        int64(runGrp % 60),
			"ResolutionWidth": int64((i%7)*100 - 300),
			"BigVal":          int64(i%5 - 2),
			"IsRefresh":       int64(i % 2),
			"SearchPhrase":    phrases[runGrp%len(phrases)],
			"URL":             urls[runGrp%len(urls)],
		}
		// Inject int64 overflow boundaries on a few clustered groups.
		if runGrp == 1 {
			rec["BigVal"] = int64(math.MaxInt64)
		} else if runGrp == 2 {
			rec["BigVal"] = int64(math.MinInt64)
		}
		// Inject NULL/Missing rows.
		if i%37 == 0 {
			rec["URL"] = nil
		}
		if i%41 == 0 {
			delete(rec, "SearchPhrase")
		}
		if i%53 == 0 {
			rec["ClientIP"] = nil
		}
		rows = append(rows, rec)
	}

	fix := openCB4TestFixture(t, rows)
	defer fix.close()

	plans := []struct {
		name    string
		plan    QueryPlan
		ordered bool
	}{
		{
			name: "radixShapeString_Q33_CountStar",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), Desc: false, NullsLast: true},
				},
				Limit: 25,
			},
			ordered: true,
		},
		{
			name: "radixShapeString_Filtered",
			plan: QueryPlan{
				Filter: Bin(OpEq, Field("IsRefresh"), Lit(Int64Value(0))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
			},
		},
		{
			name: "radixShapeInt64String_Q16_CountStar",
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
					{Expr: Field("UserID"), Desc: false, NullsLast: true},
					{Expr: Field("SearchPhrase"), Desc: false, NullsLast: true},
				},
				Limit: 30,
			},
			ordered: true,
		},
		{
			name: "radixShapeInt64String_Filtered",
			plan: QueryPlan{
				Filter: Bin(OpEq, Field("IsRefresh"), Lit(Int64Value(1))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
			},
		},
		{
			name: "radixShapeInt64Pair_CountStar",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
			},
		},
		{
			name: "radixShapeInt64Pair_Q32_CountStar2IntSumAvg_Overflow",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s_big", Op: AggSum, Expr: Field("BigVal")},
						{Name: "a_rw", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
			},
		},
		{
			name: "radixShapeInt64Pair_Filtered_TightMem",
			plan: QueryPlan{
				Filter: Bin(OpEq, Field("IsRefresh"), Lit(Int64Value(0))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s_big", Op: AggSum, Expr: Field("BigVal")},
						{Name: "s_rw", Op: AggSum, Expr: Field("ResolutionWidth")},
					},
				},
			},
		},
	}

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			radixOpts := QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				MaxMemoryBytes: 512 << 10,
			}
			refOpts := QueryOptions{
				NullSemantics: NullSemanticsSQL,
			}
			gotRadix, _, tel := runPlanWithRadixToggle(t, fix.colCol, fix.mgr, tc.plan, radixOpts, false)
			if !tel.usedRadix {
				t.Fatalf("%s: expected radix path to execute", tc.name)
			}
			wantFallback, _, _ := runPlanWithRadixToggle(t, fix.colCol, fix.mgr, tc.plan, refOpts, true)
			wantRow, _, _ := runPlanWithRadixToggle(t, fix.rowCol, fix.mgr, tc.plan, refOpts, true)

			assertRowsExactMatch(t, tc.name+" (radix vs fallback)", gotRadix, wantFallback, tc.ordered)
			assertRowsExactMatch(t, tc.name+" (radix vs row)", gotRadix, wantRow, tc.ordered)
		})
	}
}

func BenchmarkRadixW16_RLE(b *testing.B) {
	ctx := context.Background()
	cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
	const (
		n        = 65536
		numParts = 16
		shift    = uint(64 - 4)
	)

	// 1. radixShapeString (dense dictionary COUNT(*)): large dict (~128K entries -> L3/DRAM pressure).
	const strDictLen = 131072
	strDict := make([]string, strDictLen)
	strDict[0] = ""
	for i := 1; i < strDictLen; i++ {
		strDict[i] = fmt.Sprintf("u/%d", i)
	}
	strCodesClustered := make([]int64, n)
	strCodesUnique := make([]int64, n)
	for i := 0; i < n; i++ {
		// Simulate Q33/Q34/Q12: ~75% repeated runs (e.g. empty string / clustered URLs).
		if i&3 != 3 {
			strCodesClustered[i] = int64((i / 32) % strDictLen)
		} else {
			strCodesClustered[i] = int64((i * 2654435761) & (strDictLen - 1))
		}
		strCodesUnique[i] = int64((i * 2654435761) & (strDictLen - 1))
	}
	strPlan := makeRadixW16StringPlan()
	for _, tc := range []struct {
		name  string
		codes []int64
	}{
		{"String_Clustered", strCodesClustered},
		{"String_Unique", strCodesUnique},
	} {
		sc := makeRadixW16FlatDictSlice(strDict, tc.codes, true)
		batch := &collections.ProjectedColumnBatch{
			Rows:    n,
			Columns: []collections.ProjectedColumnSlice{sc},
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				store := newRadixSpillStore(numParts, 0, "")
				reg := newRadixDictRefRegistry(32 << 20)
				w := newRadixW16Worker(numParts, reg)
				if err := cp.partitionBatchRadix(ctx, strPlan, batch, w, store, shift, numParts, false, -1, false, nil, nil); err != nil {
					b.Fatal(err)
				}
				w.release()
				store.Close()
			}
		})
	}

	// 2. radixShapeInt64String (COUNT(*)): pre-agg and direct scatter.
	const i64StrDictLen = 4096
	i64StrDict := make([]string, i64StrDictLen)
	i64StrDict[0] = ""
	for i := 1; i < i64StrDictLen; i++ {
		i64StrDict[i] = fmt.Sprintf("p_%d", i)
	}
	i64StrPlan := makeRadixW16Int64StringPlan()
	k0Clustered := make([]int64, n)
	cClustered := make([]int64, n)
	k0Unique := make([]int64, n)
	cUnique := make([]int64, n)
	for i := 0; i < n; i++ {
		k0Clustered[i] = int64(i / 16)
		cClustered[i] = int64((i / 16) % i64StrDictLen)
		k0Unique[i] = int64(i)
		cUnique[i] = int64(i % i64StrDictLen)
	}
	for _, tc := range []struct {
		name          string
		k0s           []int64
		codes         []int64
		disablePreAgg bool
	}{
		{"Int64String_PreAgg_Clustered", k0Clustered, cClustered, false},
		{"Int64String_PreAgg_Unique", k0Unique, cUnique, false},
		{"Int64String_Scatter_Clustered", k0Clustered, cClustered, true},
		{"Int64String_Scatter_Unique", k0Unique, cUnique, true},
	} {
		sc := makeRadixW16FlatDictSlice(i64StrDict, tc.codes, true)
		batch := &collections.ProjectedColumnBatch{
			Rows: n,
			Columns: []collections.ProjectedColumnSlice{
				{Kind: collections.ProjectedColumnInt64, Int64s: tc.k0s},
				sc,
			},
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				store := newRadixSpillStore(numParts, 0, "")
				reg := newRadixDictRefRegistry(32 << 20)
				w := newRadixW16Worker(numParts, reg)
				if tc.disablePreAgg {
					w.localPreAgg = &radixLocalPreAgg{plan: i64StrPlan, sem: NullSemanticsSQL, disabled: true}
				}
				if err := cp.partitionBatchRadix(ctx, i64StrPlan, batch, w, store, shift, numParts, false, -1, false, nil, nil); err != nil {
					b.Fatal(err)
				}
				w.release()
				store.Close()
			}
		})
	}

	// 3. radixShapeInt64Pair (COUNT(*) and COUNT(*) + 2 int SUM/AVG).
	pairCountPlan := makeRadixW16Int64PairCountStarPlan()
	pairSum2Plan := makeRadixW16Int64PairSumAvg2Plan(false)
	pk0Clustered := make([]int64, n)
	pk1Clustered := make([]int64, n)
	pk0Unique := make([]int64, n)
	pk1Unique := make([]int64, n)
	v0s := make([]int64, n)
	v1s := make([]int64, n)
	for i := 0; i < n; i++ {
		pk0Clustered[i] = int64(i / 16)
		pk1Clustered[i] = int64((i / 16) * 3)
		pk0Unique[i] = int64(i)
		pk1Unique[i] = int64(i * 3)
		v0s[i] = int64(i & 1023)
		v1s[i] = int64((i * 7) & 1023)
	}
	for _, tc := range []struct {
		name          string
		plan          *radixGroupByPlan
		k0s, k1s      []int64
		disablePreAgg bool
	}{
		{"Int64Pair_CountStar_PreAgg_Clustered", pairCountPlan, pk0Clustered, pk1Clustered, false},
		{"Int64Pair_CountStar_PreAgg_Unique", pairCountPlan, pk0Unique, pk1Unique, false},
		{"Int64Pair_CountStar_Scatter_Clustered", pairCountPlan, pk0Clustered, pk1Clustered, true},
		{"Int64Pair_CountStar_Scatter_Unique", pairCountPlan, pk0Unique, pk1Unique, true},
		{"Int64Pair_SumAvg2_PreAgg_Clustered", pairSum2Plan, pk0Clustered, pk1Clustered, false},
		{"Int64Pair_SumAvg2_PreAgg_Unique", pairSum2Plan, pk0Unique, pk1Unique, false},
		{"Int64Pair_SumAvg2_Scatter_Clustered", pairSum2Plan, pk0Clustered, pk1Clustered, true},
		{"Int64Pair_SumAvg2_Scatter_Unique", pairSum2Plan, pk0Unique, pk1Unique, true},
	} {
		batch := &collections.ProjectedColumnBatch{
			Rows: n,
			Columns: []collections.ProjectedColumnSlice{
				{Kind: collections.ProjectedColumnInt64, Int64s: tc.k0s},
				{Kind: collections.ProjectedColumnInt64, Int64s: tc.k1s},
				{Kind: collections.ProjectedColumnInt64, Int64s: v0s},
				{Kind: collections.ProjectedColumnInt64, Int64s: v1s},
			},
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				store := newRadixSpillStore(numParts, 0, "")
				w := newRadixW16Worker(numParts, nil)
				if tc.disablePreAgg {
					w.localPreAgg = &radixLocalPreAgg{plan: tc.plan, sem: NullSemanticsSQL, disabled: true}
				}
				if err := cp.partitionBatchRadix(ctx, tc.plan, batch, w, store, shift, numParts, false, -1, false, nil, nil); err != nil {
					b.Fatal(err)
				}
				if w.localPreAgg != nil && !w.localPreAgg.disabled {
					if err := w.flushLocalPreAggCrossPart(ctx, store, shift); err != nil {
						b.Fatal(err)
					}
				}
				w.release()
				store.Close()
			}
		})
	}
}
