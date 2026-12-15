package query

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"unsafe"

	"github.com/zeebo/xxh3"
	treedb "treedb.dev"
	"treedb.dev/collections"
)

func buildFlatDictColumn(strs []string, codes []int64, immutable, sorted bool, customHashes []uint64) collections.ProjectedColumnSlice {
	offsets := make([]uint32, len(strs)+1)
	total := 0
	for _, s := range strs {
		total += len(s)
	}
	arena := make([]byte, 0, total)
	hashes := make([]uint64, len(strs))
	for i, s := range strs {
		offsets[i] = uint32(len(arena))
		arena = append(arena, s...)
		if customHashes != nil && i < len(customHashes) {
			hashes[i] = customHashes[i]
		} else {
			hashes[i] = xxh3.HashString(s)
		}
	}
	offsets[len(strs)] = uint32(len(arena))
	return collections.ProjectedColumnSlice{
		Kind:          collections.ProjectedColumnString,
		DictArena:     arena,
		DictOffsets:   offsets,
		DictCodes:     codes,
		DictHashes:    hashes,
		DictImmutable: immutable,
		DictSorted:    sorted,
	}
}

func makeRadixW14BPlan(shape radixKeyShape) *radixGroupByPlan {
	switch shape {
	case radixShapeString:
		return &radixGroupByPlan{
			shape:         radixShapeString,
			hasStrKey:     true,
			strKeySlot:    0,
			origKeyRole:   []uint8{radixKeyRoleStr},
			aggs:          []radixAggSpec{{op: AggCountStar, colSlot: -1, inputIdx: -1, valPos: -1, wireBytes: 8}},
			countStarOnly: true,
			dictPreAggStr: true,
			aggNullBase:   1,
			nullMaskBytes: 1,
			packHashMask:  true,
			keyOffset:     8,
			fixedBytes:    20,
			aggWireBytes:  8,
		}
	case radixShapeInt64String:
		return &radixGroupByPlan{
			shape:               radixShapeInt64String,
			numIntKeys:          1,
			hasStrKey:           true,
			intKeys:             [2]radixIntKeySource{{colSlot: 0}},
			strKeySlot:          1,
			origKeyRole:         []uint8{radixKeyRoleInt0, radixKeyRoleStr},
			aggs:                []radixAggSpec{{op: AggCountStar, colSlot: -1, inputIdx: -1, valPos: -1, wireBytes: 8}},
			countStarOnly:       true,
			supportsLocalPreAgg: true,
			preAggBit:           1 << 2,
			aggNullBase:         3,
			nullMaskBytes:       1,
			packHashMask:        true,
			keyOffset:           8,
			fixedBytes:          20,
			preAggFixedBytes:    28,
			aggWireBytes:        8,
		}
	case radixShapeInt64Int64String:
		return &radixGroupByPlan{
			shape:               radixShapeInt64Int64String,
			numIntKeys:          2,
			hasStrKey:           true,
			intKeys:             [2]radixIntKeySource{{colSlot: 0}, {colSlot: 1}},
			strKeySlot:          2,
			origKeyRole:         []uint8{radixKeyRoleInt0, radixKeyRoleInt1, radixKeyRoleStr},
			aggs:                []radixAggSpec{{op: AggCountStar, colSlot: -1, inputIdx: -1, valPos: -1, wireBytes: 8}},
			countStarOnly:       true,
			supportsLocalPreAgg: true,
			preAggBit:           1 << 3,
			aggNullBase:         4,
			nullMaskBytes:       1,
			packHashMask:        true,
			keyOffset:           8,
			fixedBytes:          28,
			preAggFixedBytes:    36,
			aggWireBytes:        8,
		}
	default:
		panic(fmt.Sprintf("unsupported test shape %d", shape))
	}
}

func TestRadixW14B_StructSizesAndPlanGating(t *testing.T) {
	if got := unsafe.Sizeof(radixEntryStr{}); got != radixEntryStrBytes {
		t.Fatalf("sizeof(radixEntryStr)=%d want %d", got, radixEntryStrBytes)
	}
	if got := unsafe.Sizeof(radixEntryI64Str{}); got != radixEntryI64StrBytes {
		t.Fatalf("sizeof(radixEntryI64Str)=%d want %d", got, radixEntryI64StrBytes)
	}
	if got := unsafe.Sizeof(radixEntryI64I64Str{}); got != radixEntryPairStrBytes {
		t.Fatalf("sizeof(radixEntryI64I64Str)=%d want %d", got, radixEntryPairStrBytes)
	}

	for _, shape := range []radixKeyShape{radixShapeString, radixShapeInt64String, radixShapeInt64Int64String} {
		p := makeRadixW14BPlan(shape)
		if !p.supportsDictRef() {
			t.Fatalf("shape %d countStarOnly plan must support dictRef", shape)
		}
		if p.preAggBit&uint64(radixDictRefFlag) != 0 {
			t.Fatalf("shape %d preAggBit=%#x overlaps radixDictRefFlag=%#x", shape, p.preAggBit, radixDictRefFlag)
		}
	}

	// Non-countStarOnly plans (where aggInputs null bits may occupy bit 7) MUST NOT support dictRef.
	nonCountStar := makeRadixW14BPlan(radixShapeInt64Int64String)
	nonCountStar.countStarOnly = false
	nonCountStar.aggInputs = make([]radixAggInput, 4) // bits 4..7 occupied
	if nonCountStar.supportsDictRef() {
		t.Fatalf("non-countStarOnly plan must NOT support dictRef")
	}

	i64Plan := makeRadixW14Int64Plan()
	if i64Plan.supportsDictRef() {
		t.Fatalf("radixShapeInt64 plan must NOT support dictRef")
	}
}

func TestRadixW14B_RegistryConcurrencyAndBudgetCap(t *testing.T) {
	const budget = int64(2048)
	reg := newRadixDictRefRegistry(budget)

	// Build 12 distinct dicts of ~400 bytes each; only a subset can fit inside budget.
	type dictSpec struct {
		arena   []byte
		offsets []uint32
	}
	dicts := make([]dictSpec, 12)
	for i := range dicts {
		strs := make([]string, 8)
		for j := range strs {
			strs[j] = fmt.Sprintf("part_%02d_entry_%02d_%s", i, j, strings.Repeat("x", 24))
		}
		sc := buildFlatDictColumn(strs, nil, true, true, nil)
		dicts[i] = dictSpec{arena: sc.DictArena, offsets: sc.DictOffsets}
	}

	var wg sync.WaitGroup
	ids := make([][]uint32, 8)
	for g := 0; g < 8; g++ {
		ids[g] = make([]uint32, len(dicts))
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < len(dicts); i++ {
				idx := (i + gid) % len(dicts)
				id, ok := reg.register(dicts[idx].arena, dicts[idx].offsets)
				if ok {
					ids[g][idx] = id
				}
			}
		}(g)
	}
	wg.Wait()

	if pinned := reg.pinnedBytes(); pinned > budget {
		t.Fatalf("pinnedBytes=%d exceeds budget=%d", pinned, budget)
	}
	refs := reg.snapshot()
	if len(refs) <= 1 {
		t.Fatalf("expected at least 1 dict registered under budget=%d", budget)
	}
	if len(refs)-1 >= len(dicts) {
		t.Fatalf("expected budget=%d to decline overflow dicts, got %d/%d registered", budget, len(refs)-1, len(dicts))
	}

	// Verify deduplication: every goroutine that received an ID for dict i got the exact same ID.
	for i := range dicts {
		var first uint32
		for g := 0; g < 8; g++ {
			id := ids[g][i]
			if id == 0 {
				continue
			}
			if first == 0 {
				first = id
			} else if first != id {
				t.Fatalf("dict %d got inconsistent refIDs across goroutines: %d vs %d", i, first, id)
			}
		}
	}
}

func TestRadixW14B_ForcedCollisionsEmptyMixedAndL2Repartition(t *testing.T) {
	ctx := context.Background()
	radixDictRefForceDisable.Store(false)
	defer radixDictRefForceDisable.Store(false)

	// Force identical 64-bit string hashes across distinct strings (including colliding with radixEmptyStrHash!)
	// to verify full byte comparison, same-part collisions, cross-part collisions, mixed inline+dictRef
	// merges, unsorted non-zero empty-string codes, NULLs, L2 sub-splitting, and recursive re-partitioning.
	const collisionHashA uint64 = 0x123456789ABCDEF0
	const collisionHashEmpty uint64 = radixEmptyStrHash

	// Part 1: sorted immutable dict (empty string at code 0, colliding strings at codes 1..3)
	p1Strs := []string{"", "alpha", "beta", "gamma"}
	p1Hashes := []uint64{radixEmptyStrHash, collisionHashA, collisionHashA, collisionHashEmpty}

	// Part 2: unsorted immutable dict (empty string at code 2, duplicate "beta" at codes 0 and 3, colliding "delta")
	p2Strs := []string{"beta", "delta", "", "beta", "alpha"}
	p2Hashes := []uint64{collisionHashA, collisionHashA, radixEmptyStrHash, collisionHashA, collisionHashA}

	// Part 3: uncached (!DictImmutable) inline dict containing overlapping + colliding strings + empty string
	p3Strs := []string{"", "alpha", "gamma", "epsilon"}
	p3Hashes := []uint64{radixEmptyStrHash, collisionHashA, collisionHashEmpty, collisionHashA}

	type testCase struct {
		name  string
		shape radixKeyShape
	}
	cases := []testCase{
		{"dictPreAggStr", radixShapeString},
		{"Int64String", radixShapeInt64String},
		{"Int64Int64String", radixShapeInt64Int64String},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := makeRadixW14BPlan(tc.shape)
			cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
			const numParts = 8
			const shift = 61

			// Build 3 batches: Part 1 (immutable sorted), Part 2 (immutable unsorted), Part 3 (inline uncached).
			makeBatch := func(strs []string, hashes []uint64, imm, sorted bool, rowOffset int) (*collections.ProjectedColumnBatch, [][4]any) {
				const nRows = 120
				codes := make([]int64, nRows)
				k0s := make([]int64, nRows)
				k1s := make([]int64, nRows)
				expected := make([][4]any, nRows)
				for r := 0; r < nRows; r++ {
					k0 := int64((r + rowOffset) % 5)
					k1 := int64((r + rowOffset) % 3)
					k0s[r] = k0
					k1s[r] = k1
					if r%17 == 0 {
						codes[r] = -1 // NULL string
						expected[r] = [4]any{k0, k1, nil, true}
					} else {
						c := (r + rowOffset) % len(strs)
						codes[r] = int64(c)
						expected[r] = [4]any{k0, k1, strs[c], false}
					}
				}
				sc := buildFlatDictColumn(strs, codes, imm, sorted, hashes)
				var cols []collections.ProjectedColumnSlice
				switch tc.shape {
				case radixShapeString:
					cols = []collections.ProjectedColumnSlice{sc}
				case radixShapeInt64String:
					cols = []collections.ProjectedColumnSlice{
						{Kind: collections.ProjectedColumnInt64, Int64s: k0s},
						sc,
					}
				case radixShapeInt64Int64String:
					cols = []collections.ProjectedColumnSlice{
						{Kind: collections.ProjectedColumnInt64, Int64s: k0s},
						{Kind: collections.ProjectedColumnInt64, Int64s: k1s},
						sc,
					}
				}
				return &collections.ProjectedColumnBatch{Rows: nRows, Columns: cols}, expected
			}

			b1, e1 := makeBatch(p1Strs, p1Hashes, true, true, 0)
			b2, e2 := makeBatch(p2Strs, p2Hashes, true, false, 7)
			b3, e3 := makeBatch(p3Strs, p3Hashes, false, false, 13)

			// Compute exact reference counts.
			want := make(map[string]int64)
			addExp := func(rows [][4]any) {
				for _, r := range rows {
					var key string
					strPart := "<NULL>"
					if !r[3].(bool) {
						strPart = fmt.Sprintf("S:%q", r[2].(string))
					}
					switch tc.shape {
					case radixShapeString:
						key = strPart
					case radixShapeInt64String:
						key = fmt.Sprintf("%d|%s", r[0].(int64), strPart)
					case radixShapeInt64Int64String:
						key = fmt.Sprintf("%d|%d|%s", r[0].(int64), r[1].(int64), strPart)
					}
					want[key]++
				}
			}
			addExp(e1)
			addExp(e2)
			addExp(e3)

			// Run Phase 1 with dictRef enabled into a spill store (also testing small slabs to force multi-chunk).
			reg := newRadixDictRefRegistry(0)
			store := newRadixSpillStore(numParts, 0, "")
			defer store.Close()

			zc := acquireRadixPhase1ZeroCopyBufs(numParts)
			ws := &radixPhase1Worker{
				zcMeta:   zc,
				zeroCopy: true,
				maxSlab:  radixMemSlabTinyBytes,
				bufs:     zc.bufs,
				counts:   zc.counts,
				flushes:  zc.flushes,
				dictReg:  reg,
			}
			defer ws.release()

			for _, b := range []*collections.ProjectedColumnBatch{b1, b2, b3} {
				if err := cp.partitionBatchRadix(ctx, plan, b, ws, store, shift, numParts, false, -1, false, nil, nil); err != nil {
					t.Fatalf("partitionBatchRadix: %v", err)
				}
			}
			if err := ws.flushAll(store); err != nil {
				t.Fatalf("flushAll: %v", err)
			}
			if err := store.SealForRead(); err != nil {
				t.Fatalf("SealForRead: %v", err)
			}
			dictRefs := reg.snapshot()
			if len(dictRefs) != 3 { // sentinel + Part 1 + Part 2 (Part 3 is !DictImmutable)
				t.Fatalf("registered dictRefs=%d want 3 (sentinel + 2 immutable parts)", len(dictRefs))
			}

			extractTableCounts := func(tbl *radixPartTable, dst map[string]int64) {
				row := make([]Value, len(plan.origKeyRole)+1)
				for i := 0; i < tbl.count; i++ {
					if err := tbl.fillTuple(i, row, true, nil); err != nil {
						t.Fatalf("fillTuple(%d): %v", i, err)
					}
					var key string
					fmtStr := func(v Value) string {
						if v.Kind == KindNull {
							return "<NULL>"
						}
						return fmt.Sprintf("S:%q", string(v.Bytes))
					}
					switch tc.shape {
					case radixShapeString:
						key = fmtStr(row[0])
					case radixShapeInt64String:
						key = fmt.Sprintf("%d|%s", row[0].I64, fmtStr(row[1]))
					case radixShapeInt64Int64String:
						key = fmt.Sprintf("%d|%d|%s", row[0].I64, row[1].I64, fmtStr(row[2]))
					}
					cnt := row[len(plan.origKeyRole)].I64
					if prev, dup := dst[key]; dup {
						t.Fatalf("duplicate group key %s emitted across entries/partitions (prev=%d, dup=%d)", key, prev, cnt)
					}
					dst[key] = cnt
				}
			}

			// 1. Direct Phase 2 consumption (both zeroCopy=true and zeroCopy=false simulating spilled chunks).
			for _, useZC := range []bool{true, false} {
				got := make(map[string]int64)
				var scratch []byte
				for p := 0; p < numParts; p++ {
					rc := store.PartitionRowCount(p)
					if rc == 0 {
						continue
					}
					tbl, err := newRadixPartTableWithOpts(plan, 0, rc, store.PartitionTotalBytes(p), 0, NullSemanticsSQL, false, useZC)
					if err != nil {
						t.Fatalf("newRadixPartTableWithOpts: %v", err)
					}
					tbl.dictRefs = dictRefs
					if err := store.ForEachChunk(p, &scratch, func(ch []byte) error {
						return tbl.consumeChunk(ctx, ch)
					}); err != nil {
						t.Fatalf("consumeChunk useZC=%v p=%d: %v", useZC, p, err)
					}
					extractTableCounts(tbl, got)
					releaseRadixPartTable(tbl)
					if tbl.dictRefs != nil {
						t.Fatalf("releaseRadixPartTable must clear dictRefs before pooling")
					}
				}
				if len(got) != len(want) {
					t.Fatalf("useZC=%v: group count=%d want %d\ngot=%v\nwant=%v", useZC, len(got), len(want), got, want)
				}
				for k, wv := range want {
					if got[k] != wv {
						t.Fatalf("useZC=%v: key %s got=%d want=%d", useZC, k, got[k], wv)
					}
				}
			}

			// 2. L2 Sub-Splitter round-trip on every partition.
			{
				gotL2 := make(map[string]int64)
				splitter := acquireRadixL2SubSplitter()
				defer releaseRadixL2SubSplitter(splitter)
				var scratch []byte
				for p := 0; p < numParts; p++ {
					if store.PartitionRowCount(p) == 0 {
						continue
					}
					splitter.prepare(8, 1024)
					if err := store.ForEachChunk(p, &scratch, func(ch []byte) error {
						return splitter.scatterChunk(ctx, plan, ch, 7)
					}); err != nil {
						t.Fatalf("L2 scatterChunk p=%d: %v", p, err)
					}
					for sp := 0; sp < 8; sp++ {
						if splitter.counts[sp] == 0 {
							continue
						}
						tbl, err := newRadixPartTableWithOpts(plan, 0, splitter.counts[sp], int64(len(splitter.bufs[sp])), 0, NullSemanticsSQL, false, true)
						if err != nil {
							t.Fatalf("L2 newRadixPartTable: %v", err)
						}
						tbl.dictRefs = dictRefs
						if err := tbl.consumeChunk(ctx, splitter.bufs[sp]); err != nil {
							t.Fatalf("L2 consumeChunk p=%d sp=%d: %v", p, sp, err)
						}
						extractTableCounts(tbl, gotL2)
						releaseRadixPartTable(tbl)
					}
				}
				if len(gotL2) != len(want) {
					t.Fatalf("L2 group count=%d want %d", len(gotL2), len(want))
				}
				for k, wv := range want {
					if gotL2[k] != wv {
						t.Fatalf("L2 key %s got=%d want=%d", k, gotL2[k], wv)
					}
				}
			}

			// 3. Recursive re-partitioning with fresh seed != 0 and bucket growth.
			{
				gotRepart := make(map[string]int64)
				nextSeed := radixNextSeed(0, 0)
				subStore := newRadixSpillStore(8, 0, "")
				defer subStore.Close()
				subBufs := make([][]byte, 8)
				subCounts := make([]int64, 8)
				var scratch []byte
				for p := 0; p < numParts; p++ {
					if store.PartitionRowCount(p) == 0 {
						continue
					}
					if err := store.ForEachChunk(p, &scratch, func(ch []byte) error {
						return repartitionRadixChunkWithDictRefs(ctx, plan, ch, nextSeed, 61, subBufs, subCounts, 128, subStore, dictRefs)
					}); err != nil {
						t.Fatalf("repartitionRadixChunkWithDictRefs p=%d: %v", p, err)
					}
				}
				for sp := 0; sp < 8; sp++ {
					if len(subBufs[sp]) > 0 {
						if err := subStore.AppendChunk(sp, subBufs[sp], subCounts[sp]); err != nil {
							t.Fatalf("subStore AppendChunk: %v", err)
						}
					}
				}
				if err := subStore.SealForRead(); err != nil {
					t.Fatalf("subStore SealForRead: %v", err)
				}
				for sp := 0; sp < 8; sp++ {
					rc := subStore.PartitionRowCount(sp)
					if rc == 0 {
						continue
					}
					// Force tiny initial buckets (estRows=1) so growBuckets() exercises dict-ref rehashing under seed != 0!
					tbl, err := newRadixPartTableWithOpts(plan, nextSeed, 1, 0, 0, NullSemanticsSQL, false, false)
					if err != nil {
						t.Fatalf("repart newRadixPartTable: %v", err)
					}
					tbl.dictRefs = dictRefs
					if err := subStore.ForEachChunk(sp, &scratch, func(ch []byte) error {
						return tbl.consumeChunk(ctx, ch)
					}); err != nil {
						t.Fatalf("repart consumeChunk sp=%d: %v", sp, err)
					}
					extractTableCounts(tbl, gotRepart)
					releaseRadixPartTable(tbl)
				}
				if len(gotRepart) != len(want) {
					t.Fatalf("repart group count=%d want %d", len(gotRepart), len(want))
				}
				for k, wv := range want {
					if gotRepart[k] != wv {
						t.Fatalf("repart key %s got=%d want=%d", k, gotRepart[k], wv)
					}
				}
			}
		})
	}
}

func TestRadixW14B_ZeroStrArenaCopyOnPureDictRef(t *testing.T) {
	ctx := context.Background()
	radixDictRefForceDisable.Store(false)
	defer radixDictRefForceDisable.Store(false)

	strs := make([]string, 256)
	strs[0] = ""
	for i := 1; i < len(strs); i++ {
		strs[i] = fmt.Sprintf("https://example.org/path/%04d/%s", i, strings.Repeat("a", 96))
	}
	const nRows = 4096
	k0s := make([]int64, nRows)
	k1s := make([]int64, nRows)
	codes := make([]int64, nRows)
	for r := 0; r < nRows; r++ {
		k0s[r] = int64(r % 128)
		k1s[r] = int64(r % 60)
		if r%5 != 0 {
			codes[r] = 0 // 80% empty string
		} else {
			codes[r] = int64(1 + (r % (len(strs) - 1)))
		}
	}

	for _, shape := range []radixKeyShape{radixShapeString, radixShapeInt64String, radixShapeInt64Int64String} {
		t.Run(fmt.Sprintf("shape=%d", shape), func(t *testing.T) {
			plan := makeRadixW14BPlan(shape)
			cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
			sc := buildFlatDictColumn(strs, codes, true, true, nil)
			var cols []collections.ProjectedColumnSlice
			switch shape {
			case radixShapeString:
				cols = []collections.ProjectedColumnSlice{sc}
			case radixShapeInt64String:
				cols = []collections.ProjectedColumnSlice{
					{Kind: collections.ProjectedColumnInt64, Int64s: k0s},
					sc,
				}
			case radixShapeInt64Int64String:
				cols = []collections.ProjectedColumnSlice{
					{Kind: collections.ProjectedColumnInt64, Int64s: k0s},
					{Kind: collections.ProjectedColumnInt64, Int64s: k1s},
					sc,
				}
			}
			batch := &collections.ProjectedColumnBatch{Rows: nRows, Columns: cols}

			reg := newRadixDictRefRegistry(0)
			store := newRadixSpillStore(8, 0, "")
			defer store.Close()
			zc := acquireRadixPhase1ZeroCopyBufs(8)
			ws := &radixPhase1Worker{
				zcMeta:   zc,
				zeroCopy: true,
				maxSlab:  radixMemSlabSmallBytes,
				bufs:     zc.bufs,
				counts:   zc.counts,
				flushes:  zc.flushes,
				dictReg:  reg,
			}
			defer ws.release()

			if err := cp.partitionBatchRadix(ctx, plan, batch, ws, store, 61, 8, false, -1, false, nil, nil); err != nil {
				t.Fatalf("partitionBatchRadix: %v", err)
			}
			if err := ws.flushAll(store); err != nil {
				t.Fatalf("flushAll: %v", err)
			}
			if err := store.SealForRead(); err != nil {
				t.Fatalf("SealForRead: %v", err)
			}
			dictRefs := reg.snapshot()
			if len(dictRefs) != 2 {
				t.Fatalf("expected 1 registered dict, got %d", len(dictRefs)-1)
			}

			// Verify Phase 2 never copies any string bytes into strArena even with zeroCopyChunks=false (spilled mode)!
			var scratch []byte
			totalGroups := 0
			for p := 0; p < 8; p++ {
				rc := store.PartitionRowCount(p)
				if rc == 0 {
					continue
				}
				tbl, err := newRadixPartTableWithOpts(plan, 0, rc, 0, 0, NullSemanticsSQL, false, false)
				if err != nil {
					t.Fatalf("newRadixPartTableWithOpts: %v", err)
				}
				tbl.dictRefs = dictRefs
				if err := store.ForEachChunk(p, &scratch, func(ch []byte) error {
					// Check that chunk records have radixDictRefFlag set.
					if len(ch) >= 8 {
						hdr := binary.LittleEndian.Uint64(ch[:8])
						if byte(hdr>>56)&radixDictRefFlag == 0 {
							return fmt.Errorf("expected radixDictRefFlag in header %#x", hdr)
						}
					}
					return tbl.consumeChunk(ctx, ch)
				}); err != nil {
					t.Fatalf("consumeChunk p=%d: %v", p, err)
				}
				if len(tbl.strArena) != 0 {
					t.Fatalf("p=%d: expected 0 bytes copied into strArena, got %d", p, len(tbl.strArena))
				}
				totalGroups += tbl.count
				releaseRadixPartTable(tbl)
			}
			if totalGroups == 0 {
				t.Fatalf("expected > 0 groups")
			}
		})
	}
}

func buildRadixW14BCollection(tb testing.TB, parts, rowsPerPart int, withNullsAndDeletes bool) (*collections.Collection, *collections.CollectionManager, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	nullableStr := "false"
	if withNullsAndDeletes {
		nullableStr = "true"
	}
	colSpecJSON := fmt.Sprintf(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "NullableUserID", "path": "NullableUserID", "value_type": "int64", "nullable": %s, "owner": "typed_column_part"},
				{"name": "EventTime", "path": "EventTime", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": %s, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": %s, "owner": "typed_column_part"},
				{"name": "AdvEngineID", "path": "AdvEngineID", "value_type": "int32", "nullable": false, "owner": "typed_column_part"},
				{"name": "Tag", "path": "Tag", "value_type": "int64", "nullable": %s, "owner": "typed_column_part"}
			]
		}
	}`, nullableStr, nullableStr, nullableStr, nullableStr)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "w14b_hits",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("w14b_hits")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open collection: %v", err)
	}

	urlPool := make([]string, 300)
	for i := range urlPool {
		urlPool[i] = fmt.Sprintf("https://news.example.com/articles/2026/12/%04d/clickbench-style-long-url-slug-%s", i, strings.Repeat("u", 48))
	}
	phrasePool := make([]string, 160)
	phrasePool[0] = ""
	for i := 1; i < len(phrasePool); i++ {
		phrasePool[i] = fmt.Sprintf("search phrase %03d", i)
	}

	var deleteIDs [][]byte
	docIdx := 0
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			id := []byte(fmt.Sprintf("p%02d_r%06d", p, r))
			ids[r] = id
			uid := int64((docIdx*37 + p*11) % 211)
			minute := (docIdx + p*7) % 60
			et := fmt.Sprintf("2013-07-15 12:%02d:%02d", minute, docIdx%60)
			adv := int32(0)
			if docIdx%4 == 0 {
				adv = int32(1 + (docIdx % 3))
			}

			var phrase string
			if docIdx%5 != 0 {
				phrase = "" // 80% empty string like ClickBench
			} else {
				phrase = phrasePool[1+((docIdx+p*13)%(len(phrasePool)-1))]
			}
			url := urlPool[(docIdx+p*19)%len(urlPool)]
			if docIdx%23 == 0 {
				url = ""
			}

			row := map[string]any{
				"UserID":      uid,
				"EventTime":   et,
				"AdvEngineID": adv,
			}
			if withNullsAndDeletes && docIdx%13 == 0 {
				if (docIdx/13)%2 == 0 {
					row["NullableUserID"] = nil
				}
				// else omit for Missing
			} else {
				row["NullableUserID"] = uid
			}
			if withNullsAndDeletes && docIdx%11 == 0 {
				if (docIdx/11)%2 == 0 {
					row["SearchPhrase"] = nil
				}
			} else {
				row["SearchPhrase"] = phrase
			}
			if withNullsAndDeletes && docIdx%19 == 0 {
				if (docIdx/19)%2 == 0 {
					row["URL"] = nil
				}
			} else {
				row["URL"] = url
			}
			if withNullsAndDeletes && docIdx%9 == 0 {
				row["Tag"] = nil
			} else {
				row["Tag"] = int64(docIdx % 100)
			}
			b, mErr := json.Marshal(row)
			if mErr != nil {
				_ = mgr.Close()
				_ = cleanupDB()
				tb.Fatalf("marshal row: %v", mErr)
			}
			docs[r] = b
			if withNullsAndDeletes && docIdx%29 == 0 {
				deleteIDs = append(deleteIDs, id)
			}
			docIdx++
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
		if _, err := col.FlushColumnarBuffer(); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			tb.Fatalf("FlushColumnarBuffer part %d: %v", p, err)
		}
	}
	for _, id := range deleteIDs {
		if err := col.Delete(id); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			tb.Fatalf("Delete %q: %v", id, err)
		}
	}

	return col, mgr, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func columnBlockCacheEnabledForW14BTest() bool {
	v := strings.TrimSpace(os.Getenv("TREEDB_COLUMN_BLOCK_CACHE_MB"))
	if v == "" {
		return true
	}
	n, err := strconv.Atoi(v)
	return err != nil || n > 0
}

func TestRadixW14B_EndToEndSQLParityAndSpillL2Uncached(t *testing.T) {
	ctx := context.Background()
	radixDictRefForceDisable.Store(false)
	defer radixDictRefForceDisable.Store(false)
	defer radixTestHooks.Store(nil)

	for _, withNulls := range []bool{false, true} {
		t.Run(fmt.Sprintf("nulls=%v", withNulls), func(t *testing.T) {
			col, mgr, cleanup := buildRadixW14BCollection(t, 4, 1500, withNulls)
			defer cleanup()

			queries := []struct {
				name       string
				plan       QueryPlan
				unordered  bool
				wantRef    bool
				wantSpill  bool
				allowNonRx bool
			}{
				{
					name: "Q33_URL_TopK",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
							Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
						},
						OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("URL")}},
						Limit:   15,
					},
					wantRef:   true,
					wantSpill: true,
				},
				{
					name: "Q34_URL_DictFilter_Having",
					plan: QueryPlan{
						Filter: Bin(OpNeq, Field("URL"), Lit(StringValue(""))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
							Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
						},
						Having:  Bin(OpGt, Field("c"), Lit(Int64Value(5))),
						OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("URL")}},
						Limit:   12,
					},
					wantRef:    true,
					wantSpill:  true,
					allowNonRx: withNulls,
				},
				{
					name: "Q33_URL_SparseFilter",
					plan: QueryPlan{
						Filter: Bin(OpEq, Field("AdvEngineID"), Lit(Int64Value(2))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
							Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
						},
						OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("URL")}},
						Limit:   10,
					},
					wantRef: true,
				},
				{
					name: "Q16_UserID_SearchPhrase_TopK",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{
								{Name: "UserID", Expr: Field("UserID")},
								{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
							},
							Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
						},
						OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("UserID")}, {Expr: Field("SearchPhrase")}},
						Limit:   20,
					},
					wantRef:   true,
					wantSpill: true,
				},
				{
					name: "Q16_NullableUserID_SearchPhrase_Having",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{
								{Name: "NullableUserID", Expr: Field("NullableUserID")},
								{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
							},
							Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
						},
						Having:  Bin(OpGte, Field("c"), Lit(Int64Value(3))),
						OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("NullableUserID")}, {Expr: Field("SearchPhrase")}},
						Limit:   20,
					},
					wantRef:   true,
					wantSpill: true,
				},
				{
					name: "Q18_UserID_Minute_SearchPhrase_TopK",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{
								{Name: "UserID", Expr: Field("UserID")},
								{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
								{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
							},
							Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
						},
						OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("UserID")}, {Expr: Field("m")}, {Expr: Field("SearchPhrase")}},
						Limit:   20,
					},
					wantRef:   true,
					wantSpill: true,
				},
				{
					name: "Q17_UnorderedLimit_Int64String",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{
								{Name: "UserID", Expr: Field("UserID")},
								{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
							},
							Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
						},
						Limit: 10,
					},
					unordered: true,
					wantRef:   true,
				},
				{
					name: "GeneralAggs_NoDictRefCollision",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{
								{Name: "UserID", Expr: Field("UserID")},
								{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
							},
							Aggs: []AggSpec{
								{Name: "c", Op: AggCountStar},
								{Name: "s", Op: AggSum, Expr: Field("Tag")},
								{Name: "mn", Op: AggMin, Expr: Field("Tag")},
								{Name: "mx", Op: AggMax, Expr: Field("Tag")},
								{Name: "ca", Op: AggCount, Expr: Field("AdvEngineID")},
							},
						},
						OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("UserID")}, {Expr: Field("SearchPhrase")}},
						Limit:   15,
					},
					wantRef:   false,
					wantSpill: true,
				},
			}

			execPlan := func(plan QueryPlan, maxMem int64) ([]Row, ExecutionStats) {
				opts := QueryOptions{
					NullSemantics:  NullSemanticsSQL,
					Workers:        2,
					MaxMemoryBytes: maxMem,
				}
				cp, err := Compile(col, mgr, plan, opts)
				if err != nil {
					t.Fatalf("Compile(maxMem=%d): %v", maxMem, err)
				}
				res, err := cp.Execute(ctx)
				if err != nil {
					t.Fatalf("Execute(maxMem=%d): %v", maxMem, err)
				}
				return res.Rows, res.Stats
			}

			canonicalizeRows := func(rows []Row) string {
				var sb strings.Builder
				for _, r := range rows {
					for i, v := range r.Values {
						if i > 0 {
							sb.WriteByte('|')
						}
						if v.Kind == KindNull {
							sb.WriteString("<NULL>")
						} else {
							sb.WriteString(fmt.Sprintf("%v:%q:%d:%.4f", v.Kind, string(v.Bytes), v.I64, v.F64))
						}
					}
					sb.WriteByte('\n')
				}
				return sb.String()
			}

			cacheOn := columnBlockCacheEnabledForW14BTest()

			for _, q := range queries {
				t.Run(q.name, func(t *testing.T) {
					// Reference execution with radix disabled.
					radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
					refRows, _ := execPlan(q.plan, 0)
					radixTestHooks.Store(nil)
					refCanon := canonicalizeRows(refRows)

					// 1. Default dictRef enabled.
					var tel radixExecTelemetry
					radixTestHooks.Store(&radixSpillTestHooks{
						forcePartitions: 8,
						onComplete:      func(s radixExecTelemetry) { tel = s },
					})
					radixDictRefLastPassRefs.Store(-1)
					gotRows, _ := execPlan(q.plan, 0)
					radixTestHooks.Store(nil)
					if !tel.usedRadix && !q.allowNonRx {
						t.Fatalf("expected radix executor for %s", q.name)
					}
					if tel.usedRadix && q.wantRef && cacheOn && !withNulls && !q.unordered {
						if gotRefs := radixDictRefLastPassRefs.Load(); gotRefs <= 0 {
							t.Fatalf("expected dictRefs > 0 for %s with block cache enabled, got %d", q.name, gotRefs)
						}
					}
					if q.unordered {
						if len(gotRows) != len(refRows) {
							t.Fatalf("unordered LIMIT len=%d want %d", len(gotRows), len(refRows))
						}
					} else if gotCanon := canonicalizeRows(gotRows); gotCanon != refCanon {
						t.Fatalf("default dictRef mismatch:\ngot:\n%s\nwant:\n%s", gotCanon, refCanon)
					}

					// 2. Forced L2 sub-split (K=8) with dictRef enabled.
					if !q.unordered && tel.usedRadix {
						var l2Tel radixExecTelemetry
						radixTestHooks.Store(&radixSpillTestHooks{
							forcePartitions: 4,
							forceL2SubParts: 8,
							onComplete:      func(s radixExecTelemetry) { l2Tel = s },
						})
						l2Rows, _ := execPlan(q.plan, 0)
						radixTestHooks.Store(nil)
						if l2Tel.l2SubSplits == 0 {
							t.Fatalf("expected L2 sub-splits > 0 for %s", q.name)
						}
						if gotCanon := canonicalizeRows(l2Rows); gotCanon != refCanon {
							t.Fatalf("L2 dictRef mismatch:\ngot:\n%s\nwant:\n%s", gotCanon, refCanon)
						}
					}

					// 3. Tight MaxMemoryBytes triggering disk spill, dict pin budget cap, and recursive re-partitioning.
					if !q.unordered && tel.usedRadix {
						const tightBudget = int64(96 << 10) // 96 KiB
						var spillTel radixExecTelemetry
						radixTestHooks.Store(&radixSpillTestHooks{
							forcePartitions: 4,
							onComplete:      func(s radixExecTelemetry) { spillTel = s },
						})
						radixDictRefLastPassRefs.Store(-1)
						radixDictRefLastPassPinnedBytes.Store(0)
						spillRows, _ := execPlan(q.plan, tightBudget)
						radixTestHooks.Store(nil)
						if pinned := radixDictRefLastPassPinnedBytes.Load(); pinned > tightBudget/4 {
							t.Fatalf("pinnedDictBytes=%d exceeded maxMem/4=%d", pinned, tightBudget/4)
						}
						if q.wantSpill && spillTel.spillCount == 0 && spillTel.recursiveSplits == 0 {
							t.Fatalf("expected tight budget (%d B) to trigger spill or recursive split (tel=%+v)", tightBudget, spillTel)
						}
						if gotCanon := canonicalizeRows(spillRows); gotCanon != refCanon {
							t.Fatalf("tight-budget spill/repart dictRef mismatch:\ngot:\n%s\nwant:\n%s", gotCanon, refCanon)
						}
					}
				})
			}

			// 3b. Dedicated dict-ref + disk spill verification: pick a budget where
			// immutable dicts fit inside maxMem/4 (so dict-ref records are actively
			// emitted) while tuple volume exceeds store.spillTrigger (forcing dict-ref
			// records to spill to disk and be read back across spill boundaries).
			if !withNulls && cacheOn {
				t.Run("DictRefActiveWithDiskSpill", func(t *testing.T) {
					const spillWithRefsBudget = int64(192 << 10) // 192 KiB -> 48 KiB dict pin cap, 48 KiB spillTrigger
					for _, q := range queries {
						if q.name != "Q16_UserID_SearchPhrase_TopK" && q.name != "Q18_UserID_Minute_SearchPhrase_TopK" {
							continue
						}
						radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
						refRows, _ := execPlan(q.plan, 0)
						radixTestHooks.Store(nil)

						var spillTel radixExecTelemetry
						radixTestHooks.Store(&radixSpillTestHooks{
							forcePartitions: 4,
							onComplete:      func(s radixExecTelemetry) { spillTel = s },
						})
						radixDictRefLastPassRefs.Store(-1)
						radixDictRefLastPassPinnedBytes.Store(0)
						gotRows, _ := execPlan(q.plan, spillWithRefsBudget)
						radixTestHooks.Store(nil)

						gotRefs := radixDictRefLastPassRefs.Load()
						gotPinned := radixDictRefLastPassPinnedBytes.Load()
						if gotRefs <= 0 {
							t.Fatalf("%s: expected dict-ref records emitted (refs > 0) under budget=%d, got %d", q.name, spillWithRefsBudget, gotRefs)
						}
						if gotPinned > spillWithRefsBudget/4 {
							t.Fatalf("%s: pinnedDictBytes=%d exceeded maxMem/4=%d", q.name, gotPinned, spillWithRefsBudget/4)
						}
						if spillTel.spillCount == 0 {
							t.Fatalf("%s: expected disk spillCount > 0 with active dict-refs (tel=%+v)", q.name, spillTel)
						}
						if canonicalizeRows(gotRows) != canonicalizeRows(refRows) {
							t.Fatalf("%s: dict-ref + disk spill parity mismatch", q.name)
						}
					}
				})
			}

			// 4. Disabled dictRef toggle parity (simulates uncached inline emission end-to-end).
			t.Run("ForceDisableInlineParity", func(t *testing.T) {
				radixDictRefForceDisable.Store(true)
				defer radixDictRefForceDisable.Store(false)
				for _, q := range queries {
					if q.unordered || !q.wantRef || q.allowNonRx {
						continue
					}
					radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
					refRows, _ := execPlan(q.plan, 0)
					radixTestHooks.Store(nil)

					radixDictRefLastPassRefs.Store(-1)
					gotRows, _ := execPlan(q.plan, 0)
					if gotRefs := radixDictRefLastPassRefs.Load(); gotRefs != 0 {
						t.Fatalf("expected 0 dictRefs when force-disabled, got %d for %s", gotRefs, q.name)
					}
					if canonicalizeRows(gotRows) != canonicalizeRows(refRows) {
						t.Fatalf("inline parity mismatch for %s", q.name)
					}
				}
			})
		})
	}
}

func TestRadixW14B_UncachedBlockCacheZeroSubprocess(t *testing.T) {
	if os.Getenv("W14B_UNCACHED_SUBPROC") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestRadixW14B_UncachedBlockCacheZeroSubprocess$", "-test.v")
		cmd.Env = append(os.Environ(), "TREEDB_COLUMN_BLOCK_CACHE_MB=0", "W14B_UNCACHED_SUBPROC=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("uncached subprocess failed: %v\n%s", err, string(out))
		}
		return
	}

	ctx := context.Background()
	radixDictRefForceDisable.Store(false)
	defer radixTestHooks.Store(nil)

	col, mgr, cleanup := buildRadixW14BCollection(t, 3, 800, true)
	defer cleanup()

	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "Q33",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("URL")}},
				Limit:   10,
			},
		},
		{
			name: "Q16",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("UserID")}, {Expr: Field("SearchPhrase")}},
				Limit:   10,
			},
		},
		{
			name: "Q18",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("UserID")}, {Expr: Field("m")}, {Expr: Field("SearchPhrase")}},
				Limit:   10,
			},
		},
	}

	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}
	for _, tc := range plans {
		radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
		cpRef, err := Compile(col, mgr, tc.plan, opts)
		if err != nil {
			t.Fatalf("Compile ref %s: %v", tc.name, err)
		}
		refRes, err := cpRef.Execute(ctx)
		radixTestHooks.Store(nil)
		if err != nil {
			t.Fatalf("Execute ref %s: %v", tc.name, err)
		}

		cpGot, err := Compile(col, mgr, tc.plan, opts)
		if err != nil {
			t.Fatalf("Compile got %s: %v", tc.name, err)
		}
		radixDictRefLastPassRefs.Store(-1)
		gotRes, err := cpGot.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute got %s: %v", tc.name, err)
		}
		if gotRefs := radixDictRefLastPassRefs.Load(); gotRefs != 0 {
			t.Fatalf("expected 0 dictRefs under TREEDB_COLUMN_BLOCK_CACHE_MB=0, got %d for %s", gotRefs, tc.name)
		}
		if len(gotRes.Rows) != len(refRes.Rows) {
			t.Fatalf("%s row count mismatch under TREEDB_COLUMN_BLOCK_CACHE_MB=0: got %d want %d", tc.name, len(gotRes.Rows), len(refRes.Rows))
		}
		for i := range refRes.Rows {
			if fmt.Sprintf("%v", gotRes.Rows[i].Values) != fmt.Sprintf("%v", refRes.Rows[i].Values) {
				t.Fatalf("%s row %d mismatch under TREEDB_COLUMN_BLOCK_CACHE_MB=0:\ngot=%v\nwant=%v", tc.name, i, gotRes.Rows[i].Values, refRes.Rows[i].Values)
			}
		}
	}
}

func BenchmarkRadixW14B_DictRef_AB(b *testing.B) {
	ctx := context.Background()
	col, mgr, cleanup := buildRadixW14BCollection(b, 8, 8192, false)
	defer cleanup()

	benchQueries := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "Q33_dictPreAggStr",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("URL")}},
				Limit:   10,
			},
		},
		{
			name: "Q16_Int64String",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("UserID")}, {Expr: Field("SearchPhrase")}},
				Limit:   10,
			},
		},
		{
			name: "Q18_Int64Int64String",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("UserID")}, {Expr: Field("m")}, {Expr: Field("SearchPhrase")}},
				Limit:   10,
			},
		},
	}

	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
	compiled := make([]*CompiledPlan, len(benchQueries))
	for i, q := range benchQueries {
		cp, err := Compile(col, mgr, q.plan, opts)
		if err != nil {
			b.Fatalf("Compile(%s): %v", q.name, err)
		}
		compiled[i] = cp
		// Warm block cache & DictHashes once before timing.
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatalf("warmup Execute(%s): %v", q.name, err)
		}
	}

	modes := []struct {
		name    string
		disable bool
	}{
		{"Before_Inline", true},
		{"After_DictRef", false},
	}

	for qi, q := range benchQueries {
		cp := compiled[qi]
		b.Run(q.name, func(b *testing.B) {
			for _, m := range modes {
				b.Run(m.name, func(b *testing.B) {
					radixDictRefForceDisable.Store(m.disable)
					defer radixDictRefForceDisable.Store(false)

					// Verify dict-ref activation before timing loop.
					radixDictRefLastPassRefs.Store(-1)
					if _, err := cp.Execute(ctx); err != nil {
						b.Fatalf("verify Execute: %v", err)
					}
					if !m.disable && columnBlockCacheEnabledForW14BTest() {
						if got := radixDictRefLastPassRefs.Load(); got <= 0 {
							b.Fatalf("%s/%s: expected dictRefs > 0, got %d", q.name, m.name, got)
						}
					}

					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						if _, err := cp.Execute(ctx); err != nil {
							b.Fatalf("Execute: %v", err)
						}
					}
				})
			}
		})
	}
}

// BenchmarkRadixW14B_Phase1And2_Micro_AB benchmarks synthetic ClickBench-scale
// Q33 (long URLs), Q16 (UserID + SearchPhrase), and Q18 (UserID + Minute +
// SearchPhrase) Phase 1 scatter + Phase 2 table aggregation directly, reporting
// ns/op, B/op, allocs/op, and Phase-1 partition bytes/op.
func BenchmarkRadixW14B_Phase1And2_Micro_AB(b *testing.B) {
	ctx := context.Background()
	const (
		numParts    = 64
		shift       = 58
		numBatches  = 4
		rowsPerPart = 65536
	)

	// Build 4 immutable sorted dictionary batches with realistic URL / SearchPhrase distributions.
	urlBatches := make([]*collections.ProjectedColumnBatch, numBatches)
	i64StrBatches := make([]*collections.ProjectedColumnBatch, numBatches)
	i64I64StrBatches := make([]*collections.ProjectedColumnBatch, numBatches)

	for bi := 0; bi < numBatches; bi++ {
		const urlDictN = 8192
		urls := make([]string, urlDictN)
		urls[0] = ""
		for i := 1; i < urlDictN; i++ {
			urls[i] = fmt.Sprintf("https://www.example-clickbench-site.com/category/%02d/item/%06d?utm_source=bench&ref=%s", bi, i, strings.Repeat("x", 40))
		}
		urlCodes := make([]int64, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			urlCodes[r] = int64((r*2654435761 + bi*97) % urlDictN)
		}
		urlCol := buildFlatDictColumn(urls, urlCodes, true, true, nil)
		urlBatches[bi] = &collections.ProjectedColumnBatch{
			Rows:    rowsPerPart,
			Columns: []collections.ProjectedColumnSlice{urlCol},
		}

		const phraseDictN = 4096
		phrases := make([]string, phraseDictN)
		phrases[0] = ""
		for i := 1; i < phraseDictN; i++ {
			phrases[i] = fmt.Sprintf("clickbench query phrase %05d %s", i, strings.Repeat("q", 20))
		}
		k0s := make([]int64, rowsPerPart)
		k1s := make([]int64, rowsPerPart)
		pCodes := make([]int64, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			k0s[r] = int64((r*1315423911 + bi*31) % 32768)
			k1s[r] = int64(r % 60)
			if r%10 < 8 {
				pCodes[r] = 0 // 80% empty string
			} else {
				pCodes[r] = int64(1 + ((r*17 + bi*13) % (phraseDictN - 1)))
			}
		}
		pCol := buildFlatDictColumn(phrases, pCodes, true, true, nil)
		i64StrBatches[bi] = &collections.ProjectedColumnBatch{
			Rows: rowsPerPart,
			Columns: []collections.ProjectedColumnSlice{
				{Kind: collections.ProjectedColumnInt64, Int64s: k0s},
				pCol,
			},
		}
		i64I64StrBatches[bi] = &collections.ProjectedColumnBatch{
			Rows: rowsPerPart,
			Columns: []collections.ProjectedColumnSlice{
				{Kind: collections.ProjectedColumnInt64, Int64s: k0s},
				{Kind: collections.ProjectedColumnInt64, Int64s: k1s},
				pCol,
			},
		}
	}

	shapes := []struct {
		name    string
		shape   radixKeyShape
		batches []*collections.ProjectedColumnBatch
	}{
		{"Q33_dictPreAggStr_URL", radixShapeString, urlBatches},
		{"Q16_Int64String", radixShapeInt64String, i64StrBatches},
		{"Q18_Int64Int64String", radixShapeInt64Int64String, i64I64StrBatches},
	}

	cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
	for _, sc := range shapes {
		plan := makeRadixW14BPlan(sc.shape)
		b.Run(sc.name, func(b *testing.B) {
			for _, mode := range []struct {
				name    string
				disable bool
			}{
				{"Before_Inline", true},
				{"After_DictRef", false},
			} {
				b.Run(mode.name, func(b *testing.B) {
					radixDictRefForceDisable.Store(mode.disable)
					defer radixDictRefForceDisable.Store(false)

					b.ReportAllocs()
					var totalPartBytes int64
					b.ResetTimer()
					for iter := 0; iter < b.N; iter++ {
						reg := newRadixDictRefRegistry(0)
						store := newRadixSpillStore(numParts, 0, "")
						zc := acquireRadixPhase1ZeroCopyBufs(numParts)
						ws := &radixPhase1Worker{
							zcMeta:   zc,
							zeroCopy: true,
							maxSlab:  radixMemSlabBytes,
							bufs:     zc.bufs,
							counts:   zc.counts,
							flushes:  zc.flushes,
							dictReg:  reg,
						}
						for _, batch := range sc.batches {
							if err := cp.partitionBatchRadix(ctx, plan, batch, ws, store, shift, numParts, false, -1, false, nil, nil); err != nil {
								b.Fatalf("partitionBatchRadix: %v", err)
							}
						}
						if err := ws.flushAll(store); err != nil {
							b.Fatalf("flushAll: %v", err)
						}
						ws.release()
						if err := store.SealForRead(); err != nil {
							b.Fatalf("SealForRead: %v", err)
						}
						dictRefs := reg.snapshot()

						var scratch []byte
						var tbl *radixPartTable
						var err error
						for p := 0; p < numParts; p++ {
							rc := store.PartitionRowCount(p)
							if rc == 0 {
								continue
							}
							tb := store.PartitionTotalBytes(p)
							totalPartBytes += tb
							if tbl == nil {
								tbl, err = acquireRadixPartTableWithOpts(plan, 0, rc, tb, 0, NullSemanticsSQL, false, true)
								if err != nil {
									b.Fatalf("acquireRadixPartTableWithOpts: %v", err)
								}
							} else {
								tbl.resetForNextPartitionWithOpts(0, rc, tb, 0, true)
							}
							tbl.dictRefs = dictRefs
							if err := store.ForEachChunk(p, &scratch, func(ch []byte) error {
								return tbl.consumeChunk(ctx, ch)
							}); err != nil {
								b.Fatalf("consumeChunk: %v", err)
							}
							tbl.dictRefs = nil
						}
						releaseRadixPartTable(tbl)
						store.Close()
					}
					b.ReportMetric(float64(totalPartBytes)/float64(b.N), "part-B/op")
				})
			}
		})
	}
}
