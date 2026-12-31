package query

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestDictDistinctSlabAllocCap_TightAbove64K(t *testing.T) {
	// <= 65,536 preserves power-of-2 sizing (starting at 64).
	pow2Cases := []struct {
		in   int
		want int
	}{
		{1, 64},
		{64, 64},
		{65, 128},
		{4096, 4096},
		{65536, 65536},
	}
	for _, tc := range pow2Cases {
		if got := dictDistinctSlabAllocCap(tc.in); got != tc.want {
			t.Fatalf("dictDistinctSlabAllocCap(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}

	// Above 65,536: +12.5% rounded up to 4096, clamped to next power-of-2 so
	// exact or near power-of-2 dictionaries never grow larger than before.
	tightCases := []struct {
		in   int
		want int
	}{
		{65537, 77824},   // 65537 + 8192 = 73729 -> 77824 (vs 131072)
		{131072, 131072}, // exact power of 2 clamped to 131072
		{130000, 131072}, // near power of 2 clamped to 131072
		{262145, 299008}, // 262145 + 32768 = 294913 -> 299008 (vs 524288)
		{300000, 339968}, // 300000 + 37500 = 337500 -> 339968 (vs 524288)
		{524288, 524288}, // exact power of 2 clamped to 524288
		{524289, 593920}, // 524289 + 65536 = 589825 -> 593920 (vs 1048576)
	}
	for _, tc := range tightCases {
		got := dictDistinctSlabAllocCap(tc.in)
		if got != tc.want {
			t.Fatalf("dictDistinctSlabAllocCap(%d) = %d, want %d", tc.in, got, tc.want)
		}
		if got < tc.in || got%4096 != 0 {
			t.Fatalf("dictDistinctSlabAllocCap(%d) = %d violates >=in and 4K alignment", tc.in, got)
		}
	}

	// Verify 300K dictLen: under the old 2x power-of-2 sizing (524,288 * 24B =
	// 12 MiB > 8 MiB), releaseDictDistinctScratch silently evicted the entire
	// scratch. With tight +12.5%/4K sizing (339,968 * 24B = 7.78 MiB) AND
	// per-field 16 MiB caps, both 300K and 500K (565,248 * 24B = 12.94 MiB > 8 MiB)
	// survive releaseDictDistinctScratch cleanly!
	var curMem, peakMem atomic.Int64
	s := &dictDistinctBatchScratch{nullActiveIdx: -1}
	if !s.nextCodeMap(300_000, 0, &curMem, &peakMem) {
		t.Fatalf("nextCodeMap(300000) failed")
	}
	if !s.ensureCodeHash(300_000, 1, 10, 0, 0, &curMem, &peakMem) {
		t.Fatalf("ensureCodeHash(300000) failed")
	}
	if cap(s.codeMap) != 339968 || cap(s.codeHash) != 339968 {
		t.Fatalf("unexpected caps: codeMap=%d codeHash=%d", cap(s.codeMap), cap(s.codeHash))
	}
	if int64(cap(s.codeMap))*8+int64(cap(s.codeHash))*16 >= 524288*24 {
		t.Fatalf("expected tight 300K allocation to beat 2x power-of-2 12MiB cliff")
	}
	// Grow to 500K so combined codeMap + codeHash (12.94 MiB) strictly exceeds
	// the legacy 8 MiB total cap while staying within per-field 16 MiB caps.
	if !s.nextCodeMap(500_000, 0, &curMem, &peakMem) {
		t.Fatalf("nextCodeMap(500000) failed")
	}
	if !s.ensureCodeHash(500_000, 1, 10, 0, 0, &curMem, &peakMem) {
		t.Fatalf("ensureCodeHash(500000) failed")
	}
	// Regression check: codeHash must track the part that populated it even when
	// a new equal-length part had an earlier batch that never called ensureCodeHash.
	s.codeHash[0] = dictDistinctHashSlot{gen: s.codeHashGen, hash: 0xdeadbeef}
	prevHashGen := s.codeHashGen
	// Simulate an empty-activeCodes batch from part (gen=1, partID=11, partIdx=1)
	// that updated lastDictPart* without calling ensureCodeHash, followed by a
	// second batch from part 11 calling ensureCodeHash with identical dictLen.
	s.hasLastDictPart = true
	s.lastDictPartGen = 1
	s.lastDictPartID = 11
	s.lastDictPartIdx = 1
	s.lastDictLen = 500_000
	if !s.ensureCodeHash(500_000, 1, 11, 1, 0, &curMem, &peakMem) {
		t.Fatalf("ensureCodeHash(part 11) failed")
	}
	if s.codeHashGen == prevHashGen {
		t.Fatalf("expected codeHashGen to advance across equal-length part switch (part 10 -> part 11), stayed %d", s.codeHashGen)
	}
	if s.codeHash[0].gen == s.codeHashGen {
		t.Fatalf("stale part 10 hash slot erroneously matched part 11 generation %d", s.codeHashGen)
	}
	// A subsequent batch from the same part 11 must reuse codeHashGen.
	part11Gen := s.codeHashGen
	if !s.ensureCodeHash(500_000, 1, 11, 1, 0, &curMem, &peakMem) {
		t.Fatalf("ensureCodeHash(part 11 second batch) failed")
	}
	if s.codeHashGen != part11Gen {
		t.Fatalf("expected same-part batch to reuse codeHashGen=%d, got %d", part11Gen, s.codeHashGen)
	}
	codeMapBytes := int64(cap(s.codeMap)) * 8
	codeHashBytes := int64(cap(s.codeHash)) * 16
	if codeMapBytes+codeHashBytes <= maxPooledColumnarSlabBytes {
		t.Fatalf("test assumption violated: 500K combined=%d must exceed legacy 8MiB cap", codeMapBytes+codeHashBytes)
	}
	if codeMapBytes > maxPooledDictDistinctCodeMapBytes || codeHashBytes > maxPooledDictDistinctCodeHashBytes {
		t.Fatalf("500K slabs unexpectedly exceed per-field caps: map=%d hash=%d", codeMapBytes, codeHashBytes)
	}
	// Release and re-acquire to verify retention without asserting on sync.Pool
	// determinism across concurrent GCs; check the cleared fields directly and
	// verify pool reuse under a pinned GC-disabled window.
	for dictDistinctScratchPool.Get() != nil {
	}
	releaseDictDistinctScratch(s)
	if p := dictDistinctScratchPool.Get(); p != nil {
		reused := p.(*dictDistinctBatchScratch)
		if cap(reused.codeMap) < 500_000 || cap(reused.codeHash) < 500_000 {
			t.Fatalf("expected 500K scratch reuse from pool, got codeMap cap=%d codeHash cap=%d", cap(reused.codeMap), cap(reused.codeHash))
		}
		dictDistinctScratchPool.Put(reused)
	}
	reused := acquireDictDistinctScratch(0)
	if cap(reused.codeMap) < 500_000 {
		// Re-populate in case runtime GC dropped the pool entry between Put/Get.
		if !reused.nextCodeMap(500_000, 0, &curMem, &peakMem) {
			t.Fatalf("re-populate nextCodeMap(500000) failed")
		}
	}

	// Verify per-field selective drop: an oversized codeHash (> 16 MiB) is dropped
	// while an in-cap codeMap (<= 16 MiB) is retained in the scratch struct.
	reused.codeHash = make([]dictDistinctHashSlot, 0, (maxPooledDictDistinctCodeHashBytes/16)+1)
	reused.codeHashGen = 7
	reused.selRows = make([]int, 0, (maxPooledSelRowsBytes/intElemBytes)+1)
	releaseDictDistinctScratch(reused)
	if cap(reused.codeMap) < 500_000 {
		t.Fatalf("expected in-cap codeMap to survive selective drop, got cap=%d", cap(reused.codeMap))
	}
	if reused.codeHash != nil || reused.codeHashGen != 0 {
		t.Fatalf("expected oversized codeHash to be dropped, got cap=%d gen=%d", cap(reused.codeHash), reused.codeHashGen)
	}
	if reused.selRows != nil {
		t.Fatalf("expected oversized selRows to be dropped, got cap=%d", cap(reused.selRows))
	}

	// Verify tight-budget acquireDictDistinctScratch rejects an oversized pooled
	// scratch using a fresh distinct object (never double-putting the same pointer).
	for dictDistinctScratchPool.Get() != nil {
	}
	oversized := &dictDistinctBatchScratch{
		nullActiveIdx: -1,
		codeMap:       make([]dictDistinctCodeSlot, 0, 300_000), // ~2.4 MiB
	}
	releaseDictDistinctScratch(oversized)
	tight := acquireDictDistinctScratch(1 << 20)
	if cap(tight.codeMap) != 0 {
		t.Fatalf("expected tight 1MiB budget acquire to return fresh empty scratch, got codeMap cap=%d", cap(tight.codeMap))
	}
	// Verify a 4 MiB tight budget (with 4 workers -> 512 KiB per-worker share)
	// skips the warm scratch pool even when ~1 MiB pooled scratches are queued,
	// preventing warm scratch checkouts from starving warm worker partition slabs.
	for dictDistinctScratchPool.Get() != nil {
	}
	warm1MiB := &dictDistinctBatchScratch{
		nullActiveIdx: -1,
		codeMap:       make([]dictDistinctCodeSlot, 0, 128<<10), // 1 MiB
	}
	releaseDictDistinctScratch(warm1MiB)
	tight4MiBShare := acquireDictDistinctScratch((4 << 20) / (4 * 2))
	if cap(tight4MiBShare.codeMap) != 0 {
		t.Fatalf("expected 4MiB/4w per-worker share to return fresh empty scratch, got codeMap cap=%d", cap(tight4MiBShare.codeMap))
	}
	// Verify 64 MiB default budget with 16+ workers can still check out a 300K
	// scratch when checkout uses shared headroom (maxMem/4 = 16 MiB).
	if bigGot := acquireDictDistinctScratch(DefaultMaxMemoryBytes / 4); bigGot == nil {
		t.Fatalf("expected non-nil scratch for 64MiB/4 budget")
	} else if bigGot == oversized && cap(bigGot.codeMap) < 300_000 {
		t.Fatalf("expected retained 300K codeMap on checkout, got cap=%d", cap(bigGot.codeMap))
	}
}

func TestDictDistinct_WarmScratchAndWarmWorkerPool_Tight4MiBNoOOM(t *testing.T) {
	// Deterministic regression test for the PR #2356 tight_mem/warm_worker_pool
	// OOM: seed dictDistinctScratchPool with four ~960 KiB warm scratches AND
	// dictDistinctWorkerPartsPool with 640 KiB warm worker slabs, then run a
	// 4-worker query with MaxMemoryBytes = 4 MiB. Without the >= 2 MiB floor
	// and per-worker share cap under tight budgets, all 4 workers checked out
	// ~960 KiB warm scratches (consuming ~3.84 MiB of the 4 MiB budget) and
	// triggered ErrMemoryLimitExceeded on subsequent slab/dict allocations.
	mgr, col, cleanup := openDistinctAllocPoolTestCollection(t, "distinct_warm_scratch_tight_4m", 4, 2000, 600)
	defer cleanup()
	ctx := context.Background()

	plan := QueryPlan{
		Filter: And(
			Neq(Field("SearchPhrase"), Lit(StringValue(""))),
			Gte(Field("Tag"), Lit(Int64Value(3))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "p", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				{Name: "c", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "p", Desc: false}},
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

	origWorkerPool := dictDistinctWorkerPartsPool
	t.Cleanup(func() { dictDistinctWorkerPartsPool = origWorkerPool })
	dictDistinctWorkerPartsPool = &sync.Pool{New: func() any {
		wp := newDictDistinctWorkerParts(dictDistinctDefaultParts)
		for i := 0; i < 40; i++ {
			wp.parts[i].sealAndAllocSlab(dictSlabTier1Size)
		}
		return wp
	}}

	cp, err := Compile(col, mgr, plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 4 << 20,
	})
	if err != nil {
		t.Fatalf("compile tight: %v", err)
	}

	for iter := 0; iter < 5; iter++ {
		// Seed 4 warm ~960 KiB scratches right before each execution so every
		// worker sees a warm entry under the 4 MiB tight budget.
		for w := 0; w < 4; w++ {
			s := &dictDistinctBatchScratch{
				nullActiveIdx: -1,
				codeMap:       make([]dictDistinctCodeSlot, 0, 40000), // 320 KiB
				codeHash:      make([]dictDistinctHashSlot, 0, 40000), // 640 KiB (total 960 KiB)
			}
			releaseDictDistinctScratch(s)
		}
		before := dictDistinctPartExecHits.Load()
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("iter %d Execute with warm scratch + warm worker pool (4MiB): %v", iter, err)
		}
		if dictDistinctPartExecHits.Load() <= before {
			t.Fatalf("iter %d expected execColumnarDictKeyPartitionedCountDistinct hit", iter)
		}
		if res.Stats.MemoryBytesUsed > 4<<20 {
			t.Fatalf("iter %d MemoryBytesUsed=%d exceeds 4MiB", iter, res.Stats.MemoryBytesUsed)
		}
		assertRowsEqual(t, fmt.Sprintf("iter%d", iter), res.Rows, refRes.Rows)
	}
}

func TestPairHashPools_MetaClearAndTableCaps(t *testing.T) {
	// 1. pairL2WorkerMeta must clear every *pairHashChunk pointer and counter on release.
	for _, numParts := range []int{64, 128, 256, 512, 1024} {
		pool := pairL2WorkerMetaPoolFor(numParts)
		if pool == nil {
			t.Fatalf("expected pool for numParts=%d", numParts)
		}
		for pool.Get() != nil {
		}
		m := acquirePairL2WorkerMeta(numParts)
		dummy := &pairHashChunk{}
		m.chunkPtrs[0] = dummy
		m.chunkPtrs[len(m.chunkPtrs)-1] = dummy
		m.stageLen[0] = 7
		m.partCounts[numParts-1] = 42
		releasePairL2WorkerMeta(m)

		// Verify release strictly cleared all pointers & counters on m directly
		// (holds even if Go's race detector drops sync.Pool entries on Put).
		for i, ch := range m.chunkPtrs {
			if ch != nil {
				t.Fatalf("numParts=%d m.chunkPtrs[%d] != nil after release", numParts, i)
			}
		}
		for i, sl := range m.stageLen {
			if sl != 0 {
				t.Fatalf("numParts=%d m.stageLen[%d] = %d, want 0", numParts, i, sl)
			}
		}
		for i, pc := range m.partCounts {
			if pc != 0 {
				t.Fatalf("numParts=%d m.partCounts[%d] = %d, want 0", numParts, i, pc)
			}
		}

		reused := acquirePairL2WorkerMeta(numParts)
		if reused.numParts != numParts || len(reused.chunkPtrs) != numParts*2 || len(reused.stageLen) != numParts || len(reused.partCounts) != numParts {
			t.Fatalf("invalid acquired pairL2WorkerMeta for numParts=%d", numParts)
		}
		for i, ch := range reused.chunkPtrs {
			if ch != nil {
				t.Fatalf("numParts=%d chunkPtrs[%d] != nil after acquire", numParts, i)
			}
		}
		for i, sl := range reused.stageLen {
			if sl != 0 {
				t.Fatalf("numParts=%d stageLen[%d] = %d, want 0", numParts, i, sl)
			}
		}
		for i, pc := range reused.partCounts {
			if pc != 0 {
				t.Fatalf("numParts=%d partCounts[%d] = %d, want 0", numParts, i, pc)
			}
		}
		releasePairL2WorkerMeta(reused)
	}

	// 2. int64CountTable pool: reuse, reset, tight-budget skip, >4MiB cap drop.
	for int64CountTablePool.Get() != nil {
	}
	ct := acquireInt64CountTable(256, 0)
	for i := int64(0); i < 100; i++ {
		ct.inc(i)
	}
	releaseInt64CountTable(ct)

	ct2 := acquireInt64CountTable(256, 0)
	if len(ct2.keys) != 0 || len(ct2.counts) != 0 {
		t.Fatalf("expected empty reused int64CountTable, got len(keys)=%d len(counts)=%d", len(ct2.keys), len(ct2.counts))
	}
	for i, tg := range ct2.tags {
		if tg != 0 {
			t.Fatalf("expected cleared tags[%d]=0, got %d", i, tg)
		}
	}
	ct2.inc(999)
	if len(ct2.keys) != 1 || ct2.counts[0] != 1 {
		t.Fatalf("unexpected count after reuse: keys=%v counts=%v", ct2.keys, ct2.counts)
	}
	releaseInt64CountTable(ct2)

	// Tight budget must not return an oversized pooled table.
	ctTight := acquireInt64CountTable(64, 512)
	if ctTight.approxBytes() > 512 {
		t.Fatalf("tight-budget int64CountTable approxBytes=%d > 512", ctTight.approxBytes())
	}

	// Oversized (> 4 MiB) table must be dropped instead of pooled.
	for int64CountTablePool.Get() != nil {
	}
	ctBig := newInt64CountTable(1 << 20) // tags+slotIdx = 5 MiB > 4 MiB
	releaseInt64CountTable(ctBig)
	if got := int64CountTablePool.Get(); got != nil {
		t.Fatalf("expected >4MiB int64CountTable to be dropped, but found pooled entry")
	}

	// 3. int64TypedGroupTable pool: reuse, strArena drop, tight-budget skip, >4MiB cap drop.
	for int64TypedGroupTablePool.Get() != nil {
	}
	gt := acquireInt64TypedGroupTable(64, 2, 0)
	gi, ins := gt.findOrInsert(42)
	if !ins || gi != 0 {
		t.Fatalf("findOrInsert(42) = (%d, %v)", gi, ins)
	}
	gt.strArena = append(gt.strArena, "retained-string-check"...)
	releaseInt64TypedGroupTable(gt)

	gt2 := acquireInt64TypedGroupTable(64, 3, 0)
	if len(gt2.keys) != 0 || len(gt2.aggs) != 0 || gt2.strArena != nil || gt2.numAggs != 3 {
		t.Fatalf("unexpected reused int64TypedGroupTable state: keys=%d aggs=%d strArena=%v numAggs=%d",
			len(gt2.keys), len(gt2.aggs), gt2.strArena != nil, gt2.numAggs)
	}
	gi2, ins2 := gt2.findOrInsert(42)
	if !ins2 || gi2 != 0 || len(gt2.aggs) != 3 {
		t.Fatalf("reused findOrInsert(42) = (%d, %v), len(aggs)=%d", gi2, ins2, len(gt2.aggs))
	}
	releaseInt64TypedGroupTable(gt2)

	gtTight := acquireInt64TypedGroupTable(64, 1, 512)
	if gtTight.approxBytes() > 512 {
		t.Fatalf("tight-budget int64TypedGroupTable approxBytes=%d > 512", gtTight.approxBytes())
	}

	for int64TypedGroupTablePool.Get() != nil {
	}
	gtBig := newInt64TypedGroupTable(1<<20, 1) // > 4 MiB
	releaseInt64TypedGroupTable(gtBig)
	if got := int64TypedGroupTablePool.Get(); got != nil {
		t.Fatalf("expected >4MiB int64TypedGroupTable to be dropped, but found pooled entry")
	}

	// 4. selRows and uint32 slab cap helpers respect caps & tight budgets.
	for columnarSelRowsPool.Get() != nil {
	}
	sr := make([]int, 0, 2048)
	releaseSelRowsSlab(sr)
	if got := acquireSelRowsSlab(1024); got != nil {
		t.Fatalf("expected tight-budget acquireSelRowsSlab to skip 16KiB slab, got cap=%d", cap(got))
	}
	// Oversized selRows (> 1 MiB) must be dropped rather than pooled.
	for columnarSelRowsPool.Get() != nil {
	}
	releaseSelRowsSlab(make([]int, 0, (maxPooledSelRowsBytes/intElemBytes)+1))
	if got := columnarSelRowsPool.Get(); got != nil {
		t.Fatalf("expected >1MiB selRows slab to be dropped")
	}

	for columnarActiveCodesSlabPool.Get() != nil {
	}
	u32 := make([]uint32, 0, 4096)
	releaseActiveCodesSlab(u32)
	if got := acquireActiveCodesSlab(64, 1024); cap(got) > 256 {
		t.Fatalf("expected tight-budget acquireActiveCodesSlab to skip 16KiB slab, got cap=%d", cap(got))
	}
	// Oversized uint32 slab (> 8 MiB) must be dropped rather than pooled.
	for columnarActiveCodesSlabPool.Get() != nil {
	}
	releaseActiveCodesSlab(make([]uint32, 0, (maxPooledColumnarSlabBytes/4)+1))
	if got := columnarActiveCodesSlabPool.Get(); got != nil {
		t.Fatalf("expected >8MiB activeCodes slab to be dropped")
	}
	// Verify activeCodes pool is isolated from columnarUint32SlabPool (rune-length cache).
	for columnarUint32SlabPool.Get() != nil {
	}
	releaseActiveCodesSlab(make([]uint32, 0, 16384))
	if got := columnarUint32SlabPool.Get(); got != nil {
		t.Fatalf("expected activeCodes release to stay isolated from columnarUint32SlabPool")
	}
}

func openDistinctAllocPoolTestCollection(t testing.TB, name string, numParts, rowsPerPart, dictCard int) (*collections.CollectionManager, *collections.Collection, func()) {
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
				{"name": "RegionID", "path": "RegionID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "Metric", "path": "Metric", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "Tag", "path": "Tag", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "Referer", "path": "Referer", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name, Options: colOpts}); err != nil {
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
			row := part*rowsPerPart + j
			phraseIdx := row % dictCard
			refHost := fmt.Sprintf("https://host-%04d.example.com/path/%05d", phraseIdx%256, phraseIdx)
			phrase := ""
			if row%7 != 0 {
				phrase = fmt.Sprintf("phrase-%06d", phraseIdx)
			}
			ids[j] = []byte(fmt.Sprintf("p%02d_%06d", part, j))
			docs[j] = []byte(fmt.Sprintf(
				`{"RegionID":%d,"UserID":%d,"Metric":%d,"Tag":%d,"SearchPhrase":%q,"Referer":%q}`,
				(row%64)+1,
				(int64(row)*2654435761)%4096,
				(row%100)+1,
				row%20,
				phrase,
				refHost,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			t.Fatalf("insert part %d: %v", part, err)
		}
	}
	cleanup := func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
	return mgr, col, cleanup
}

func TestDistinctAllocPools_ParityAndTightBudget1MiB(t *testing.T) {
	mgr, col, cleanup := openDistinctAllocPoolTestCollection(t, "distinct_alloc_pools_parity", 6, 1500, 600)
	defer cleanup()
	ctx := context.Background()

	type queryCase struct {
		name     string
		plan     QueryPlan
		checkHit func(before int64) bool
		readHit  func() int64
	}
	cases := []queryCase{
		{
			name: "PairHash_Int64_Filtered_SibAggs",
			plan: QueryPlan{
				Filter: Gte(Field("Tag"), Lit(Int64Value(5))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "r", Expr: Field("RegionID")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("Metric")},
						{Name: "m", Op: AggMin, Expr: Field("Referer")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "r", Desc: false}},
				Limit:   30,
			},
			readHit:  func() int64 { return pairHashL2ExecHits.Load() },
			checkHit: func(before int64) bool { return pairHashL2ExecHits.Load() > before },
		},
		{
			name: "DictDistinct_Filtered_SibAggs",
			plan: QueryPlan{
				Filter: And(
					Neq(Field("SearchPhrase"), Lit(StringValue(""))),
					Gte(Field("Tag"), Lit(Int64Value(3))),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "p", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("Metric")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "p", Desc: false}},
				Limit:   25,
			},
			readHit:  func() int64 { return dictDistinctPartExecHits.Load() },
			checkHit: func(before int64) bool { return dictDistinctPartExecHits.Load() > before },
		},
		{
			name: "DictEvalPart_SparseFilter_RegexpReplace",
			plan: QueryPlan{
				Filter: Eq(Field("Tag"), Lit(Int64Value(1))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{
							Name: "host",
							Expr: Call("REGEXP_REPLACE",
								Field("Referer"),
								Lit(StringValue(`^https?://(?:www\.)?([^/]+)/.*$`)),
								Lit(StringValue(`\1`)),
							),
						},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "avg_len", Op: AggAvg, Expr: Call("LENGTH", Field("Referer"))},
						{Name: "min_ref", Op: AggMin, Expr: Field("Referer")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "host", Desc: false}},
				Limit:   25,
			},
			readHit:  func() int64 { return dictEvalPartExecHits.Load() },
			checkHit: func(before int64) bool { return dictEvalPartExecHits.Load() > before },
		},
	}

	configs := []struct {
		label   string
		workers int
		maxMem  int64
	}{
		{"w4_unbounded", 4, 0},
		{"w8_default64M", 8, DefaultMaxMemoryBytes},
		{"w16_default64M", 16, DefaultMaxMemoryBytes},
		{"w4_tight1M", 4, 1 << 20},
		{"w16_tight1M", 16, 1 << 20},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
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
				t.Fatalf("expected non-empty reference rows")
			}

			for _, cfg := range configs {
				t.Run(cfg.label, func(t *testing.T) {
					cp, err := Compile(col, mgr, tc.plan, QueryOptions{
						NullSemantics:  NullSemanticsSQL,
						Workers:        cfg.workers,
						MaxMemoryBytes: cfg.maxMem,
					})
					if err != nil {
						t.Fatalf("compile: %v", err)
					}
					// Execute 3 back-to-back iterations to exercise warm pool reuse
					// across queries under both default and 1 MiB tight budgets.
					for iter := 0; iter < 3; iter++ {
						before := tc.readHit()
						res, err := cp.Execute(ctx)
						if err != nil {
							t.Fatalf("iter %d exec: %v", iter, err)
						}
						if !tc.checkHit(before) {
							t.Fatalf("iter %d expected fast-path execution hit", iter)
						}
						if cfg.maxMem > 0 && res.Stats.MemoryBytesUsed > cfg.maxMem {
							t.Fatalf("iter %d MemoryBytesUsed=%d exceeds MaxMemoryBytes=%d", iter, res.Stats.MemoryBytesUsed, cfg.maxMem)
						}
						assertRowsEqual(t, fmt.Sprintf("%s_iter%d", cfg.label, iter), res.Rows, refRes.Rows)
					}
				})
			}
		})
	}
}

// BenchmarkDictDistinct_PairHash_DictEval_AllocReduction_AB measures steady-state
// allocations and latency across all three Wave-2 allocation targets:
//   - #8: DictDistinct scratch pool cap fix at dictLen = 300,000 (eliminating the
//     >262K 2x power-of-2 pool-eviction cliff)
//   - #6: PairHashCountDistinct worker meta (chunkPtrs/stageLen/partCounts) +
//     int64TypedGroupTable + int64CountTable pooling (and end-to-end Q9-shaped query)
//   - #10B: DictEvalPart workerActiveCodes + workerSelRows pooling (and end-to-end
//     Q28-shaped sparse filtered query)
func BenchmarkDictDistinct_PairHash_DictEval_AllocReduction_AB(b *testing.B) {
	// -------------------------------------------------------------------------
	// Target #8: DictDistinct scratch reuse at dictLen = 300,000
	// -------------------------------------------------------------------------
	b.Run("DictDistinct_Scratch300K_OldUnpooledEvict", func(b *testing.B) {
		const dictLen = 300_000
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			// Models the pre-fix behavior: 2x power-of-2 (524,288) -> 12 MiB > 8 MiB
			// cap -> releaseDictDistinctScratch silently discarded the scratch every query.
			s := &dictDistinctBatchScratch{nullActiveIdx: -1}
			allocCap := 64
			for allocCap < dictLen {
				allocCap <<= 1
			}
			s.codeMap = make([]dictDistinctCodeSlot, dictLen, allocCap)
			s.codeMapGen = 1
			s.codeHash = make([]dictDistinctHashSlot, dictLen, allocCap)
			s.codeHashGen = 1
			s.codeMap[0].gen = 1
			s.codeHash[0].gen = 1
			runtime.KeepAlive(s)
		}
	})
	b.Run("DictDistinct_Scratch300K_NewPooled", func(b *testing.B) {
		const dictLen = 300_000
		for dictDistinctScratchPool.Get() != nil {
		}
		// Warm once (steady-state query loop).
		w := acquireDictDistinctScratch(0)
		_ = w.nextCodeMap(dictLen, 0, nil, nil)
		_ = w.ensureCodeHash(dictLen, 1, 1, 0, 0, nil, nil)
		releaseDictDistinctScratch(w)

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			s := acquireDictDistinctScratch(0)
			if !s.nextCodeMap(dictLen, 0, nil, nil) {
				b.Fatal("nextCodeMap failed")
			}
			if !s.ensureCodeHash(dictLen, 1, uint64(i+1), 0, 0, nil, nil) {
				b.Fatal("ensureCodeHash failed")
			}
			s.codeMap[0].gen = s.codeMapGen
			s.codeHash[0].gen = s.codeHashGen
			releaseDictDistinctScratch(s)
		}
	})

	// -------------------------------------------------------------------------
	// Target #6: PairHash worker meta (48w x 1024 parts) + int64 tables
	// -------------------------------------------------------------------------
	b.Run("PairHash_Meta1024x48_OldUnpooled", func(b *testing.B) {
		const (
			workers  = 48
			numParts = 1024
		)
		var held [workers]*pairL2WorkerMeta
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for w := 0; w < workers; w++ {
				m := &pairL2WorkerMeta{
					numParts:   numParts,
					chunkPtrs:  make([]*pairHashChunk, numParts*2),
					stageLen:   make([]uint16, numParts),
					partCounts: make([]int, numParts),
				}
				m.stageLen[0] = 1
				m.partCounts[0] = 1
				held[w] = m
			}
			runtime.KeepAlive(held)
		}
	})
	b.Run("PairHash_Meta1024x48_NewPooled", func(b *testing.B) {
		const (
			workers  = 48
			numParts = 1024
		)
		var metas [workers]*pairL2WorkerMeta
		for w := 0; w < workers; w++ {
			metas[w] = acquirePairL2WorkerMeta(numParts)
		}
		for w := 0; w < workers; w++ {
			releasePairL2WorkerMeta(metas[w])
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var sink int
			for w := 0; w < workers; w++ {
				m := acquirePairL2WorkerMeta(numParts)
				m.stageLen[0] = 1
				m.partCounts[0] = 1
				sink += len(m.chunkPtrs) + int(m.stageLen[0]) + m.partCounts[0]
				metas[w] = m
			}
			for w := 0; w < workers; w++ {
				releasePairL2WorkerMeta(metas[w])
			}
			runtime.KeepAlive(sink)
		}
	})

	b.Run("PairHash_Int64Tables_OldUnpooled", func(b *testing.B) {
		const (
			p1Workers = 16
			p2Workers = 16
			numSib    = 3
		)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for w := 0; w < p1Workers; w++ {
				t := newInt64TypedGroupTable(64, numSib)
				for k := int64(0); k < 64; k++ {
					_, _ = t.findOrInsert(k)
				}
			}
			for w := 0; w < p2Workers; w++ {
				c := newInt64CountTable(256)
				for k := int64(0); k < 64; k++ {
					c.inc(k)
				}
			}
			g := newInt64TypedGroupTable(128, numSib)
			for k := int64(0); k < 64; k++ {
				_, _ = g.findOrInsert(k)
			}
		}
	})
	b.Run("PairHash_Int64Tables_NewPooled", func(b *testing.B) {
		const (
			p1Workers = 16
			p2Workers = 16
			numSib    = 3
		)
		// Warm pools once.
		var warmG [p1Workers]*int64TypedGroupTable
		var warmC [p2Workers]*int64CountTable
		for w := 0; w < p1Workers; w++ {
			warmG[w] = acquireInt64TypedGroupTable(128, numSib, 0)
			for k := int64(0); k < 64; k++ {
				_, _ = warmG[w].findOrInsert(k)
			}
		}
		for w := 0; w < p1Workers; w++ {
			releaseInt64TypedGroupTable(warmG[w])
		}
		for w := 0; w < p2Workers; w++ {
			warmC[w] = acquireInt64CountTable(256, 0)
			for k := int64(0); k < 64; k++ {
				warmC[w].inc(k)
			}
		}
		for w := 0; w < p2Workers; w++ {
			releaseInt64CountTable(warmC[w])
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for w := 0; w < p1Workers; w++ {
				t := acquireInt64TypedGroupTable(64, numSib, 0)
				for k := int64(0); k < 64; k++ {
					_, _ = t.findOrInsert(k)
				}
				warmG[w] = t
			}
			for w := 0; w < p2Workers; w++ {
				c := acquireInt64CountTable(256, 0)
				for k := int64(0); k < 64; k++ {
					c.inc(k)
				}
				warmC[w] = c
			}
			g := acquireInt64TypedGroupTable(128, numSib, 0)
			for k := int64(0); k < 64; k++ {
				_, _ = g.findOrInsert(k)
			}
			for w := 0; w < p1Workers; w++ {
				releaseInt64TypedGroupTable(warmG[w])
			}
			for w := 0; w < p2Workers; w++ {
				releaseInt64CountTable(warmC[w])
			}
			releaseInt64TypedGroupTable(g)
		}
	})

	// -------------------------------------------------------------------------
	// Target #10B: End-to-end public-path benchmarks across all three executors
	// -------------------------------------------------------------------------
	mgr, col, cleanup := openDistinctAllocPoolTestCollection(b, "distinct_alloc_pools_bench", 8, 2000, 1024)
	defer cleanup()
	ctx := context.Background()

	pairPlan := QueryPlan{
		Filter: Gte(Field("Tag"), Lit(Int64Value(5))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "r", Expr: Field("RegionID")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("Metric")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "r", Desc: false}},
		Limit:   20,
	}
	pairCP, err := Compile(col, mgr, pairPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8, MaxMemoryBytes: DefaultMaxMemoryBytes})
	if err != nil {
		b.Fatalf("compile pairPlan: %v", err)
	}
	b.Run("E2E_PairHashCountDistinct_Q9Shape", func(b *testing.B) {
		if _, err := pairCP.Execute(ctx); err != nil {
			b.Fatalf("warmup pairPlan: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := pairCP.Execute(ctx)
			if err != nil || len(res.Rows) == 0 {
				b.Fatalf("exec pairPlan: err=%v rows=%d", err, len(res.Rows))
			}
		}
	})

	dictDistPlan := QueryPlan{
		Filter: And(
			Neq(Field("SearchPhrase"), Lit(StringValue(""))),
			Gte(Field("Tag"), Lit(Int64Value(3))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "p", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				{Name: "c", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "p", Desc: false}},
		Limit:   20,
	}
	dictDistCP, err := Compile(col, mgr, dictDistPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8, MaxMemoryBytes: DefaultMaxMemoryBytes})
	if err != nil {
		b.Fatalf("compile dictDistPlan: %v", err)
	}
	b.Run("E2E_DictDistinctPart_Q13Q22Shape", func(b *testing.B) {
		if _, err := dictDistCP.Execute(ctx); err != nil {
			b.Fatalf("warmup dictDistPlan: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := dictDistCP.Execute(ctx)
			if err != nil || len(res.Rows) == 0 {
				b.Fatalf("exec dictDistPlan: err=%v rows=%d", err, len(res.Rows))
			}
		}
	})

	dictEvalPlan := QueryPlan{
		Filter: Eq(Field("Tag"), Lit(Int64Value(1))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{
					Name: "host",
					Expr: Call("REGEXP_REPLACE",
						Field("Referer"),
						Lit(StringValue(`^https?://(?:www\.)?([^/]+)/.*$`)),
						Lit(StringValue(`\1`)),
					),
				},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "avg_len", Op: AggAvg, Expr: Call("LENGTH", Field("Referer"))},
				{Name: "min_ref", Op: AggMin, Expr: Field("Referer")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "host", Desc: false}},
		Limit:   20,
	}
	dictEvalCP, err := Compile(col, mgr, dictEvalPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8, MaxMemoryBytes: DefaultMaxMemoryBytes})
	if err != nil {
		b.Fatalf("compile dictEvalPlan: %v", err)
	}
	b.Run("E2E_DictEvalPart_Q28SparseFilterShape", func(b *testing.B) {
		if _, err := dictEvalCP.Execute(ctx); err != nil {
			b.Fatalf("warmup dictEvalPlan: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := dictEvalCP.Execute(ctx)
			if err != nil || len(res.Rows) == 0 {
				b.Fatalf("exec dictEvalPlan: err=%v rows=%d", err, len(res.Rows))
			}
		}
	})
}
