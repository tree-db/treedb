package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/zeebo/xxh3"
	treedb "treedb.dev"
	"treedb.dev/collections"
)

func buildTestDictRefPart(vals []string) globalStrDictRefPart {
	offs := make([]uint32, len(vals)+1)
	total := 0
	for _, s := range vals {
		total += len(s)
	}
	arena := make([]byte, 0, total)
	for i, s := range vals {
		offs[i] = uint32(len(arena))
		arena = append(arena, s...)
	}
	offs[len(vals)] = uint32(len(arena))
	return globalStrDictRefPart{arena: arena, offsets: offs}
}

func buildTestDictRefView(parts ...[]string) globalStrDictRefView {
	var blocks globalStrDictRefView
	for i, vals := range parts {
		if i&globalStrDictRefBlockMask == 0 {
			blocks = append(blocks, new(globalStrDictRefBlock))
		}
		blocks[i>>globalStrDictRefBlockShift][i&globalStrDictRefBlockMask] = buildTestDictRefPart(vals)
	}
	return blocks
}

// columnBlockCacheDisabledByEnv mirrors collections/column_block_cache.go's
// numeric parsing semantics for TREEDB_COLUMN_BLOCK_CACHE_MB (e.g. "0" or "00").
func columnBlockCacheDisabledByEnv() bool {
	raw := strings.TrimSpace(os.Getenv("TREEDB_COLUMN_BLOCK_CACHE_MB"))
	if raw == "" {
		return false
	}
	mb, err := strconv.ParseInt(raw, 10, 64)
	return err == nil && mb == 0
}

func appendTestRefRec(dst []byte, h uint64, refID, code uint32) []byte {
	var rec [globalStrDictRefRecSize]byte
	binary.LittleEndian.PutUint64(rec[0:8], h)
	binary.LittleEndian.PutUint64(rec[8:16], (uint64(refID)<<32)|uint64(code))
	return append(dst, rec[:]...)
}

func appendTestInlineRec(dst []byte, h uint64, b []byte) []byte {
	var hdr [12]byte
	binary.LittleEndian.PutUint64(hdr[0:8], h)
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(len(b)))
	dst = append(dst, hdr[:]...)
	return append(dst, b...)
}

func TestW14B_Q05_EmptyStrXXH3HashConstant(t *testing.T) {
	if got := xxh3.Hash(nil); got != emptyStrXXH3Hash {
		t.Fatalf("xxh3.Hash(nil)=0x%x want 0x%x", got, emptyStrXXH3Hash)
	}
	if got := xxh3.Hash([]byte{}); got != emptyStrXXH3Hash {
		t.Fatalf("xxh3.Hash([]byte{})=0x%x want 0x%x", got, emptyStrXXH3Hash)
	}
}

func TestW14B_Q05_DictRefSet_HashCollisionsAndMixedExactness(t *testing.T) {
	// Part 1 (refID=1) and Part 2 (refID=2) share some strings and hold distinct
	// strings of both equal and unequal lengths that we deliberately feed with
	// identical 64-bit hashes (including hash==0 and hash==emptyStrXXH3Hash).
	p1Vals := []string{
		"alpha-1234",          // 0: shared with inline & part 2
		"gamma-1234",          // 1: same len as alpha-1234, different bytes
		"delta-56789",         // 2: same len as beta-56789, different bytes
		"zero-hash-a",         // 3: forced hash 0
		"zero-hash-b",         // 4: forced hash 0 (same len)
		"empty-hash-collider", // 5: non-empty string with h == emptyStrXXH3Hash
		"short",               // 6: len 5
		"x",                   // 7: len 1
	}
	p2Vals := []string{
		"alpha-1234",          // 0: dup of p1[0]
		"gamma-1234",          // 1: dup of p1[1]
		"beta-56789",          // 2: distinct from p1, shared with inline
		"epsilon-00",          // 3: new distinct string colliding on same hash
		"zero-hash-a",         // 4: dup of p1[3] with hash 0
		"zero-hash-c-longer",  // 5: distinct with hash 0, different len
		"empty-hash-collider", // 6: dup of p1[5] with emptyStrXXH3Hash
		"empty-hash-other-99", // 7: distinct with emptyStrXXH3Hash (same len)
	}
	reg := buildTestDictRefView(p1Vals, p2Vals)

	const forcedHash = uint64(0xDEADBEEFCAFEBABE)

	t.Run("PureDictRefSet_HashCollisionsAndSameRefFastHit", func(t *testing.T) {
		var curMem, peakMem atomic.Int64
		set := newGlobalStrDictRefSet(16)
		set.accounted = set.approxBytes()
		curMem.Store(set.accounted)
		peakMem.Store(set.accounted)

		var buf []byte
		recs := 0
		add := func(h uint64, refID, code uint32) {
			buf = appendTestRefRec(buf, h, refID, code)
			recs++
		}
		// All p1 entries + duplicates of same (refID, code) exercising O(1) fast hit.
		add(forcedHash, 1, 0) // alpha-1234
		add(forcedHash, 1, 0) // exact same (refID, code) -> O(1) hit
		add(forcedHash, 1, 1) // gamma-1234 (same len, same hash)
		add(forcedHash, 1, 2) // delta-56789 (diff len, same hash)
		add(0, 1, 3)          // zero-hash-a (hash == 0!)
		add(0, 1, 3)          // exact same (refID, code) with hash == 0
		add(0, 1, 4)          // zero-hash-b (hash == 0, same len)
		add(emptyStrXXH3Hash, 1, 5)
		add(forcedHash, 1, 6) // short
		add(forcedHash, 1, 7) // x

		// Cross-part duplicates and cross-part hash collisions from p2.
		add(forcedHash, 2, 0)       // dup of alpha-1234
		add(forcedHash, 2, 1)       // dup of gamma-1234
		add(forcedHash, 2, 2)       // new: beta-56789
		add(forcedHash, 2, 3)       // new: epsilon-00
		add(0, 2, 4)                // dup of zero-hash-a
		add(0, 2, 5)                // new: zero-hash-c-longer
		add(emptyStrXXH3Hash, 2, 6) // dup of empty-hash-collider
		add(emptyStrXXH3Hash, 2, 7) // new: empty-hash-other-99

		// Also insert 40 extra unique hashes across grow() boundaries.
		extraVals := make([]string, 40)
		for i := range extraVals {
			extraVals[i] = fmt.Sprintf("grow-entry-%03d-пример", i)
		}
		regWithExtra := buildTestDictRefView(p1Vals, p2Vals, extraVals)
		for i, s := range extraVals {
			h := xxh3.Hash([]byte(s))
			add(h, 3, uint32(i))
			add(h, 3, uint32(i)) // duplicate
		}

		if err := set.consumeRefChunk(context.Background(), nil, buf, recs, regWithExtra, 0, &curMem, &peakMem); err != nil {
			t.Fatalf("consumeRefChunk: %v", err)
		}
		// Distinct count: 8 from p1 + 4 new from p2 + 40 from p3 = 52.
		const wantDistinct = 8 + 4 + 40
		if set.count != wantDistinct {
			t.Fatalf("set.count=%d want %d", set.count, wantDistinct)
		}
		if curMem.Load() != set.approxBytes() || peakMem.Load() < curMem.Load() {
			t.Fatalf("accounting mismatch: cur=%d approx=%d peak=%d", curMem.Load(), set.approxBytes(), peakMem.Load())
		}
	})

	t.Run("MixedPhase2Set_InlineAndDictRefCollisions", func(t *testing.T) {
		var curMem, peakMem atomic.Int64
		set := newGlobalStrDistinctPhase2Set(64)
		set.accounted = set.approxBytes()
		curMem.Store(set.accounted)
		peakMem.Store(set.accounted)

		// Step 1: inline chunk containing alpha-1234, beta-56789, inline-only-1 (all with forcedHash),
		// plus zero-hash-a (hash 0) and empty-hash-collider (emptyStrXXH3Hash).
		var inlineBuf []byte
		inlineRecs := 0
		addInline := func(h uint64, s string) {
			inlineBuf = appendTestInlineRec(inlineBuf, h, []byte(s))
			inlineRecs++
		}
		addInline(forcedHash, "alpha-1234")
		addInline(forcedHash, "beta-56789")
		addInline(forcedHash, "inline-only-1")
		addInline(0, "zero-hash-a")
		addInline(emptyStrXXH3Hash, "empty-hash-collider")

		set.zeroCopyChunks = append(set.zeroCopyChunks, inlineBuf)
		if err := set.consumeChunkZeroCopy(context.Background(), nil, 0, inlineBuf, inlineRecs, 0, &curMem, &peakMem); err != nil {
			t.Fatalf("consumeChunkZeroCopy: %v", err)
		}
		if len(set.entries) != 5 {
			t.Fatalf("after inline: len(entries)=%d want 5", len(set.entries))
		}

		// Step 2: dict-ref chunk mixing duplicates of inline entries, duplicates
		// across dict-ref parts, same-(ref,code) fast hits, and distinct collisions.
		var refBuf []byte
		refRecs := 0
		addRef := func(h uint64, refID, code uint32) {
			refBuf = appendTestRefRec(refBuf, h, refID, code)
			refRecs++
		}
		addRef(forcedHash, 1, 0)       // dup of inline alpha-1234
		addRef(forcedHash, 1, 1)       // new: gamma-1234
		addRef(forcedHash, 1, 1)       // same (ref,code) fast hit
		addRef(forcedHash, 1, 2)       // new: delta-56789
		addRef(0, 1, 3)                // dup of inline zero-hash-a
		addRef(0, 1, 4)                // new: zero-hash-b
		addRef(emptyStrXXH3Hash, 1, 5) // dup of inline empty-hash-collider
		addRef(forcedHash, 2, 0)       // dup of inline alpha-1234
		addRef(forcedHash, 2, 1)       // dup of dict-ref p1 gamma-1234
		addRef(forcedHash, 2, 2)       // dup of inline beta-56789
		addRef(forcedHash, 2, 3)       // new: epsilon-00
		addRef(0, 2, 5)                // new: zero-hash-c-longer
		addRef(emptyStrXXH3Hash, 2, 7) // new: empty-hash-other-99

		if err := set.consumeRefChunkMixed(context.Background(), nil, refBuf, refRecs, reg, 0, &curMem, &peakMem); err != nil {
			t.Fatalf("consumeRefChunkMixed: %v", err)
		}
		// 5 inline + 6 new dict-ref (gamma-1234, delta-56789, zero-hash-b, epsilon-00, zero-hash-c-longer, empty-hash-other-99) = 11.
		if len(set.entries) != 11 {
			t.Fatalf("mixed len(entries)=%d want 11", len(set.entries))
		}
	})

	t.Run("RefPartBuf_CompactInPlaceBudgetRollbackAndShrink", func(t *testing.T) {
		// 1. Empty slab shrinkToFit releases accounted charge cleanly.
		var curMem, peakMem atomic.Int64
		var emptyRB globalStrDistinctRefPartBuf
		emptyRB.sealAndAllocSlab(dictSlabTier0Size)
		emptyRB.accounted = emptyRB.approxBytes()
		curMem.Store(emptyRB.accounted)
		emptyRB.shrinkToFit()
		if nb := emptyRB.approxBytes(); nb != 0 {
			t.Fatalf("emptyRB approxBytes=%d want 0", nb)
		}
		curMem.Add(-emptyRB.accounted)
		emptyRB.accounted = 0
		if curMem.Load() != 0 {
			t.Fatalf("curMem leaked=%d", curMem.Load())
		}

		// 2. Single-buf zero-alloc compaction preserves hash collisions and removes duplicates.
		var smallRB globalStrDistinctRefPartBuf
		defer smallRB.releaseAll(nil)
		smallRB.appendChunked(forcedHash, (uint64(1)<<32)|0, 256) // alpha-1234
		smallRB.appendChunked(forcedHash, (uint64(2)<<32)|0, 256) // alpha-1234 dup
		smallRB.appendChunked(forcedHash, (uint64(1)<<32)|1, 256) // gamma-1234 collision
		smallRB.appendChunked(forcedHash, (uint64(1)<<32)|1, 256) // gamma-1234 same-ref dup
		smallRB.appendChunked(0, (uint64(1)<<32)|3, 256)          // zero-hash-a
		smallRB.appendChunked(0, (uint64(1)<<32)|4, 256)          // zero-hash-b collision
		smallRB.compactSingleBufZeroAlloc(reg)
		if smallRB.count != 4 {
			t.Fatalf("smallRB.count=%d want 4", smallRB.count)
		}
		if !smallRB.contains(forcedHash, (uint64(2)<<32)|1, reg) {
			t.Fatalf("expected smallRB.contains cross-part match for gamma-1234")
		}
		if smallRB.contains(forcedHash, (uint64(2)<<32)|2, reg) {
			t.Fatalf("unexpected smallRB.contains match for absent beta-56789")
		}

		// 3. Multi-chunk compactInPlace enforces MaxMemoryBytes with atomic rollback.
		const nUnique = 300
		vals := make([]string, nUnique)
		for i := range vals {
			vals[i] = fmt.Sprintf("ref-compact-%04d", i)
		}
		bigReg := buildTestDictRefView(vals)

		var rb globalStrDistinctRefPartBuf
		defer rb.releaseAll(&curMem)
		for rep := 0; rep < 2; rep++ {
			for i, s := range vals {
				h := xxh3.Hash([]byte(s))
				rb.appendChunked(h, (uint64(1)<<32)|uint64(i), dictSlabTier0Size)
			}
		}
		rb.accounted = rb.approxBytes()
		curMem.Store(rb.accounted)
		peakMem.Store(rb.accounted)

		compSet := newGlobalStrDictRefSet(512)
		compSet.accounted = compSet.approxBytes()
		curMem.Add(compSet.accounted)
		peakMem.Store(curMem.Load())

		// Budget fits existing slabs + compSet, but NOT existing + fresh slabs simultaneously.
		beforeCur := curMem.Load()
		beforeCount := rb.count
		tightBudget := beforeCur + dictSlabTier0Size/2
		err := rb.compactInPlace(compSet, bigReg, dictSlabTier0Size, dictSlabTier0Size, tightBudget, &curMem, &peakMem)
		if !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded, got %v", err)
		}
		if peakMem.Load() > tightBudget {
			t.Fatalf("peakMem=%d exceeded tightBudget=%d", peakMem.Load(), tightBudget)
		}
		if rb.count != beforeCount {
			t.Fatalf("declined compaction mutated rb.count=%d want %d", rb.count, beforeCount)
		}
		if curMem.Load() != beforeCur {
			t.Fatalf("curMem leaked after rollback: got %d want %d", curMem.Load(), beforeCur)
		}

		// Ample budget succeeds and deduplicates 600 -> 300.
		ampleBudget := beforeCur + 64<<10
		if err := rb.compactInPlace(compSet, bigReg, dictSlabTier0Size, dictSlabTier0Size, ampleBudget, &curMem, &peakMem); err != nil {
			t.Fatalf("ample compactInPlace: %v", err)
		}
		if rb.count != nUnique {
			t.Fatalf("after compactInPlace rb.count=%d want %d", rb.count, nUnique)
		}
		curMem.Add(-compSet.accounted)
		compSet.accounted = 0
		rb.releaseAll(&curMem)
		if curMem.Load() != 0 {
			t.Fatalf("curMem after release=%d want 0", curMem.Load())
		}
	})
}

func openW14BQ05TestCollection(
	tb testing.TB,
	name string,
	parts int,
	rowsPerPart int,
	withDeletes bool,
	withNulls bool,
) (*collections.CollectionManager, *collections.Collection, func(), map[string]int64) {
	tb.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("open: %v", err)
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
				{"name": "Tag", "path": "Tag", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "Region", "path": "Region", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		_ = d.Close()
		cleanup()
		tb.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name, Options: colOpts}); err != nil {
		_ = d.Close()
		cleanup()
		tb.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		_ = d.Close()
		cleanup()
		tb.Fatalf("open col: %v", err)
	}

	regions := []string{"us", "eu", "apac", "latam"}
	longPad := strings.Repeat("z", 140)
	type rowRec struct {
		id     string
		tag    int64
		region string
		phrase *string
	}
	allRows := make([]rowRec, 0, parts*rowsPerPart)
	var delIDs [][]byte
	delSet := make(map[string]bool)

	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			idx := p*rowsPerPart + i
			idStr := fmt.Sprintf("w14b-%06d", idx)
			ids[i] = []byte(idStr)
			if withDeletes && idx%29 == 0 {
				delIDs = append(delIDs, []byte(idStr))
				delSet[idStr] = true
			}
			tag := int64(idx % 6)
			reg := regions[idx%len(regions)]
			rec := map[string]any{"Tag": tag, "Region": reg}
			var phPtr *string
			switch {
			case withNulls && tag == 5:
				// Tag == 5 rows (idx%6 == 5) alternate between explicit NULL and Missing.
				if (idx/6)%2 == 0 {
					rec["SearchPhrase"] = nil
				}
			case tag == 4:
				// Tag == 4 rows are all empty string "" so we can test empty-only filter.
				s := ""
				rec["SearchPhrase"] = s
				phPtr = &s
			default:
				var s string
				switch idx % 11 {
				case 0, 1:
					s = ""
				case 2:
					s = fmt.Sprintf("поиск-запрос-%d", (p*131+i)%450)
				case 3:
					s = fmt.Sprintf("例え-%d-🚀", (idx*17)%300)
				case 4:
					s = fmt.Sprintf("long-phrase-%04d-%s", (idx*31)%200, longPad)
				case 5:
					s = fmt.Sprintf("part-only-p%d-i%d", p, i%150)
				case 6:
					s = string(byte('a' + (idx % 26)))
				default:
					s = fmt.Sprintf("shared-phrase-%05d", (idx*2654435761)%1400)
				}
				rec["SearchPhrase"] = s
				phPtr = &s
			}
			allRows = append(allRows, rowRec{id: idStr, tag: tag, region: reg, phrase: phPtr})
			b, err := json.Marshal(rec)
			if err != nil {
				_ = d.Close()
				cleanup()
				tb.Fatalf("marshal: %v", err)
			}
			docs[i] = b
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = d.Close()
			cleanup()
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	for _, id := range delIDs {
		if _, err := col.DeleteDocument(id); err != nil {
			_ = d.Close()
			cleanup()
			tb.Fatalf("DeleteDocument: %v", err)
		}
	}

	wantAll := make(map[string]struct{})
	wantTagGte2 := make(map[string]struct{})
	wantRegionEU := make(map[string]struct{})
	wantEmptyOnly := make(map[string]struct{})
	wantNullOnly := make(map[string]struct{})
	for _, r := range allRows {
		if delSet[r.id] || r.phrase == nil {
			continue
		}
		wantAll[*r.phrase] = struct{}{}
		if r.tag >= 2 {
			wantTagGte2[*r.phrase] = struct{}{}
		}
		if r.region == "eu" {
			wantRegionEU[*r.phrase] = struct{}{}
		}
		if r.tag == 4 {
			wantEmptyOnly[*r.phrase] = struct{}{}
		}
		if r.tag == 5 {
			wantNullOnly[*r.phrase] = struct{}{}
		}
	}
	truth := map[string]int64{
		"all":        int64(len(wantAll)),
		"tag_gte_2":  int64(len(wantTagGte2)),
		"region_eu":  int64(len(wantRegionEU)),
		"empty_only": int64(len(wantEmptyOnly)),
		"null_only":  int64(len(wantNullOnly)),
		"zero_rows":  0,
	}
	done := func() {
		_ = d.Close()
		cleanup()
	}
	return mgr, col, done, truth
}

func TestW14B_Q05_DictRef_EndToEndParityAndActivation(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup, truth := openW14BQ05TestCollection(t, "w14b_q05_parity", 16, 512, true, true)
	defer cleanup()

	cacheDisabled := columnBlockCacheDisabledByEnv()

	cases := []struct {
		name           string
		plan           QueryPlan
		want           int64
		expectNonEmpty bool
	}{
		{
			name: "unfiltered",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}}},
			},
			want:           truth["all"],
			expectNonEmpty: true,
		},
		{
			name: "filter_int64_tag_gte_2",
			plan: QueryPlan{
				Filter:  Gte(Field("Tag"), Lit(Int64Value(2))),
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}}},
			},
			want:           truth["tag_gte_2"],
			expectNonEmpty: true,
		},
		{
			name: "filter_dict_region_eu",
			plan: QueryPlan{
				Filter:  Eq(Field("Region"), Lit(StringValue("eu"))),
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}}},
			},
			want:           truth["region_eu"],
			expectNonEmpty: true,
		},
		{
			name: "filter_empty_string_only",
			plan: QueryPlan{
				Filter:  Eq(Field("Tag"), Lit(Int64Value(4))),
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}}},
			},
			want:           1, // truth["empty_only"] == 1
			expectNonEmpty: false,
		},
		{
			name: "filter_null_only",
			plan: QueryPlan{
				Filter:  Eq(Field("Tag"), Lit(Int64Value(5))),
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}}},
			},
			want:           0,
			expectNonEmpty: false,
		},
		{
			name: "filter_zero_rows",
			plan: QueryPlan{
				Filter:  Eq(Field("Tag"), Lit(Int64Value(999))),
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}}},
			},
			want:           0,
			expectNonEmpty: false,
		},
	}

	modes := []struct {
		name         string
		forceDisable bool
		mixedHook    bool
	}{
		{name: "dictref_on", forceDisable: false, mixedHook: false},
		{name: "dictref_off_inline", forceDisable: true, mixedHook: false},
		{name: "mixed_immutable_and_inline", forceDisable: false, mixedHook: true},
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			globalStrDistinctDictRefForceDisable.Store(mode.forceDisable)
			defer globalStrDistinctDictRefForceDisable.Store(false)

			if mode.mixedHook {
				fn := func(batch *collections.ProjectedColumnBatch) bool {
					return batch.PartIdx%2 == 0
				}
				globalStrDistinctDictRefAllowPartHook.Store(&fn)
				defer globalStrDistinctDictRefAllowPartHook.Store(nil)
			}

			var lastStats globalStrDistinctExecStats
			statsFn := func(st globalStrDistinctExecStats) {
				lastStats = st
			}
			globalStrDistinctStatsHook.Store(&statsFn)
			defer globalStrDistinctStatsHook.Store(nil)

			for _, tc := range cases {
				for _, workers := range []int{1, 2, 4, 8} {
					t.Run(fmt.Sprintf("%s_w%d", tc.name, workers), func(t *testing.T) {
						cp, err := Compile(col, mgr, tc.plan, QueryOptions{
							NullSemantics: NullSemanticsSQL,
							Workers:       workers,
						})
						if err != nil {
							t.Fatalf("compile: %v", err)
						}
						// Execute twice to exercise warm cache + sync.Pool reuse across queries.
						for iter := 0; iter < 2; iter++ {
							lastStats = globalStrDistinctExecStats{}
							res, err := cp.Execute(ctx)
							if err != nil {
								t.Fatalf("exec iter %d: %v", iter, err)
							}
							if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != tc.want {
								t.Fatalf("iter %d: got %+v want %d", iter, res.Rows, tc.want)
							}
							if !tc.expectNonEmpty || cacheDisabled {
								continue
							}
							switch mode.name {
							case "dictref_on":
								if lastStats.dictRefParts == 0 || lastStats.dictRefRecs == 0 || lastStats.inlineRecs != 0 || lastStats.pureDictRefPart == 0 {
									t.Fatalf("iter %d dictref_on expected pure dict-ref activation, got %+v", iter, lastStats)
								}
							case "dictref_off_inline":
								if lastStats.dictRefParts != 0 || lastStats.dictRefRecs != 0 || lastStats.inlineRecs == 0 || lastStats.pureInlinePart == 0 {
									t.Fatalf("iter %d dictref_off expected pure inline, got %+v", iter, lastStats)
								}
							case "mixed_immutable_and_inline":
								if lastStats.dictRefParts == 0 || lastStats.dictRefRecs == 0 || lastStats.inlineRecs == 0 || lastStats.mixedPart == 0 {
									t.Fatalf("iter %d mixed mode expected both dict-ref and inline records, got %+v", iter, lastStats)
								}
							}
						}
					})
				}
			}
		})
	}
}

func TestW14B_Q05_UncachedBlockCacheDisabledParity(t *testing.T) {
	if os.Getenv("TREEDB_W14B_UNCACHED_SUBPROC") != "1" && !columnBlockCacheDisabledByEnv() {
		cmd := exec.Command(os.Args[0], "-test.run=^TestW14B_Q05_UncachedBlockCacheDisabledParity$", "-test.v")
		cmd.Env = append(os.Environ(),
			"TREEDB_COLUMN_BLOCK_CACHE_MB=0",
			"TREEDB_W14B_UNCACHED_SUBPROC=1",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("uncached subprocess failed: %v\n%s", err, string(out))
		}
		return
	}

	ctx := context.Background()
	mgr, col, cleanup, truth := openW14BQ05TestCollection(t, "w14b_q05_uncached", 8, 256, true, true)
	defer cleanup()

	var lastStats globalStrDistinctExecStats
	statsFn := func(st globalStrDistinctExecStats) { lastStats = st }
	globalStrDistinctStatsHook.Store(&statsFn)
	defer globalStrDistinctStatsHook.Store(nil)

	for _, tc := range []struct {
		name string
		plan QueryPlan
		want int64
	}{
		{
			name: "unfiltered",
			plan: QueryPlan{GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}}}},
			want: truth["all"],
		},
		{
			name: "filtered",
			plan: QueryPlan{
				Filter:  Gte(Field("Tag"), Lit(Int64Value(2))),
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}}},
			},
			want: truth["tag_gte_2"],
		},
	} {
		for _, workers := range []int{1, 4} {
			cp, err := Compile(col, mgr, tc.plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: workers})
			if err != nil {
				t.Fatalf("compile %s w%d: %v", tc.name, workers, err)
			}
			lastStats = globalStrDistinctExecStats{}
			res, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("exec %s w%d: %v", tc.name, workers, err)
			}
			if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != tc.want {
				t.Fatalf("%s w%d: got %+v want %d", tc.name, workers, res.Rows, tc.want)
			}
			if lastStats.dictRefParts != 0 || lastStats.dictRefRecs != 0 || lastStats.inlineRecs == 0 {
				t.Fatalf("%s w%d with TREEDB_COLUMN_BLOCK_CACHE_MB=0 expected inline fallback (DictImmutable=false), got %+v", tc.name, workers, lastStats)
			}
		}
	}
}

func TestW14B_Q05_TightMemoryAndScanLimits(t *testing.T) {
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
				{"name": "Tag", "path": "Tag", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "Phrase", "path": "Phrase", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w14b_limits", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("w14b_limits")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	const (
		numParts    = 24
		rowsPerPart = 128
		numDistinct = 32
	)
	pad := string(bytes.Repeat([]byte("q"), 120))
	vals := make([]string, numDistinct)
	for i := range vals {
		vals[i] = fmt.Sprintf("tight-mem-%02d-%s", i, pad)
	}
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("lm-%03d-%03d", p, i))
			docs[i] = []byte(fmt.Sprintf(`{"Tag":%d,"Phrase":%q}`, i%4, vals[i%numDistinct]))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("Phrase")}}},
	}

	// 1. Tight MaxMemoryBytes succeeds under both pure dict-ref and mixed modes
	//    and never reports MemoryBytesUsed > MaxMemoryBytes.
	for _, tc := range []struct {
		mixed  bool
		budget int64
	}{
		{mixed: false, budget: 32 * 1024}, // pure dict-ref fits in 32 KiB across 24 parts (~111 KiB raw inline)
		{mixed: true, budget: 64 * 1024},  // mixed (inline + dict-ref) fits well below 111 KiB raw inline
	} {
		if tc.mixed {
			fn := func(b *collections.ProjectedColumnBatch) bool { return b.PartIdx%2 == 0 }
			globalStrDistinctDictRefAllowPartHook.Store(&fn)
		}
		for _, workers := range []int{1, 4} {
			cp, err := Compile(col, mgr, plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        workers,
				MaxMemoryBytes: tc.budget,
			})
			if err != nil {
				globalStrDistinctDictRefAllowPartHook.Store(nil)
				t.Fatalf("compile mixed=%v w=%d: %v", tc.mixed, workers, err)
			}
			res, err := cp.Execute(ctx)
			if err != nil {
				globalStrDistinctDictRefAllowPartHook.Store(nil)
				t.Fatalf("exec mixed=%v w=%d budget=%d: %v", tc.mixed, workers, tc.budget, err)
			}
			if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != numDistinct {
				globalStrDistinctDictRefAllowPartHook.Store(nil)
				t.Fatalf("mixed=%v w=%d got %+v want %d", tc.mixed, workers, res.Rows, numDistinct)
			}
			if res.Stats.MemoryBytesUsed > tc.budget {
				globalStrDistinctDictRefAllowPartHook.Store(nil)
				t.Fatalf("mixed=%v w=%d MemoryBytesUsed=%d exceeds budget=%d", tc.mixed, workers, res.Stats.MemoryBytesUsed, tc.budget)
			}
		}
		globalStrDistinctDictRefAllowPartHook.Store(nil)
	}

	// 2. Impossible MaxMemoryBytes triggers ErrMemoryLimitExceeded cleanly.
	cpTiny, err := Compile(col, mgr, plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        2,
		MaxMemoryBytes: 128,
	})
	if err != nil {
		t.Fatalf("compile tiny: %v", err)
	}
	if _, err := cpTiny.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("tiny budget expected ErrMemoryLimitExceeded, got %v", err)
	}

	// 3. MaxScanDocs enforcement (unfiltered and filtered).
	totalRows := int64(numParts * rowsPerPart)
	for _, filtered := range []bool{false, true} {
		p := plan
		if filtered {
			p.Filter = Gte(Field("Tag"), Lit(Int64Value(1)))
		}
		cpFail, err := Compile(col, mgr, p, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       4,
			MaxScanDocs:   totalRows / 2,
		})
		if err != nil {
			t.Fatalf("compile scan fail filtered=%v: %v", filtered, err)
		}
		if _, err := cpFail.Execute(ctx); !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("filtered=%v expected ErrScanLimitExceeded, got %v", filtered, err)
		}
		cpOK, err := Compile(col, mgr, p, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       4,
			MaxScanDocs:   totalRows,
		})
		if err != nil {
			t.Fatalf("compile scan ok filtered=%v: %v", filtered, err)
		}
		if _, err := cpOK.Execute(ctx); err != nil {
			t.Fatalf("filtered=%v exact MaxScanDocs=%d failed: %v", filtered, totalRows, err)
		}
	}
}

func TestW14B_Q05_DictRefCumulativeBudgetAndFallback(t *testing.T) {
	ctx := context.Background()
	cacheDisabled := columnBlockCacheDisabledByEnv()

	// 1. Ultra-tiny budget (800 bytes) with a single 1-byte string MUST succeed
	//    by declining dict-ref registration and leaving room for Phase 2.
	t.Run("SingleOneByteValueAt800Bytes", func(t *testing.T) {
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
					{"name": "Phrase", "path": "Phrase", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
				]
			}
		}`), &colOpts); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w14b_800b", Options: colOpts}); err != nil {
			t.Fatalf("create: %v", err)
		}
		col, err := mgr.OpenCollection("w14b_800b")
		if err != nil {
			t.Fatalf("open col: %v", err)
		}
		if _, err := col.InsertBatch([][]byte{[]byte("id-1")}, [][]byte{[]byte(`{"Phrase":"a"}`)}); err != nil {
			t.Fatalf("insert: %v", err)
		}
		plan := QueryPlan{
			GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("Phrase")}}},
		}
		cp, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        1,
			MaxMemoryBytes: 800,
		})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("exec at 800 bytes failed: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 1 {
			t.Fatalf("got %+v want 1", res.Rows)
		}
		if res.Stats.MemoryBytesUsed > 800 {
			t.Fatalf("MemoryBytesUsed=%d exceeds 800", res.Stats.MemoryBytesUsed)
		}
	})

	// 2. Selective filtered COUNT(DISTINCT) across 20 parts whose individual
	//    dictionaries (~24 KiB each) each fit MaxMemoryBytes (128 KiB) but
	//    collectively exceed it (~480 KiB). Must bound cumulative pinned dict
	//    backing storage <= maxMem/2 and seamlessly fall back to inline records
	//    for remaining parts without exceeding MaxMemoryBytes.
	t.Run("CumulativeDictBackingBudgetOverflowFallback", func(t *testing.T) {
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
					{"name": "Keep", "path": "Keep", "value_type": "int64", "owner": "typed_column_part"},
					{"name": "Phrase", "path": "Phrase", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
				]
			}
		}`), &colOpts); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w14b_cum_budget", Options: colOpts}); err != nil {
			t.Fatalf("create: %v", err)
		}
		col, err := mgr.OpenCollection("w14b_cum_budget")
		if err != nil {
			t.Fatalf("open col: %v", err)
		}

		const (
			numParts    = 20
			rowsPerPart = 256
		)
		pad := strings.Repeat("d", 72)
		for p := 0; p < numParts; p++ {
			ids := make([][]byte, rowsPerPart)
			docs := make([][]byte, rowsPerPart)
			for i := 0; i < rowsPerPart; i++ {
				ids[i] = []byte(fmt.Sprintf("cb-%03d-%03d", p, i))
				keep := 0
				phrase := fmt.Sprintf("part-%02d-noise-%03d-%s", p, i, pad)
				if i < 2 {
					keep = 1
					phrase = fmt.Sprintf("matched-shared-%d", i)
				}
				docs[i] = []byte(fmt.Sprintf(`{"Keep":%d,"Phrase":%q}`, keep, phrase))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch part %d: %v", p, err)
			}
		}

		plan := QueryPlan{
			Filter:  Eq(Field("Keep"), Lit(Int64Value(1))),
			GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("Phrase")}}},
		}
		const budget int64 = 128 * 1024

		var lastStats globalStrDistinctExecStats
		statsFn := func(st globalStrDistinctExecStats) { lastStats = st }
		globalStrDistinctStatsHook.Store(&statsFn)
		defer globalStrDistinctStatsHook.Store(nil)

		for _, workers := range []int{1, 4} {
			cp, err := Compile(col, mgr, plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        workers,
				MaxMemoryBytes: budget,
			})
			if err != nil {
				t.Fatalf("compile w=%d: %v", workers, err)
			}
			lastStats = globalStrDistinctExecStats{}
			res, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("exec w=%d budget=%d: %v", workers, budget, err)
			}
			if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 2 {
				t.Fatalf("w=%d got %+v want 2", workers, res.Rows)
			}
			if res.Stats.MemoryBytesUsed > budget {
				t.Fatalf("w=%d MemoryBytesUsed=%d exceeds budget=%d", workers, res.Stats.MemoryBytesUsed, budget)
			}
			if !cacheDisabled {
				if lastStats.dictRefMemBytes > budget/2 {
					t.Fatalf("w=%d dictRefMemBytes=%d exceeds budget/2=%d", workers, lastStats.dictRefMemBytes, budget/2)
				}
				if lastStats.dictRefParts == 0 || lastStats.dictRefParts >= numParts {
					t.Fatalf("w=%d expected partial dict-ref pinning (0 < parts < %d), got %+v", workers, numParts, lastStats)
				}
				if lastStats.dictRefRecs == 0 || lastStats.inlineRecs == 0 {
					t.Fatalf("w=%d expected seamless dict-ref + inline overflow fallback, got %+v", workers, lastStats)
				}
			}
		}
	})

	// 3. Multi-block registry lookup across >128 parts (crossing both 16-entry
	//    block boundaries and outer slice growth at cap=8 -> 16 blocks).
	t.Run("MultiBlockDictRefViewLookup", func(t *testing.T) {
		const nParts = 140
		partVals := make([][]string, nParts)
		for p := 0; p < nParts; p++ {
			partVals[p] = []string{
				fmt.Sprintf("shared-%02d", p%10),
				fmt.Sprintf("unique-part-%03d", p),
			}
		}
		view := buildTestDictRefView(partVals...)
		var curMem, peakMem atomic.Int64
		set := newGlobalStrDictRefSet(64)
		set.accounted = set.approxBytes()
		curMem.Store(set.accounted)
		peakMem.Store(set.accounted)

		var buf []byte
		recs := 0
		for p := 0; p < nParts; p++ {
			for code, s := range partVals[p] {
				buf = appendTestRefRec(buf, xxh3.Hash([]byte(s)), uint32(p+1), uint32(code))
				recs++
			}
		}
		if err := set.consumeRefChunk(ctx, nil, buf, recs, view, 0, &curMem, &peakMem); err != nil {
			t.Fatalf("consumeRefChunk: %v", err)
		}
		want := 10 + nParts
		if set.count != want {
			t.Fatalf("set.count=%d want %d", set.count, want)
		}
	})
}

func TestW14B_Q05_ConcurrentRace(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup, truth := openW14BQ05TestCollection(t, "w14b_q05_race", 12, 384, true, true)
	defer cleanup()

	unfilteredPlan := QueryPlan{
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}}},
	}
	filteredPlan := QueryPlan{
		Filter:  Gte(Field("Tag"), Lit(Int64Value(2))),
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}}},
	}

	const goroutines = 8
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			plan := unfilteredPlan
			want := truth["all"]
			if id%2 == 1 {
				plan = filteredPlan
				want = truth["tag_gte_2"]
			}
			opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: (id % 4) + 1}
			if id%3 == 0 {
				opts.MaxMemoryBytes = 512 << 10
			}
			cp, err := Compile(col, mgr, plan, opts)
			if err != nil {
				errCh <- fmt.Errorf("g%d compile: %w", id, err)
				return
			}
			for iter := 0; iter < 3; iter++ {
				res, err := cp.Execute(ctx)
				if err != nil {
					errCh <- fmt.Errorf("g%d iter %d exec: %w", id, iter, err)
					return
				}
				if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != want {
					errCh <- fmt.Errorf("g%d iter %d got %+v want %d", id, iter, res.Rows, want)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

// BenchmarkW14B_Q05_GlobalStringCountDistinct_AB measures BEFORE (inline byte
// copy in Phase-1 slabs + 4-byte-bucket Phase-2 set) vs AFTER (16-byte dict-ref
// scatter + pointer-free open-addressing dict-ref Phase-2 set) on synthetic
// multi-part SearchPhrase-like and high-cardinality URL-like COUNT(DISTINCT)
// datasets with warm column block cache + DictHashes.
func BenchmarkW14B_Q05_GlobalStringCountDistinct_AB(b *testing.B) {
	ctx := context.Background()

	buildDataset := func(b *testing.B, name string, parts, rowsPerPart int, urlShape bool) (*collections.CollectionManager, *collections.Collection, func(), int64) {
		b.Helper()
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: b.TempDir()})
		if err != nil {
			b.Fatalf("open: %v", err)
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
					{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
				]
			}
		}`), &colOpts); err != nil {
			_ = d.Close()
			cleanup()
			b.Fatalf("unmarshal: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name, Options: colOpts}); err != nil {
			_ = d.Close()
			cleanup()
			b.Fatalf("create: %v", err)
		}
		col, err := mgr.OpenCollection(name)
		if err != nil {
			_ = d.Close()
			cleanup()
			b.Fatalf("open col: %v", err)
		}

		want := make(map[string]struct{}, 65536)
		for p := 0; p < parts; p++ {
			ids := make([][]byte, rowsPerPart)
			docs := make([][]byte, rowsPerPart)
			for i := 0; i < rowsPerPart; i++ {
				idx := p*rowsPerPart + i
				ids[i] = []byte(fmt.Sprintf("b-%07d", idx))
				var s string
				if !urlShape {
					// SearchPhrase-like: ~68% empty, ~12% head shared phrases, ~20% long-tail unique/semi-unique phrases.
					switch {
					case i%100 < 68:
						s = ""
					case i%100 < 80:
						s = fmt.Sprintf("популярный запрос %04d", (idx*13)%1200)
					default:
						s = fmt.Sprintf("купить товар онлайн доставка-%d-%06d", p%4, (idx*2654435761)%48000)
					}
				} else {
					// High-cardinality URL-like strings (~64-90 bytes, mostly unique across parts).
					s = fmt.Sprintf("https://www.shop-%03d.example.org/catalog/category-%02d/item-%07d?ref=clickbench&p=%d",
						idx%250, idx%40, (idx*2654435761)%140000, p%3)
				}
				want[s] = struct{}{}
				docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q}`, s))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				_ = d.Close()
				cleanup()
				b.Fatalf("InsertBatch part %d: %v", p, err)
			}
		}
		done := func() {
			_ = d.Close()
			cleanup()
		}
		return mgr, col, done, int64(len(want))
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}},
		},
	}

	for _, ds := range []struct {
		name        string
		parts       int
		rowsPerPart int
		urlShape    bool
	}{
		{name: "SearchPhrase_16p_262k", parts: 16, rowsPerPart: 16384, urlShape: false},
		{name: "URLHighCard_16p_262k", parts: 16, rowsPerPart: 16384, urlShape: true},
	} {
		b.Run(ds.name, func(b *testing.B) {
			mgr, col, cleanup, want := buildDataset(b, "bench_"+ds.name, ds.parts, ds.rowsPerPart, ds.urlShape)
			defer cleanup()

			for _, workers := range []int{1, 4} {
				cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: workers})
				if err != nil {
					b.Fatalf("compile: %v", err)
				}
				// Warm block cache + DictHashes and verify dict-ref availability before timed A/B runs.
				var warmStats globalStrDistinctExecStats
				warmHook := func(st globalStrDistinctExecStats) { warmStats = st }
				globalStrDistinctStatsHook.Store(&warmHook)
				globalStrDistinctDictRefForceDisable.Store(false)
				warmRes, err := cp.Execute(ctx)
				globalStrDistinctStatsHook.Store(nil)
				if err != nil {
					b.Fatalf("warm exec: %v", err)
				}
				if len(warmRes.Rows) != 1 || warmRes.Rows[0].Values[0].I64 != want {
					b.Fatalf("warm got %+v want %d", warmRes.Rows, want)
				}
				if warmStats.dictRefParts == 0 || warmStats.dictRefRecs == 0 {
					b.Skipf("column block cache disabled or immutable dicts unavailable (stats=%+v); skipping A/B comparison", warmStats)
				}

				for _, mode := range []struct {
					label   string
					disable bool
				}{
					{label: "BEFORE_InlineCopy", disable: true},
					{label: "AFTER_DictRefZeroCopy", disable: false},
				} {
					b.Run(fmt.Sprintf("w%d/%s", workers, mode.label), func(b *testing.B) {
						globalStrDistinctDictRefForceDisable.Store(mode.disable)
						defer globalStrDistinctDictRefForceDisable.Store(false)
						// One untimed run to warm mode-specific sync.Pool slabs and verify arm activation.
						var armStats globalStrDistinctExecStats
						armHook := func(st globalStrDistinctExecStats) { armStats = st }
						globalStrDistinctStatsHook.Store(&armHook)
						_, err := cp.Execute(ctx)
						globalStrDistinctStatsHook.Store(nil)
						if err != nil {
							b.Fatalf("pool warm: %v", err)
						}
						if mode.disable {
							if armStats.dictRefRecs != 0 || armStats.inlineRecs == 0 {
								b.Fatalf("BEFORE arm expected inline records only, got %+v", armStats)
							}
						} else {
							if armStats.dictRefParts == 0 || armStats.dictRefRecs == 0 || armStats.inlineRecs != 0 {
								b.Fatalf("AFTER arm expected pure dict-ref records, got %+v", armStats)
							}
						}
						b.ReportAllocs()
						b.ResetTimer()
						for i := 0; i < b.N; i++ {
							res, err := cp.Execute(ctx)
							if err != nil {
								b.Fatalf("exec: %v", err)
							}
							if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != want {
								b.Fatalf("got %+v want %d", res.Rows, want)
							}
						}
					})
				}
			}
		})
	}
}
