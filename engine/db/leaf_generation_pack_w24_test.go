package db

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/freelist"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/valuelog"
)

func w24BuildInternalLeafPage(tb testing.TB, p *pager.Pager, pid uint64, keyPrefix string, count int, keyPadLen int, fileID uint32, baseOffset uint64) {
	tb.Helper()
	buf, err := p.GetForWrite(pid)
	if err != nil {
		tb.Fatalf("GetForWrite(%d): %v", pid, err)
	}
	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
	b.SetPageID(pid)
	pad := bytes.Repeat([]byte{'k'}, keyPadLen)
	for i := 0; i < count; i++ {
		var k []byte
		if i > 0 {
			k = fmt.Appendf(nil, "%s/%s/%05d", keyPrefix, pad, i)
		}
		ptr := page.LeafLogPtr{
			FileID:           fileID,
			Offset:           baseOffset + uint64(i)*4096,
			RecordLengthHint: 4096,
		}
		if err := b.AddInternalChildRef(k, page.LeafLogChildRef(ptr)); err != nil {
			tb.Fatalf("AddInternalChildRef(pid=%d, i=%d): %v", pid, i, err)
		}
	}
	b.FinishNoNode()
}

func w24BuildInternalChildPage(tb testing.TB, p *pager.Pager, pid uint64, keyPrefix string, keyPadLen int, children []uint64) {
	tb.Helper()
	buf, err := p.GetForWrite(pid)
	if err != nil {
		tb.Fatalf("GetForWrite(%d): %v", pid, err)
	}
	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
	b.SetPageID(pid)
	pad := bytes.Repeat([]byte{'p'}, keyPadLen)
	for i, childID := range children {
		var k []byte
		if i > 0 {
			k = fmt.Appendf(nil, "%s/%s/%05d", keyPrefix, pad, i)
		}
		if err := b.AddInternalChildRef(k, page.PageChildRef(childID)); err != nil {
			tb.Fatalf("AddInternalChildRef(pid=%d, i=%d): %v", pid, i, err)
		}
	}
	b.FinishNoNode()
}

func w24PtrCounts(ptrs []page.LeafLogPtr) map[page.LeafLogPtr]int {
	m := make(map[page.LeafLogPtr]int, len(ptrs))
	for _, p := range ptrs {
		m[p]++
	}
	return m
}

func TestW24DiffOuterLeafPtrsForPackRootsMultiPairReuse(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "w24_diff.db"), 64*1024)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer p.Close()

	// Allocate page IDs:
	// 0: unused sentinel
	// Pair 1: kept1 (1), oldChild1 (2), newChild1 (3), oldRoot1 (4), newRoot1 (5)
	// Pair 2: kept2 (6), oldChild2 (7), newChild2 (8), oldRoot2 (9), newRoot2 (10)
	// Pair 4: unchangedRoot (11)
	if _, err := p.Alloc(12); err != nil {
		t.Fatalf("p.Alloc: %v", err)
	}

	const entriesPerLeaf = 40
	w24BuildInternalLeafPage(t, p, 1, "kept1", entriesPerLeaf, 8, 10, 0)
	w24BuildInternalLeafPage(t, p, 2, "old1", entriesPerLeaf, 8, 11, 0)
	w24BuildInternalLeafPage(t, p, 3, "new1", entriesPerLeaf, 8, 21, 0)
	w24BuildInternalChildPage(t, p, 4, "r1", 4, []uint64{1, 2})
	w24BuildInternalChildPage(t, p, 5, "r1", 4, []uint64{1, 3})

	w24BuildInternalLeafPage(t, p, 6, "kept2", entriesPerLeaf, 8, 12, 0)
	w24BuildInternalLeafPage(t, p, 7, "old2", entriesPerLeaf, 8, 13, 0)
	w24BuildInternalLeafPage(t, p, 8, "new2", entriesPerLeaf, 8, 23, 0)
	w24BuildInternalChildPage(t, p, 9, "r2", 4, []uint64{6, 7})
	w24BuildInternalChildPage(t, p, 10, "r2", 4, []uint64{6, 8})

	w24BuildInternalLeafPage(t, p, 11, "same", entriesPerLeaf, 8, 14, 0)

	pairs := [][2]uint64{
		{4, 5},   // pair 1
		{9, 10},  // pair 2
		{4, 5},   // duplicate oldRoot1 (must skip)
		{11, 11}, // unchanged root (must skip)
	}
	allocated := []uint64{3, 5, 8, 10}

	wantAdded := make(map[page.LeafLogPtr]int, entriesPerLeaf*2)
	wantRetired := make(map[page.LeafLogPtr]int, entriesPerLeaf*2)
	for i := 0; i < entriesPerLeaf; i++ {
		off := uint64(i) * 4096
		wantAdded[page.LeafLogPtr{FileID: 21, Offset: off, RecordLengthHint: 4096}]++
		wantAdded[page.LeafLogPtr{FileID: 23, Offset: off, RecordLengthHint: 4096}]++
		wantRetired[page.LeafLogPtr{FileID: 11, Offset: off, RecordLengthHint: 4096}]++
		wantRetired[page.LeafLogPtr{FileID: 13, Offset: off, RecordLengthHint: 4096}]++
	}

	// Call multiple times to verify pooled counts and page sets reset cleanly across calls.
	for iter := 0; iter < 5; iter++ {
		added, retired, exact, err := diffOuterLeafPtrsForPackRoots(p, pairs, allocated, nil, 0)
		if err != nil {
			t.Fatalf("iter %d: diffOuterLeafPtrsForPackRoots: %v", iter, err)
		}
		if !exact {
			t.Fatalf("iter %d: expected exact=true", iter)
		}
		gotAdded := w24PtrCounts(added)
		gotRetired := w24PtrCounts(retired)
		if len(gotAdded) != len(wantAdded) {
			t.Fatalf("iter %d: added len=%d want %d", iter, len(gotAdded), len(wantAdded))
		}
		for ptr, cnt := range wantAdded {
			if gotAdded[ptr] != cnt {
				t.Fatalf("iter %d: added[%+v]=%d want %d", iter, ptr, gotAdded[ptr], cnt)
			}
		}
		if len(gotRetired) != len(wantRetired) {
			t.Fatalf("iter %d: retired len=%d want %d", iter, len(gotRetired), len(wantRetired))
		}
		for ptr, cnt := range wantRetired {
			if gotRetired[ptr] != cnt {
				t.Fatalf("iter %d: retired[%+v]=%d want %d", iter, ptr, gotRetired[ptr], cnt)
			}
		}
	}
}

func TestW24CloneStagedNodeSplitKeyIsolation(t *testing.T) {
	dir := t.TempDir()
	basePager, err := pager.Open(filepath.Join(dir, "base.db"), 64*1024)
	if err != nil {
		t.Fatalf("open base pager: %v", err)
	}
	defer basePager.Close()
	if _, err := basePager.Alloc(1); err != nil {
		t.Fatalf("basePager.Alloc: %v", err)
	}

	stagingPager, err := pager.NewOverlay(64*1024, leafGenerationPackPrivatePageIDBase, basePager)
	if err != nil {
		t.Fatalf("NewOverlay: %v", err)
	}
	defer stagingPager.Close()

	// Create a staged parent node whose children expand when cloned via splitRemap
	// so the parent itself overflows and splits into >1 pages (populating splitRemap[parentID]).
	childA, err := stagingPager.Alloc(1)
	if err != nil {
		t.Fatalf("stagingPager.Alloc childA: %v", err)
	}
	w24BuildInternalLeafPage(t, stagingPager, childA, "alpha", 20, 20, 1, 0)

	parentID, err := stagingPager.Alloc(1)
	if err != nil {
		t.Fatalf("stagingPager.Alloc parent: %v", err)
	}
	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	pbuf, err := stagingPager.GetForWrite(parentID)
	if err != nil {
		t.Fatalf("GetForWrite parent: %v", err)
	}
	pb := node.NewBuilderWithOptions(pbuf, page.PageTypeInternal, opts)
	pb.SetPageID(parentID)
	// First entry has a non-empty key AND points to childA (which we pre-populate
	// in splitRemap with 80 synthetic split pages with 48-byte keys so parentID
	// definitely overflows and splits, and outPages[0].key is non-empty!).
	firstParentKey := []byte("0000_FIRST_PARENT_SEPARATOR_KEY_MUST_NOT_ALIAS_KEYSLAB")
	if err := pb.AddInternalChildRef(firstParentKey, page.PageChildRef(childA)); err != nil {
		t.Fatalf("AddInternalChildRef(0): %v", err)
	}
	for i := 1; i <= 40; i++ {
		k := fmt.Appendf(nil, "zzzz_%04d_PARENT_KEY_PADDING_FOR_SPLIT_ISOLATION_CHECK", i)
		if err := pb.AddInternalChildRef(k, page.PageChildRef(uint64(i+100))); err != nil {
			t.Fatalf("AddInternalChildRef(%d): %v", i, err)
		}
	}
	pb.FinishNoNode()

	// Build a second staged node with completely different keys to clobber recycled keySlabs.
	clobberID, err := stagingPager.Alloc(1)
	if err != nil {
		t.Fatalf("stagingPager.Alloc clobber: %v", err)
	}
	w24BuildInternalLeafPage(t, stagingPager, clobberID, "XXXX_CLOBBER_RECYCLED_KEYSLAB_BYTES", 40, 32, 3, 0)

	pubPager, err := pager.Open(filepath.Join(dir, "pub.db"), 64*1024)
	if err != nil {
		t.Fatalf("open pub pager: %v", err)
	}
	defer pubPager.Close()
	if _, err := pubPager.Alloc(1); err != nil {
		t.Fatalf("pubPager.Alloc: %v", err)
	}
	pubAlloc := &leafGenerationPackPublishAllocator{
		pager:     pubPager,
		allocator: freelist.New(pubPager, 0),
	}

	// Pre-populate splitRemap[childA] with 80 synthetic split pages so cloning parentID
	// expands 1 child into 80 entries and forces buildSplitInternalPages to produce >1 pages.
	syntheticChildSplit := make([]internalRewriteEntry, 80)
	for i := range syntheticChildSplit {
		pid, err := pubAlloc.Alloc(0)
		if err != nil {
			t.Fatalf("pubAlloc.Alloc(%d): %v", i, err)
		}
		w24BuildInternalLeafPage(t, pubPager, pid, "sub", 4, 8, 5, uint64(i)*16384)
		var sep []byte
		if i > 0 {
			sep = fmt.Appendf(nil, "0001_CHILD_SPLIT_SEP_%04d_PADDING_BYTES_TO_FORCE_OVERFLOW", i)
		}
		syntheticChildSplit[i] = internalRewriteEntry{key: sep, ref: page.PageChildRef(pid)}
	}

	remap := make(map[uint64]uint64)
	splitRemap := map[uint64][]internalRewriteEntry{
		childA: syntheticChildSplit,
	}

	outPages, _, err := cloneLeafGenerationPackStagedNodeSplit(stagingPager, parentID, pubAlloc, remap, splitRemap)
	if err != nil {
		t.Fatalf("cloneLeafGenerationPackStagedNodeSplit(parentID): %v", err)
	}
	if len(outPages) <= 1 {
		t.Fatalf("expected parentID to split into >1 pages, got %d", len(outPages))
	}
	stored, ok := splitRemap[parentID]
	if !ok || len(stored) != len(outPages) {
		t.Fatalf("expected splitRemap[parentID] with %d pages, got ok=%v len=%d", len(outPages), ok, len(stored))
	}
	if !bytes.Equal(stored[0].key, firstParentKey) {
		t.Fatalf("stored[0].key=%q want %q", stored[0].key, firstParentKey)
	}

	// Snapshot every separator key (including index 0!).
	wantKeys := make([][]byte, len(stored))
	for i := range stored {
		wantKeys[i] = append([]byte(nil), stored[i].key...)
	}

	// Run many subsequent clones with different keys to reuse pooled keySlab buffers.
	for iter := 0; iter < 16; iter++ {
		subRemap := make(map[uint64]uint64)
		subSplit := make(map[uint64][]internalRewriteEntry)
		singleOut, _, err := cloneLeafGenerationPackStagedNodeSplit(stagingPager, clobberID, pubAlloc, subRemap, subSplit)
		if err != nil {
			t.Fatalf("iter %d clobber clone: %v", iter, err)
		}
		if len(singleOut) != 1 {
			t.Fatalf("iter %d expected non-splitting clobber node, got %d pages", iter, len(singleOut))
		}
		if singleOut[0].key != nil {
			t.Fatalf("iter %d expected single-page output key=nil, got %q", iter, singleOut[0].key)
		}
	}

	// Verify EVERY separator key in splitRemap[parentID] (including index 0) is untouched.
	for i := range stored {
		if !bytes.Equal(stored[i].key, wantKeys[i]) {
			t.Fatalf("splitRemap[parentID][%d].key corrupted after keySlab reuse: got=%q want=%q", i, stored[i].key, wantKeys[i])
		}
	}
}

type w24CoalesceFixture struct {
	db          *DB
	h1IDs       []uint64
	srcFileID   uint32
	crossFileID uint32
	sepsByH1    [][][]byte
	scratchIDs  []uint64
}

func w24NewCoalesceFixture(tb testing.TB, numH1Nodes, leavesPerH1 int, longKeys bool, mixedCrossGen bool) *w24CoalesceFixture {
	tb.Helper()
	dir := tb.TempDir()
	opts := Options{
		Dir:                            dir,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		IndexColumnarLeaves:            true,
		IndexPackedValuePtr:            true,
		LeafPrefixCompression:          true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
		IndexShortestSeparators:        true,
	}
	db, err := Open(opts)
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}

	newLog := func(seq uint32) (*rewriteWriter, uint32) {
		w := newRewriteWriter(ValueLogDirPath(dir), 0, seq, 128<<20)
		w.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, seq)
		w.setLeafBlockCompression(false)
		w.leafBlockCodec = valuelog.BlockCodecNone
		return w, 0
	}
	primaryLog, _ := newLog(1)
	var crossLog *rewriteWriter
	if mixedCrossGen {
		crossLog, _ = newLog(2)
	}

	leafOpts := node.BuilderOptions{
		LeafPrefixCompression: opts.LeafPrefixCompression,
		LeafColumnar:          opts.IndexColumnarLeaves,
		PackedValuePtr:        opts.IndexPackedValuePtr,
	}
	valSparse := makeCoalesceTestValue('S', 320)
	valDense := makeCoalesceTestValue('D', 380)
	keyPad := ""
	if longKeys {
		keyPad = string(bytes.Repeat([]byte{'L'}, 64)) + "/"
	}

	totalLeaves := numH1Nodes * leavesPerH1
	ptrs := make([]page.LeafLogPtr, totalLeaves)
	seps := make([][]byte, totalLeaves)
	for i := 0; i < totalLeaves; i++ {
		raw := make([]byte, page.PageSize)
		lb := node.NewBuilderWithOptions(raw, page.PageTypeLeaf, leafOpts)
		lb.SetPageID(0)
		isSparse := i%3 != 0
		entryCount := 9
		val := valDense
		if isSparse {
			entryCount = 4
			val = valSparse
		}
		for e := 0; e < entryCount; e++ {
			k := fmt.Appendf(nil, "w24/%s%06d/%02d", keyPad, i, e)
			if e == 0 {
				seps[i] = k
			}
			if err := lb.TryAddLeafEntryWithRevisionReserve(k, val, node.FlagInline, page.ValuePtr{}, 0, 0); err != nil {
				tb.Fatalf("TryAddLeafEntry(%d,%d): %v", i, e, err)
			}
		}
		lb.FinishNoNode()
		targetLog := primaryLog
		if mixedCrossGen && i%2 == 1 {
			targetLog = crossLog
		}
		ptr, err := targetLog.AppendLeafPage(raw)
		if err != nil {
			tb.Fatalf("AppendLeafPage(%d): %v", i, err)
		}
		ptrs[i] = ptr
	}
	if err := primaryLog.Flush(); err != nil {
		tb.Fatalf("primaryLog.Flush: %v", err)
	}
	_, srcFID, ok := primaryLog.CurrentValueLogSegment()
	if !ok || srcFID == 0 {
		tb.Fatalf("primaryLog segment missing")
	}
	if err := primaryLog.Close(); err != nil {
		tb.Fatalf("primaryLog.Close: %v", err)
	}

	var crossFID uint32
	if mixedCrossGen {
		if err := crossLog.Flush(); err != nil {
			tb.Fatalf("crossLog.Flush: %v", err)
		}
		_, crossFID, ok = crossLog.CurrentValueLogSegment()
		if !ok || crossFID == 0 {
			tb.Fatalf("crossLog segment missing")
		}
		if err := crossLog.Close(); err != nil {
			tb.Fatalf("crossLog.Close: %v", err)
		}
	}
	if err := db.RefreshValueLogSet(); err != nil {
		tb.Fatalf("RefreshValueLogSet: %v", err)
	}

	idx := db.idx.Load()
	ibOpts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	h1IDs := make([]uint64, numH1Nodes)
	sepsByH1 := make([][][]byte, numH1Nodes)
	for h := 0; h < numH1Nodes; h++ {
		pid, err := idx.allocator.AllocAppend()
		if err != nil {
			tb.Fatalf("AllocAppend h1(%d): %v", h, err)
		}
		pbuf, err := idx.pager.GetForWrite(pid)
		if err != nil {
			tb.Fatalf("GetForWrite h1(%d): %v", h, err)
		}
		ib := node.NewBuilderWithOptions(pbuf, page.PageTypeInternal, ibOpts)
		ib.SetPageID(pid)
		base := h * leavesPerH1
		sepsByH1[h] = make([][]byte, leavesPerH1)
		for j := 0; j < leavesPerH1; j++ {
			var k []byte
			if j > 0 {
				k = seps[base+j]
			}
			sepsByH1[h][j] = k
			if err := ib.AddInternalChildRef(k, page.LeafLogChildRef(ptrs[base+j])); err != nil {
				tb.Fatalf("AddInternalChildRef h1(%d,%d): %v", h, j, err)
			}
		}
		ib.FinishNoNode()
		h1IDs[h] = pid
	}

	scratchIDs := make([]uint64, numH1Nodes*4+16)
	for i := range scratchIDs {
		pid, err := idx.allocator.AllocAppend()
		if err != nil {
			tb.Fatalf("AllocAppend scratch(%d): %v", i, err)
		}
		if _, err := idx.pager.GetForWrite(pid); err != nil {
			tb.Fatalf("GetForWrite scratch(%d): %v", i, err)
		}
		scratchIDs[i] = pid
	}

	return &w24CoalesceFixture{
		db:          db,
		h1IDs:       h1IDs,
		srcFileID:   page.ValueLogFileID(srcFID),
		crossFileID: page.ValueLogFileID(crossFID),
		sepsByH1:    sepsByH1,
		scratchIDs:  scratchIDs,
	}
}

func (f *w24CoalesceFixture) close() {
	if f.db != nil {
		_ = f.db.Close()
	}
}

type w24RingAllocator struct {
	ids []uint64
	pos int
}

func (a *w24RingAllocator) Alloc(_ uint64) (uint64, error) {
	if len(a.ids) == 0 {
		return 0, fmt.Errorf("w24 ring allocator empty")
	}
	id := a.ids[a.pos%len(a.ids)]
	a.pos++
	return id, nil
}

func (f *w24CoalesceFixture) newRewriteCtx(tb testing.TB, k int, outDir string) (*leafRefRewriteCtx, *rewriteWriter) {
	tb.Helper()
	if err := os.MkdirAll(LeafLogDirPath(outDir), 0o700); err != nil {
		tb.Fatalf("MkdirAll outDir: %v", err)
	}
	idx := f.db.idx.Load()
	outLog := newRewriteWriter(ValueLogDirPath(outDir), 0, 100, 128<<20)
	outLog.ConfigureLeafLog(LeafLogDirPath(outDir), rewriteLeafLogLaneID, 100)
	outLog.setLeafBlockCompression(false)
	outLog.leafBlockCodec = valuelog.BlockCodecNone
	ctx := &leafRefRewriteCtx{
		db:                f.db,
		pager:             idx.pager,
		leafReader:        f.db.valueLogManager,
		alloc:             &w24RingAllocator{ids: f.scratchIDs},
		writer:            outLog,
		ridAlloc:          newRewriteRIDAllocator(1, nil),
		sourceIDs:         map[uint32]struct{}{f.srcFileID: {}},
		singleSourceID:    f.srcFileID,
		hasSingleID:       true,
		leafPtrMap:        make(map[page.LeafLogPtr]page.ChildRef),
		movedSourceByFile: make(map[uint32]map[uint32]uint64),
		internalMap:       make(map[uint64]uint64),
		leafFrameK:        k,
	}
	if f.crossFileID != 0 {
		ctx.absorbableGenByFile = map[uint32]uint64{f.crossFileID: 2}
	}
	return ctx, outLog
}

func TestW24PlanHeight1InternalCoalescingParity(t *testing.T) {
	for _, tc := range []struct {
		name          string
		mixedCrossGen bool
	}{
		{name: "PurePrimaryLongKeys", mixedCrossGen: false},
		{name: "MixedCrossGenLongKeys", mixedCrossGen: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// 5 height-1 nodes * 36 leaves = 180 leaves with k=4 (flushThreshold=128)
			// so flush(false) fires mid-node with straddling prepackedHeight1Node!
			fix := w24NewCoalesceFixture(t, 5, 36, true, tc.mixedCrossGen)
			defer fix.close()

			outDir := t.TempDir()
			ctx, outLog := fix.newRewriteCtx(t, 4, outDir)
			defer func() {
				ctx.releaseLeafPackScratch()
				_ = outLog.Close()
			}()

			if err := ctx.prepackCoalesceRootsStream(fix.h1IDs); err != nil {
				t.Fatalf("prepackCoalesceRootsStream: %v", err)
			}
			if ctx.coalescedSourceLeaves == 0 || ctx.coalescedOutputLeaves >= ctx.coalescedSourceLeaves {
				t.Fatalf("expected coalescing reduction, got source=%d output=%d", ctx.coalescedSourceLeaves, ctx.coalescedOutputLeaves)
			}

			// Verify every rewritten height-1 internal node has valid checksum,
			// strictly ordered non-empty separator keys for entries 1.., and
			// entry 0 key == nil.
			for i, oldID := range fix.h1IDs {
				newID, ok := ctx.lookupInternalRemap(oldID)
				if !ok || newID == 0 {
					t.Fatalf("h1[%d] (old=%d) missing internal remap", i, oldID)
				}
				raw, err := ctx.pager.Get(newID)
				if err != nil {
					t.Fatalf("pager.Get(%d): %v", newID, err)
				}
				nv := node.NewNodeView(raw)
				if !nv.VerifyChecksum() {
					t.Fatalf("h1[%d] new page %d checksum mismatch", i, newID)
				}
				cnt := nv.Count()
				if cnt == 0 {
					t.Fatalf("h1[%d] new page %d has 0 entries", i, newID)
				}
				var prevKey []byte
				for j := uint16(0); j < cnt; j++ {
					k, ref, err := nv.GetInternalEntryRefView(j)
					if err != nil {
						t.Fatalf("h1[%d] entry %d: %v", i, j, err)
					}
					if ref.Kind != page.ChildRefLeafLog || ref.Log.FileID == 0 {
						t.Fatalf("h1[%d] entry %d unexpected ref %+v", i, j, ref)
					}
					if j == 0 {
						if len(k) != 0 {
							t.Fatalf("h1[%d] entry 0 expected empty key, got %q", i, k)
						}
					} else {
						if len(k) < 64 {
							t.Fatalf("h1[%d] entry %d expected long (>64B) key, got len=%d (%q)", i, j, len(k), k)
						}
						if len(prevKey) > 0 && bytes.Compare(prevKey, k) >= 0 {
							t.Fatalf("h1[%d] entry %d keys out of order: prev=%q cur=%q", i, j, prevKey, k)
						}
					}
					prevKey = append(prevKey[:0], k...)
				}
			}
		})
	}
}

func BenchmarkW24DiffOuterLeafPtrs(b *testing.B) {
	dir := b.TempDir()
	p, err := pager.Open(filepath.Join(dir, "bench_diff.db"), 4<<20)
	if err != nil {
		b.Fatalf("pager.Open: %v", err)
	}
	defer p.Close()

	const (
		numPairs       = 4
		h1PerPair      = 8
		entriesPerH1   = 100
		pagesPerPair   = h1PerPair*3 + 2 // kept + old + new + oldRoot + newRoot
		totalAllocPage = 1 + numPairs*pagesPerPair
	)
	if _, err := p.Alloc(totalAllocPage); err != nil {
		b.Fatalf("p.Alloc: %v", err)
	}

	pairs := make([][2]uint64, numPairs)
	allocated := make([]uint64, 0, numPairs*(h1PerPair+1))
	nextPID := uint64(1)
	for pairIdx := 0; pairIdx < numPairs; pairIdx++ {
		oldChildren := make([]uint64, 0, h1PerPair*2)
		newChildren := make([]uint64, 0, h1PerPair*2)
		for h := 0; h < h1PerPair; h++ {
			keptPID := nextPID
			nextPID++
			oldPID := nextPID
			nextPID++
			newPID := nextPID
			nextPID++
			baseOff := uint64(pairIdx*h1PerPair+h) * entriesPerH1 * 4096
			w24BuildInternalLeafPage(b, p, keptPID, "kept", entriesPerH1, 8, 10, baseOff)
			w24BuildInternalLeafPage(b, p, oldPID, "old", entriesPerH1, 8, 11, baseOff)
			w24BuildInternalLeafPage(b, p, newPID, "new", entriesPerH1, 8, 21, baseOff)
			oldChildren = append(oldChildren, keptPID, oldPID)
			newChildren = append(newChildren, keptPID, newPID)
			allocated = append(allocated, newPID)
		}
		oldRoot := nextPID
		nextPID++
		newRoot := nextPID
		nextPID++
		w24BuildInternalChildPage(b, p, oldRoot, "root", 4, oldChildren)
		w24BuildInternalChildPage(b, p, newRoot, "root", 4, newChildren)
		pairs[pairIdx] = [2]uint64{oldRoot, newRoot}
		allocated = append(allocated, newRoot)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		added, retired, exact, err := diffOuterLeafPtrsForPackRoots(p, pairs, allocated, nil, 0)
		if err != nil || !exact || len(added) == 0 || len(retired) == 0 {
			b.Fatalf("diffOuterLeafPtrsForPackRoots: added=%d retired=%d exact=%v err=%v", len(added), len(retired), exact, err)
		}
	}
}

func BenchmarkW24CloneStagedNodeSplit(b *testing.B) {
	dir := b.TempDir()
	basePager, err := pager.Open(filepath.Join(dir, "base.db"), 4<<20)
	if err != nil {
		b.Fatalf("open base pager: %v", err)
	}
	defer basePager.Close()
	if _, err := basePager.Alloc(1); err != nil {
		b.Fatalf("basePager.Alloc: %v", err)
	}

	stagingPager, err := pager.NewOverlay(4<<20, leafGenerationPackPrivatePageIDBase, basePager)
	if err != nil {
		b.Fatalf("NewOverlay: %v", err)
	}
	defer stagingPager.Close()

	const numChildren = 8
	const entriesPerChild = 60
	children := make([]uint64, numChildren)
	for c := 0; c < numChildren; c++ {
		pid, err := stagingPager.Alloc(1)
		if err != nil {
			b.Fatalf("stagingPager.Alloc child: %v", err)
		}
		w24BuildInternalLeafPage(b, stagingPager, pid, fmt.Sprintf("c%02d", c), entriesPerChild, 36, 1, uint64(c)*entriesPerChild*4096)
		children[c] = pid
	}
	rootID, err := stagingPager.Alloc(1)
	if err != nil {
		b.Fatalf("stagingPager.Alloc root: %v", err)
	}
	w24BuildInternalChildPage(b, stagingPager, rootID, "root", 32, children)

	pubPager, err := pager.Open(filepath.Join(dir, "pub.db"), 4<<20)
	if err != nil {
		b.Fatalf("open pub pager: %v", err)
	}
	defer pubPager.Close()
	if _, err := pubPager.Alloc(1 + (numChildren+2)*2); err != nil {
		b.Fatalf("pubPager.Alloc: %v", err)
	}

	freeList := freelist.New(pubPager, 0)
	pubAlloc := &leafGenerationPackPublishAllocator{
		pager:     pubPager,
		allocator: freeList,
		pages:     make([]uint64, 0, numChildren+2),
	}
	remap := make(map[uint64]uint64, numChildren+1)
	splitRemap := make(map[uint64][]internalRewriteEntry)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		clear(remap)
		clear(splitRemap)
		pubAlloc.pages = pubAlloc.pages[:0]
		if _, _, err := cloneLeafGenerationPackStagedNodeSplit(stagingPager, rootID, pubAlloc, remap, splitRemap); err != nil {
			b.Fatalf("cloneLeafGenerationPackStagedNodeSplit: %v", err)
		}
		if err := freeList.FreeMany(pubAlloc.pages); err != nil {
			b.Fatalf("FreeMany: %v", err)
		}
	}
}

func BenchmarkW24PlanHeight1Coalesce(b *testing.B) {
	// 5 height-1 nodes * 36 leaves with 72-byte keys (>24B so unpooled keySlab doubles)
	// across mixed sparse+dense primary leaves, streaming through prepackCoalesceRootsStream
	// so finalizeHeight1 recycles prepackedHeight1Node/entries/keySlab.
	fix := w24NewCoalesceFixture(b, 5, 36, true, false)
	defer fix.close()

	outDir := b.TempDir()
	ctx, outLog := fix.newRewriteCtx(b, 4, outDir)
	defer func() {
		ctx.releaseLeafPackScratch()
		_ = outLog.Close()
	}()

	// Warm up once before timing.
	if err := ctx.prepackCoalesceRootsStream(fix.h1IDs); err != nil {
		b.Fatalf("warmup prepackCoalesceRootsStream: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		clear(ctx.leafPtrMap)
		clear(ctx.movedSourceByFile)
		clear(ctx.internalMap)
		ctx.internalRemapInlineLen = 0
		ctx.leafRemapInlineLen = 0
		ctx.retired = ctx.retired[:0]
		if err := ctx.prepackCoalesceRootsStream(fix.h1IDs); err != nil {
			b.Fatalf("prepackCoalesceRootsStream: %v", err)
		}
	}
}
