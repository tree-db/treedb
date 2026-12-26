package node

import (
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"treedb.dev/engine/page"
)

func TestTwigMetaRoundTripAndChildSearch(t *testing.T) {
	var meta TwigMetaData
	var wantPtrs []page.LeafLogPtr
	wantFiles := map[uint32]struct{}{}

	// Populate all 4 runs to full capacity (132 + 16 + 16 + 16 = 180).
	runCaps := []int{TwigMaxRun0Pages, TwigMaxMinorPages, TwigMaxMinorPages, TwigMaxMinorPages}
	for r, capN := range runCaps {
		meta.RunKeys[r] = uint32(capN * 17)
		childCursor := uint16(0)
		for i := 0; i < capN; i++ {
			firstC := childCursor
			lastC := firstC + uint16(i%3)
			// Intentionally create overlapping child boundaries (lastC == next firstC)
			// on odd indices to test multi-page single-child ranges.
			if i%2 == 0 {
				childCursor = lastC + 1
			} else {
				childCursor = lastC
			}
			ptr := page.LeafLogPtr{
				FileID:           uint32(10 + r),
				Offset:           uint64((i + 1) * 4096),
				RecordLengthHint: 1234,
				SubIndex:         uint16(i % 8),
			}.WithKnownNoValuePtrs(true)
			if err := meta.AddRunDesc(r, TwigDeltaPageDesc{
				Ptr:        ptr,
				FirstChild: firstC,
				LastChild:  lastC,
			}); err != nil {
				t.Fatalf("AddRunDesc(r=%d, i=%d): %v", r, i, err)
			}
			wantPtrs = append(wantPtrs, ptr)
			wantFiles[ptr.FileID] = struct{}{}
		}
		if err := meta.AddRunDesc(r, TwigDeltaPageDesc{}); !errors.Is(err, ErrNodeFull) {
			t.Fatalf("expected ErrNodeFull on overflow r=%d, got %v", r, err)
		}
	}

	// Populate Bloom filters (1650 keys in bloom0, 250 keys each in bloom1..3).
	for i := 0; i < 1650; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i))
		meta.AddBloomHash(0, TwigBloomHash(k[:]))
	}
	for r := 1; r < TwigMetaRunCount; r++ {
		for i := 0; i < 250; i++ {
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(r*10000+i))
			meta.AddBloomHash(r, TwigBloomHash(k[:]))
		}
	}

	metaBuf := make([]byte, page.PageSize)
	bloomBuf := make([]byte, page.PageSize)
	const metaPageID = uint64(777)
	const bloomPageID = uint64(778)
	if err := meta.EncodeInto(metaBuf, metaPageID, bloomBuf, bloomPageID); err != nil {
		t.Fatalf("EncodeInto: %v", err)
	}

	n := NewNodeView(metaBuf)
	if !n.VerifyChecksum() {
		t.Fatalf("TwigMeta checksum verification failed")
	}
	if n.PageID() != metaPageID {
		t.Fatalf("PageID=%d want %d", n.PageID(), metaPageID)
	}
	if n.Type() != page.PageTypeInternal {
		t.Fatalf("Type=%d want PageTypeInternal", n.Type())
	}
	if !n.IsTwigMetaPage() {
		t.Fatalf("IsTwigMetaPage()=false want true")
	}
	if n.HasInternalTwigMeta() {
		t.Fatalf("TwigMeta page itself must not report HasInternalTwigMeta()=true")
	}
	if n.Count() != 0 {
		t.Fatalf("Count=%d want 0", n.Count())
	}

	bn := NewNodeView(bloomBuf)
	if !bn.VerifyChecksum() {
		t.Fatalf("TwigBloom checksum verification failed")
	}
	if bn.PageID() != bloomPageID || !bn.IsTwigMetaPage() || bn.Count() != 0 {
		t.Fatalf("TwigBloom header invalid: pageID=%d isMeta=%v count=%d", bn.PageID(), bn.IsTwigMetaPage(), bn.Count())
	}

	view, err := ParseTwigMetaWithBloomView(metaBuf, bloomBuf)
	if err != nil {
		t.Fatalf("ParseTwigMetaWithBloomView: %v", err)
	}
	if view.BloomPageID() != bloomPageID {
		t.Fatalf("BloomPageID=%d want %d", view.BloomPageID(), bloomPageID)
	}
	if view.TotalPages() != TwigMaxTotalDescs {
		t.Fatalf("TotalPages=%d want %d", view.TotalPages(), TwigMaxTotalDescs)
	}

	// Verify 0 false negatives & low FPR on bloom0 (1650 keys) and bloom1..3 (250 keys).
	for i := 0; i < 1650; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i))
		if !view.BloomMayContain(0, TwigBloomHash(k[:])) {
			t.Fatalf("false negative in bloom0 for key %d", i)
		}
	}
	fp0 := 0
	for i := 100000; i < 110000; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i))
		if view.BloomMayContain(0, TwigBloomHash(k[:])) {
			fp0++
		}
	}
	if fpr := float64(fp0) / 10000.0; fpr > 0.008 {
		t.Fatalf("bloom0 FPR too high: %.4f (%d/10000)", fpr, fp0)
	}
	for r := 1; r < TwigMetaRunCount; r++ {
		for i := 0; i < 250; i++ {
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(r*10000+i))
			if !view.BloomMayContain(r, TwigBloomHash(k[:])) {
				t.Fatalf("false negative in bloom%d for key %d", r, i)
			}
		}
		fp := 0
		for i := 200000; i < 210000; i++ {
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(i))
			if view.BloomMayContain(r, TwigBloomHash(k[:])) {
				fp++
			}
		}
		if fpr := float64(fp) / 10000.0; fpr > 0.005 {
			t.Fatalf("bloom%d FPR too high: %.4f (%d/10000)", r, fpr, fp)
		}
	}

	// Verify FindChildRange / FindFirstPageAtOrAfterChild / FindLastPageAtOrBeforeChild against brute force.
	for r := 0; r < TwigMetaRunCount; r++ {
		nPages := view.RunPages(r)
		for child := uint16(0); child < 120; child++ {
			lo, hi := view.FindChildRange(r, child)
			wantLo, wantHi := nPages, 0
			for p := 0; p < nPages; p++ {
				d := view.Desc(r, p)
				if d.FirstChild <= child && child <= d.LastChild {
					if p < wantLo {
						wantLo = p
					}
					wantHi = p + 1
				}
			}
			if wantHi == 0 {
				if lo != hi {
					t.Fatalf("r=%d child=%d got [%d,%d), want empty", r, child, lo, hi)
				}
			} else if lo != wantLo || hi != wantHi {
				t.Fatalf("r=%d child=%d got [%d,%d), want [%d,%d)", r, child, lo, hi, wantLo, wantHi)
			}

			gotFirst := view.FindFirstPageAtOrAfterChild(r, child)
			wantFirst := nPages
			for p := 0; p < nPages; p++ {
				if view.Desc(r, p).LastChild >= child {
					wantFirst = p
					break
				}
			}
			if gotFirst != wantFirst {
				t.Fatalf("r=%d child=%d FindFirstPageAtOrAfterChild=%d want %d", r, child, gotFirst, wantFirst)
			}

			gotLast := view.FindLastPageAtOrBeforeChild(r, child)
			wantLast := -1
			for p := nPages - 1; p >= 0; p-- {
				if view.Desc(r, p).FirstChild <= child {
					wantLast = p
					break
				}
			}
			if gotLast != wantLast {
				t.Fatalf("r=%d child=%d FindLastPageAtOrBeforeChild=%d want %d", r, child, gotLast, wantLast)
			}
		}
	}

	// Verify WalkInternalChildrenBatch and ForEachInternalLeafLogFileID on TwigMeta & TwigBloom pages.
	var stack []uint64
	var gotPtrs []page.LeafLogPtr
	if err := n.WalkInternalChildrenBatch(&stack, func(ptrs []page.LeafLogPtr) error {
		gotPtrs = append(gotPtrs, ptrs...)
		return nil
	}); err != nil {
		t.Fatalf("WalkInternalChildrenBatch(meta): %v", err)
	}
	if len(stack) != 1 || stack[0] != bloomPageID {
		t.Fatalf("TwigMeta pushed stack=%v, want [%d]", stack, bloomPageID)
	}
	if len(gotPtrs) != len(wantPtrs) {
		t.Fatalf("WalkInternalChildrenBatch emitted %d ptrs, want %d", len(gotPtrs), len(wantPtrs))
	}
	for i := range wantPtrs {
		if gotPtrs[i] != wantPtrs[i] {
			t.Fatalf("ptr[%d]=%+v want %+v", i, gotPtrs[i], wantPtrs[i])
		}
	}

	var bloomStack []uint64
	var bloomPtrs []page.LeafLogPtr
	if err := bn.WalkInternalChildrenBatch(&bloomStack, func(ptrs []page.LeafLogPtr) error {
		bloomPtrs = append(bloomPtrs, ptrs...)
		return nil
	}); err != nil {
		t.Fatalf("WalkInternalChildrenBatch(bloom): %v", err)
	}
	if len(bloomStack) != 0 || len(bloomPtrs) != 0 {
		t.Fatalf("TwigBloom walk got stack=%v ptrs=%d want empty", bloomStack, len(bloomPtrs))
	}
	if err := bn.ForEachInternalLeafLogFileID(func(fid uint32) error {
		t.Fatalf("TwigBloom unexpectedly emitted FileID %d", fid)
		return nil
	}); err != nil {
		t.Fatalf("ForEachInternalLeafLogFileID(bloom): %v", err)
	}

	// Verify TwigMetaCache Put/Get/Delete and LoadFromView round-trip.
	cache := NewTwigMetaCache(128)
	cache.Put(metaPageID, bloomPageID, metaBuf, bloomBuf)
	if cache.Len() != 1 {
		t.Fatalf("cache.Len()=%d want 1", cache.Len())
	}
	entry, ok := cache.Get(metaPageID)
	if !ok || entry.BloomPageID != bloomPageID {
		t.Fatalf("cache.Get ok=%v bloomID=%d want true,%d", ok, entry.BloomPageID, bloomPageID)
	}
	cachedView, err := ParseTwigMetaWithBloomView(entry.Meta[:], entry.Bloom[:])
	if err != nil {
		t.Fatalf("ParseTwigMetaWithBloomView(cached): %v", err)
	}
	var reloaded TwigMetaData
	if err := reloaded.LoadFromView(cachedView); err != nil {
		t.Fatalf("LoadFromView: %v", err)
	}
	if reloaded.TotalKeys() != meta.TotalKeys() {
		t.Fatalf("reloaded.TotalKeys()=%d want %d", reloaded.TotalKeys(), meta.TotalKeys())
	}
	cache.Delete(metaPageID)
	if _, ok := cache.Get(metaPageID); ok || cache.Len() != 0 {
		t.Fatalf("cache.Delete failed: ok=%v len=%d", ok, cache.Len())
	}

	gotFiles := map[uint32]struct{}{}
	if err := n.ForEachInternalLeafLogFileID(func(fid uint32) error {
		gotFiles[fid] = struct{}{}
		return nil
	}); err != nil {
		t.Fatalf("ForEachInternalLeafLogFileID: %v", err)
	}
	if len(gotFiles) != len(wantFiles) {
		t.Fatalf("ForEachInternalLeafLogFileID got=%v want=%v", gotFiles, wantFiles)
	}
	for fid := range wantFiles {
		if _, ok := gotFiles[fid]; !ok {
			t.Fatalf("missing FileID %d", fid)
		}
	}
}

func TestCopyInternalWithTwigMetaAndWalk(t *testing.T) {
	// Build a clean prefix-compressed leaf-log internal twig.
	cleanBuf := make([]byte, page.PageSize)
	b := NewBuilderWithOptions(cleanBuf, page.PageTypeInternal, BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	})
	b.SetPageID(100)
	const nChildren = 32
	for i := 0; i < nChildren; i++ {
		key := []byte(fmt.Sprintf("key-%06d", i*10))
		ref := page.LeafLogChildRef(page.LeafLogPtr{
			FileID:           42,
			Offset:           uint64((i + 1) * 2048),
			RecordLengthHint: 512,
			SubIndex:         uint16(i % 8),
		}.WithKnownNoValuePtrs(true))
		if err := b.AddInternalChildRef(key, ref); err != nil {
			t.Fatalf("AddInternalChildRef(%d): %v", i, err)
		}
	}
	cleanNode := b.Finish()
	if cleanNode.HasInternalTwigMeta() || cleanNode.InternalTwigMetaPageID() != 0 {
		t.Fatalf("clean node must not have TwigMeta")
	}

	// Clean -> dirty fast COW copy.
	dirtyBuf1 := make([]byte, page.PageSize)
	ok, err := CopyInternalWithTwigMeta(dirtyBuf1, cleanNode, 101, 500)
	if err != nil || !ok {
		t.Fatalf("CopyInternalWithTwigMeta clean->dirty ok=%v err=%v", ok, err)
	}
	dirty1 := NewNodeView(dirtyBuf1)
	if !dirty1.VerifyChecksum() {
		t.Fatalf("dirty1 checksum failed")
	}
	if !dirty1.HasInternalTwigMeta() || dirty1.InternalTwigMetaPageID() != 500 {
		t.Fatalf("dirty1 Has=%v ID=%d want true,500", dirty1.HasInternalTwigMeta(), dirty1.InternalTwigMetaPageID())
	}

	// Dirty -> dirty fast COW swap.
	dirtyBuf2 := make([]byte, page.PageSize)
	ok, err = CopyInternalWithTwigMeta(dirtyBuf2, &dirty1, 102, 501)
	if err != nil || !ok {
		t.Fatalf("CopyInternalWithTwigMeta dirty->dirty ok=%v err=%v", ok, err)
	}
	dirty2 := NewNodeView(dirtyBuf2)
	if !dirty2.VerifyChecksum() {
		t.Fatalf("dirty2 checksum failed")
	}
	if !dirty2.HasInternalTwigMeta() || dirty2.InternalTwigMetaPageID() != 501 {
		t.Fatalf("dirty2 Has=%v ID=%d want true,501", dirty2.HasInternalTwigMeta(), dirty2.InternalTwigMetaPageID())
	}

	// Verify all children and search parity between cleanNode and dirty2.
	for i := 0; i < nChildren; i++ {
		key := []byte(fmt.Sprintf("key-%06d", i*10))
		idxC, refC, foundC, errC := cleanNode.searchInternalPrefix(key)
		idxD, refD, foundD, errD := dirty2.searchInternalPrefix(key)
		if errC != nil || errD != nil || idxC != idxD || refC != refD || foundC != foundD {
			t.Fatalf("search mismatch at %d: clean=(%d,%+v,%v,%v) dirty=(%d,%+v,%v,%v)", i, idxC, refC, foundC, errC, idxD, refD, foundD, errD)
		}
	}

	// Verify WalkInternalChildrenBatch pushes twigMetaPageID onto stack AND emits all base ptrs.
	var stack []uint64
	var ptrs []page.LeafLogPtr
	if err := dirty2.WalkInternalChildrenBatch(&stack, func(batch []page.LeafLogPtr) error {
		ptrs = append(ptrs, batch...)
		return nil
	}); err != nil {
		t.Fatalf("WalkInternalChildrenBatch: %v", err)
	}
	if len(stack) != 1 || stack[0] != 501 {
		t.Fatalf("stack=%v want [501]", stack)
	}
	if len(ptrs) != nChildren {
		t.Fatalf("emitted %d base ptrs, want %d", len(ptrs), nChildren)
	}
}

func TestRewriteTwigMetaPageIDs(t *testing.T) {
	var data TwigMetaData
	desc := TwigDeltaPageDesc{
		Ptr: page.LeafLogPtr{
			FileID:           17,
			Offset:           8192,
			RecordLengthHint: 1024,
		}.WithKnownNoValuePtrs(true),
		FirstChild: 1,
		LastChild:  4,
	}
	if err := data.AddRunDesc(0, desc); err != nil {
		t.Fatalf("AddRunDesc: %v", err)
	}
	data.AddBloomHash(0, TwigBloomHash([]byte("alpha")))

	metaBuf := make([]byte, page.PageSize)
	bloomBuf := make([]byte, page.PageSize)
	if err := data.EncodeInto(metaBuf, 40, bloomBuf, 41); err != nil {
		t.Fatalf("EncodeInto: %v", err)
	}

	if err := RewriteTwigMetaPageIDs(metaBuf, 90, 91); err != nil {
		t.Fatalf("RewriteTwigMetaPageIDs: %v", err)
	}
	n := NewNodeView(metaBuf)
	if n.PageID() != 90 {
		t.Fatalf("rewritten pageID=%d want 90", n.PageID())
	}
	if !n.VerifyChecksum() {
		t.Fatalf("rewritten TwigMeta checksum invalid")
	}
	v, err := ParseTwigMetaView(metaBuf)
	if err != nil {
		t.Fatalf("ParseTwigMetaView: %v", err)
	}
	if v.BloomPageID() != 91 {
		t.Fatalf("rewritten bloomPageID=%d want 91", v.BloomPageID())
	}
	if got := v.Desc(0, 0); got != desc {
		t.Fatalf("desc mutated: got %+v want %+v", got, desc)
	}

	// Reject zero IDs, bloom pages, and short buffers.
	if err := RewriteTwigMetaPageIDs(metaBuf, 0, 91); err == nil {
		t.Fatal("expected error for zero metaPageID")
	}
	if err := RewriteTwigMetaPageIDs(metaBuf, 90, 0); err == nil {
		t.Fatal("expected error for zero bloomPageID")
	}
	if err := RewriteTwigMetaPageIDs(bloomBuf, 90, 91); err == nil {
		t.Fatal("expected error for TwigBloom page")
	}
	if err := RewriteTwigMetaPageIDs(metaBuf[:16], 90, 91); err == nil {
		t.Fatal("expected error for truncated buffer")
	}
}
