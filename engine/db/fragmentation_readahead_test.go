package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
)

type fragReadaheadCountingReaderAt struct {
	base    io.ReaderAt
	calls   atomic.Int64
	maxRead atomic.Int64
	total   atomic.Int64
}

func (c *fragReadaheadCountingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.calls.Add(1)
	req := int64(len(p))
	for {
		prev := c.maxRead.Load()
		if req <= prev || c.maxRead.CompareAndSwap(prev, req) {
			break
		}
	}
	n, err := c.base.ReadAt(p, off)
	c.total.Add(int64(n))
	return n, err
}

func (c *fragReadaheadCountingReaderAt) reset() {
	c.calls.Store(0)
	c.maxRead.Store(0)
	c.total.Store(0)
}

type fragReadaheadFixture struct {
	db         *DB
	sysRootID  uint64
	rootCount  int
	leafCount  int
	valFileID  uint32
	leafFileID uint32
	valCount   *fragReadaheadCountingReaderAt
	leafCountR *fragReadaheadCountingReaderAt
	wantRoots  []collectionEntry
}

func buildFragReadaheadFixture(t *testing.T, cacheEntries int) fragReadaheadFixture {
	t.Helper()
	d, err := Open(Options{
		Dir:                        t.TempDir(),
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPageReadCacheEntries:   cacheEntries,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })

	gen := d.idx.Load()
	p := gen.pager

	const (
		numLeaves        = 48
		entriesPerLeaf   = 8
		totalDescriptors = numLeaves * entriesPerLeaf
	)

	// Allocate distinct pager-backed collection roots so fragmentation census
	// computes exact min/max/span/leaf counts across all descriptors.
	colRootIDs := make([]uint64, totalDescriptors)
	for i := 0; i < totalDescriptors; i++ {
		colID, err := gen.allocator.Alloc(0)
		if err != nil {
			t.Fatalf("alloc col root %d: %v", i, err)
		}
		buf, err := p.GetForWrite(colID)
		if err != nil {
			t.Fatalf("get col root %d: %v", i, err)
		}
		cb := node.NewBuilder(buf, page.PageTypeLeaf)
		cb.SetPageID(colID)
		if err := cb.AddLeafEntry([]byte("k"), []byte("v"), node.FlagInline, page.ValuePtr{}); err != nil {
			t.Fatalf("add col entry %d: %v", i, err)
		}
		cb.Finish()
		colRootIDs[i] = colID
	}

	segDir := t.TempDir()
	valFileID, err := valuelog.EncodeFileID(0, 9001)
	if err != nil {
		t.Fatalf("EncodeFileID val: %v", err)
	}
	valSegPath := fmt.Sprintf("%s/value-l0-%06d.log", segDir, 9001)
	vw, err := valuelog.NewWriter(valSegPath, valFileID)
	if err != nil {
		t.Fatalf("NewWriter val: %v", err)
	}
	descPtrs := make([]page.ValuePtr, totalDescriptors)
	for i := 0; i < totalDescriptors; i++ {
		encoded := encodeCollectionRootDescriptorRootID(colRootIDs[i])
		ptr, err := vw.Append(0, nil, uint64(i+1), encoded)
		if err != nil {
			_ = vw.Close()
			t.Fatalf("append descriptor %d: %v", i, err)
		}
		descPtrs[i] = ptr
	}
	if err := vw.Close(); err != nil {
		t.Fatalf("close val writer: %v", err)
	}

	leafFileID, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 9002)
	if err != nil {
		t.Fatalf("EncodeFileID leaf: %v", err)
	}
	leafSegPath := fmt.Sprintf("%s/value-l%d-%06d.log", segDir, rewriteLeafLogLaneID, 9002)
	lw, err := valuelog.NewWriter(leafSegPath, leafFileID)
	if err != nil {
		t.Fatalf("NewWriter leaf: %v", err)
	}

	wantRoots := make([]collectionEntry, 0, totalDescriptors)
	leafRefs := make([]page.ChildRef, 0, numLeaves)
	leafFirstKeys := make([][]byte, 0, numLeaves)
	pageBuf := make([]byte, page.PageSize)
	for li := 0; li < numLeaves; li++ {
		clear(pageBuf)
		lb := node.NewBuilder(pageBuf, page.PageTypeLeaf)
		lb.SetPageID(0)
		for j := 0; j < entriesPerLeaf; j++ {
			idx := li*entriesPerLeaf + j
			key := []byte(fmt.Sprintf("collections/root/col-%04d/primary", idx))
			if j == 0 {
				leafFirstKeys = append(leafFirstKeys, append([]byte(nil), key...))
			}
			if err := lb.AddLeafEntry(key, nil, node.FlagPointer, descPtrs[idx]); err != nil {
				_ = lw.Close()
				t.Fatalf("add sys leaf entry %d: %v", idx, err)
			}
			wantRoots = append(wantRoots, collectionEntry{
				key:           append([]byte(nil), key...),
				sourceRootIDs: []uint64{colRootIDs[idx]},
			})
		}
		lb.Finish()
		lptr, err := lw.Append(0, nil, uint64(li+1), pageBuf)
		if err != nil {
			_ = lw.Close()
			t.Fatalf("append leaf %d: %v", li, err)
		}
		leafLogPtr, err := page.LeafLogPtrFromValuePtr(lptr)
		if err != nil {
			_ = lw.Close()
			t.Fatalf("LeafLogPtrFromValuePtr %d: %v", li, err)
		}
		leafRefs = append(leafRefs, page.LeafLogChildRef(leafLogPtr))
	}
	if err := lw.Close(); err != nil {
		t.Fatalf("close leaf writer: %v", err)
	}

	sysRootID, err := gen.allocator.Alloc(0)
	if err != nil {
		t.Fatalf("alloc sys root: %v", err)
	}
	sysBuf, err := p.GetForWrite(sysRootID)
	if err != nil {
		t.Fatalf("get sys root: %v", err)
	}
	ib := node.NewBuilder(sysBuf, page.PageTypeInternal)
	ib.SetPageID(sysRootID)
	for li, ref := range leafRefs {
		sep := leafFirstKeys[li]
		if li == 0 {
			sep = nil
		}
		if err := ib.AddInternalChildRef(sep, ref); err != nil {
			t.Fatalf("add internal child ref %d: %v", li, err)
		}
	}
	ib.Finish()

	valRaw, err := os.ReadFile(valSegPath)
	if err != nil {
		t.Fatalf("ReadFile val: %v", err)
	}
	leafRaw, err := os.ReadFile(leafSegPath)
	if err != nil {
		t.Fatalf("ReadFile leaf: %v", err)
	}
	valCounter := &fragReadaheadCountingReaderAt{base: bytes.NewReader(valRaw)}
	leafCounter := &fragReadaheadCountingReaderAt{base: bytes.NewReader(leafRaw)}

	if err := d.valueLogManager.RegisterRemoteReadOnlySegment(valFileID, valSegPath, int64(len(valRaw)), valCounter, nil); err != nil {
		t.Fatalf("RegisterRemoteReadOnlySegment val: %v", err)
	}
	if err := d.valueLogManager.RegisterRemoteReadOnlySegment(leafFileID, leafSegPath, int64(len(leafRaw)), leafCounter, nil); err != nil {
		t.Fatalf("RegisterRemoteReadOnlySegment leaf: %v", err)
	}

	d.mu.Lock()
	d.meta.SystemRootPageID = sysRootID
	d.mu.Unlock()
	if err := d.publishValueLogSetNoRefresh(); err != nil {
		t.Fatalf("publishValueLogSetNoRefresh: %v", err)
	}
	oldState := d.state.Load()
	nextState := *oldState
	nextState.SystemRootPageID = sysRootID
	d.state.Store(&nextState)
	d.publishSnapshotView(gen, &nextState, d.valueLogManager, nil)

	return fragReadaheadFixture{
		db:         d,
		sysRootID:  sysRootID,
		rootCount:  totalDescriptors,
		leafCount:  numLeaves,
		valFileID:  valFileID,
		leafFileID: leafFileID,
		valCount:   valCounter,
		leafCountR: leafCounter,
		wantRoots:  wantRoots,
	}
}

func TestIndexVacuumTriggerReport_PointerBackedDescriptorsUseReadAheadWindow(t *testing.T) {
	fx := buildFragReadaheadFixture(t, 0)
	ctx := context.Background()

	// Baseline: run unbuffered descriptor collection without ReadAheadWindow or
	// leaf-log read-ahead session.
	snap := fx.db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	baseStats, err := collectionRootFragmentationStatsWithContext(ctx, snap.idx, snap.state)
	_ = snap.Close()
	if err != nil {
		t.Fatalf("baseline collectionRootFragmentationStatsWithContext: %v", err)
	}
	unbufValCalls := fx.valCount.calls.Load()
	unbufLeafCalls := fx.leafCountR.calls.Load()
	unbufValMax := fx.valCount.maxRead.Load()
	unbufLeafMax := fx.leafCountR.maxRead.Load()
	t.Logf("collectionRootFragmentationStatsWithContext: valCalls=%d (maxRead=%d), leafCalls=%d (maxRead=%d)",
		unbufValCalls, unbufValMax, unbufLeafCalls, unbufLeafMax)

	// Production path: IndexVacuumTriggerReportContext must match the baseline
	// report identically while coalescing both outer-leaf and pointer-backed
	// descriptor reads through ReadAheadWindow.
	fx.valCount.reset()
	fx.leafCountR.reset()
	rep, err := fx.db.IndexVacuumTriggerReportContext(ctx)
	if err != nil {
		t.Fatalf("IndexVacuumTriggerReportContext: %v", err)
	}
	gotValCalls := fx.valCount.calls.Load()
	gotValMax := fx.valCount.maxRead.Load()
	gotLeafCalls := fx.leafCountR.calls.Load()
	gotLeafMax := fx.leafCountR.maxRead.Load()
	t.Logf("IndexVacuumTriggerReport: valCalls=%d (maxRead=%d), leafCalls=%d (maxRead=%d)",
		gotValCalls, gotValMax, gotLeafCalls, gotLeafMax)

	if rep.CollectionRootCount != uint64(fx.rootCount) ||
		rep.CollectionRootCount != baseStats.roots ||
		rep.CollectionRootPagerRoots != baseStats.pagerRoots ||
		rep.CollectionRootPages != baseStats.pages ||
		rep.CollectionRootLeafPages != baseStats.leafPages ||
		rep.CollectionRootInternalPages != baseStats.internalPages ||
		rep.CollectionRootMinPageID != baseStats.minPageID ||
		rep.CollectionRootMaxPageID != baseStats.maxPageID {
		t.Fatalf("report mismatch: rep=%+v baseStats=%+v", rep, baseStats)
	}
	if gotValCalls > 4 {
		t.Fatalf("pointer-backed descriptor reads issued %d ReadAt calls, want <= 4", gotValCalls)
	}
	if gotValMax < int64(valuelog.ReadAheadWindowSlotBytes) {
		t.Fatalf("pointer-backed descriptor max ReadAt=%d, want >= %d", gotValMax, valuelog.ReadAheadWindowSlotBytes)
	}
	if gotLeafCalls > 4 {
		t.Fatalf("outer-leaf reads issued %d ReadAt calls, want <= 4", gotLeafCalls)
	}
	if gotLeafMax < int64(valuelog.ReadAheadWindowSlotBytes) {
		t.Fatalf("outer-leaf max ReadAt=%d, want >= %d", gotLeafMax, valuelog.ReadAheadWindowSlotBytes)
	}
}

func TestVacuumCollectCollectionEntriesFromRoot_RawManagerUsesReadAheadWindow(t *testing.T) {
	fx := buildFragReadaheadFixture(t, 0)
	fx.valCount.reset()
	fx.leafCountR.reset()

	entries, err := vacuumCollectCollectionEntriesFromRoot(context.Background(), fx.db.idx.Load().pager, fx.db.valueLogManager, fx.sysRootID)
	if err != nil {
		t.Fatalf("vacuumCollectCollectionEntriesFromRoot(raw manager): %v", err)
	}
	if len(entries) != len(fx.wantRoots) {
		t.Fatalf("entries=%d want=%d", len(entries), len(fx.wantRoots))
	}
	for i := range entries {
		if !bytes.Equal(entries[i].key, fx.wantRoots[i].key) || len(entries[i].sourceRootIDs) != 1 || entries[i].sourceRootIDs[0] != fx.wantRoots[i].sourceRootIDs[0] {
			t.Fatalf("entry[%d]=%+v want=%+v", i, entries[i], fx.wantRoots[i])
		}
	}

	gotValCalls := fx.valCount.calls.Load()
	gotValMax := fx.valCount.maxRead.Load()
	gotLeafCalls := fx.leafCountR.calls.Load()
	gotLeafMax := fx.leafCountR.maxRead.Load()
	t.Logf("rawManager: valCalls=%d (maxRead=%d), leafCalls=%d (maxRead=%d)",
		gotValCalls, gotValMax, gotLeafCalls, gotLeafMax)

	if gotValCalls > 4 {
		t.Fatalf("raw manager pointer-backed descriptor reads issued %d ReadAt calls, want <= 4", gotValCalls)
	}
	if gotValMax < int64(valuelog.ReadAheadWindowSlotBytes) {
		t.Fatalf("raw manager descriptor max ReadAt=%d, want >= %d", gotValMax, valuelog.ReadAheadWindowSlotBytes)
	}
	if gotLeafCalls > 4 {
		t.Fatalf("raw manager outer-leaf reads issued %d ReadAt calls, want <= 4", gotLeafCalls)
	}
	if gotLeafMax < int64(valuelog.ReadAheadWindowSlotBytes) {
		t.Fatalf("raw manager outer-leaf max ReadAt=%d, want >= %d", gotLeafMax, valuelog.ReadAheadWindowSlotBytes)
	}
}

func TestIndexVacuumTriggerReport_ReusesSnapshotLeafPageReadCache(t *testing.T) {
	fx := buildFragReadaheadFixture(t, 4096)
	ctx := context.Background()

	// leafPageReadCache uses two-miss probation: the first pass arms admission
	// and subsequent passes admit the outer leaves before reads hit cache.
	fx.leafCountR.reset()
	first, err := fx.db.IndexVacuumTriggerReportContext(ctx)
	if err != nil {
		t.Fatalf("first IndexVacuumTriggerReportContext: %v", err)
	}
	firstLeafCalls := fx.leafCountR.calls.Load()
	if firstLeafCalls == 0 {
		t.Fatalf("expected cold first report to read outer leaves")
	}

	fx.leafCountR.reset()
	if _, err := fx.db.IndexVacuumTriggerReportContext(ctx); err != nil {
		t.Fatalf("second IndexVacuumTriggerReportContext: %v", err)
	}
	secondLeafCalls := fx.leafCountR.calls.Load()

	hitsBeforeThird := fx.db.leafPageReadCache.totalHits()
	fx.leafCountR.reset()
	third, err := fx.db.IndexVacuumTriggerReportContext(ctx)
	if err != nil {
		t.Fatalf("third IndexVacuumTriggerReportContext: %v", err)
	}
	thirdLeafCalls := fx.leafCountR.calls.Load()
	thirdHits := fx.db.leafPageReadCache.totalHits() - hitsBeforeThird
	t.Logf("leafPageReadCache reuse: leafCalls %d -> %d -> %d, thirdHits=%d", firstLeafCalls, secondLeafCalls, thirdLeafCalls, thirdHits)
	if thirdLeafCalls != 0 {
		t.Fatalf("expected warm third report to reuse snap.reader leafPageReadCache with 0 leaf ReadAt calls, got %d (thirdHits=%d)", thirdLeafCalls, thirdHits)
	}
	if thirdHits < uint64(fx.leafCount) {
		t.Fatalf("expected at least %d leafPageReadCache hits on warm third report, got %d", fx.leafCount, thirdHits)
	}
	if third.CollectionRootCount != first.CollectionRootCount || third.CollectionRootPages != first.CollectionRootPages {
		t.Fatalf("warm report mismatch: first=%+v third=%+v", first, third)
	}
}

type fragReadaheadErrorWindowReader struct {
	err       error
	sawWindow atomic.Bool
}

func (r *fragReadaheadErrorWindowReader) Read(page.ValuePtr) ([]byte, error)       { return nil, r.err }
func (r *fragReadaheadErrorWindowReader) ReadUnsafe(page.ValuePtr) ([]byte, error) { return nil, r.err }
func (r *fragReadaheadErrorWindowReader) ReadUnsafeToWithWindow(_ page.ValuePtr, _ []byte, win *valuelog.ReadAheadWindow) ([]byte, bool, error) {
	if win != nil {
		r.sawWindow.Store(true)
	}
	return nil, false, r.err
}

func TestVacuumCollectionRootDescriptorValue_PassesWindowToReader(t *testing.T) {
	wantErr := errors.New("boom")
	errReader := &fragReadaheadErrorWindowReader{err: wantErr}
	var win valuelog.ReadAheadWindow
	defer win.Reset()
	_, _, err := vacuumCollectionRootDescriptorValue(
		errReader,
		[]byte("collections/root/x/primary"),
		nil,
		page.ValuePtr{FileID: 1, Offset: 4},
		node.FlagPointer,
		nil,
		&win,
	)
	if !errors.Is(err, wantErr) {
		t.Fatalf("err=%v want errors.Is(_, %v)", err, wantErr)
	}
	if !errReader.sawWindow.Load() {
		t.Fatalf("expected ReadUnsafeToWithWindow to receive non-nil ReadAheadWindow")
	}
}

func TestVacuumCollectCollectionEntriesFromRoot_ErrorAndCancelPropagation(t *testing.T) {
	fx := buildFragReadaheadFixture(t, 0)
	wantErr := errors.New("boom")
	errReader := &fragReadaheadErrorWindowReader{err: wantErr}

	_, err := vacuumCollectCollectionEntriesFromRoot(
		context.Background(),
		fx.db.idx.Load().pager,
		errReader,
		fx.sysRootID,
	)
	if !errors.Is(err, wantErr) {
		t.Fatalf("error reader err=%v want errors.Is(_, %v)", err, wantErr)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = vacuumCollectCollectionEntriesFromRoot(ctx, fx.db.idx.Load().pager, fx.db.valueLogManager, fx.sysRootID)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx err=%v want context.Canceled", err)
	}
}

func TestVacuumCollectCollectionEntriesFromRoot_InlineDoesNotAllocateDescriptorWindow(t *testing.T) {
	d, err := Open(Options{
		Dir:                        t.TempDir(),
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: false,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	gen := d.idx.Load()
	p := gen.pager
	colID, err := gen.allocator.Alloc(0)
	if err != nil {
		t.Fatalf("alloc col root: %v", err)
	}
	cbuf, err := p.GetForWrite(colID)
	if err != nil {
		t.Fatalf("get col root: %v", err)
	}
	cb := node.NewBuilder(cbuf, page.PageTypeLeaf)
	cb.SetPageID(colID)
	if err := cb.AddLeafEntry([]byte("k"), []byte("v"), node.FlagInline, page.ValuePtr{}); err != nil {
		t.Fatalf("add col entry: %v", err)
	}
	cb.Finish()

	sysRootID, err := gen.allocator.Alloc(0)
	if err != nil {
		t.Fatalf("alloc sys root: %v", err)
	}
	sbuf, err := p.GetForWrite(sysRootID)
	if err != nil {
		t.Fatalf("get sys root: %v", err)
	}
	sb := node.NewBuilder(sbuf, page.PageTypeLeaf)
	sb.SetPageID(sysRootID)
	if err := sb.AddLeafEntry([]byte("collections/root/inline/primary"), encodeCollectionRootDescriptorRootID(colID), node.FlagInline, page.ValuePtr{}); err != nil {
		t.Fatalf("add inline descriptor: %v", err)
	}
	sb.Finish()

	ctx := context.Background()
	var snapReaderIface tree.ValueLogReader = valueReader{vlogs: snapshotLogs{Set: &valuelog.Set{}}}
	var plainReaderIface tree.ValueLogReader = valueReader{vlogs: &valuelog.Set{}}

	// Warm pools/caches before measuring allocations.
	if entries, err := vacuumCollectCollectionEntriesFromRoot(ctx, p, snapReaderIface, sysRootID); err != nil || len(entries) != 1 {
		t.Fatalf("warm snap scan: entries=%d err=%v", len(entries), err)
	}
	if entries, err := vacuumCollectCollectionEntriesFromRoot(ctx, p, plainReaderIface, sysRootID); err != nil || len(entries) != 1 {
		t.Fatalf("warm plain scan: entries=%d err=%v", len(entries), err)
	}

	snapAllocs := testing.AllocsPerRun(200, func() {
		entries, err := vacuumCollectCollectionEntriesFromRoot(ctx, p, snapReaderIface, sysRootID)
		if err != nil || len(entries) != 1 {
			t.Fatalf("snap scan: entries=%d err=%v", len(entries), err)
		}
	})
	plainAllocs := testing.AllocsPerRun(200, func() {
		entries, err := vacuumCollectCollectionEntriesFromRoot(ctx, p, plainReaderIface, sysRootID)
		if err != nil || len(entries) != 1 {
			t.Fatalf("plain scan: entries=%d err=%v", len(entries), err)
		}
	})
	t.Logf("inline scan: snapAllocs=%v plainAllocs=%v", snapAllocs, plainAllocs)
	if delta := snapAllocs - plainAllocs; delta >= 2 {
		t.Fatalf("inline snapshotLogs scan allocated %v allocs/op vs plain %v (delta=%v >= 2); snapshotFrame/ReadAheadWindow must not allocate for inline descriptors",
			snapAllocs, plainAllocs, delta)
	}
	inlineKey := []byte("collections/root/inline/primary")
	inlineVal := encodeCollectionRootDescriptorRootID(colID)
	inlineValAllocs := testing.AllocsPerRun(200, func() {
		got, _, err := vacuumCollectionRootDescriptorValue(snapReaderIface, inlineKey, inlineVal, page.ValuePtr{}, node.FlagInline, nil, nil)
		if err != nil || len(got) != 8 {
			t.Fatalf("inline descriptor value: len=%d err=%v", len(got), err)
		}
	})
	if inlineValAllocs != 0 {
		t.Fatalf("inline vacuumCollectionRootDescriptorValue allocated %v allocs/op, want 0", inlineValAllocs)
	}
}

func TestIterator_UncompactedOuterLeafShortScanAvoids128KiBReadAhead(t *testing.T) {
	d, err := Open(Options{
		Dir:                        t.TempDir(),
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPageReadCacheEntries:   0,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	gen := d.idx.Load()
	p := gen.pager
	segDir := t.TempDir()

	buildUserTree := func(segSeq uint32, numLeaves, entriesPerLeaf, gapDummyPages int) (uint64, *fragReadaheadCountingReaderAt, [][]byte, [][]byte) {
		t.Helper()
		fileID, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, segSeq)
		if err != nil {
			t.Fatalf("EncodeFileID(%d): %v", segSeq, err)
		}
		segPath := fmt.Sprintf("%s/value-l%d-%06d.log", segDir, rewriteLeafLogLaneID, segSeq)
		lw, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			t.Fatalf("NewWriter(%d): %v", segSeq, err)
		}

		wantKeys := make([][]byte, 0, numLeaves*entriesPerLeaf)
		wantVals := make([][]byte, 0, numLeaves*entriesPerLeaf)
		leafRefs := make([]page.ChildRef, 0, numLeaves)
		leafFirstKeys := make([][]byte, 0, numLeaves)
		pageBuf := make([]byte, page.PageSize)
		dummyBuf := bytes.Repeat([]byte("stale-leaf-padding-"), page.PageSize/19+1)[:page.PageSize]
		rid := uint64(1)

		for li := 0; li < numLeaves; li++ {
			clear(pageBuf)
			lb := node.NewBuilder(pageBuf, page.PageTypeLeaf)
			lb.SetPageID(0)
			for j := 0; j < entriesPerLeaf; j++ {
				idx := li*entriesPerLeaf + j
				key := []byte(fmt.Sprintf("k-%06d", idx))
				val := bytes.Repeat([]byte{byte('a' + (idx % 26))}, 100)
				if j == 0 {
					leafFirstKeys = append(leafFirstKeys, append([]byte(nil), key...))
				}
				if err := lb.AddLeafEntry(key, val, node.FlagInline, page.ValuePtr{}); err != nil {
					_ = lw.Close()
					t.Fatalf("AddLeafEntry(%d): %v", idx, err)
				}
				wantKeys = append(wantKeys, key)
				wantVals = append(wantVals, val)
			}
			lb.Finish()
			lptr, err := lw.Append(0, nil, rid, pageBuf)
			rid++
			if err != nil {
				_ = lw.Close()
				t.Fatalf("append leaf %d: %v", li, err)
			}
			leafLogPtr, err := page.LeafLogPtrFromValuePtr(lptr)
			if err != nil {
				_ = lw.Close()
				t.Fatalf("LeafLogPtrFromValuePtr %d: %v", li, err)
			}
			leafRefs = append(leafRefs, page.LeafLogChildRef(leafLogPtr))

			for g := 0; g < gapDummyPages; g++ {
				if _, err := lw.Append(0, nil, rid, dummyBuf); err != nil {
					_ = lw.Close()
					t.Fatalf("append gap dummy (%d,%d): %v", li, g, err)
				}
				rid++
			}
		}
		if err := lw.Close(); err != nil {
			t.Fatalf("close leaf writer(%d): %v", segSeq, err)
		}

		rootID, err := gen.allocator.Alloc(0)
		if err != nil {
			t.Fatalf("alloc user root(%d): %v", segSeq, err)
		}
		rootBuf, err := p.GetForWrite(rootID)
		if err != nil {
			t.Fatalf("get user root(%d): %v", segSeq, err)
		}
		ib := node.NewBuilder(rootBuf, page.PageTypeInternal)
		ib.SetPageID(rootID)
		for li, ref := range leafRefs {
			sep := leafFirstKeys[li]
			if li == 0 {
				sep = nil
			}
			if err := ib.AddInternalChildRef(sep, ref); err != nil {
				t.Fatalf("AddInternalChildRef(%d): %v", li, err)
			}
		}
		ib.Finish()

		raw, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("ReadFile(%d): %v", segSeq, err)
		}
		counter := &fragReadaheadCountingReaderAt{base: bytes.NewReader(raw)}
		if err := d.valueLogManager.RegisterRemoteReadOnlySegment(fileID, segPath, int64(len(raw)), counter, nil); err != nil {
			t.Fatalf("RegisterRemoteReadOnlySegment(%d): %v", segSeq, err)
		}
		return rootID, counter, wantKeys, wantVals
	}

	publishUserRoot := func(rootID uint64) {
		t.Helper()
		d.mu.Lock()
		d.meta.UserRootPageID = rootID
		d.mu.Unlock()
		if err := d.publishValueLogSetNoRefresh(); err != nil {
			t.Fatalf("publishValueLogSetNoRefresh: %v", err)
		}
		oldState := d.state.Load()
		nextState := *oldState
		nextState.RootPageID = rootID
		d.state.Store(&nextState)
		d.publishSnapshotView(gen, &nextState, d.valueLogManager, nil)
	}

	// 1. Uncompacted scattered outer leaves (gap = 16 * 4 KiB = ~64 KiB between live leaves).
	// A 50-key short scan spans 3-4 scattered leaves and must NOT trigger 128 KiB refills.
	scatteredRoot, scatteredCounter, scatteredKeys, scatteredVals := buildUserTree(9101, 24, 20, 16)
	publishUserRoot(scatteredRoot)
	scatteredCounter.reset()

	it, err := d.Iterator(scatteredKeys[10], nil)
	if err != nil {
		t.Fatalf("scattered Iterator: %v", err)
	}
	const shortScanKeys = 50
	seen := 0
	for ; it.Valid() && seen < shortScanKeys; it.Next() {
		wantIdx := 10 + seen
		if !bytes.Equal(it.Key(), scatteredKeys[wantIdx]) || !bytes.Equal(it.Value(), scatteredVals[wantIdx]) {
			_ = it.Close()
			t.Fatalf("scattered scan mismatch at %d", seen)
		}
		seen++
	}
	if err := it.Error(); err != nil {
		_ = it.Close()
		t.Fatalf("scattered Iterator error: %v", err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("scattered Iterator Close: %v", err)
	}
	if seen != shortScanKeys {
		t.Fatalf("scattered scan read %d keys, want %d", seen, shortScanKeys)
	}
	gotScatteredMax := scatteredCounter.maxRead.Load()
	gotScatteredTotal := scatteredCounter.total.Load()
	gotScatteredCalls := scatteredCounter.calls.Load()
	t.Logf("scattered 50-key scan: calls=%d maxRead=%d total=%d", gotScatteredCalls, gotScatteredMax, gotScatteredTotal)
	if gotScatteredMax >= 32<<10 {
		t.Fatalf("scattered 50-key outer-leaf scan maxRead=%d, want < %d (avoid 128 KiB read-ahead)", gotScatteredMax, 32<<10)
	}
	if gotScatteredTotal >= 64<<10 {
		t.Fatalf("scattered 50-key outer-leaf scan total=%d, want < %d", gotScatteredTotal, 64<<10)
	}

	// 2. Contiguous sequential outer leaves: full forward and reverse scans must
	// ramp all the way up to ReadAheadWindowSlotBytes (128 KiB).
	seqRoot, seqCounter, seqKeys, seqVals := buildUserTree(9102, 80, 20, 0)
	publishUserRoot(seqRoot)

	seqCounter.reset()
	seqIt, err := d.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("sequential Iterator: %v", err)
	}
	seqSeen := 0
	for ; seqIt.Valid(); seqIt.Next() {
		if !bytes.Equal(seqIt.Key(), seqKeys[seqSeen]) || !bytes.Equal(seqIt.Value(), seqVals[seqSeen]) {
			_ = seqIt.Close()
			t.Fatalf("sequential scan mismatch at %d", seqSeen)
		}
		seqSeen++
	}
	if err := seqIt.Error(); err != nil {
		_ = seqIt.Close()
		t.Fatalf("sequential Iterator error: %v", err)
	}
	if err := seqIt.Close(); err != nil {
		t.Fatalf("sequential Iterator Close: %v", err)
	}
	if seqSeen != len(seqKeys) {
		t.Fatalf("sequential scan read %d keys, want %d", seqSeen, len(seqKeys))
	}
	gotSeqMax := seqCounter.maxRead.Load()
	gotSeqCalls := seqCounter.calls.Load()
	t.Logf("sequential forward full scan (%d leaves): calls=%d maxRead=%d total=%d", 80, gotSeqCalls, gotSeqMax, seqCounter.total.Load())
	if gotSeqMax != int64(valuelog.ReadAheadWindowSlotBytes) {
		t.Fatalf("sequential forward full scan maxRead=%d, want %d", gotSeqMax, valuelog.ReadAheadWindowSlotBytes)
	}

	// Full reverse sequential scan must also ramp up to 128 KiB.
	seqCounter.reset()
	revIt, err := d.ReverseIterator(nil, nil)
	if err != nil {
		t.Fatalf("sequential ReverseIterator: %v", err)
	}
	revSeen := 0
	for ; revIt.Valid(); revIt.Next() {
		wantIdx := len(seqKeys) - 1 - revSeen
		if !bytes.Equal(revIt.Key(), seqKeys[wantIdx]) || !bytes.Equal(revIt.Value(), seqVals[wantIdx]) {
			_ = revIt.Close()
			t.Fatalf("reverse sequential scan mismatch at %d", revSeen)
		}
		revSeen++
	}
	if err := revIt.Error(); err != nil {
		_ = revIt.Close()
		t.Fatalf("sequential ReverseIterator error: %v", err)
	}
	if err := revIt.Close(); err != nil {
		t.Fatalf("sequential ReverseIterator Close: %v", err)
	}
	if revSeen != len(seqKeys) {
		t.Fatalf("reverse sequential scan read %d keys, want %d", revSeen, len(seqKeys))
	}
	gotRevMax := seqCounter.maxRead.Load()
	t.Logf("sequential reverse full scan (%d leaves): calls=%d maxRead=%d total=%d", 80, seqCounter.calls.Load(), gotRevMax, seqCounter.total.Load())
	if gotRevMax != int64(valuelog.ReadAheadWindowSlotBytes) {
		t.Fatalf("sequential reverse full scan maxRead=%d, want %d", gotRevMax, valuelog.ReadAheadWindowSlotBytes)
	}
}

func BenchmarkIterator_SequentialOuterLeafFullScan(b *testing.B) {
	const (
		numLeaves      = 400
		entriesPerLeaf = 20
		totalKeys      = numLeaves * entriesPerLeaf
	)

	d, err := Open(Options{
		Dir:                        b.TempDir(),
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPageReadCacheEntries:   0,
	})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	gen := d.idx.Load()
	p := gen.pager
	segDir := b.TempDir()

	fileID, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 9201)
	if err != nil {
		b.Fatalf("EncodeFileID: %v", err)
	}
	segPath := fmt.Sprintf("%s/value-l%d-%06d.log", segDir, rewriteLeafLogLaneID, 9201)
	lw, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		b.Fatalf("NewWriter: %v", err)
	}

	leafRefs := make([]page.ChildRef, 0, numLeaves)
	leafFirstKeys := make([][]byte, 0, numLeaves)
	pageBuf := make([]byte, page.PageSize)
	for li := 0; li < numLeaves; li++ {
		clear(pageBuf)
		lb := node.NewBuilder(pageBuf, page.PageTypeLeaf)
		lb.SetPageID(0)
		for j := 0; j < entriesPerLeaf; j++ {
			idx := li*entriesPerLeaf + j
			key := []byte(fmt.Sprintf("k-%08d", idx))
			val := bytes.Repeat([]byte{byte('a' + (idx % 26))}, 128)
			if j == 0 {
				leafFirstKeys = append(leafFirstKeys, append([]byte(nil), key...))
			}
			if err := lb.AddLeafEntry(key, val, node.FlagInline, page.ValuePtr{}); err != nil {
				_ = lw.Close()
				b.Fatalf("AddLeafEntry(%d): %v", idx, err)
			}
		}
		lb.Finish()
		lptr, err := lw.Append(0, nil, uint64(li+1), pageBuf)
		if err != nil {
			_ = lw.Close()
			b.Fatalf("append leaf %d: %v", li, err)
		}
		leafLogPtr, err := page.LeafLogPtrFromValuePtr(lptr)
		if err != nil {
			_ = lw.Close()
			b.Fatalf("LeafLogPtrFromValuePtr %d: %v", li, err)
		}
		leafRefs = append(leafRefs, page.LeafLogChildRef(leafLogPtr))
	}
	if err := lw.Close(); err != nil {
		b.Fatalf("close leaf writer: %v", err)
	}

	// Build a 2-level internal tree (80 children per internal page).
	const fanout = 80
	var midRefs []page.ChildRef
	var midKeys [][]byte
	for start := 0; start < numLeaves; start += fanout {
		end := min(numLeaves, start+fanout)
		midID, err := gen.allocator.Alloc(0)
		if err != nil {
			b.Fatalf("alloc mid node: %v", err)
		}
		midBuf, err := p.GetForWrite(midID)
		if err != nil {
			b.Fatalf("get mid node: %v", err)
		}
		ib := node.NewBuilder(midBuf, page.PageTypeInternal)
		ib.SetPageID(midID)
		for li := start; li < end; li++ {
			sep := leafFirstKeys[li]
			if li == start {
				sep = nil
			}
			if err := ib.AddInternalChildRef(sep, leafRefs[li]); err != nil {
				b.Fatalf("AddInternalChildRef mid(%d): %v", li, err)
			}
		}
		ib.Finish()
		midRefs = append(midRefs, page.PageChildRef(midID))
		midKeys = append(midKeys, leafFirstKeys[start])
	}

	rootID, err := gen.allocator.Alloc(0)
	if err != nil {
		b.Fatalf("alloc root: %v", err)
	}
	rootBuf, err := p.GetForWrite(rootID)
	if err != nil {
		b.Fatalf("get root: %v", err)
	}
	rb := node.NewBuilder(rootBuf, page.PageTypeInternal)
	rb.SetPageID(rootID)
	for i, ref := range midRefs {
		sep := midKeys[i]
		if i == 0 {
			sep = nil
		}
		if err := rb.AddInternalChildRef(sep, ref); err != nil {
			b.Fatalf("AddInternalChildRef root(%d): %v", i, err)
		}
	}
	rb.Finish()

	segFile, err := os.Open(segPath)
	if err != nil {
		b.Fatalf("Open seg: %v", err)
	}
	defer func() { _ = segFile.Close() }()
	info, err := segFile.Stat()
	if err != nil {
		b.Fatalf("Stat seg: %v", err)
	}
	if err := d.valueLogManager.RegisterRemoteReadOnlySegment(fileID, segPath, info.Size(), segFile, nil); err != nil {
		b.Fatalf("RegisterRemoteReadOnlySegment: %v", err)
	}

	d.mu.Lock()
	d.meta.UserRootPageID = rootID
	d.mu.Unlock()
	if err := d.publishValueLogSetNoRefresh(); err != nil {
		b.Fatalf("publishValueLogSetNoRefresh: %v", err)
	}
	oldState := d.state.Load()
	nextState := *oldState
	nextState.RootPageID = rootID
	d.state.Store(&nextState)
	d.publishSnapshotView(gen, &nextState, d.valueLogManager, nil)

	b.Run("UnmappedForward", func(b *testing.B) {
		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			it, err := d.Iterator(nil, nil)
			if err != nil {
				b.Fatalf("Iterator: %v", err)
			}
			n := 0
			for ; it.Valid(); it.Next() {
				sink += len(it.Key()) + len(it.Value())
				n++
			}
			if err := it.Error(); err != nil {
				_ = it.Close()
				b.Fatalf("Iterator error: %v", err)
			}
			if err := it.Close(); err != nil {
				b.Fatalf("Iterator Close: %v", err)
			}
			if n != totalKeys {
				b.Fatalf("got %d keys, want %d", n, totalKeys)
			}
		}
		if sink == 0 {
			b.Fatal("unexpected zero sink")
		}
	})

	b.Run("UnmappedReverse", func(b *testing.B) {
		var sink int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			it, err := d.ReverseIterator(nil, nil)
			if err != nil {
				b.Fatalf("ReverseIterator: %v", err)
			}
			n := 0
			for ; it.Valid(); it.Next() {
				sink += len(it.Key()) + len(it.Value())
				n++
			}
			if err := it.Error(); err != nil {
				_ = it.Close()
				b.Fatalf("ReverseIterator error: %v", err)
			}
			if err := it.Close(); err != nil {
				b.Fatalf("ReverseIterator Close: %v", err)
			}
			if n != totalKeys {
				b.Fatalf("got %d keys, want %d", n, totalKeys)
			}
		}
		if sink == 0 {
			b.Fatal("unexpected zero sink")
		}
	})
}
