package zipper

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/valuelog"
)

type trackedLeafViewLease struct {
	active   *atomic.Int64
	released atomic.Bool
}

func (l *trackedLeafViewLease) ReleaseLeafLogPageView() {
	if l == nil {
		return
	}
	if l.released.CompareAndSwap(false, true) {
		l.active.Add(-1)
	}
}

// countingPrefetchLeafReader wraps a real valuelog.Manager (with IntegrityVerify
// enabled) and implements LeafPageBatchReader + optional LeafPageUnsafeViewReader
// so tests can verify activation, physical read order, grouped-frame dedup, and
// view-lease unwind on mid-window errors.
type countingPrefetchLeafReader struct {
	mgr *valuelog.Manager

	mu                sync.Mutex
	batchCalls        int
	singleCalls       int
	viewHits          int
	batchLens         []int
	physicalBatchPtrs [][]page.ValuePtr

	// Optional cached view pages for mixed view-hit + batch-miss tests.
	viewPages    map[page.ValuePtr][]byte
	activeLeases atomic.Int64

	// Optional override for synthetic page-level corruption tests.
	overridePage map[page.ValuePtr][]byte
	// Optional simulated internal cache hits inside ReadLeafPagesBatchTo.
	simulatedCacheHitPtrs map[page.LeafLogPtr]bool
}

func (r *countingPrefetchLeafReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	r.mu.Lock()
	r.singleCalls++
	r.mu.Unlock()
	if r.overridePage != nil {
		if p, ok := r.overridePage[ptr]; ok {
			return append([]byte(nil), p...), nil
		}
	}
	return r.mgr.ReadUnsafe(ptr)
}

func (r *countingPrefetchLeafReader) ReadUnsafeTo(ptr page.ValuePtr, dst []byte) ([]byte, bool, error) {
	r.mu.Lock()
	r.singleCalls++
	r.mu.Unlock()
	if r.overridePage != nil {
		if p, ok := r.overridePage[ptr]; ok {
			if cap(dst) >= len(p) {
				dst = dst[:len(p)]
				copy(dst, p)
				return dst, true, nil
			}
			return append([]byte(nil), p...), false, nil
		}
	}
	return r.mgr.ReadUnsafeTo(ptr, dst)
}

func (r *countingPrefetchLeafReader) ReadUnsafeView(ptr page.ValuePtr) ([]byte, LeafPageViewLease, bool, error) {
	if r.viewPages == nil {
		return nil, nil, false, nil
	}
	p, ok := r.viewPages[ptr]
	if !ok {
		return nil, nil, false, nil
	}
	r.mu.Lock()
	r.viewHits++
	r.mu.Unlock()
	r.activeLeases.Add(1)
	return p, &trackedLeafViewLease{active: &r.activeLeases}, true, nil
}

func (r *countingPrefetchLeafReader) ReadLeafPagesBatchTo(ptrs []page.LeafLogPtr, dst [][]byte, cacheHitsOut []bool) ([][]byte, int, error) {
	if len(ptrs) == 0 {
		return dst[:0], 0, nil
	}
	if cap(dst) < len(ptrs) {
		dst = make([][]byte, len(ptrs))
	} else {
		dst = dst[:len(ptrs)]
	}
	if len(cacheHitsOut) > 0 {
		clearLen := len(ptrs)
		if clearLen > len(cacheHitsOut) {
			clearLen = len(cacheHitsOut)
		}
		clear(cacheHitsOut[:clearLen])
	}

	// Pre-sort by (FileID, Offset, RecordLength, SubIndex) mirroring engine/db.
	order := make([]int, len(ptrs))
	for i := range order {
		order[i] = i
	}
	for i := 1; i < len(order); i++ {
		keyIdx := order[i]
		keyPtr := ptrs[keyIdx]
		j := i - 1
		for j >= 0 && compareTestLeafLogPtrPhysical(keyPtr, ptrs[order[j]]) < 0 {
			order[j+1] = order[j]
			j--
		}
		order[j+1] = keyIdx
	}

	sortedPtrs := make([]page.ValuePtr, len(ptrs))
	sortedDst := make([][]byte, len(ptrs))
	for i, slot := range order {
		sortedPtrs[i] = ptrs[slot].ValuePtr()
		if dst[slot] != nil {
			sortedDst[i] = dst[slot][:0]
		}
	}

	r.mu.Lock()
	r.batchCalls++
	r.batchLens = append(r.batchLens, len(ptrs))
	r.physicalBatchPtrs = append(r.physicalBatchPtrs, append([]page.ValuePtr(nil), sortedPtrs...))
	r.mu.Unlock()

	var (
		sortedVals [][]byte
		err        error
	)
	if r.overridePage != nil {
		sortedVals = make([][]byte, len(sortedPtrs))
		for i, vp := range sortedPtrs {
			if p, ok := r.overridePage[vp]; ok {
				sortedVals[i] = append(sortedDst[i][:0], p...)
				continue
			}
			val, readErr := r.mgr.ReadUnsafeAppend(vp, sortedDst[i][:0])
			if readErr != nil {
				return nil, 0, readErr
			}
			sortedVals[i] = val
		}
	} else {
		set := r.mgr.CurrentSetNoRefresh()
		if set != nil {
			var win valuelog.ReadAheadWindow
			sortedVals, err = set.ReadUnsafeAppendBatchWithWindow(sortedPtrs, sortedDst, &win)
			_ = r.mgr.Release(set)
		} else {
			sortedVals, err = r.mgr.ReadUnsafeAppendBatch(sortedPtrs, sortedDst)
		}
		if err != nil {
			return nil, 0, err
		}
	}

	cacheHits := 0
	for i, slot := range order {
		dst[slot] = sortedVals[i]
		if r.simulatedCacheHitPtrs != nil && r.simulatedCacheHitPtrs[ptrs[slot]] {
			if slot < len(cacheHitsOut) {
				cacheHitsOut[slot] = true
			}
			cacheHits++
		}
	}
	return dst, cacheHits, nil
}

func compareTestLeafLogPtrPhysical(a, b page.LeafLogPtr) int {
	fa, fb := a.ValueLogFileID(), b.ValueLogFileID()
	if fa != fb {
		if fa < fb {
			return -1
		}
		return 1
	}
	if a.Offset != b.Offset {
		if a.Offset < b.Offset {
			return -1
		}
		return 1
	}
	la, lb := a.RecordLength(), b.RecordLength()
	if la != lb {
		if la < lb {
			return -1
		}
		return 1
	}
	if a.SubIndex != b.SubIndex {
		if a.SubIndex < b.SubIndex {
			return -1
		}
		return 1
	}
	return 0
}

type nonBatchLeafReaderAdapter struct {
	inner LeafPageReader
}

func (a *nonBatchLeafReaderAdapter) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	return a.inner.ReadUnsafe(ptr)
}

func (a *nonBatchLeafReaderAdapter) ReadUnsafeTo(ptr page.ValuePtr, dst []byte) ([]byte, bool, error) {
	if r, ok := a.inner.(leafPageUnsafeToReader); ok {
		return r.ReadUnsafeTo(ptr, dst)
	}
	b, err := a.inner.ReadUnsafe(ptr)
	return b, false, err
}

type prefetchTestAllocator struct {
	p *pager.Pager
}

func (a *prefetchTestAllocator) Alloc(hint uint64) (uint64, error) {
	return a.p.Alloc(1)
}

type prefetchTestLeafLog struct {
	mu      sync.Mutex
	pages   map[page.LeafLogPtr][]byte
	next    uint64
	failAt  int
	appends int
	failErr error
}

func newPrefetchTestLeafLog() *prefetchTestLeafLog {
	return &prefetchTestLeafLog{
		pages: make(map[page.LeafLogPtr][]byte),
		next:  64,
	}
}

func (l *prefetchTestLeafLog) AppendLeafPage(leafPage []byte) (page.LeafLogPtr, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.appends++
	if l.failErr != nil && l.appends >= l.failAt {
		return page.LeafLogPtr{}, l.failErr
	}
	ptr := page.LeafLogPtr{FileID: 77, Offset: l.next, RecordLengthHint: page.PageSize}
	l.next += page.PageSize + 32
	l.pages[ptr] = append([]byte(nil), leafPage...)
	return ptr, nil
}

func (l *prefetchTestLeafLog) AppendLeafPages(leafPages [][]byte) ([]page.LeafLogPtr, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]page.LeafLogPtr, len(leafPages))
	for i, lp := range leafPages {
		l.appends++
		if l.failErr != nil && l.appends >= l.failAt {
			return nil, l.failErr
		}
		ptr := page.LeafLogPtr{FileID: 77, Offset: l.next, RecordLengthHint: page.PageSize}
		l.next += page.PageSize + 32
		l.pages[ptr] = append([]byte(nil), lp...)
		out[i] = ptr
	}
	return out, nil
}

func buildPrefetchLeafPage(t *testing.T, leafIdx int, entries int) []byte {
	t.Helper()
	buf := make([]byte, page.PageSize)
	b := node.NewBuilder(buf, page.PageTypeLeaf)
	b.SetPageID(0)
	for e := 0; e < entries; e++ {
		k := fmt.Sprintf("key-%04d-%03d", leafIdx, e)
		v := fmt.Sprintf("val-%04d-%03d-%s", leafIdx, e, strings.Repeat("v", 24))
		if err := b.AddLeafEntry([]byte(k), []byte(v), node.FlagInline, page.ValuePtr{}); err != nil {
			t.Fatalf("AddLeafEntry(%d,%d): %v", leafIdx, e, err)
		}
	}
	b.FinishNoNode()
	return buf
}

type shuffledOuterLeafFixture struct {
	dir           string
	segPath       string
	mgr           *valuelog.Manager
	pager         *pager.Pager
	rootID        uint64
	logicalPtrs   []page.LeafLogPtr
	logicalPages  [][]byte
	firstKeys     [][]byte
	totalLeaves   int
	prefixCompInt bool
}

func newShuffledOuterLeafFixture(t *testing.T, numFrames, frameK int, prefixCompInternal bool) *shuffledOuterLeafFixture {
	t.Helper()
	dir := t.TempDir()
	totalLeaves := numFrames * frameK

	logicalPages := make([][]byte, totalLeaves)
	firstKeys := make([][]byte, totalLeaves)
	for i := 0; i < totalLeaves; i++ {
		logicalPages[i] = buildPrefetchLeafPage(t, i, 12)
		firstKeys[i] = []byte(fmt.Sprintf("key-%04d-000", i))
	}

	// Deterministic permutation ensuring physical offset order diverges sharply
	// from logical key order (stride 7 is coprime to powers of 2).
	stride := 7
	if totalLeaves%stride == 0 {
		stride = 5
	}
	perm := make([]int, totalLeaves)
	for i := 0; i < totalLeaves; i++ {
		perm[i] = (i*stride + 3) % totalLeaves
	}

	fileID, err := valuelog.EncodeFileID(255, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	segPath := filepath.Join(dir, "value-l255-000001.log")
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(valuelog.BlockCodecZSTD, true)

	logicalPtrs := make([]page.LeafLogPtr, totalLeaves)
	var rid uint64 = 1
	for fIdx := 0; fIdx < numFrames; fIdx++ {
		recs := make([]valuelog.Record, frameK)
		for sIdx := 0; sIdx < frameK; sIdx++ {
			logicalIdx := perm[fIdx*frameK+sIdx]
			recs[sIdx] = valuelog.Record{RID: rid, Value: logicalPages[logicalIdx]}
			rid++
		}
		gotPtrs, err := w.AppendFrame(0, nil, recs)
		if err != nil {
			t.Fatalf("AppendFrame(%d): %v", fIdx, err)
		}
		for sIdx := 0; sIdx < frameK; sIdx++ {
			logicalIdx := perm[fIdx*frameK+sIdx]
			lp, err := page.LeafLogPtrFromValuePtr(gotPtrs[sIdx])
			if err != nil {
				t.Fatalf("LeafLogPtrFromValuePtr: %v", err)
			}
			logicalPtrs[logicalIdx] = lp
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	mgr, err := valuelog.NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.SetGroupedFrameCacheEntries(0)
	mgr.SetDisableReadChecksum(false)

	p, err := pager.Open(filepath.Join(dir, "index.db"), 1<<20)
	if err != nil {
		_ = mgr.Close()
		t.Fatalf("pager.Open: %v", err)
	}
	// Reserve page 0 (meta page in TreeDB) so rootID >= 1 and is never treated
	// as an empty cold-build root by PrepareReadOnly / SpanNativeApply.
	if _, err := p.Alloc(1); err != nil {
		_ = p.Close()
		_ = mgr.Close()
		t.Fatalf("pager.Alloc(meta): %v", err)
	}
	rootID, err := p.Alloc(1)
	if err != nil {
		_ = p.Close()
		_ = mgr.Close()
		t.Fatalf("pager.Alloc: %v", err)
	}
	rootBuf, err := p.GetForWrite(rootID)
	if err != nil {
		_ = p.Close()
		_ = mgr.Close()
		t.Fatalf("pager.GetForWrite: %v", err)
	}
	bOpts := node.BuilderOptions{
		InternalPrefixCompression: prefixCompInternal,
		InternalCompactChildRefs:  prefixCompInternal,
	}
	ib := node.NewBuilderWithOptions(rootBuf, page.PageTypeInternal, bOpts)
	ib.SetPageID(rootID)
	for i := 0; i < totalLeaves; i++ {
		key := firstKeys[i]
		if i == 0 {
			key = []byte{}
		}
		if err := ib.AddInternalChildRef(key, page.LeafLogChildRef(logicalPtrs[i])); err != nil {
			_ = p.Close()
			_ = mgr.Close()
			t.Fatalf("AddInternalChildRef(%d): %v", i, err)
		}
	}
	ib.FinishNoNode()

	return &shuffledOuterLeafFixture{
		dir:           dir,
		segPath:       segPath,
		mgr:           mgr,
		pager:         p,
		rootID:        rootID,
		logicalPtrs:   logicalPtrs,
		logicalPages:  logicalPages,
		firstKeys:     firstKeys,
		totalLeaves:   totalLeaves,
		prefixCompInt: prefixCompInternal,
	}
}

func (f *shuffledOuterLeafFixture) close() {
	_ = f.pager.Close()
	_ = f.mgr.Close()
}

func collectAllTreeEntriesForPrefetchTest(t *testing.T, p *pager.Pager, rootID uint64, oldMgr *valuelog.Manager, newLog *prefetchTestLeafLog) map[string]string {
	t.Helper()
	out := make(map[string]string)
	var walk func(ref page.ChildRef)
	walk = func(ref page.ChildRef) {
		var data []byte
		if ref.Kind == page.ChildRefPage {
			var err error
			data, err = p.Get(ref.Page)
			if err != nil {
				t.Fatalf("pager.Get(%d): %v", ref.Page, err)
			}
		} else {
			newLog.mu.Lock()
			if b, ok := newLog.pages[ref.Log]; ok {
				data = b
			}
			newLog.mu.Unlock()
			if data == nil {
				var err error
				data, err = oldMgr.ReadUnsafe(ref.Log.ValuePtr())
				if err != nil {
					t.Fatalf("oldMgr.ReadUnsafe(%+v): %v", ref.Log, err)
				}
			}
		}
		n := node.NewNodeView(data)
		switch n.Type() {
		case page.PageTypeLeaf:
			for i := uint16(0); i < n.Count(); i++ {
				k, v, _, _, err := n.GetLeafEntryView(i)
				if err != nil {
					t.Fatalf("GetLeafEntryView(%d): %v", i, err)
				}
				out[string(k)] = string(v)
			}
		case page.PageTypeInternal:
			for i := uint16(0); i < n.Count(); i++ {
				_, child, err := n.GetInternalEntryRefView(i)
				if err != nil {
					t.Fatalf("GetInternalEntryRefView(%d): %v", i, err)
				}
				walk(child)
			}
		default:
			t.Fatalf("unexpected page type %d", n.Type())
		}
	}
	walk(page.PageChildRef(rootID))
	return out
}

func newPrefetchTestBatch(t *testing.T, entries []batch.Entry) *batch.Batch {
	t.Helper()
	b := batch.New(nil, page.DefaultInlineThreshold)
	for i, e := range entries {
		if err := b.Set(e.Key, e.Value); err != nil {
			_ = b.Close()
			t.Fatalf("batch.Set(%d): %v", i, err)
		}
	}
	return b
}

func TestZipperBatchPrefetch_GroupedFrameDedupAndOrder(t *testing.T) {
	// 1. 32 shuffled leaves across K=16 (2 frames) and K=32 (1 frame):
	// assert 1 grouped-frame decode per shared frame, non-decreasing physical
	// (FileID, Offset) order, exact metrics, and exact tree parity vs baseline.
	for _, tc := range []struct {
		name      string
		numFrames int
		frameK    int
	}{
		{name: "32Leaves_2xK16", numFrames: 2, frameK: 16},
		{name: "32Leaves_1xK32", numFrames: 1, frameK: 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fix := newShuffledOuterLeafFixture(t, tc.numFrames, tc.frameK, false)
			defer fix.close()

			ops := make([]batch.Entry, fix.totalLeaves)
			for i := 0; i < fix.totalLeaves; i++ {
				ops[i] = batch.Entry{
					Type:  batch.OpPut,
					Key:   []byte(fmt.Sprintf("key-%04d-005", i)),
					Value: []byte(fmt.Sprintf("updated-%04d", i)),
				}
			}
			delta := newPrefetchTestBatch(t, ops)
			defer func() { _ = delta.Close() }()

			// Batched prefetch apply.
			batchReader := &countingPrefetchLeafReader{mgr: fix.mgr}
			batchLog := newPrefetchTestLeafLog()
			zb := New(fix.pager, &prefetchTestAllocator{p: fix.pager})
			zb.SetOuterLeavesInValueLog(true)
			zb.SetLeafPageLog(batchLog)
			zb.SetLeafPageReader(batchReader)

			beforeHits, _, _, _, beforeFallbacks := fix.mgr.MmapReadStats()
			newRootBatch, _, batchMetrics, err := zb.Apply(fix.rootID, delta)
			if err != nil {
				t.Fatalf("batched Apply: %v", err)
			}
			afterHits, _, _, _, afterFallbacks := fix.mgr.MmapReadStats()
			frameDecodes := (afterHits - beforeHits) + (afterFallbacks - beforeFallbacks)
			if frameDecodes != uint64(tc.numFrames) {
				t.Fatalf("expected exactly %d grouped frame decode(s) for 32 leaves, got %d", tc.numFrames, frameDecodes)
			}
			if batchReader.batchCalls != 1 || batchReader.singleCalls != 0 {
				t.Fatalf("expected 1 batch call and 0 single calls, got batch=%d single=%d", batchReader.batchCalls, batchReader.singleCalls)
			}
			for bIdx, ptrs := range batchReader.physicalBatchPtrs {
				for i := 1; i < len(ptrs); i++ {
					prev, cur := ptrs[i-1], ptrs[i]
					if cur.FileID < prev.FileID || (cur.FileID == prev.FileID && cur.Offset < prev.Offset) {
						t.Fatalf("batch[%d] physical read order not non-decreasing at %d: prev=%+v cur=%+v", bIdx, i, prev, cur)
					}
				}
			}

			// Baseline non-batch single-leaf apply on identical initial rootID.
			serialLog := newPrefetchTestLeafLog()
			zs := New(fix.pager, &prefetchTestAllocator{p: fix.pager})
			zs.SetOuterLeavesInValueLog(true)
			zs.SetLeafPageLog(serialLog)
			zs.SetLeafPageReader(&nonBatchLeafReaderAdapter{inner: fix.mgr})
			newRootSerial, _, serialMetrics, err := zs.Apply(fix.rootID, delta)
			if err != nil {
				t.Fatalf("serial Apply: %v", err)
			}

			// Verify exact metrics and exact resulting key/value map parity.
			if batchMetrics.ZipperLeafLogNodeLoads != fix.totalLeaves || batchMetrics.ZipperLeafLogNodeLoads != serialMetrics.ZipperLeafLogNodeLoads {
				t.Fatalf("ZipperLeafLogNodeLoads batch=%d serial=%d want %d", batchMetrics.ZipperLeafLogNodeLoads, serialMetrics.ZipperLeafLogNodeLoads, fix.totalLeaves)
			}
			if batchMetrics.ZipperLeafLogScratchReads != fix.totalLeaves {
				t.Fatalf("ZipperLeafLogScratchReads=%d want %d", batchMetrics.ZipperLeafLogScratchReads, fix.totalLeaves)
			}
			if batchMetrics.ZipperLeafLogReaderCalls != fix.totalLeaves {
				t.Fatalf("ZipperLeafLogReaderCalls=%d want %d", batchMetrics.ZipperLeafLogReaderCalls, fix.totalLeaves)
			}

			gotBatch := collectAllTreeEntriesForPrefetchTest(t, fix.pager, newRootBatch, fix.mgr, batchLog)
			gotSerial := collectAllTreeEntriesForPrefetchTest(t, fix.pager, newRootSerial, fix.mgr, serialLog)
			if len(gotBatch) != len(gotSerial) {
				t.Fatalf("entry count mismatch batch=%d serial=%d", len(gotBatch), len(gotSerial))
			}
			for k, wantV := range gotSerial {
				if gotBatch[k] != wantV {
					t.Fatalf("key %q mismatch: batch=%q serial=%q", k, gotBatch[k], wantV)
				}
			}
		})
	}

	// 2. Two-leaf sameFileNonIncreasing reverse-offset case (offset_2 < offset_1):
	// confirm batch path activates for 2 dirty leaves and reads in ascending offset order.
	t.Run("TwoLeafReverseOffset", func(t *testing.T) {
		fix := newShuffledOuterLeafFixture(t, 2, 16, false)
		defer fix.close()

		// Find two logical leaf indices a < b whose physical offsets satisfy offset(a) > offset(b).
		idxA, idxB := -1, -1
		for a := 0; a < fix.totalLeaves && idxA < 0; a++ {
			for b := a + 1; b < fix.totalLeaves; b++ {
				if fix.logicalPtrs[a].Offset > fix.logicalPtrs[b].Offset {
					idxA, idxB = a, b
					break
				}
			}
		}
		if idxA < 0 {
			t.Fatal("failed to find reverse-offset leaf pair in shuffled fixture")
		}
		ops := []batch.Entry{
			{Type: batch.OpPut, Key: []byte(fmt.Sprintf("key-%04d-002", idxA)), Value: []byte("rev-a")},
			{Type: batch.OpPut, Key: []byte(fmt.Sprintf("key-%04d-002", idxB)), Value: []byte("rev-b")},
		}
		delta := newPrefetchTestBatch(t, ops)
		defer func() { _ = delta.Close() }()

		reader := &countingPrefetchLeafReader{mgr: fix.mgr}
		leafLog := newPrefetchTestLeafLog()
		z := New(fix.pager, &prefetchTestAllocator{p: fix.pager})
		z.SetOuterLeavesInValueLog(true)
		z.SetLeafPageLog(leafLog)
		z.SetLeafPageReader(reader)

		newRoot, _, _, err := z.Apply(fix.rootID, delta)
		if err != nil {
			t.Fatalf("Apply 2-leaf reverse: %v", err)
		}
		if reader.batchCalls != 1 || reader.singleCalls != 0 {
			t.Fatalf("expected 1 batch call and 0 single calls, got batch=%d single=%d", reader.batchCalls, reader.singleCalls)
		}
		if len(reader.physicalBatchPtrs[0]) != 2 || reader.physicalBatchPtrs[0][0].Offset >= reader.physicalBatchPtrs[0][1].Offset {
			t.Fatalf("expected ascending physical offsets for 2-leaf reverse case, got %+v", reader.physicalBatchPtrs[0])
		}
		got := collectAllTreeEntriesForPrefetchTest(t, fix.pager, newRoot, fix.mgr, leafLog)
		if got[string(ops[0].Key)] != "rev-a" || got[string(ops[1].Key)] != "rev-b" {
			t.Fatalf("updated values missing: got %q and %q", got[string(ops[0].Key)], got[string(ops[1].Key)])
		}
	})

	// 3. Prefix-compressed internal node (copyKeys == true): verify lookahead
	// never clobbers nextKey / childHigh when oldNode.InternalKeysScratchBacked().
	t.Run("PrefixCompressedInternalCopyKeysSafe", func(t *testing.T) {
		fix := newShuffledOuterLeafFixture(t, 2, 16, true)
		defer fix.close()

		ops := make([]batch.Entry, fix.totalLeaves)
		for i := 0; i < fix.totalLeaves; i++ {
			ops[i] = batch.Entry{
				Type:  batch.OpPut,
				Key:   []byte(fmt.Sprintf("key-%04d-006", i)),
				Value: []byte(fmt.Sprintf("prefix-upd-%04d", i)),
			}
		}
		delta := newPrefetchTestBatch(t, ops)
		defer func() { _ = delta.Close() }()

		reader := &countingPrefetchLeafReader{mgr: fix.mgr}
		batchLog := newPrefetchTestLeafLog()
		z := New(fix.pager, &prefetchTestAllocator{p: fix.pager})
		z.SetOuterLeavesInValueLog(true)
		z.SetIndexInternalPrefixCompression(true, true)
		z.SetLeafPageLog(batchLog)
		z.SetLeafPageReader(reader)

		newRootBatch, _, _, err := z.Apply(fix.rootID, delta)
		if err != nil {
			t.Fatalf("prefix-compressed Apply: %v", err)
		}
		if reader.batchCalls == 0 {
			t.Fatalf("expected batch prefetch activation on prefix-compressed internal node")
		}

		serialLog := newPrefetchTestLeafLog()
		zs := New(fix.pager, &prefetchTestAllocator{p: fix.pager})
		zs.SetOuterLeavesInValueLog(true)
		zs.SetIndexInternalPrefixCompression(true, true)
		zs.SetLeafPageLog(serialLog)
		zs.SetLeafPageReader(&nonBatchLeafReaderAdapter{inner: fix.mgr})
		newRootSerial, _, _, err := zs.Apply(fix.rootID, delta)
		if err != nil {
			t.Fatalf("serial prefix-compressed Apply: %v", err)
		}

		gotBatch := collectAllTreeEntriesForPrefetchTest(t, fix.pager, newRootBatch, fix.mgr, batchLog)
		gotSerial := collectAllTreeEntriesForPrefetchTest(t, fix.pager, newRootSerial, fix.mgr, serialLog)
		if len(gotBatch) != len(gotSerial) {
			t.Fatalf("entry count mismatch batch=%d serial=%d", len(gotBatch), len(gotSerial))
		}
		for k, wantV := range gotSerial {
			if gotBatch[k] != wantV {
				t.Fatalf("key %q mismatch: batch=%q serial=%q", k, gotBatch[k], wantV)
			}
		}
	})

	// 4. Parallel mergeInternal AND prepared span-native apply paths.
	t.Run("ParallelMergeInternalAndSpanNative", func(t *testing.T) {
		fix := newShuffledOuterLeafFixture(t, 2, 16, false)
		defer fix.close()

		// 4 ops per leaf across 32 leaves = 128 ops (satisfies ParallelApplyConcurrency>1
		// parallel internal threshold AND multi-span span-native threshold).
		ops := make([]batch.Entry, 0, fix.totalLeaves*4)
		for i := 0; i < fix.totalLeaves; i++ {
			for k := 0; k < 4; k++ {
				ops = append(ops, batch.Entry{
					Type:  batch.OpPut,
					Key:   []byte(fmt.Sprintf("key-%04d-%03d", i, k)),
					Value: []byte(fmt.Sprintf("par-upd-%04d-%03d", i, k)),
				})
			}
		}
		delta := newPrefetchTestBatch(t, ops)
		defer func() { _ = delta.Close() }()

		// 4a. Parallel mergeInternal (no span-native).
		parReader := &countingPrefetchLeafReader{mgr: fix.mgr}
		parLog := newPrefetchTestLeafLog()
		zp := New(fix.pager, &prefetchTestAllocator{p: fix.pager})
		zp.SetOuterLeavesInValueLog(true)
		zp.SetLeafPageLog(parLog)
		zp.SetLeafPageReader(parReader)
		resPar, err := zp.ApplyWithOptions(fix.rootID, delta, ApplyOptions{
			ParallelApplyConcurrency:  4,
			ParallelApplyMinSpans:     2,
			ParallelApplyMinSpanOps:   1,
			ParallelApplyMinSpanBytes: 1,
		})
		if err != nil {
			t.Fatalf("parallel ApplyWithOptions: %v", err)
		}
		if !resPar.ParallelApplyUsed {
			t.Fatalf("expected ParallelApplyUsed=true, got %+v", resPar)
		}
		if parReader.batchCalls == 0 {
			t.Fatalf("expected parallel mergeInternal to activate batch prefetch, got batchCalls=0 singleCalls=%d", parReader.singleCalls)
		}

		// 4b. Prepared span-native apply.
		spanReader := &countingPrefetchLeafReader{mgr: fix.mgr}
		spanLog := newPrefetchTestLeafLog()
		zsn := New(fix.pager, &prefetchTestAllocator{p: fix.pager})
		zsn.SetOuterLeavesInValueLog(true)
		zsn.SetLeafPageLog(spanLog)
		zsn.SetLeafPageReader(spanReader)
		resSpan, err := zsn.ApplyWithOptions(fix.rootID, delta, ApplyOptions{
			ParallelApplyConcurrency:  4,
			ParallelApplyMinSpans:     2,
			ParallelApplyMinSpanOps:   1,
			ParallelApplyMinSpanBytes: 1,
			SpanNativeApply:           true,
		})
		if err != nil {
			t.Fatalf("span-native ApplyWithOptions: %v", err)
		}
		if !resSpan.SpanNativeUsed {
			t.Fatalf("expected SpanNativeUsed=true (eligible=%v fallback=%q)", resSpan.SpanNativeEligible, resSpan.SpanNativeFallbackReason)
		}
		if spanReader.batchCalls == 0 {
			t.Fatalf("expected span-native apply to activate batch prefetch, got batchCalls=0 singleCalls=%d", spanReader.singleCalls)
		}

		// Compare both against serial baseline.
		serialLog := newPrefetchTestLeafLog()
		zs := New(fix.pager, &prefetchTestAllocator{p: fix.pager})
		zs.SetOuterLeavesInValueLog(true)
		zs.SetLeafPageLog(serialLog)
		zs.SetLeafPageReader(&nonBatchLeafReaderAdapter{inner: fix.mgr})
		newRootSerial, _, _, err := zs.Apply(fix.rootID, delta)
		if err != nil {
			t.Fatalf("serial Apply: %v", err)
		}
		want := collectAllTreeEntriesForPrefetchTest(t, fix.pager, newRootSerial, fix.mgr, serialLog)
		for name, got := range map[string]map[string]string{
			"parallel":    collectAllTreeEntriesForPrefetchTest(t, fix.pager, resPar.RootID, fix.mgr, parLog),
			"span-native": collectAllTreeEntriesForPrefetchTest(t, fix.pager, resSpan.RootID, fix.mgr, spanLog),
		} {
			if len(got) != len(want) {
				t.Fatalf("%s entry count mismatch got=%d want=%d", name, len(got), len(want))
			}
			for k, wv := range want {
				if got[k] != wv {
					t.Fatalf("%s key %q mismatch: got=%q want=%q", name, k, got[k], wv)
				}
			}
		}
	})

	// 5. Activation guards: <2 dirty leaves or leafRefCacheActive==true fall back.
	t.Run("ActivationGuards", func(t *testing.T) {
		fix := newShuffledOuterLeafFixture(t, 1, 16, false)
		defer fix.close()

		reader := &countingPrefetchLeafReader{mgr: fix.mgr}
		leafLog := newPrefetchTestLeafLog()
		z := New(fix.pager, &prefetchTestAllocator{p: fix.pager})
		z.SetOuterLeavesInValueLog(true)
		z.SetLeafPageLog(leafLog)
		z.SetLeafPageReader(reader)

		// Single dirty leaf -> batchCalls must stay 0.
		oneDelta := newPrefetchTestBatch(t, []batch.Entry{{Type: batch.OpPut, Key: []byte("key-0003-001"), Value: []byte("single")}})
		defer func() { _ = oneDelta.Close() }()
		if _, _, _, err := z.Apply(fix.rootID, oneDelta); err != nil {
			t.Fatalf("single-leaf Apply: %v", err)
		}
		if reader.batchCalls != 0 || reader.singleCalls != 1 {
			t.Fatalf("single dirty leaf should bypass batch reader: batch=%d single=%d", reader.batchCalls, reader.singleCalls)
		}

		// leafRefCacheActive == true -> canBatchPrefetchLeafLog returns false.
		z.leafRefCacheActive.Store(true)
		if z.canBatchPrefetchLeafLog() {
			t.Fatalf("canBatchPrefetchLeafLog must be false while leafRefCacheActive is true")
		}
		z.leafRefCacheActive.Store(false)
	})

	// 6. Mid-window error / corruption unwind: verify LeafPageViewLeases are
	// unconditionally released (0 leaked leases) and no new root is published.
	t.Run("MidWindowCorruptionAndErrorUnwind", func(t *testing.T) {
		fix := newShuffledOuterLeafFixture(t, 2, 16, false)
		defer fix.close()

		ops := make([]batch.Entry, 16)
		for i := 0; i < 16; i++ {
			ops[i] = batch.Entry{
				Type:  batch.OpPut,
				Key:   []byte(fmt.Sprintf("key-%04d-003", i)),
				Value: []byte(fmt.Sprintf("unwind-%04d", i)),
			}
		}
		delta := newPrefetchTestBatch(t, ops)
		defer func() { _ = delta.Close() }()

		// Populate viewPages for even indices so each window mixes view leases
		// and batch misses.
		viewPages := make(map[page.ValuePtr][]byte)
		for i := 0; i < 16; i += 2 {
			viewPages[fix.logicalPtrs[i].ValuePtr()] = fix.logicalPages[i]
		}

		// 6a. Corrupt non-leaf page returned mid-window at leaf #9.
		badPage := make([]byte, page.PageSize)
		binary.LittleEndian.PutUint16(badPage[12:14], uint16(page.PageTypeInternal))
		page.UpdateChecksum(badPage)

		readerCorrupt := &countingPrefetchLeafReader{
			mgr:       fix.mgr,
			viewPages: viewPages,
			overridePage: map[page.ValuePtr][]byte{
				fix.logicalPtrs[9].ValuePtr(): badPage,
			},
		}
		zc := New(fix.pager, &prefetchTestAllocator{p: fix.pager})
		zc.SetOuterLeavesInValueLog(true)
		zc.SetLeafPageLog(newPrefetchTestLeafLog())
		zc.SetLeafPageReader(readerCorrupt)

		newRoot, _, _, err := zc.Apply(fix.rootID, delta)
		if err == nil {
			t.Fatalf("expected error on corrupt mid-window leaf page")
		}
		if newRoot != 0 {
			t.Fatalf("expected zero root on error, got %d", newRoot)
		}
		if gotLeases := readerCorrupt.activeLeases.Load(); gotLeases != 0 {
			t.Fatalf("leaked %d LeafPageViewLease(s) after mid-window validation error", gotLeases)
		}
		if readerCorrupt.viewHits == 0 {
			t.Fatalf("expected view hits before corruption error to exercise lease unwind")
		}

		// 6b. Persist failure mid-window after merging leaf #4: remaining leaves
		// #5..#15 (including view leases at #6, #8, #10, #12, #14) MUST be released
		// by defer window.ReleaseRemaining().
		readerFail := &countingPrefetchLeafReader{
			mgr:       fix.mgr,
			viewPages: viewPages,
		}
		failingLog := newPrefetchTestLeafLog()
		failingLog.failAt = 4
		failingLog.failErr = errors.New("injected mid-window leaf append failure")

		zf := New(fix.pager, &prefetchTestAllocator{p: fix.pager})
		zf.SetOuterLeavesInValueLog(true)
		zf.SetLeafPageLog(&singleOnlyPrefetchTestLeafLog{inner: failingLog})
		zf.SetLeafPageReader(readerFail)

		newRoot, _, _, err = zf.Apply(fix.rootID, delta)
		if err == nil || !strings.Contains(err.Error(), "injected mid-window leaf append failure") {
			t.Fatalf("expected injected persist error, got %v", err)
		}
		if newRoot != 0 {
			t.Fatalf("expected zero root on persist error, got %d", newRoot)
		}
		if gotLeases := readerFail.activeLeases.Load(); gotLeases != 0 {
			t.Fatalf("leaked %d LeafPageViewLease(s) after mid-window persist error", gotLeases)
		}

		// 6c. 1-byte on-disk grouped-frame corruption mid-window fails closed
		// with valuelog.ErrCorrupt and releases all acquired view leases.
		corruptFix := newShuffledOuterLeafFixture(t, 2, 16, false)
		defer corruptFix.close()
		_ = corruptFix.mgr.Close()

		raw, err := os.ReadFile(corruptFix.segPath)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		raw[len(raw)-24] ^= 0x01
		if err := os.WriteFile(corruptFix.segPath, raw, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		reopenedMgr, err := valuelog.NewManager(corruptFix.dir)
		if err != nil {
			t.Fatalf("reopen NewManager: %v", err)
		}
		corruptFix.mgr = reopenedMgr
		reopenedMgr.SetGroupedFrameCacheEntries(0)
		reopenedMgr.SetDisableReadChecksum(false)

		corruptViewPages := make(map[page.ValuePtr][]byte)
		corruptViewPages[corruptFix.logicalPtrs[0].ValuePtr()] = corruptFix.logicalPages[0]
		readerDiskCorrupt := &countingPrefetchLeafReader{
			mgr:       reopenedMgr,
			viewPages: corruptViewPages,
		}
		zd := New(corruptFix.pager, &prefetchTestAllocator{p: corruptFix.pager})
		zd.SetOuterLeavesInValueLog(true)
		zd.SetLeafPageLog(newPrefetchTestLeafLog())
		zd.SetLeafPageReader(readerDiskCorrupt)

		newRoot, _, _, err = zd.Apply(corruptFix.rootID, delta)
		if err == nil || !errors.Is(err, valuelog.ErrCorrupt) {
			t.Fatalf("expected valuelog.ErrCorrupt on 1-byte grouped-frame corruption, got %v", err)
		}
		if newRoot != 0 {
			t.Fatalf("expected zero root on disk corruption, got %d", newRoot)
		}
		if gotLeases := readerDiskCorrupt.activeLeases.Load(); gotLeases != 0 {
			t.Fatalf("leaked %d LeafPageViewLease(s) after disk corruption error", gotLeases)
		}
	})

	// 7. Per-position cache-hit attribution ([miss, hit, miss, hit]) and
	// duplicate-LeafLogPtr view-lease dedup within one preload window.
	t.Run("PerPositionCacheHitAttributionAndDuplicateViewDedup", func(t *testing.T) {
		fix := newShuffledOuterLeafFixture(t, 1, 16, false)
		defer fix.close()

		// 7a. Mixed [miss, hit, miss, hit] order must attribute exact per-slot sources.
		reader := &countingPrefetchLeafReader{
			mgr: fix.mgr,
			simulatedCacheHitPtrs: map[page.LeafLogPtr]bool{
				fix.logicalPtrs[1]: true,
				fix.logicalPtrs[3]: true,
			},
		}
		z := New(fix.pager, &prefetchTestAllocator{p: fix.pager})
		z.SetOuterLeavesInValueLog(true)
		z.SetLeafPageReader(reader)

		w := acquireLeafPrefetchWindow()
		defer func() {
			w.ReleaseRemaining()
			releaseLeafPrefetchWindow(w)
		}()
		ptrs := []page.LeafLogPtr{fix.logicalPtrs[0], fix.logicalPtrs[1], fix.logicalPtrs[2], fix.logicalPtrs[3]}
		indices := []int{0, 1, 2, 3}
		if err := w.preload(z, ptrs, indices, nil); err != nil {
			t.Fatalf("preload mixed: %v", err)
		}
		wantSources := []zipperNodeLoadSource{
			zipperNodeLoadLeafLogScratch,
			zipperNodeLoadLeafLogCache,
			zipperNodeLoadLeafLogScratch,
			zipperNodeLoadLeafLogCache,
		}
		for i, want := range wantSources {
			entry, ok := w.take(i)
			if !ok {
				t.Fatalf("take(%d) returned ok=false", i)
			}
			if entry.source != want {
				t.Fatalf("slot %d source=%v want %v", i, entry.source, want)
			}
			if entry.viewLease != nil {
				entry.viewLease.ReleaseLeafLogPageView()
			}
			if entry.scratchRef && entry.scratch != nil {
				releaseLeafPageScratch(nil, entry.scratch)
			}
		}

		// 7b. Duplicate LeafLogPtr within one window must acquire at most ONE
		// view lease and route the duplicate to the scratch-copy batch path.
		dupReader := &countingPrefetchLeafReader{
			mgr: fix.mgr,
			viewPages: map[page.ValuePtr][]byte{
				fix.logicalPtrs[0].ValuePtr(): fix.logicalPages[0],
			},
		}
		z.SetLeafPageReader(dupReader)
		if err := w.preload(z, []page.LeafLogPtr{fix.logicalPtrs[0], fix.logicalPtrs[0]}, []int{0, 1}, nil); err != nil {
			t.Fatalf("preload duplicate ptr: %v", err)
		}
		if dupReader.viewHits != 1 {
			t.Fatalf("duplicate ptr acquired %d view leases, want 1", dupReader.viewHits)
		}
		if dupReader.batchCalls != 1 {
			t.Fatalf("duplicate ptr expected 1 batch fallback call, got %d", dupReader.batchCalls)
		}
		if active := dupReader.activeLeases.Load(); active != 1 {
			t.Fatalf("activeLeases=%d want 1 before ReleaseRemaining", active)
		}
		w.ReleaseRemaining()
		if active := dupReader.activeLeases.Load(); active != 0 {
			t.Fatalf("activeLeases=%d want 0 after ReleaseRemaining", active)
		}
	})

	// 8. Parallel mergeInternal worker-count consistency: 2-3 active children
	// still run in parallel when ParallelApplyConcurrency > 1, and recorded
	// ZipperInternalParallelWorkers matches actual parallel worker ranges.
	t.Run("ParallelMergeWorkerCountConsistency", func(t *testing.T) {
		fix := newShuffledOuterLeafFixture(t, 1, 16, false)
		defer fix.close()

		// 2 active children (4 ops each = 8 ops) with ParallelApplyConcurrency=4.
		var ops2 []batch.Entry
		for _, leafIdx := range []int{2, 9} {
			for k := 0; k < 4; k++ {
				ops2 = append(ops2, batch.Entry{
					Type:  batch.OpPut,
					Key:   []byte(fmt.Sprintf("key-%04d-%03d", leafIdx, k)),
					Value: []byte(fmt.Sprintf("two-par-%04d-%03d", leafIdx, k)),
				})
			}
		}
		delta2 := newPrefetchTestBatch(t, ops2)
		defer func() { _ = delta2.Close() }()

		reader2 := &countingPrefetchLeafReader{mgr: fix.mgr}
		z2 := New(fix.pager, &prefetchTestAllocator{p: fix.pager})
		z2.SetOuterLeavesInValueLog(true)
		z2.SetLeafPageLog(newPrefetchTestLeafLog())
		z2.SetLeafPageReader(reader2)
		res2, err := z2.ApplyWithOptions(fix.rootID, delta2, ApplyOptions{
			ParallelApplyConcurrency:  4,
			ParallelApplyMinSpans:     2,
			ParallelApplyMinSpanOps:   1,
			ParallelApplyMinSpanBytes: 1,
		})
		if err != nil {
			t.Fatalf("2-child parallel ApplyWithOptions: %v", err)
		}
		if res2.Metrics.ZipperInternalParallelMerges != 1 || res2.Metrics.ZipperInternalParallelWorkers != 2 {
			t.Fatalf("2-child parallel metrics merges=%d workers=%d want 1/2",
				res2.Metrics.ZipperInternalParallelMerges, res2.Metrics.ZipperInternalParallelWorkers)
		}

		// 4 active children (4 ops each = 16 ops) with ParallelApplyConcurrency=4:
		// splits into 2 parallel ranges of 2 leaves -> actualWorkers == 2.
		var ops4 []batch.Entry
		for _, leafIdx := range []int{1, 4, 8, 12} {
			for k := 0; k < 4; k++ {
				ops4 = append(ops4, batch.Entry{
					Type:  batch.OpPut,
					Key:   []byte(fmt.Sprintf("key-%04d-%03d", leafIdx, k)),
					Value: []byte(fmt.Sprintf("four-par-%04d-%03d", leafIdx, k)),
				})
			}
		}
		delta4 := newPrefetchTestBatch(t, ops4)
		defer func() { _ = delta4.Close() }()

		reader4 := &countingPrefetchLeafReader{mgr: fix.mgr}
		z4 := New(fix.pager, &prefetchTestAllocator{p: fix.pager})
		z4.SetOuterLeavesInValueLog(true)
		z4.SetLeafPageLog(newPrefetchTestLeafLog())
		z4.SetLeafPageReader(reader4)
		res4, err := z4.ApplyWithOptions(fix.rootID, delta4, ApplyOptions{
			ParallelApplyConcurrency:  4,
			ParallelApplyMinSpans:     2,
			ParallelApplyMinSpanOps:   1,
			ParallelApplyMinSpanBytes: 1,
		})
		if err != nil {
			t.Fatalf("4-child parallel ApplyWithOptions: %v", err)
		}
		if res4.Metrics.ZipperInternalParallelMerges != 1 || res4.Metrics.ZipperInternalParallelWorkers != 2 {
			t.Fatalf("4-child parallel metrics merges=%d workers=%d want 1/2",
				res4.Metrics.ZipperInternalParallelMerges, res4.Metrics.ZipperInternalParallelWorkers)
		}
		if reader4.batchCalls < 2 {
			t.Fatalf("4-child parallel range batch expected >= 2 batch calls, got %d", reader4.batchCalls)
		}
	})
}

type singleOnlyPrefetchTestLeafLog struct {
	inner *prefetchTestLeafLog
}

func (l *singleOnlyPrefetchTestLeafLog) AppendLeafPage(leafPage []byte) (page.LeafLogPtr, error) {
	return l.inner.AppendLeafPage(leafPage)
}
