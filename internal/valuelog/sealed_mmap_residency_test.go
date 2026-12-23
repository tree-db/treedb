package valuelog

import (
	"bytes"
	"os"
	"runtime"
	"testing"
	"unsafe"

	"treedb.dev/engine/page"
)

// assertSealedMmapResidencyParity asserts exact agreement between Manager's
// incremental per-class residency index and a brute-force m.files walk.
func assertSealedMmapResidencyParity(t *testing.T, m *Manager, step string) {
	t.Helper()
	m.mu.RLock()
	defer m.mu.RUnlock()

	var wantCount [2]int
	var wantBytes [2]uint64
	wantSet := [2]map[uint32]*File{{}, {}}
	for id, f := range m.files {
		if f == nil || f.currentWritable.Load() {
			continue
		}
		data, _ := f.mmapData.Load().([]byte)
		if len(data) == 0 {
			continue
		}
		idx := sealedMmapBucketIdx(f.ID)
		wantCount[idx]++
		wantBytes[idx] += effectiveMappedFileBytes(f, data)
		wantSet[idx][id] = f
	}

	for idx := 0; idx < 2; idx++ {
		cls := &m.sealedMmapResidency[idx]
		if len(cls.entries) != wantCount[idx] {
			t.Fatalf("%s: class %d resident count=%d, want %d", step, idx, len(cls.entries), wantCount[idx])
		}
		if cls.bytes != wantBytes[idx] {
			t.Fatalf("%s: class %d resident bytes=%d, want %d", step, idx, cls.bytes, wantBytes[idx])
		}
		var sum uint64
		for id, entry := range cls.entries {
			wf, ok := wantSet[idx][id]
			if !ok || wf != entry.file {
				t.Fatalf("%s: class %d unexpected resident entry id=%d file=%p (want %p ok=%v)", step, idx, id, entry.file, wf, ok)
			}
			data, _ := entry.file.mmapData.Load().([]byte)
			wantEntryBytes := effectiveMappedFileBytes(entry.file, data)
			if entry.bytes != wantEntryBytes {
				t.Fatalf("%s: class %d id=%d entry.bytes=%d, want %d", step, idx, id, entry.bytes, wantEntryBytes)
			}
			sum += entry.bytes
		}
		if sum != cls.bytes {
			t.Fatalf("%s: class %d sum(entry.bytes)=%d != cls.bytes=%d", step, idx, sum, cls.bytes)
		}
	}
}

func TestSealedMmapResidencyIndex_ParityAcrossTransitions(t *testing.T) {
	if runtime.GOOS == "windows" || runtime.GOOS == "js" || runtime.GOOS == "wasip1" {
		t.Skip("mmap not supported on this platform")
	}
	if ^uintptr(0)>>63 != 0 {
		if got := unsafe.Sizeof(File{}); got != 3128 {
			t.Fatalf("unsafe.Sizeof(File{}) = %d, want 3128", got)
		}
	}

	dir := t.TempDir()
	type segRef struct {
		id  uint32
		ptr page.ValuePtr
	}
	writeSeg := func(lane, seq uint32, fill byte, payloadLen int) segRef {
		id, err := EncodeFileID(lane, seq)
		if err != nil {
			t.Fatalf("EncodeFileID: %v", err)
		}
		w, err := NewWriter(SegmentPath(dir, id), id)
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		ptr, err := w.Append(0, nil, uint64(seq), bytes.Repeat([]byte{fill}, payloadLen))
		if err != nil {
			_ = w.Close()
			t.Fatalf("Append: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		return segRef{id: id, ptr: ptr}
	}

	// Create 4 value segments and 3 leaf segments.
	valSegs := []segRef{
		writeSeg(0, 1, 'a', 4096),
		writeSeg(0, 2, 'b', 4096),
		writeSeg(0, 3, 'c', 4096),
		writeSeg(0, 4, 'd', 4096),
	}
	leafSegs := []segRef{
		writeSeg(ReservedLeafLogLaneID, 1, 'x', 4096),
		writeSeg(ReservedLeafLogLaneID, 2, 'y', 4096),
		writeSeg(ReservedLeafLogLaneID, 3, 'z', 4096),
	}

	withMappedSealedBudget(t, 2)
	withMappedLeafSealedBudget(t, 2)
	withMappedSealedBytesBudget(t, 1<<30)
	withMappedLeafSealedBytesBudget(t, 1<<30)

	m, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	clk := newFakeSealedClock()
	m.sealedMmapNow = clk.now
	assertSealedMmapResidencyParity(t, m, "initial open")

	getFile := func(id uint32) *File {
		m.mu.RLock()
		defer m.mu.RUnlock()
		return m.files[id]
	}

	// Admit 2 value segments and 2 leaf segments (fills both caps independently).
	for i := 0; i < 2; i++ {
		if _, err := getFile(valSegs[i].id).ReadAppend(valSegs[i].ptr, false, nil); err != nil {
			t.Fatalf("read val %d: %v", i, err)
		}
		assertSealedMmapResidencyParity(t, m, "admit value")
		if _, err := getFile(leafSegs[i].id).ReadAppend(leafSegs[i].ptr, false, nil); err != nil {
			t.Fatalf("read leaf %d: %v", i, err)
		}
		assertSealedMmapResidencyParity(t, m, "admit leaf")
	}

	// Evict a value segment by admitting valSegs[2].
	if _, err := getFile(valSegs[2].id).ReadAppend(valSegs[2].ptr, false, nil); err != nil {
		t.Fatalf("read val 2 (evict): %v", err)
	}
	assertSealedMmapResidencyParity(t, m, "evict value")

	// Promote a currently-resident leaf segment to writable -> removed from sealed index.
	if err := m.PromoteCurrentWritable(leafSegs[0].id); err != nil {
		t.Fatalf("promote leaf 0: %v", err)
	}
	assertSealedMmapResidencyParity(t, m, "promote leaf 0")

	// Promote leaf 2 replacing leaf 0 while leaf 0 is mapped and cap has room (1 resident leaf).
	if err := m.PromoteCurrentWritableReplacing(leafSegs[2].id, leafSegs[0].id); err != nil {
		t.Fatalf("promote leaf 2 replacing leaf 0: %v", err)
	}
	assertSealedMmapResidencyParity(t, m, "demote leaf 0 retained")

	// Demote leaf 2 without a replacement -> retires leaf 2 mapping (or tracks if unretirable).
	m.DemoteCurrentWritable(leafSegs[2].id)
	assertSealedMmapResidencyParity(t, m, "demote leaf 2 no replacement")

	// Promote value seg 3 replacing mapped valSegs[2]; simulate dead-mapping cap exhaustion
	// on valSegs[2] so demotion cannot retire its mapping and must keep it tracked as sealed.
	fVal2 := getFile(valSegs[2].id)
	if err := m.PromoteCurrentWritable(valSegs[2].id); err != nil {
		t.Fatalf("promote val 2: %v", err)
	}
	assertSealedMmapResidencyParity(t, m, "promote val 2")
	fVal2Data, _ := fVal2.mmapData.Load().([]byte)
	fVal2.deadMappingsCount.Store(uint64(effectiveMaxDeadMappings(len(fVal2Data))))
	m.DemoteCurrentWritable(valSegs[2].id)
	assertSealedMmapResidencyParity(t, m, "demote val 2 dead-cap exhausted")
	fVal2.deadMappingsCount.Store(0)

	// Reconcile stale index entry after an external unmap: clear mmapData on one
	// resident entry while value cap is full so allowSealedLazyMmapLocked walks
	// cls.entries, drops the stale entry, and admits valSegs[3] with zero eviction.
	evBeforeStale, _, _, _ := m.SealedMmapEvictionStats()
	m.mu.Lock()
	valCls := &m.sealedMmapResidency[0]
	var staleID uint32
	for id := range valCls.entries {
		staleID = id
		break
	}
	staleFile := m.files[staleID]
	staleFile.mmapData.Store([]byte(nil))
	if _, ok := valCls.entries[staleID]; !ok {
		m.mu.Unlock()
		t.Fatalf("expected staleID %d in residency index before reconciliation", staleID)
	}
	allowed, reason := m.allowSealedLazyMmapLocked(m.files[valSegs[3].id], m.files[valSegs[3].id].SizeBestEffort())
	_, stillPresent := valCls.entries[staleID]
	m.mu.Unlock()
	if !allowed || reason != sealedLazyMmapDenyNone {
		t.Fatalf("expected admission after dropping stale entry, got allowed=%v reason=%v", allowed, reason)
	}
	if stillPresent {
		t.Fatalf("expected stale residency entry %d to be pruned during reconciliation", staleID)
	}
	if evAfterStale, _, _, _ := m.SealedMmapEvictionStats(); evAfterStale != evBeforeStale {
		t.Fatalf("expected 0 evictions after dropping stale entry, got %d", evAfterStale-evBeforeStale)
	}
	assertSealedMmapResidencyParity(t, m, "stale unmap reconciled")

	// Also verify stale byte-drift reconciliation when effectiveMappedFileBytes
	// changes outside m.mu (e.g. async noteVerifiedFileSize bump).
	if _, err := getFile(valSegs[3].id).ReadAppend(valSegs[3].ptr, false, nil); err != nil {
		t.Fatalf("read val 3: %v", err)
	}
	assertSealedMmapResidencyParity(t, m, "val 3 mapped")
	// Trigger candidate walk with unmapped valSegs[0] while cap is full.
	m.mu.Lock()
	var driftID uint32
	for id := range valCls.entries {
		driftID = id
		break
	}
	driftEntry := valCls.entries[driftID]
	if driftEntry.bytes > 16 {
		driftEntry.bytes -= 16
		valCls.entries[driftID] = driftEntry
		valCls.bytes -= 16
	}
	m.sealedMmapEvictBucket[0] = sealedMmapEvictRateBucket{initialized: true, lastRefill: clk.now()}
	m.clearSealedMmapCooldownLocked(valSegs[0].id)
	_, _ = m.allowSealedLazyMmapLocked(m.files[valSegs[0].id], m.files[valSegs[0].id].SizeBestEffort())
	m.mu.Unlock()
	assertSealedMmapResidencyParity(t, m, "stale byte drift reconciled")

	// Evict a mapped sealed leaf segment via EvictSegment and check epoch + parity.
	epochBefore := m.sealedMmapClassEpoch[1].Load()
	if err := m.EvictSegment(leafSegs[0].id); err != nil {
		t.Fatalf("EvictSegment leaf 0: %v", err)
	}
	if m.sealedMmapClassEpoch[1].Load() <= epochBefore {
		t.Fatalf("expected leaf class epoch bump on EvictSegment")
	}
	assertSealedMmapResidencyParity(t, m, "evict segment leaf 0")

	// Close manager and verify index is empty.
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	assertSealedMmapResidencyParity(t, m, "after close")
}

func TestSealedMmapResidencyIndex_NoCrossClassEvictionOrContamination(t *testing.T) {
	if runtime.GOOS == "windows" || runtime.GOOS == "js" || runtime.GOOS == "wasip1" {
		t.Skip("mmap not supported on this platform")
	}
	dir := t.TempDir()
	writeSeg := func(lane, seq uint32, fill byte) (uint32, page.ValuePtr) {
		id, err := EncodeFileID(lane, seq)
		if err != nil {
			t.Fatalf("EncodeFileID: %v", err)
		}
		w, err := NewWriter(SegmentPath(dir, id), id)
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		ptr, err := w.Append(0, nil, uint64(seq), bytes.Repeat([]byte{fill}, 4096))
		if err != nil {
			_ = w.Close()
			t.Fatalf("Append: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		return id, ptr
	}
	vID, vPtr := writeSeg(0, 1, 'v')
	lID, lPtr := writeSeg(ReservedLeafLogLaneID, 1, 'l')

	withMappedSealedBudget(t, 1)
	withMappedLeafSealedBudget(t, 1)
	withMappedSealedBytesBudget(t, 1<<30)
	withMappedLeafSealedBytesBudget(t, 1<<30)

	m, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })

	m.mu.RLock()
	vf, lf := m.files[vID], m.files[lID]
	m.mu.RUnlock()

	if _, err := vf.ReadAppend(vPtr, false, nil); err != nil {
		t.Fatalf("read value: %v", err)
	}
	if _, err := lf.ReadAppend(lPtr, false, nil); err != nil {
		t.Fatalf("read leaf: %v", err)
	}
	assertSealedMmapResidencyParity(t, m, "both classes mapped")

	m.mu.RLock()
	vCount, lCount := len(m.sealedMmapResidency[0].entries), len(m.sealedMmapResidency[1].entries)
	m.mu.RUnlock()
	if vCount != 1 || lCount != 1 {
		t.Fatalf("expected 1 resident per class, got value=%d leaf=%d", vCount, lCount)
	}
	ev, _, _, _ := m.SealedMmapEvictionStats()
	if ev != 0 {
		t.Fatalf("expected 0 cross-class evictions, got %d", ev)
	}
}

func TestSealedMmapResidencyIndex_RefreshesVerifiedSizeGrowthBeforeByteCapChecks(t *testing.T) {
	if runtime.GOOS == "windows" || runtime.GOOS == "js" || runtime.GOOS == "wasip1" {
		t.Skip("mmap not supported on this platform")
	}

	t.Run("lazy_admission_fast_path_with_free_slot", func(t *testing.T) {
		dir := t.TempDir()
		withMappedSealedBudget(t, 2)
		withMappedSealedBytesBudget(t, 1<<30)

		m, err := NewManager(dir)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		t.Cleanup(func() { _ = m.Close() })
		m.SetCurrentWritableMmapEnabled(true)

		openAndWrite := func(seq uint32, prevID uint32, payloadLen int, fill byte) (uint32, string, int64) {
			id := mustEncodeFileID(t, 0, seq)
			path := SegmentPath(dir, id)
			w, err := NewWriter(path, id)
			if err != nil {
				t.Fatalf("NewWriter(%d): %v", seq, err)
			}
			w.SetFlushedSizeObserver(m.NoteFlushedFileSize)
			if err := m.RegisterSegment(path, id); err != nil {
				_ = w.Close()
				t.Fatalf("RegisterSegment(%d): %v", seq, err)
			}
			if err := m.PromoteCurrentWritableReplacing(id, prevID); err != nil {
				_ = w.Close()
				t.Fatalf("PromoteCurrentWritableReplacing(%d, %d): %v", seq, prevID, err)
			}
			if _, err := w.Append(0, nil, uint64(seq), bytes.Repeat([]byte{fill}, payloadLen)); err != nil {
				_ = w.Close()
				t.Fatalf("Append(%d): %v", seq, err)
			}
			if err := w.Flush(); err != nil {
				_ = w.Close()
				t.Fatalf("Flush(%d): %v", seq, err)
			}
			sz := w.Size()
			if err := w.Close(); err != nil {
				t.Fatalf("Close(%d): %v", seq, err)
			}
			return id, path, sz
		}

		// Promote id1 replacing id0 so id0 is retained as a mapped sealed segment,
		// then demote id1 without replacement so id1 is unmapped and slot 2 is free.
		id0, path0, sz0 := openAndWrite(1, 0, 4096, 'a')
		id1, _, sz1 := openAndWrite(2, id0, 4096, 'b')
		m.DemoteCurrentWritable(id1)

		m.mu.RLock()
		f0, f1 := m.files[id0], m.files[id1]
		m.mu.RUnlock()
		f0Data, _ := f0.mmapData.Load().([]byte)
		if len(f0Data) == 0 {
			t.Fatalf("expected f0 to retain over-EOF mapping after rotation demotion")
		}
		if f1Data, _ := f1.mmapData.Load().([]byte); len(f1Data) != 0 {
			t.Fatalf("expected f1 to be unmapped after demotion without replacement")
		}

		// Set the byte cap so initial f0 + f1 fits with 1 segment slot still free.
		withMappedSealedBytesBudget(t, sz0+sz1)

		// Grow f0 on disk within its over-EOF mapping and verify the new range
		// without acquiring m.mu (matching a reader hitting ensureMmapRangeReadable).
		const extra = 8192
		osFile, err := os.OpenFile(path0, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			t.Fatalf("OpenFile(%s): %v", path0, err)
		}
		if _, err := osFile.Write(bytes.Repeat([]byte{'g'}, extra)); err != nil {
			_ = osFile.Close()
			t.Fatalf("Write extra bytes: %v", err)
		}
		if err := osFile.Close(); err != nil {
			t.Fatalf("Close extra writer: %v", err)
		}
		newSize0 := sz0 + extra
		if _, ok := f0.ensureMmapRangeReadable(f0Data, 0, newSize0); !ok {
			t.Fatalf("expected ensureMmapRangeReadable to succeed within over-EOF mapping")
		}
		if !m.sealedMmapResidencyDirty[0].Load() {
			t.Fatalf("expected sealedMmapResidencyDirty[0] to be set after verifiedFileSize growth")
		}

		// Block eviction of f0 via dead-mapping cap exhaustion so admission MUST
		// reject with sealedLazyMmapDenyBytesCap if and only if f0's grown size
		// is refreshed before the fast-path byte-budget check.
		f0.deadMappingsCount.Store(uint64(effectiveMaxDeadMappings(len(f0Data))))
		defer f0.deadMappingsCount.Store(0)

		m.mu.Lock()
		cachedBefore := m.sealedMmapResidency[0].bytes
		allowed, reason := m.allowSealedLazyMmapLocked(f1, sz1)
		refreshedAfter := m.sealedMmapResidency[0].bytes
		m.mu.Unlock()

		if cachedBefore != uint64(sz0) {
			t.Fatalf("expected cached bytes=%d before admission check, got %d", sz0, cachedBefore)
		}
		if allowed || reason != sealedLazyMmapDenyBytesCap {
			t.Fatalf("expected denial by bytes cap after resident growth (free slot available), got allowed=%v reason=%v", allowed, reason)
		}
		if refreshedAfter != uint64(newSize0) {
			t.Fatalf("expected refreshed residency bytes=%d, got %d", newSize0, refreshedAfter)
		}
		assertSealedMmapResidencyParity(t, m, "lazy admission after resident growth")

		// Now allow eviction and verify f1 is admitted by evicting f0 rather than
		// keeping both mapped over the byte cap.
		f0.deadMappingsCount.Store(0)
		m.mu.Lock()
		allowed, reason = m.allowSealedLazyMmapLocked(f1, sz1)
		_, f0StillResident := m.sealedMmapResidency[0].entries[id0]
		m.mu.Unlock()
		if !allowed || reason != sealedLazyMmapDenyNone {
			t.Fatalf("expected admission via eviction once unblocked, got allowed=%v reason=%v", allowed, reason)
		}
		if f0StillResident {
			t.Fatalf("expected grown f0 to be evicted to satisfy byte cap")
		}
	})

	t.Run("demote_current_checks_refreshed_resident_bytes", func(t *testing.T) {
		dir := t.TempDir()
		withMappedSealedBudget(t, 2)
		withMappedSealedBytesBudget(t, 1<<30)

		m, err := NewManager(dir)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		t.Cleanup(func() { _ = m.Close() })
		m.SetCurrentWritableMmapEnabled(true)

		openActive := func(seq uint32, prevID uint32, payloadLen int, fill byte) (uint32, string, int64) {
			id := mustEncodeFileID(t, 0, seq)
			path := SegmentPath(dir, id)
			w, err := NewWriter(path, id)
			if err != nil {
				t.Fatalf("NewWriter(%d): %v", seq, err)
			}
			w.SetFlushedSizeObserver(m.NoteFlushedFileSize)
			if err := m.RegisterSegment(path, id); err != nil {
				_ = w.Close()
				t.Fatalf("RegisterSegment(%d): %v", seq, err)
			}
			if err := m.PromoteCurrentWritableReplacing(id, prevID); err != nil {
				_ = w.Close()
				t.Fatalf("PromoteCurrentWritableReplacing(%d, %d): %v", seq, prevID, err)
			}
			if _, err := w.Append(0, nil, uint64(seq), bytes.Repeat([]byte{fill}, payloadLen)); err != nil {
				_ = w.Close()
				t.Fatalf("Append(%d): %v", seq, err)
			}
			if err := w.Flush(); err != nil {
				_ = w.Close()
				t.Fatalf("Flush(%d): %v", seq, err)
			}
			sz := w.Size()
			if err := w.Close(); err != nil {
				t.Fatalf("Close(%d): %v", seq, err)
			}
			return id, path, sz
		}

		// Promote id1 replacing id0 so id0 stays mapped as sealed while id1 is active.
		id0, path0, sz0 := openActive(1, 0, 4096, 'x')
		id1, _, sz1 := openActive(2, id0, 4096, 'y')

		m.mu.RLock()
		f0, f1 := m.files[id0], m.files[id1]
		m.mu.RUnlock()
		f0Data, _ := f0.mmapData.Load().([]byte)
		if len(f0Data) == 0 {
			t.Fatalf("expected f0 to retain over-EOF mapping after demotion")
		}

		withMappedSealedBytesBudget(t, sz0+sz1)

		const extra = 8192
		osFile, err := os.OpenFile(path0, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			t.Fatalf("OpenFile(%s): %v", path0, err)
		}
		if _, err := osFile.Write(bytes.Repeat([]byte{'d'}, extra)); err != nil {
			_ = osFile.Close()
			t.Fatalf("Write extra bytes: %v", err)
		}
		if err := osFile.Close(); err != nil {
			t.Fatalf("Close extra writer: %v", err)
		}
		newSize0 := sz0 + extra
		if _, ok := f0.ensureMmapRangeReadable(f0Data, 0, newSize0); !ok {
			t.Fatalf("expected ensureMmapRangeReadable to succeed within over-EOF mapping")
		}

		m.mu.Lock()
		retain := m.allowDemotedCurrentMmapLocked(f1, 0)
		refreshedBytes := m.sealedMmapResidency[0].bytes
		m.mu.Unlock()

		if retain {
			t.Fatalf("expected allowDemotedCurrentMmapLocked to return false after resident growth exceeded byte cap")
		}
		if refreshedBytes != uint64(newSize0) {
			t.Fatalf("expected refreshed residency bytes=%d, got %d", newSize0, refreshedBytes)
		}
		assertSealedMmapResidencyParity(t, m, "demote check after resident growth")
	})
}
