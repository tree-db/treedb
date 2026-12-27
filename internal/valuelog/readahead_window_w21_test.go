package valuelog

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"unsafe"
)

func resetReadAheadSlotBufPoolForTest() {
	readAheadSlotBufPool.mu.Lock()
	for i := range readAheadSlotBufPool.buckets {
		clear(readAheadSlotBufPool.buckets[i])
		readAheadSlotBufPool.buckets[i] = nil
	}
	readAheadSlotBufPool.entries = 0
	readAheadSlotBufPool.totalBytes = 0
	readAheadSlotBufPool.mu.Unlock()
}

func snapshotReadAheadSlotBufPoolForTest() (counts [len(readAheadSlotBufClassSizes)]int, entries, totalBytes int) {
	readAheadSlotBufPool.mu.Lock()
	defer readAheadSlotBufPool.mu.Unlock()
	for i, bkt := range readAheadSlotBufPool.buckets {
		counts[i] = len(bkt)
	}
	return counts, readAheadSlotBufPool.entries, readAheadSlotBufPool.totalBytes
}

func assertReadAheadSlotBufPoolInvariants(t *testing.T) {
	t.Helper()
	readAheadSlotBufPool.mu.Lock()
	defer readAheadSlotBufPool.mu.Unlock()

	var sumEntries, sumBytes int
	seen := make(map[*byte]struct{}, readAheadSlotBufPool.entries)
	for i, bkt := range readAheadSlotBufPool.buckets {
		wantCap := readAheadSlotBufClassSizes[i]
		for j, b := range bkt {
			if cap(b) != wantCap {
				t.Fatalf("bucket %d (%d B) entry %d has cap=%d", i, wantCap, j, cap(b))
			}
			ptr := unsafe.SliceData(b[:1])
			if _, dup := seen[ptr]; dup {
				t.Fatalf("duplicate pooled slice backing pointer %p in bucket %d entry %d", ptr, i, j)
			}
			seen[ptr] = struct{}{}
			sumEntries++
			sumBytes += cap(b)
		}
	}
	if sumEntries != readAheadSlotBufPool.entries {
		t.Fatalf("entries mismatch: field=%d actual=%d", readAheadSlotBufPool.entries, sumEntries)
	}
	if sumBytes != readAheadSlotBufPool.totalBytes {
		t.Fatalf("totalBytes mismatch: field=%d actual=%d", readAheadSlotBufPool.totalBytes, sumBytes)
	}
	if readAheadSlotBufPool.entries > readAheadSlotBufPoolMaxEntries {
		t.Fatalf("entries=%d exceeds ceiling %d", readAheadSlotBufPool.entries, readAheadSlotBufPoolMaxEntries)
	}
	if readAheadSlotBufPool.totalBytes > readAheadSlotBufPoolMaxBytes {
		t.Fatalf("totalBytes=%d exceeds ceiling %d", readAheadSlotBufPool.totalBytes, readAheadSlotBufPoolMaxBytes)
	}
}

func TestW21ReadAheadWindow_GrowthBucketsAndSupersededReturn(t *testing.T) {
	resetReadAheadSlotBufPoolForTest()
	t.Cleanup(resetReadAheadSlotBufPoolForTest)

	// (a) Growing slotIdx 0 -> 1 -> 2 (384 KiB rounded to 512 KiB) -> 7 -> 15 -> 23.
	steps := []struct {
		slotIdx int
		wantCap int
	}{
		{0, 128 << 10},
		{1, 256 << 10},
		{2, 512 << 10},
		{7, 1 << 20},
		{15, 2 << 20},
		{23, 3 << 20},
	}

	var win ReadAheadWindow
	for i, step := range steps {
		win.ensureSlotBufLocked(step.slotIdx)
		if got := cap(win.buf); got != step.wantCap {
			t.Fatalf("step %d (slotIdx=%d): cap(w.buf)=%d, want %d", i, step.slotIdx, got, step.wantCap)
		}
		if got := len(win.buf); got != step.wantCap {
			t.Fatalf("step %d (slotIdx=%d): len(w.buf)=%d, want %d", i, step.slotIdx, got, step.wantCap)
		}
		slotBuf := win.slotBufLocked(step.slotIdx)
		for j := range slotBuf {
			slotBuf[j] = byte(i + 1)
		}
		// Verify all previously written slots survived the copy on growth.
		for prev := 0; prev <= i; prev++ {
			pb := win.slotBufLocked(steps[prev].slotIdx)
			wantByte := byte(prev + 1)
			if pb[0] != wantByte || pb[len(pb)-1] != wantByte {
				t.Fatalf("step %d: slot %d data corrupted (got %d,%d want %d)",
					i, steps[prev].slotIdx, pb[0], pb[len(pb)-1], wantByte)
			}
		}
		// Every superseded buffer from prior steps must now sit in its bucket.
		counts, entries, totalBytes := snapshotReadAheadSlotBufPoolForTest()
		if entries != i {
			t.Fatalf("step %d: pool entries=%d, want %d (counts=%v)", i, entries, i, counts)
		}
		wantTotal := 0
		for prev := 0; prev < i; prev++ {
			if counts[prev] != 1 {
				t.Fatalf("step %d: bucket %d count=%d, want 1", i, prev, counts[prev])
			}
			wantTotal += steps[prev].wantCap
		}
		if totalBytes != wantTotal {
			t.Fatalf("step %d: pool totalBytes=%d, want %d", i, totalBytes, wantTotal)
		}
		assertReadAheadSlotBufPoolInvariants(t)
	}

	// Verify jumping straight to slotIdx=2 (needCap=384 KiB) rounds up to 512 KiB.
	resetReadAheadSlotBufPoolForTest()
	var jumpWin ReadAheadWindow
	jumpWin.ensureSlotBufLocked(2)
	if cap(jumpWin.buf) != 512<<10 || len(jumpWin.buf) != 512<<10 {
		t.Fatalf("jump to slotIdx=2: len=%d cap=%d, want 512 KiB", len(jumpWin.buf), cap(jumpWin.buf))
	}
	putReadAheadSlotBuf(jumpWin.ReleaseBacking())
	assertReadAheadSlotBufPoolInvariants(t)
}

func TestW21ReadAheadWindow_WarmedReuseAndSequentialReaderClose(t *testing.T) {
	resetReadAheadSlotBufPoolForTest()
	t.Cleanup(resetReadAheadSlotBufPoolForTest)

	// Warm all 6 buckets via a single grow + return cycle.
	growAndClose := func() {
		var r SequentialReader
		for _, slotIdx := range []int{0, 1, 2, 7, 15, 23} {
			r.win.ensureSlotBufLocked(slotIdx)
		}
		r.Close()
	}
	growAndClose()
	counts, entries, totalBytes := snapshotReadAheadSlotBufPoolForTest()
	if entries != 6 {
		t.Fatalf("after warmup close: entries=%d, want 6 (counts=%v)", entries, counts)
	}
	for i, c := range counts {
		if c != 1 {
			t.Fatalf("after warmup close: bucket %d count=%d, want 1", i, c)
		}
	}
	wantWarmBytes := (128 << 10) + (256 << 10) + (512 << 10) + (1 << 20) + (2 << 20) + (3 << 20)
	if totalBytes != wantWarmBytes {
		t.Fatalf("after warmup close: totalBytes=%d, want %d", totalBytes, wantWarmBytes)
	}
	if allocs := testing.AllocsPerRun(20, growAndClose); allocs != 0 {
		t.Fatalf("warmed SequentialReader grow+Close allocs/op=%v, want 0", allocs)
	}
	assertReadAheadSlotBufPoolInvariants(t)

	// Verify real unmapped SequentialReader ReadAppend + Close returns backing buffer.
	resetReadAheadSlotBufPoolForTest()
	dir := t.TempDir()
	path := filepath.Join(dir, "value-l0-000001.log")
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	want := bytes.Repeat([]byte("w21-seq-reader-"), 128)
	ptr, err := w.Append(0, nil, 1, want)
	if err != nil {
		_ = w.Close()
		t.Fatalf("Append: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}
	raw, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer raw.Close()
	vf := &File{
		ID:   fileID,
		Path: path,
		File: raw,
	}
	vf.currentWritable.Store(true)
	set := &Set{Files: map[uint32]*File{fileID: vf}}

	r1 := set.NewSequentialReader()
	dst := make([]byte, 0, len(want))
	got, err := r1.ReadAppend(ptr, dst[:0])
	if err != nil {
		t.Fatalf("r1.ReadAppend: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("r1 value mismatch")
	}
	r1.Close()
	counts, entries, _ = snapshotReadAheadSlotBufPoolForTest()
	if entries != 1 || counts[0] != 1 {
		t.Fatalf("after r1.Close(): entries=%d counts=%v, want 1 entry in 128 KiB bucket", entries, counts)
	}

	// Capture pointer of pooled 128 KiB buffer and confirm r2 reuses it.
	readAheadSlotBufPool.mu.Lock()
	pooledPtr := unsafe.SliceData(readAheadSlotBufPool.buckets[0][0][:1])
	readAheadSlotBufPool.mu.Unlock()

	r2 := set.NewSequentialReader()
	got, err = r2.ReadAppend(ptr, dst[:0])
	if err != nil {
		t.Fatalf("r2.ReadAppend: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("r2 value mismatch")
	}
	gotPtr := unsafe.SliceData(r2.win.buf[:1])
	if gotPtr != pooledPtr {
		t.Fatalf("r2 did not reuse pooled 128 KiB buffer: got %p want %p", gotPtr, pooledPtr)
	}
	r2.Close()
	assertReadAheadSlotBufPoolInvariants(t)
}

func TestW21ReadAheadWindow_StrictPoolCeilingsAndBounds(t *testing.T) {
	resetReadAheadSlotBufPoolForTest()
	t.Cleanup(resetReadAheadSlotBufPoolForTest)

	// Reject cap < 128 KiB, cap > 3 MiB, and non-bucket capacities.
	if putReadAheadSlotBuf(nil) {
		t.Fatalf("expected nil slice to be rejected")
	}
	if putReadAheadSlotBuf(make([]byte, (128<<10)-1)) {
		t.Fatalf("expected cap < 128 KiB to be rejected")
	}
	if putReadAheadSlotBuf(make([]byte, (3<<20)+1)) {
		t.Fatalf("expected cap > 3 MiB to be rejected")
	}
	if putReadAheadSlotBuf(make([]byte, 384<<10)) {
		t.Fatalf("expected non-bucket cap 384 KiB to be rejected")
	}
	_, entries, totalBytes := snapshotReadAheadSlotBufPoolForTest()
	if entries != 0 || totalBytes != 0 {
		t.Fatalf("pool should be empty after rejected puts, got entries=%d totalBytes=%d", entries, totalBytes)
	}

	// Byte ceiling: 12 MiB fits exactly four 3 MiB buffers; fifth is dropped.
	for i := 0; i < 5; i++ {
		ok := putReadAheadSlotBuf(make([]byte, 3<<20))
		if i < 4 && !ok {
			t.Fatalf("expected 3 MiB put %d to succeed", i)
		}
		if i == 4 && ok {
			t.Fatalf("expected 5th 3 MiB put to be dropped by 12 MiB ceiling")
		}
	}
	assertReadAheadSlotBufPoolInvariants(t)

	// Entry ceiling: 32 x 128 KiB (4 MiB) fills entry ceiling; 33rd is dropped.
	resetReadAheadSlotBufPoolForTest()
	for i := 0; i < 33; i++ {
		ok := putReadAheadSlotBuf(make([]byte, 128<<10))
		if i < 32 && !ok {
			t.Fatalf("expected 128 KiB put %d to succeed", i)
		}
		if i == 32 && ok {
			t.Fatalf("expected 33rd 128 KiB put to be dropped by 32-entry ceiling")
		}
	}
	assertReadAheadSlotBufPoolInvariants(t)

	// Concurrent burst across all buckets enforces ceilings with zero duplicates.
	resetReadAheadSlotBufPoolForTest()
	var wg sync.WaitGroup
	const workers = 16
	const iters = 40
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				var r SequentialReader
				for _, slotIdx := range []int{0, 1, 2, 7, 15, 23} {
					r.win.ensureSlotBufLocked(slotIdx)
				}
				r.Close()
				// Mix in txBuf growth & release.
				var win ReadAheadWindow
				for _, slotIdx := range []int{24, 25, 26, 31, 39, 47} {
					win.ensureSlotBufLocked(slotIdx)
				}
				win.releaseTxBufLocked()
			}
		}()
	}
	wg.Wait()
	assertReadAheadSlotBufPoolInvariants(t)
}

func TestW21ReadAheadWindow_CrossClassFairShareEviction(t *testing.T) {
	resetReadAheadSlotBufPoolForTest()
	t.Cleanup(resetReadAheadSlotBufPoolForTest)

	// Case A: 4 x 3 MiB fills the 12 MiB byte budget; returning 128 KiB to an
	// empty class evicts one 3 MiB buffer and retains the 128 KiB buffer.
	for i := 0; i < 4; i++ {
		if !putReadAheadSlotBuf(make([]byte, 3<<20)) {
			t.Fatalf("seed 3 MiB[%d] failed", i)
		}
	}
	if !putReadAheadSlotBuf(make([]byte, 128<<10)) {
		t.Fatalf("expected 128 KiB return to evict over-represented 3 MiB class")
	}
	counts, entries, totalBytes := snapshotReadAheadSlotBufPoolForTest()
	if counts[5] != 3 || counts[0] != 1 || entries != 4 || totalBytes != (3*(3<<20)+(128<<10)) {
		t.Fatalf("after 4x3MiB + 128KiB: counts=%v entries=%d totalBytes=%d", counts, entries, totalBytes)
	}
	// Same-class saturation on 4 x 3 MiB still refuses self-eviction.
	resetReadAheadSlotBufPoolForTest()
	for i := 0; i < 4; i++ {
		if !putReadAheadSlotBuf(make([]byte, 3<<20)) {
			t.Fatalf("reseed 3 MiB[%d] failed", i)
		}
	}
	if putReadAheadSlotBuf(make([]byte, 3<<20)) {
		t.Fatalf("expected 5th 3 MiB return not to self-evict")
	}
	assertReadAheadSlotBufPoolInvariants(t)

	// Case B: 32 x 128 KiB fills the 32-entry budget; returning 3 MiB to an
	// empty class evicts one 128 KiB buffer and retains the 3 MiB buffer.
	resetReadAheadSlotBufPoolForTest()
	for i := 0; i < 32; i++ {
		if !putReadAheadSlotBuf(make([]byte, 128<<10)) {
			t.Fatalf("seed 128 KiB[%d] failed", i)
		}
	}
	if !putReadAheadSlotBuf(make([]byte, 3<<20)) {
		t.Fatalf("expected 3 MiB return to evict over-represented 128 KiB class")
	}
	counts, entries, totalBytes = snapshotReadAheadSlotBufPoolForTest()
	if counts[0] != 31 || counts[5] != 1 || entries != 32 || totalBytes != (31*(128<<10)+(3<<20)) {
		t.Fatalf("after 32x128KiB + 3MiB: counts=%v entries=%d totalBytes=%d", counts, entries, totalBytes)
	}
	assertReadAheadSlotBufPoolInvariants(t)

	// Case C: Multi-entry eviction when 6 x 2 MiB fills 12 MiB and a 3 MiB
	// buffer arrives (evicts 2 x 2 MiB -> 4 x 2 MiB + 1 x 3 MiB = 11 MiB).
	resetReadAheadSlotBufPoolForTest()
	for i := 0; i < 6; i++ {
		if !putReadAheadSlotBuf(make([]byte, 2<<20)) {
			t.Fatalf("seed 2 MiB[%d] failed", i)
		}
	}
	if !putReadAheadSlotBuf(make([]byte, 3<<20)) {
		t.Fatalf("expected 3 MiB return to evict two 2 MiB buffers")
	}
	counts, entries, totalBytes = snapshotReadAheadSlotBufPoolForTest()
	if counts[4] != 4 || counts[5] != 1 || entries != 5 || totalBytes != (11<<20) {
		t.Fatalf("after 6x2MiB + 3MiB: counts=%v entries=%d totalBytes=%d", counts, entries, totalBytes)
	}
	assertReadAheadSlotBufPoolInvariants(t)

	// Case D: Healthy classes at/below fair share (2 MiB / 5 entries) are never
	// drained even when the pool is full at 12 MiB.
	resetReadAheadSlotBufPoolForTest()
	seed := []struct {
		size  int
		count int
	}{
		{3 << 20, 1},   // 3 MiB (3M-3M < 2M -> protected)
		{2 << 20, 1},   // 2 MiB (2M-2M < 2M -> protected)
		{1 << 20, 2},   // 2 MiB
		{512 << 10, 4}, // 2 MiB
		{256 << 10, 8}, // 2 MiB
		{128 << 10, 8}, // 1 MiB
	}
	for _, s := range seed {
		for i := 0; i < s.count; i++ {
			if !putReadAheadSlotBuf(make([]byte, s.size)) {
				t.Fatalf("seed %d[%d] failed", s.size, i)
			}
		}
	}
	if putReadAheadSlotBuf(make([]byte, 128<<10)) {
		t.Fatalf("expected return to fail without draining healthy classes below fair share")
	}
	counts, entries, totalBytes = snapshotReadAheadSlotBufPoolForTest()
	if counts[5] != 1 || counts[4] != 1 || counts[3] != 2 || counts[2] != 4 || counts[1] != 8 || counts[0] != 8 || entries != 24 || totalBytes != (12<<20) {
		t.Fatalf("healthy classes modified: counts=%v entries=%d totalBytes=%d", counts, entries, totalBytes)
	}
	assertReadAheadSlotBufPoolInvariants(t)

	// Case E: All five smaller buckets sit at exactly 2 MiB (10 MiB total,
	// 31 entries); returning the first 3 MiB buffer to the empty 3 MiB bucket
	// reclaims just enough space from donors with >=2 entries without emptying
	// any bucket or exceeding either global ceiling.
	resetReadAheadSlotBufPoolForTest()
	twoMiBSeed := []struct {
		size  int
		count int
	}{
		{2 << 20, 1},    // 2 MiB (only 1 entry; protected from emptying)
		{1 << 20, 2},    // 2 MiB
		{512 << 10, 4},  // 2 MiB
		{256 << 10, 8},  // 2 MiB
		{128 << 10, 16}, // 2 MiB
	}
	for _, s := range twoMiBSeed {
		for i := 0; i < s.count; i++ {
			if !putReadAheadSlotBuf(make([]byte, s.size)) {
				t.Fatalf("twoMiB seed %d[%d] failed", s.size, i)
			}
		}
	}
	if !putReadAheadSlotBuf(make([]byte, 3<<20)) {
		t.Fatalf("expected empty 3 MiB bucket to admit its first buffer when five smaller buckets hold 2 MiB each")
	}
	counts, entries, totalBytes = snapshotReadAheadSlotBufPoolForTest()
	if counts[5] != 1 {
		t.Fatalf("expected 3 MiB bucket to contain 1 entry, got counts=%v", counts)
	}
	for i := 0; i < 5; i++ {
		if counts[i] == 0 {
			t.Fatalf("bucket %d was emptied when admitting first 3 MiB buffer (counts=%v)", i, counts)
		}
	}
	if entries > readAheadSlotBufPoolMaxEntries || totalBytes > readAheadSlotBufPoolMaxBytes {
		t.Fatalf("pool ceiling violated: entries=%d totalBytes=%d", entries, totalBytes)
	}
	assertReadAheadSlotBufPoolInvariants(t)
}

func TestW21ReadAheadWindow_TxBufHighWaterReuse(t *testing.T) {
	resetReadAheadSlotBufPoolForTest()
	t.Cleanup(resetReadAheadSlotBufPoolForTest)

	var win ReadAheadWindow
	win.beginSpeculative()
	// Cold pass must grow lazily starting at 128 KiB.
	win.ensureSlotBufLocked(readAheadWindowSlots + 0)
	if cap(win.txBuf) != 128<<10 {
		t.Fatalf("cold pass cap=%d, want 128 KiB", cap(win.txBuf))
	}
	win.ensureSlotBufLocked(readAheadWindowSlots + 23)
	if cap(win.txBuf) != 3<<20 || win.txBufHighWaterCap != 3<<20 {
		t.Fatalf("after full growth: cap=%d hwm=%d, want 3 MiB", cap(win.txBuf), win.txBufHighWaterCap)
	}
	win.rollbackSpeculative()
	if win.txBuf != nil || win.txBufHighWaterCap != 3<<20 {
		t.Fatalf("after rollback: txBuf=%v hwm=%d", win.txBuf != nil, win.txBufHighWaterCap)
	}

	readAheadSlotBufPool.mu.Lock()
	pooled3MPtr := unsafe.SliceData(readAheadSlotBufPool.buckets[5][0][:1])
	readAheadSlotBufPool.mu.Unlock()

	// Warmed pass on the same window reuses 3 MiB in place from slot 24 with
	// zero copies across the remaining overflow slots.
	win.ensureSlotBufLocked(readAheadWindowSlots + 0)
	if cap(win.txBuf) != 3<<20 || unsafe.SliceData(win.txBuf[:1]) != pooled3MPtr {
		t.Fatalf("warmed slot 24 did not reuse 3 MiB buffer: cap=%d ptr=%p want=%p",
			cap(win.txBuf), unsafe.SliceData(win.txBuf[:1]), pooled3MPtr)
	}
	for _, slotIdx := range []int{25, 26, 31, 39, 47} {
		win.ensureSlotBufLocked(slotIdx)
		if unsafe.SliceData(win.txBuf[:1]) != pooled3MPtr {
			t.Fatalf("slot %d replaced reused 3 MiB txBuf", slotIdx)
		}
	}
	// Reset preserves txBufHighWaterCap and returns txBuf to the pool.
	win.Reset()
	if win.txBuf != nil || win.txBufHighWaterCap != 3<<20 {
		t.Fatalf("after Reset: txBuf=%v hwm=%d", win.txBuf != nil, win.txBufHighWaterCap)
	}
	warmCycle := func() {
		win.ensureSlotBufLocked(readAheadWindowSlots + 0)
		win.ensureSlotBufLocked(readAheadWindowSlots + 23)
		win.releaseTxBufLocked()
	}
	if allocs := testing.AllocsPerRun(50, warmCycle); allocs != 0 {
		t.Fatalf("warmed reused txBuf allocs/op=%v, want 0", allocs)
	}

	// Pool miss on the high-water class must fall back lazily to 128 KiB
	// rather than allocating a fresh 3 MiB buffer.
	resetReadAheadSlotBufPoolForTest()
	win.ensureSlotBufLocked(readAheadWindowSlots + 0)
	if cap(win.txBuf) != 128<<10 {
		t.Fatalf("pool-miss fallback cap=%d, want lazy 128 KiB", cap(win.txBuf))
	}
	win.releaseTxBufLocked()

	// ReleaseBacking clears txBufHighWaterCap so a subsequent pass starts lazy
	// when no larger buffer is idle in the pool.
	_ = win.ReleaseBacking()
	if win.txBufHighWaterCap != 0 {
		t.Fatalf("ReleaseBacking did not clear txBufHighWaterCap: got %d", win.txBufHighWaterCap)
	}
	win.ensureSlotBufLocked(readAheadWindowSlots + 0)
	if cap(win.txBuf) != 128<<10 {
		t.Fatalf("after ReleaseBacking cap=%d, want lazy 128 KiB", cap(win.txBuf))
	}
	win.ensureSlotBufLocked(readAheadWindowSlots + 23)
	win.releaseTxBufLocked()

	// InstallBacking also clears txBufHighWaterCap.
	resetReadAheadSlotBufPoolForTest()
	win.InstallBacking(nil)
	if win.txBufHighWaterCap != 0 {
		t.Fatalf("InstallBacking did not clear txBufHighWaterCap: got %d", win.txBufHighWaterCap)
	}
	win.ensureSlotBufLocked(readAheadWindowSlots + 0)
	if cap(win.txBuf) != 128<<10 {
		t.Fatalf("after InstallBacking cap=%d, want lazy 128 KiB", cap(win.txBuf))
	}
	win.releaseTxBufLocked()

	// Fresh window against a seeded 3 MiB bucket reuses the idle 3 MiB buffer
	// on slot 24 with zero growth copies and zero allocations across all 24
	// overflow slots (24..47).
	resetReadAheadSlotBufPoolForTest()
	seeded3M := make([]byte, 3<<20)
	seeded3MPtr := unsafe.SliceData(seeded3M[:1])
	if !putReadAheadSlotBuf(seeded3M) {
		t.Fatalf("failed to seed 3 MiB buffer")
	}
	var fresh ReadAheadWindow
	fresh.ensureSlotBufLocked(readAheadWindowSlots + 0)
	if cap(fresh.txBuf) != 3<<20 || unsafe.SliceData(fresh.txBuf[:1]) != seeded3MPtr {
		t.Fatalf("fresh window did not reuse seeded 3 MiB buffer: cap=%d ptr=%p want=%p",
			cap(fresh.txBuf), unsafe.SliceData(fresh.txBuf[:1]), seeded3MPtr)
	}
	for slotIdx := readAheadWindowSlots + 1; slotIdx < readAheadWindowTotalSlots; slotIdx++ {
		fresh.ensureSlotBufLocked(slotIdx)
		if unsafe.SliceData(fresh.txBuf[:1]) != seeded3MPtr {
			t.Fatalf("fresh window slot %d replaced reused 3 MiB buffer", slotIdx)
		}
	}
	fresh.releaseTxBufLocked()
	freshAllocs := testing.AllocsPerRun(50, func() {
		var w ReadAheadWindow
		for slotIdx := readAheadWindowSlots; slotIdx < readAheadWindowTotalSlots; slotIdx++ {
			w.ensureSlotBufLocked(slotIdx)
		}
		w.releaseTxBufLocked()
	})
	if freshAllocs != 0 {
		t.Fatalf("fresh window against seeded 3 MiB allocs/op=%v, want 0", freshAllocs)
	}
	assertReadAheadSlotBufPoolInvariants(t)
}

func TestW21ReadAheadWindow_TxBufGrowthNoAliasOrDoublePut(t *testing.T) {
	resetReadAheadSlotBufPoolForTest()
	t.Cleanup(resetReadAheadSlotBufPoolForTest)

	steps := []struct {
		slotIdx int
		wantCap int
	}{
		{readAheadWindowSlots + 0, 128 << 10},
		{readAheadWindowSlots + 1, 256 << 10},
		{readAheadWindowSlots + 2, 512 << 10},
		{readAheadWindowSlots + 7, 1 << 20},
		{readAheadWindowSlots + 15, 2 << 20},
		{readAheadWindowSlots + 23, 3 << 20},
	}

	var win ReadAheadWindow
	win.beginSpeculative()
	for i, step := range steps {
		win.ensureSlotBufLocked(step.slotIdx)
		if cap(win.txBuf) != step.wantCap || len(win.txBuf) != step.wantCap {
			t.Fatalf("tx step %d (slotIdx=%d): len=%d cap=%d, want %d",
				i, step.slotIdx, len(win.txBuf), cap(win.txBuf), step.wantCap)
		}
		b := win.slotBufLocked(step.slotIdx)
		for j := range b {
			b[j] = byte(0xA0 + i)
		}
		for prev := 0; prev <= i; prev++ {
			pb := win.slotBufLocked(steps[prev].slotIdx)
			wantByte := byte(0xA0 + prev)
			if pb[0] != wantByte || pb[len(pb)-1] != wantByte {
				t.Fatalf("tx step %d: slot %d data corrupted", i, steps[prev].slotIdx)
			}
		}
		assertReadAheadSlotBufPoolInvariants(t)
	}
	// Verify rollback releases txBuf cleanly and a second release is a no-op.
	win.rollbackSpeculative()
	if win.txBuf != nil {
		t.Fatalf("expected txBuf == nil after rollbackSpeculative")
	}
	_, entriesAfterRollback, _ := snapshotReadAheadSlotBufPoolForTest()
	if entriesAfterRollback != 6 {
		t.Fatalf("expected 6 pooled entries after txBuf rollback, got %d", entriesAfterRollback)
	}
	win.releaseTxBufLocked()
	_, entriesAfterSecond, _ := snapshotReadAheadSlotBufPoolForTest()
	if entriesAfterSecond != entriesAfterRollback {
		t.Fatalf("double releaseTxBufLocked changed pool entries from %d to %d", entriesAfterRollback, entriesAfterSecond)
	}

	// Verify commitSpeculative also returns txBuf to the pool cleanly.
	win.beginSpeculative()
	win.ensureSlotBufLocked(readAheadWindowSlots + 0)
	win.commitSpeculative()
	if win.txBuf != nil {
		t.Fatalf("expected txBuf == nil after commitSpeculative")
	}
	assertReadAheadSlotBufPoolInvariants(t)
	// Warmed txBuf grow + release allocates 0 bytes.
	txCycle := func() {
		var w ReadAheadWindow
		for _, step := range steps {
			w.ensureSlotBufLocked(step.slotIdx)
		}
		w.releaseTxBufLocked()
	}
	if allocs := testing.AllocsPerRun(20, txCycle); allocs != 0 {
		t.Fatalf("warmed txBuf grow+release allocs/op=%v, want 0", allocs)
	}
	assertReadAheadSlotBufPoolInvariants(t)

	// Verify concurrent acquire/copy/replace/put never hands the same backing
	// pointer to two simultaneous owners (zero aliasing/double-put).
	var mu sync.Mutex
	inUse := make(map[*byte]struct{})
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				var cur []byte
				var curPtr *byte
				for _, step := range steps {
					next := getReadAheadSlotBuf(step.wantCap)
					nextPtr := unsafe.SliceData(next[:1])
					mu.Lock()
					if _, dup := inUse[nextPtr]; dup {
						mu.Unlock()
						t.Errorf("pooled backing pointer %p simultaneously owned by two goroutines", nextPtr)
						putReadAheadSlotBuf(next)
						if cur != nil {
							mu.Lock()
							delete(inUse, curPtr)
							mu.Unlock()
							putReadAheadSlotBuf(cur)
						}
						return
					}
					inUse[nextPtr] = struct{}{}
					mu.Unlock()
					copy(next, cur)
					old, oldPtr := cur, curPtr
					cur, curPtr = next, nextPtr
					if old != nil {
						mu.Lock()
						delete(inUse, oldPtr)
						mu.Unlock()
						putReadAheadSlotBuf(old)
					}
				}
				if cur != nil {
					mu.Lock()
					delete(inUse, curPtr)
					mu.Unlock()
					putReadAheadSlotBuf(cur)
				}
			}
		}()
	}
	wg.Wait()
	assertReadAheadSlotBufPoolInvariants(t)
}

func TestW21ReadAheadWindow_AdaptiveRampReleaseAndInstallSemantics(t *testing.T) {
	resetReadAheadSlotBufPoolForTest()
	t.Cleanup(resetReadAheadSlotBufPoolForTest)

	var win ReadAheadWindow
	win.EnableAdaptiveRamp()
	win.ensureSlotBufLocked(0) // 128 KiB
	if !win.adaptiveRamp {
		t.Fatalf("expected adaptiveRamp to remain enabled after ensureSlotBufLocked")
	}

	// Reset retains w.buf (for leafBatchReadAheadWindowPool), clears adaptiveRamp,
	// and releases txBuf to pool.
	win.ensureSlotBufLocked(readAheadWindowSlots + 0)
	bufBeforeReset := unsafe.SliceData(win.buf[:1])
	win.Reset()
	if win.adaptiveRamp {
		t.Fatalf("expected Reset to clear adaptiveRamp")
	}
	if win.buf == nil || unsafe.SliceData(win.buf[:1]) != bufBeforeReset {
		t.Fatalf("expected Reset to retain w.buf for caller pool reuse")
	}
	if win.txBuf != nil {
		t.Fatalf("expected Reset to release txBuf")
	}
	counts, entries, _ := snapshotReadAheadSlotBufPoolForTest()
	if entries != 1 || counts[0] != 1 {
		t.Fatalf("expected Reset to return only txBuf (1 x 128 KiB), got entries=%d counts=%v", entries, counts)
	}

	// ReleaseBacking returns ownership to caller and does NOT pool w.buf.
	win.EnableAdaptiveRamp()
	released := win.ReleaseBacking()
	if win.adaptiveRamp {
		t.Fatalf("expected ReleaseBacking to clear adaptiveRamp")
	}
	if win.buf != nil {
		t.Fatalf("expected w.buf == nil after ReleaseBacking")
	}
	if unsafe.SliceData(released[:1]) != bufBeforeReset || cap(released) != 128<<10 {
		t.Fatalf("ReleaseBacking returned unexpected slice cap=%d ptr=%p", cap(released), unsafe.SliceData(released[:1]))
	}
	_, entriesAfterRelease, _ := snapshotReadAheadSlotBufPoolForTest()
	if entriesAfterRelease != 1 {
		t.Fatalf("ReleaseBacking must not pool returned slice; entries=%d want 1", entriesAfterRelease)
	}

	// Caller may safely mutate released slice; InstallBacking transfers ownership back.
	released[0] = 0x5A
	win.EnableAdaptiveRamp()
	win.InstallBacking(released)
	if win.adaptiveRamp {
		t.Fatalf("expected InstallBacking to clear adaptiveRamp")
	}
	// Growing past cap(released)=128 KiB must copy and return released to bucket 0.
	win.ensureSlotBufLocked(1) // 256 KiB
	if win.buf[0] != 0x5A {
		t.Fatalf("growth after InstallBacking lost byte: got 0x%x want 0x5a", win.buf[0])
	}
	readAheadSlotBufPool.mu.Lock()
	foundReleased := false
	for _, b := range readAheadSlotBufPool.buckets[0] {
		if unsafe.SliceData(b[:1]) == bufBeforeReset {
			foundReleased = true
			break
		}
	}
	readAheadSlotBufPool.mu.Unlock()
	if !foundReleased {
		t.Fatalf("expected superseded InstallBacking slice to be returned to 128 KiB bucket")
	}
	putReadAheadSlotBuf(win.ReleaseBacking())
	assertReadAheadSlotBufPoolInvariants(t)
}

func BenchmarkW21ReadAheadWindowGrow(b *testing.B) {
	b.Run("SequentialReaderClose", func(b *testing.B) {
		b.ReportAllocs()
		slots := [...]int{0, 1, 2, 7, 15, 23}
		// Warm once before timing.
		var warm SequentialReader
		for _, slotIdx := range slots {
			warm.win.ensureSlotBufLocked(slotIdx)
		}
		warm.Close()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var r SequentialReader
			for _, slotIdx := range slots {
				r.win.ensureSlotBufLocked(slotIdx)
			}
			r.Close()
		}
	})

	b.Run("GrowDiscardFinal", func(b *testing.B) {
		b.ReportAllocs()
		slots := [...]int{0, 1, 2, 7, 15, 23}
		var warm ReadAheadWindow
		for _, slotIdx := range slots {
			warm.ensureSlotBufLocked(slotIdx)
		}
		_ = warm.ReleaseBacking()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var win ReadAheadWindow
			for _, slotIdx := range slots {
				win.ensureSlotBufLocked(slotIdx)
			}
			_ = win.ReleaseBacking()
		}
	})

	b.Run("TxBufGrow", func(b *testing.B) {
		b.ReportAllocs()
		slots := [...]int{
			readAheadWindowSlots + 0,
			readAheadWindowSlots + 1,
			readAheadWindowSlots + 2,
			readAheadWindowSlots + 7,
			readAheadWindowSlots + 15,
			readAheadWindowSlots + 23,
		}
		var win ReadAheadWindow
		for _, slotIdx := range slots {
			win.ensureSlotBufLocked(slotIdx)
		}
		win.releaseTxBufLocked()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, slotIdx := range slots {
				win.ensureSlotBufLocked(slotIdx)
			}
			win.releaseTxBufLocked()
		}
	})

	b.Run("TxBufGrowColdWindow", func(b *testing.B) {
		b.ReportAllocs()
		slots := [...]int{
			readAheadWindowSlots + 0,
			readAheadWindowSlots + 1,
			readAheadWindowSlots + 2,
			readAheadWindowSlots + 7,
			readAheadWindowSlots + 15,
			readAheadWindowSlots + 23,
		}
		var warm ReadAheadWindow
		for _, slotIdx := range slots {
			warm.ensureSlotBufLocked(slotIdx)
		}
		warm.releaseTxBufLocked()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var win ReadAheadWindow
			for _, slotIdx := range slots {
				win.ensureSlotBufLocked(slotIdx)
			}
			win.releaseTxBufLocked()
		}
	})
}
