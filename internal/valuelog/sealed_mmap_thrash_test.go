package valuelog

import (
	"bytes"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/page"
)

type sealedThrashSeg struct {
	file *File
	ptr  page.ValuePtr
	want []byte
}

type fakeSealedClock struct {
	base   time.Time
	offset atomic.Int64 // nanoseconds
}

func newFakeSealedClock() *fakeSealedClock {
	return &fakeSealedClock{base: time.Now()}
}

func (c *fakeSealedClock) now() time.Time {
	return c.base.Add(time.Duration(c.offset.Load()))
}

func (c *fakeSealedClock) advance(d time.Duration) {
	c.offset.Add(int64(d))
}

func setupSealedThrashFixture(tb testing.TB, numSegs, recordsPerSeg, payloadBytes, capSegs int) (*Manager, []sealedThrashSeg, *fakeSealedClock) {
	tb.Helper()
	dir := tb.TempDir()
	segs := make([]sealedThrashSeg, numSegs)
	ptrs := make([][]page.ValuePtr, numSegs)
	wants := make([][]byte, numSegs)

	for i := 0; i < numSegs; i++ {
		id, err := EncodeFileID(ReservedLeafLogLaneID, uint32(i+1))
		if err != nil {
			tb.Fatalf("EncodeFileID: %v", err)
		}
		path := SegmentPath(dir, id)
		w, err := NewWriter(path, id)
		if err != nil {
			tb.Fatalf("NewWriter: %v", err)
		}
		want := bytes.Repeat([]byte{byte('a' + (i % 26))}, payloadBytes)
		wants[i] = want
		ptrs[i] = make([]page.ValuePtr, recordsPerSeg)
		for r := 0; r < recordsPerSeg; r++ {
			ptr, err := w.Append(0, nil, uint64(i*recordsPerSeg+r+1), want)
			if err != nil {
				_ = w.Close()
				tb.Fatalf("Append: %v", err)
			}
			ptrs[i][r] = ptr
		}
		if err := w.Close(); err != nil {
			tb.Fatalf("Close: %v", err)
		}
	}

	prevSegs := MaxMappedLeafSealedSegments
	prevBytes := MaxMappedLeafSealedBytes
	MaxMappedLeafSealedSegments = capSegs
	MaxMappedLeafSealedBytes = 1 << 30
	tb.Cleanup(func() {
		MaxMappedLeafSealedSegments = prevSegs
		MaxMappedLeafSealedBytes = prevBytes
	})

	m, err := NewManager(dir)
	if err != nil {
		tb.Fatalf("NewManager: %v", err)
	}
	tb.Cleanup(func() { _ = m.Close() })
	clk := newFakeSealedClock()
	m.sealedMmapNow = clk.now

	m.mu.RLock()
	for i := 0; i < numSegs; i++ {
		id, _ := EncodeFileID(ReservedLeafLogLaneID, uint32(i+1))
		segs[i] = sealedThrashSeg{
			file: m.files[id],
			ptr:  ptrs[i][recordsPerSeg/2],
			want: wants[i],
		}
	}
	m.mu.RUnlock()
	return m, segs, clk
}

func TestSealedLazyMmap_ScanExceedingCapNoThrashStorm(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	const (
		numSegs = 24
		capSegs = 8
	)
	m, segs, _ := setupSealedThrashFixture(t, numSegs, 8, 4096, capSegs)

	var dst []byte
	for round := 0; round < 20; round++ {
		for i, seg := range segs {
			var err error
			dst, err = seg.file.ReadAppend(seg.ptr, false, dst[:0])
			if err != nil || !bytes.Equal(dst, seg.want) {
				t.Fatalf("round %d seg %d ReadAppend failed: err=%v match=%v", round, i, err, bytes.Equal(dst, seg.want))
			}
		}
	}

	evictions, madviseCalls, cooldownSkips, rateLimited := m.SealedMmapEvictionStats()
	wantEvictions := uint64(numSegs - capSegs)
	if evictions != wantEvictions {
		t.Fatalf("evictions=%d, want %d (must not thrash on repeated scans)", evictions, wantEvictions)
	}
	if madviseCalls > wantEvictions {
		t.Fatalf("madviseCalls=%d, want <= %d", madviseCalls, wantEvictions)
	}
	if cooldownSkips == 0 {
		t.Fatalf("expected cooldownSkips > 0 during repeated scan exceeding cap")
	}
	if rateLimited != 0 {
		t.Fatalf("unexpected rateLimited=%d for %d evictions (within burst)", rateLimited, wantEvictions)
	}
	if denied := m.SealedMapDeniedStats(); denied != 0 {
		t.Fatalf("expected temporary cooldown not to increment permanent SealedMapDeniedStats, got %d", denied)
	}
	_, _, sealedSegs, _, _, _ := m.MmapResidencyStats()
	if sealedSegs != capSegs {
		t.Fatalf("active sealedSegs=%d, want %d", sealedSegs, capSegs)
	}

	// Concurrent readers across all 24 segments remain race-free with zero extra evictions.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(start int) {
			defer wg.Done()
			localDst := make([]byte, 0, 4096)
			for i := 0; i < 200; i++ {
				seg := segs[(start+i)%len(segs)]
				var err error
				localDst, err = seg.file.ReadAppend(seg.ptr, false, localDst[:0])
				if err != nil || !bytes.Equal(localDst, seg.want) {
					t.Errorf("concurrent read failed: err=%v match=%v", err, bytes.Equal(localDst, seg.want))
					return
				}
			}
		}(g * 3)
	}
	wg.Wait()

	evictionsAfter, madviseAfter, _, _ := m.SealedMmapEvictionStats()
	if evictionsAfter != evictions || madviseAfter != madviseCalls {
		t.Fatalf("concurrent scan caused extra evictions/madvise: before=(%d,%d) after=(%d,%d)",
			evictions, madviseCalls, evictionsAfter, madviseAfter)
	}
	for i, seg := range segs {
		if rc := seg.file.remapCount.Load(); rc > 1 {
			t.Fatalf("seg %d remapCount=%d, want <= 1", i, rc)
		}
	}
}

func TestSealedLazyMmap_EvictCooldownExponentialBackoffAndReset(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	m, segs, clk := setupSealedThrashFixture(t, 2, 2, 4096, 1)
	a, b := segs[0], segs[1]

	// Admit a, then admit b (evicting a -> cooldown=1s).
	if _, err := a.file.ReadAppend(a.ptr, false, nil); err != nil {
		t.Fatalf("read a: %v", err)
	}
	if _, err := b.file.ReadAppend(b.ptr, false, nil); err != nil {
		t.Fatalf("read b: %v", err)
	}

	m.sealedMmapEvictMu.RLock()
	cd1 := m.sealedMmapEvictCooldowns[a.file.ID].cooldown
	m.sealedMmapEvictMu.RUnlock()
	if cd1 != defaultSealedMmapEvictCooldown {
		t.Fatalf("first eviction cooldown=%v, want %v", cd1, defaultSealedMmapEvictCooldown)
	}

	// Advance clock past a's 1s cooldown, re-admit a (must reuse dead mapping,
	// evicting b), then advance past b's 1s cooldown and immediately evict a
	// again -> a's cooldown doubles to 2s.
	clk.advance(defaultSealedMmapEvictCooldown)
	if _, err := a.file.ReadAppend(a.ptr, false, nil); err != nil {
		t.Fatalf("re-read a: %v", err)
	}
	if rc := a.file.remapCount.Load(); rc != 1 {
		t.Fatalf("re-admission did not reuse dead mapping: remapCount=%d want 1", rc)
	}
	clk.advance(defaultSealedMmapEvictCooldown)
	if _, err := b.file.ReadAppend(b.ptr, false, nil); err != nil {
		t.Fatalf("re-read b: %v", err)
	}

	m.sealedMmapEvictMu.RLock()
	cd2 := m.sealedMmapEvictCooldowns[a.file.ID].cooldown
	m.sealedMmapEvictMu.RUnlock()
	if cd2 != 2*defaultSealedMmapEvictCooldown {
		t.Fatalf("rapid re-eviction cooldown=%v, want %v", cd2, 2*defaultSealedMmapEvictCooldown)
	}

	// Advance clock past a's 2s cooldown, re-admit a, then let it stay mapped
	// for 3*cd2 before evicting -> cooldown resets to baseline.
	clk.advance(cd2)
	if _, err := a.file.ReadAppend(a.ptr, false, nil); err != nil {
		t.Fatalf("re-read a after backoff: %v", err)
	}
	clk.advance(3 * cd2)
	if _, err := b.file.ReadAppend(b.ptr, false, nil); err != nil {
		t.Fatalf("evict stable a: %v", err)
	}

	m.sealedMmapEvictMu.RLock()
	cdReset := m.sealedMmapEvictCooldowns[a.file.ID].cooldown
	m.sealedMmapEvictMu.RUnlock()
	if cdReset != defaultSealedMmapEvictCooldown {
		t.Fatalf("stable segment eviction cooldown=%v, want reset to %v", cdReset, defaultSealedMmapEvictCooldown)
	}
}

func TestSealedLazyMmap_BudgetRaiseClearsCooldown(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	_, segs, _ := setupSealedThrashFixture(t, 2, 2, 4096, 1)
	a, b := segs[0], segs[1]

	if _, err := a.file.ReadAppend(a.ptr, false, nil); err != nil {
		t.Fatalf("read a: %v", err)
	}
	if _, err := b.file.ReadAppend(b.ptr, false, nil); err != nil {
		t.Fatalf("read b: %v", err)
	}
	if data, _ := a.file.mmapData.Load().([]byte); len(data) != 0 {
		t.Fatalf("expected a to be evicted")
	}

	// Raising the budget must bypass a's cooldown immediately.
	MaxMappedLeafSealedSegments = 2
	if _, err := a.file.ReadAppend(a.ptr, false, nil); err != nil {
		t.Fatalf("read a after budget raise: %v", err)
	}
	if data, _ := a.file.mmapData.Load().([]byte); len(data) == 0 {
		t.Fatalf("expected a to be re-admitted after budget raise")
	}
	if rc := a.file.remapCount.Load(); rc != 1 {
		t.Fatalf("expected dead mapping reuse after budget raise, remapCount=%d want 1", rc)
	}
}

func TestSealedLazyMmap_EvictionRateLimiterCapsColdBurst(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	const (
		numSegs = 50
		capSegs = 4
	)
	m, segs, _ := setupSealedThrashFixture(t, numSegs, 2, 4096, capSegs)

	for i, seg := range segs {
		got, err := seg.file.ReadAppend(seg.ptr, false, nil)
		if err != nil || !bytes.Equal(got, seg.want) {
			t.Fatalf("seg %d ReadAppend: err=%v match=%v", i, err, bytes.Equal(got, seg.want))
		}
	}

	evictions, _, _, rateLimited := m.SealedMmapEvictionStats()
	if evictions > uint64(defaultSealedMmapEvictBurst) {
		t.Fatalf("cold burst evictions=%d exceeded burst cap=%d", evictions, int(defaultSealedMmapEvictBurst))
	}
	if rateLimited == 0 {
		t.Fatalf("expected rateLimited > 0 for %d cold segments exceeding cap=%d and burst=%d",
			numSegs, capSegs, int(defaultSealedMmapEvictBurst))
	}
	if denied := m.SealedMapDeniedStats(); denied != 0 {
		t.Fatalf("expected rate-limiting not to record permanent denial, got %d", denied)
	}
	_, _, sealedSegs, _, _, _ := m.MmapResidencyStats()
	if sealedSegs > capSegs {
		t.Fatalf("active sealedSegs=%d exceeded cap=%d", sealedSegs, capSegs)
	}
}

func TestSealedLazyMmap_ReplacedHandleDoesNotInheritCooldown(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	m, segs, clk := setupSealedThrashFixture(t, 2, 2, 4096, 1)
	a, b := segs[0], segs[1]

	if _, err := a.file.ReadAppend(a.ptr, false, nil); err != nil {
		t.Fatalf("read a: %v", err)
	}
	if _, err := b.file.ReadAppend(b.ptr, false, nil); err != nil {
		t.Fatalf("read b: %v", err)
	}

	clone := &File{ID: a.file.ID}
	if m.isSealedMmapEvictCooldownActive(clone, clk.now()) {
		t.Fatalf("different *File handle must not inherit cooldown for ID %d", a.file.ID)
	}
}

func TestSealedLazyMmap_AdmissionLargerThanBurstMakesPacedProgress(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	dir := t.TempDir()
	const (
		smallCount = 64
		smallBytes = 8 << 10 // ~8 KiB each
		bigBytes   = 264 << 10
	)
	smallSegs := make([]struct {
		id  uint32
		ptr page.ValuePtr
	}, smallCount)
	var smallSize int64
	for i := 0; i < smallCount; i++ {
		id, err := EncodeFileID(0, uint32(i+1))
		if err != nil {
			t.Fatalf("EncodeFileID: %v", err)
		}
		path := SegmentPath(dir, id)
		w, err := NewWriter(path, id)
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		ptr, err := w.Append(0, nil, uint64(i+1), bytes.Repeat([]byte{'s'}, smallBytes))
		if err != nil {
			_ = w.Close()
			t.Fatalf("Append small %d: %v", i, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close small %d: %v", i, err)
		}
		if i == 0 {
			mTmp, err := NewManager(dir)
			if err != nil {
				t.Fatalf("NewManager tmp: %v", err)
			}
			mTmp.mu.RLock()
			smallSize = mTmp.files[id].SizeBestEffort()
			mTmp.mu.RUnlock()
			_ = mTmp.Close()
		}
		smallSegs[i].id = id
		smallSegs[i].ptr = ptr
	}

	// Build a large segment strictly larger than 32*smallSize so admitting it
	// requires 33 evictions (> defaultSealedMmapEvictBurst=32), while still
	// fitting inside budget=64*smallSize.
	bigID, err := EncodeFileID(0, smallCount+1)
	if err != nil {
		t.Fatalf("EncodeFileID big: %v", err)
	}
	bigPath := SegmentPath(dir, bigID)
	wb, err := NewWriter(bigPath, bigID)
	if err != nil {
		t.Fatalf("NewWriter big: %v", err)
	}
	bigPayload := bytes.Repeat([]byte{'B'}, int(smallSize)*32+4096)
	if len(bigPayload) < bigBytes {
		bigPayload = bytes.Repeat([]byte{'B'}, bigBytes)
	}
	bigPtr, err := wb.Append(0, nil, 9999, bigPayload)
	if err != nil {
		_ = wb.Close()
		t.Fatalf("Append big: %v", err)
	}
	if err := wb.Close(); err != nil {
		t.Fatalf("Close big: %v", err)
	}

	// Build a competing never-evicted small segment that tries to steal the
	// capacity freed by bigFile's first paced batch.
	compID, err := EncodeFileID(0, smallCount+2)
	if err != nil {
		t.Fatalf("EncodeFileID competitor: %v", err)
	}
	wc, err := NewWriter(SegmentPath(dir, compID), compID)
	if err != nil {
		t.Fatalf("NewWriter competitor: %v", err)
	}
	compPtr, err := wc.Append(0, nil, 10000, bytes.Repeat([]byte{'c'}, smallBytes))
	if err != nil {
		_ = wc.Close()
		t.Fatalf("Append competitor: %v", err)
	}
	if err := wc.Close(); err != nil {
		t.Fatalf("Close competitor: %v", err)
	}

	prevSegs := MaxMappedSealedSegments
	prevBytes := MaxMappedSealedBytes
	budgetBytes := smallSize * smallCount
	MaxMappedSealedSegments = smallCount
	MaxMappedSealedBytes = budgetBytes
	t.Cleanup(func() {
		MaxMappedSealedSegments = prevSegs
		MaxMappedSealedBytes = prevBytes
	})

	m, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })
	clk := newFakeSealedClock()
	m.sealedMmapNow = clk.now

	var bigSize int64
	var bigFile *File
	var compFile *File
	m.mu.RLock()
	for _, s := range smallSegs {
		f := m.files[s.id]
		m.mu.RUnlock()
		if _, err := f.ReadAppend(s.ptr, false, nil); err != nil {
			t.Fatalf("map small %d: %v", s.id, err)
		}
		m.mu.RLock()
	}
	bigFile = m.files[bigID]
	compFile = m.files[compID]
	bigSize = bigFile.SizeBestEffort()
	m.mu.RUnlock()

	if bigSize <= smallSize*int64(defaultSealedMmapEvictBurst) || bigSize > budgetBytes {
		t.Fatalf("fixture geometry wrong: smallSize=%d bigSize=%d budget=%d", smallSize, bigSize, budgetBytes)
	}

	// First attempt retires a paced batch of 32 victims without publishing bigFile.
	if _, err := bigFile.ReadAppend(bigPtr, false, nil); err != nil {
		t.Fatalf("first read big: %v", err)
	}
	ev1, _, _, rl1 := m.SealedMmapEvictionStats()
	if ev1 != uint64(defaultSealedMmapEvictBurst) {
		t.Fatalf("first batch evictions=%d, want %d", ev1, int(defaultSealedMmapEvictBurst))
	}
	if rl1 != 1 {
		t.Fatalf("first batch rateLimited=%d, want 1", rl1)
	}
	if data, _ := bigFile.mmapData.Load().([]byte); len(data) != 0 {
		t.Fatalf("bigFile must not be published before budget allows")
	}
	_, _, _, sealedBytes1, _, _ := m.MmapResidencyStats()
	if sealedBytes1 > uint64(budgetBytes) {
		t.Fatalf("sealedBytes1=%d exceeded budget=%d", sealedBytes1, budgetBytes)
	}

	// Competing small segment must not steal the reserved freed capacity between batches.
	if _, err := compFile.ReadAppend(compPtr, false, nil); err != nil {
		t.Fatalf("read competitor between batches: %v", err)
	}
	if data, _ := compFile.mmapData.Load().([]byte); len(data) != 0 {
		t.Fatalf("competitor stole freed capacity reserved for pending bigFile admission")
	}

	// Advance fake clock enough for remaining tokens and retryAfter expiry.
	neededMore := int((int64(sealedBytes1) + bigSize - budgetBytes + smallSize - 1) / smallSize)
	if neededMore < 1 {
		neededMore = 1
	}
	clk.advance(time.Duration(neededMore+1) * time.Second)

	if _, err := bigFile.ReadAppend(bigPtr, false, nil); err != nil {
		t.Fatalf("second read big: %v", err)
	}
	if data, _ := bigFile.mmapData.Load().([]byte); len(data) == 0 {
		t.Fatalf("expected bigFile to be admitted after paced refill")
	}
	ev2, _, _, _ := m.SealedMmapEvictionStats()
	if ev2 != ev1+uint64(neededMore) {
		t.Fatalf("expected exactly %d additional evictions after reservation, got %d", neededMore, ev2-ev1)
	}
	m.mu.RLock()
	resAfter := m.sealedMmapPendingReserve[0]
	m.mu.RUnlock()
	if resAfter.target != nil {
		t.Fatalf("expected reservation to be cleared on publication, got %+v", resAfter)
	}
	_, _, _, sealedBytes2, _, _ := m.MmapResidencyStats()
	if sealedBytes2 > uint64(budgetBytes) {
		t.Fatalf("sealedBytes2=%d exceeded budget=%d", sealedBytes2, budgetBytes)
	}
	if denied := m.SealedMapDeniedStats(); denied != 0 {
		t.Fatalf("expected zero permanent denials, got %d", denied)
	}
}

func TestSealedLazyMmap_RateLimitedTargetBacksOffPreLock(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	const (
		numSegs = 40
		capSegs = 4
	)
	m, segs, _ := setupSealedThrashFixture(t, numSegs, 2, 4096, capSegs)

	// Drain burst (segs 0..3 fill cap, 4..35 spend 32 tokens, 36 gets rate-limited).
	for i := 0; i < 37; i++ {
		if _, err := segs[i].file.ReadAppend(segs[i].ptr, false, nil); err != nil {
			t.Fatalf("read seg %d: %v", i, err)
		}
	}
	target := segs[36]
	m.sealedMmapEvictMu.RLock()
	entry := m.sealedMmapEvictCooldowns[target.file.ID]
	m.sealedMmapEvictMu.RUnlock()
	if entry.retryAfter.IsZero() || !entry.blockedUntil.IsZero() || entry.cooldown != 0 {
		t.Fatalf("expected retryAfter-only pacing entry, got %+v", entry)
	}

	_, _, skipsBefore, rlBefore := m.SealedMmapEvictionStats()
	for i := 0; i < 10; i++ {
		if _, err := target.file.ReadAppend(target.ptr, false, nil); err != nil {
			t.Fatalf("repeat read target: %v", err)
		}
	}
	_, _, skipsAfter, rlAfter := m.SealedMmapEvictionStats()
	if skipsAfter != skipsBefore+10 {
		t.Fatalf("expected 10 pre-lock pacing skips, got %d (before=%d after=%d)", skipsAfter-skipsBefore, skipsBefore, skipsAfter)
	}
	if rlAfter != rlBefore {
		t.Fatalf("expected no repeated rate-limit rescans during retryAfter, got rl %d -> %d", rlBefore, rlAfter)
	}

	// Raising the budget immediately bypasses retryAfter.
	MaxMappedLeafSealedSegments = numSegs
	if _, err := target.file.ReadAppend(target.ptr, false, nil); err != nil {
		t.Fatalf("read target after budget raise: %v", err)
	}
	if data, _ := target.file.mmapData.Load().([]byte); len(data) == 0 {
		t.Fatalf("expected target admitted after budget raise")
	}
}

func TestSealedLazyMmap_ReservationLeaseExtendedAcrossLongRefill(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	m, segs, clk := setupSealedThrashFixture(t, 4, 2, 4096, 1)
	owner, comp := segs[0], segs[1]
	// Map seg2 first so owner must evict seg2 and therefore hits the
	// rate-limit preflight when the token bucket is empty.
	if _, err := segs[2].file.ReadAppend(segs[2].ptr, false, nil); err != nil {
		t.Fatalf("map seg2: %v", err)
	}
	now := clk.now()

	// Seed an active reservation for owner with a 1s remaining lease and an empty token bucket.
	m.mu.Lock()
	m.sealedMmapEvictBucket[1] = sealedMmapEvictRateBucket{
		initialized: true,
		tokens:      0,
		lastRefill:  now,
	}
	m.sealedMmapPendingReserve[1] = sealedMmapPendingReserve{
		target:    owner.file,
		targetID:  owner.file.ID,
		bytes:     4096,
		slots:     1,
		expiresAt: now.Add(1 * time.Second),
		countCap:  1,
		bytesCap:  1 << 30,
	}
	resBefore := m.sealedMmapPendingReserve[1].expiresAt
	m.mu.Unlock()

	if _, err := owner.file.ReadAppend(owner.ptr, false, nil); err != nil {
		t.Fatalf("rate-limited owner read: %v", err)
	}
	m.mu.RLock()
	resAfter := m.sealedMmapPendingReserve[1].expiresAt
	m.mu.RUnlock()
	if !resAfter.After(resBefore) {
		t.Fatalf("expected reservation lease to extend when owner is rate-limited: before=%v after=%v", resBefore, resAfter)
	}

	// Competing segment blocked by active reservation should record retryAfter
	// and must not spend refilled tokens while owner's reservation is active.
	m.mu.Lock()
	m.sealedMmapEvictBucket[1].tokens = 5
	m.mu.Unlock()
	evBeforeComp, _, skipsBefore, _ := m.SealedMmapEvictionStats()
	if _, err := comp.file.ReadAppend(comp.ptr, false, nil); err != nil {
		t.Fatalf("comp read 1: %v", err)
	}
	if _, err := comp.file.ReadAppend(comp.ptr, false, nil); err != nil {
		t.Fatalf("comp read 2: %v", err)
	}
	evAfterComp, _, skipsAfter, _ := m.SealedMmapEvictionStats()
	if evAfterComp != evBeforeComp {
		t.Fatalf("comp evicted %d segment(s) and spent tokens while owner reservation was active", evAfterComp-evBeforeComp)
	}
	if skipsAfter != skipsBefore+1 {
		t.Fatalf("expected second comp read to skip pre-lock via retryAfter, skips %d -> %d", skipsBefore, skipsAfter)
	}
	// Rotating outgoing writable segment must also honor the active reservation.
	m.mu.Lock()
	demoteAllowed := m.allowDemotedCurrentMmapLocked(segs[3].file, 0)
	m.mu.Unlock()
	if demoteAllowed {
		t.Fatalf("expected allowDemotedCurrentMmapLocked to honor active reservation")
	}
}

func TestSealedLazyMmap_MultiVictimPriorityPreventsSingleVictimStarvation(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	dir := t.TempDir()
	const smallBytes = 8 << 10
	smallSegs := make([]struct {
		id  uint32
		ptr page.ValuePtr
	}, 3)
	var smallSize int64
	for i := 0; i < 3; i++ {
		id, err := EncodeFileID(0, uint32(i+1))
		if err != nil {
			t.Fatalf("EncodeFileID: %v", err)
		}
		w, err := NewWriter(SegmentPath(dir, id), id)
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		ptr, err := w.Append(0, nil, uint64(i+1), bytes.Repeat([]byte{'s'}, smallBytes))
		if err != nil {
			_ = w.Close()
			t.Fatalf("Append small %d: %v", i, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close small %d: %v", i, err)
		}
		if i == 0 {
			mTmp, err := NewManager(dir)
			if err != nil {
				t.Fatalf("NewManager tmp: %v", err)
			}
			mTmp.mu.RLock()
			smallSize = mTmp.files[id].SizeBestEffort()
			mTmp.mu.RUnlock()
			_ = mTmp.Close()
		}
		smallSegs[i].id = id
		smallSegs[i].ptr = ptr
	}
	// Big target needs 2 evictions (size > smallSize and <= 2*smallSize).
	bigID, err := EncodeFileID(0, 10)
	if err != nil {
		t.Fatalf("EncodeFileID big: %v", err)
	}
	wb, err := NewWriter(SegmentPath(dir, bigID), bigID)
	if err != nil {
		t.Fatalf("NewWriter big: %v", err)
	}
	bigPtr, err := wb.Append(0, nil, 10, bytes.Repeat([]byte{'B'}, int(smallSize)+1024))
	if err != nil {
		_ = wb.Close()
		t.Fatalf("Append big: %v", err)
	}
	if err := wb.Close(); err != nil {
		t.Fatalf("Close big: %v", err)
	}

	prevSegs := MaxMappedSealedSegments
	prevBytes := MaxMappedSealedBytes
	MaxMappedSealedSegments = 2
	MaxMappedSealedBytes = smallSize * 2
	t.Cleanup(func() {
		MaxMappedSealedSegments = prevSegs
		MaxMappedSealedBytes = prevBytes
	})

	m, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })
	clk := newFakeSealedClock()
	m.sealedMmapNow = clk.now

	m.mu.RLock()
	f0, f1, comp, big := m.files[smallSegs[0].id], m.files[smallSegs[1].id], m.files[smallSegs[2].id], m.files[bigID]
	m.mu.RUnlock()

	if _, err := f0.ReadAppend(smallSegs[0].ptr, false, nil); err != nil {
		t.Fatalf("map f0: %v", err)
	}
	if _, err := f1.ReadAppend(smallSegs[1].ptr, false, nil); err != nil {
		t.Fatalf("map f1: %v", err)
	}
	// Leave bucket with only 1 token (< 2 needed by big).
	m.mu.Lock()
	m.sealedMmapEvictBucket[0] = sealedMmapEvictRateBucket{
		initialized: true,
		tokens:      1,
		lastRefill:  clk.now(),
	}
	m.mu.Unlock()

	// Big hits preflight deferral and must acquire a priority reservation even
	// though 0 victims were retired yet.
	if _, err := big.ReadAppend(bigPtr, false, nil); err != nil {
		t.Fatalf("big read 1: %v", err)
	}
	m.mu.RLock()
	owner := m.sealedMmapPendingReserve[0].target
	m.mu.RUnlock()
	if owner != big {
		t.Fatalf("expected big to hold priority reservation after multi-victim preflight defer, got %v", owner)
	}

	// Single-victim competitor arrives with 1 token available and must be deferred.
	evBefore, _, _, _ := m.SealedMmapEvictionStats()
	if _, err := comp.ReadAppend(smallSegs[2].ptr, false, nil); err != nil {
		t.Fatalf("comp read: %v", err)
	}
	evAfter, _, _, _ := m.SealedMmapEvictionStats()
	if evAfter != evBefore {
		t.Fatalf("single-victim competitor evicted %d segment(s) and starved big", evAfter-evBefore)
	}

	// Advance clock by 1 token refill (500ms); big now has 2 tokens and admits.
	clk.advance(600 * time.Millisecond)
	if _, err := big.ReadAppend(bigPtr, false, nil); err != nil {
		t.Fatalf("big read 2: %v", err)
	}
	if data, _ := big.mmapData.Load().([]byte); len(data) == 0 {
		t.Fatalf("expected big to be admitted once 2 tokens refilled")
	}
}

func TestSealedLazyMmap_PromoteReservationOwnerRetainsOutgoingMapping(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	m, segs, clk := setupSealedThrashFixture(t, 2, 2, 4096, 1)
	outgoing, incoming := segs[0], segs[1]

	// Map outgoing and mark it current writable.
	if _, err := outgoing.file.ReadAppend(outgoing.ptr, false, nil); err != nil {
		t.Fatalf("map outgoing: %v", err)
	}
	if err := m.PromoteCurrentWritable(outgoing.file.ID); err != nil {
		t.Fatalf("promote outgoing: %v", err)
	}

	// Seed a pending sealed reservation owned by incoming that consumes the
	// sole sealed slot.
	m.mu.Lock()
	m.sealedMmapPendingReserve[1] = sealedMmapPendingReserve{
		target:    incoming.file,
		targetID:  incoming.file.ID,
		bytes:     4096,
		slots:     1,
		expiresAt: clk.now().Add(defaultSealedMmapReserveTTL),
		countCap:  1,
		bytesCap:  1 << 30,
	}
	m.mu.Unlock()

	// Promoting incoming must clear its reservation before demoting outgoing,
	// so outgoing retains its mmap inside the 1-slot sealed budget.
	if err := m.PromoteCurrentWritableReplacing(incoming.file.ID, outgoing.file.ID); err != nil {
		t.Fatalf("promote incoming: %v", err)
	}
	if data, _ := outgoing.file.mmapData.Load().([]byte); len(data) == 0 {
		t.Fatalf("expected outgoing mapping to be retained when incoming reservation cleared on promote")
	}
	m.mu.RLock()
	resAfter := m.sealedMmapPendingReserve[1]
	m.mu.RUnlock()
	if resAfter.target != nil {
		t.Fatalf("expected incoming reservation cleared on promote, got %+v", resAfter)
	}
}

func TestSealedLazyMmap_DetachInvalidatesRetryAfterPreservesBlockedUntil(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	m, segs, clk := setupSealedThrashFixture(t, 3, 2, 4096, 1)
	mapped, evicted, paced := segs[0], segs[1], segs[2]

	// Map seg0, then record an eviction cooldown (blockedUntil) on seg1 and a
	// pacing deadline (retryAfter) on seg2.
	if _, err := mapped.file.ReadAppend(mapped.ptr, false, nil); err != nil {
		t.Fatalf("map seg0: %v", err)
	}
	now := clk.now()
	m.mu.Lock()
	m.noteSealedMmapEvictedLocked(evicted.file, now, 1, 1<<30)
	m.noteSealedMmapRateLimitedLocked(paced.file, now, 1, 1<<30, 5*time.Second)
	m.mu.Unlock()

	if !m.isSealedMmapEvictCooldownActive(evicted.file, now) {
		t.Fatalf("expected evicted blockedUntil active")
	}
	if !m.isSealedMmapEvictCooldownActive(paced.file, now) {
		t.Fatalf("expected paced retryAfter active")
	}

	// Evicting the mapped sealed segment via EvictSegment closes File (clearing
	// mmapData) before detach; retryAfter must still invalidate immediately while
	// blockedUntil stays active.
	if err := m.EvictSegment(mapped.file.ID); err != nil {
		t.Fatalf("EvictSegment: %v", err)
	}

	if m.isSealedMmapEvictCooldownActive(paced.file, now) {
		t.Fatalf("expected retryAfter invalidated after EvictSegment freed same-class mapping")
	}
	if !m.isSealedMmapEvictCooldownActive(evicted.file, now) {
		t.Fatalf("expected blockedUntil preserved after sibling evicted")
	}
}

func TestSealedLazyMmap_CooldownOverflowHonorsPreLockBailout(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	m, segs, clk := setupSealedThrashFixture(t, 2, 2, 4096, 1)
	target := segs[0]
	now := clk.now()

	// Fill cooldown table with defaultSealedMmapMaxCooldownEntries active entries.
	m.mu.Lock()
	m.sealedMmapEvictMu.Lock()
	m.sealedMmapEvictCooldowns = make(map[uint32]sealedMmapEvictCooldownEntry, defaultSealedMmapMaxCooldownEntries)
	for i := 0; i < defaultSealedMmapMaxCooldownEntries; i++ {
		id := uint32(100000 + i)
		dummy := &File{ID: id}
		m.files[id] = dummy
		m.sealedMmapEvictCooldowns[id] = sealedMmapEvictCooldownEntry{
			file:         dummy,
			blockedUntil: now.Add(time.Minute),
			countCap:     1,
			bytesCap:     1 << 30,
		}
	}
	m.sealedMmapEvictCooldownEnabled.Store(true)
	m.sealedMmapEvictMu.Unlock()
	m.noteSealedMmapRateLimitedLocked(target.file, now, 1, 1<<30, 2*time.Second)
	m.sealedMmapEvictMu.RLock()
	tableLen := len(m.sealedMmapEvictCooldowns)
	m.sealedMmapEvictMu.RUnlock()
	// Clean dummy entries so Manager.Close only sees real fixtures.
	for i := 0; i < defaultSealedMmapMaxCooldownEntries; i++ {
		delete(m.files, uint32(100000+i))
	}
	m.mu.Unlock()

	if tableLen != defaultSealedMmapMaxCooldownEntries {
		t.Fatalf("cooldown table grew past cap: got %d want %d", tableLen, defaultSealedMmapMaxCooldownEntries)
	}
	if !m.isSealedMmapEvictCooldownActiveTry(target.file, now) {
		t.Fatalf("expected overflow retry deadline to trigger pre-lock bailout")
	}

	_, _, skipsBefore, _ := m.SealedMmapEvictionStats()
	if _, err := target.file.ReadAppend(target.ptr, false, nil); err != nil {
		t.Fatalf("overflow ReadAppend: %v", err)
	}
	_, _, skipsAfter, _ := m.SealedMmapEvictionStats()
	if skipsAfter != skipsBefore+1 {
		t.Fatalf("expected pre-lock bailout skip on overflow retry, skips %d -> %d", skipsBefore, skipsAfter)
	}
	if data, _ := target.file.mmapData.Load().([]byte); len(data) != 0 {
		t.Fatalf("expected overflowed target to fall back to ReadAt without mapping")
	}

	// Advancing past overflow retry deadline clears the skip.
	clk.advance(3 * time.Second)
	if m.isSealedMmapEvictCooldownActiveTry(target.file, clk.now()) {
		t.Fatalf("expected overflow retry deadline expired after 3s")
	}

	// Reservation-conflict overflow retry set by a competitor must never block
	// the untracked reservation owner.
	comp := segs[1]
	now2 := clk.now()
	m.mu.Lock()
	m.sealedMmapEvictMu.Lock()
	for i := 0; i < defaultSealedMmapMaxCooldownEntries; i++ {
		id := uint32(200000 + i)
		dummy := &File{ID: id}
		m.files[id] = dummy
		m.sealedMmapEvictCooldowns[id] = sealedMmapEvictCooldownEntry{
			file:         dummy,
			blockedUntil: now2.Add(time.Minute),
			countCap:     1,
			bytesCap:     1 << 30,
		}
	}
	m.sealedMmapEvictMu.Unlock()
	m.noteSealedMmapRateLimitedForReserveLocked(comp.file, now2, 1, 1<<30, 5*time.Second, target.file)
	for i := 0; i < defaultSealedMmapMaxCooldownEntries; i++ {
		delete(m.files, uint32(200000+i))
	}
	m.mu.Unlock()

	if !m.isSealedMmapEvictCooldownActiveTry(comp.file, now2) {
		t.Fatalf("expected competitor blocked by reservation-conflict overflow retry")
	}
	if m.isSealedMmapEvictCooldownActiveTry(target.file, now2) {
		t.Fatalf("expected reservation owner exempt from competitor reservation-conflict overflow retry")
	}
}

func BenchmarkSealedLazyMmapScanExceedingCap(b *testing.B) {
	if runtime.GOOS == "windows" {
		b.Skip("mmap unsupported on windows")
	}
	const (
		numSegs       = 24
		recordsPerSeg = 256
		payloadBytes  = 4096 // ~1 MiB per sealed segment
		capSegs       = 8
	)
	for _, tc := range []struct {
		name      string
		parallel  bool
		realClock bool
	}{
		{name: "serial_ReadAppend", parallel: false, realClock: true},
		{name: "parallel_ReadAppend", parallel: true, realClock: true},
		{name: "serial_frozen_clock_ReadAppend", parallel: false, realClock: false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			m, segs, _ := setupSealedThrashFixture(b, numSegs, recordsPerSeg, payloadBytes, capSegs)
			if tc.realClock {
				m.sealedMmapNow = nil
			}
			var dst []byte
			// Warm one pass so every segment has been opened/faulted once.
			for i := range segs {
				var err error
				dst, err = segs[i].file.ReadAppend(segs[i].ptr, false, dst[:0])
				if err != nil || !bytes.Equal(dst, segs[i].want) {
					b.Fatalf("warmup seg %d: err=%v match=%v", i, err, bytes.Equal(dst, segs[i].want))
				}
			}
			remapsBefore, _ := m.RemapStats()
			evBefore, madBefore, cdBefore, rlBefore := m.SealedMmapEvictionStats()
			b.ResetTimer()
			if !tc.parallel {
				for i := 0; i < b.N; i++ {
					seg := segs[i%len(segs)]
					var err error
					dst, err = seg.file.ReadAppend(seg.ptr, false, dst[:0])
					if err != nil || len(dst) != len(seg.want) {
						b.Fatalf("read failed: err=%v len=%d", err, len(dst))
					}
				}
			} else {
				var cursor atomic.Uint64
				b.RunParallel(func(pb *testing.PB) {
					localDst := make([]byte, 0, payloadBytes)
					for pb.Next() {
						idx := int(cursor.Add(1)-1) % len(segs)
						seg := segs[idx]
						var err error
						localDst, err = seg.file.ReadAppend(seg.ptr, false, localDst[:0])
						if err != nil || len(localDst) != len(seg.want) {
							b.Fatalf("read failed: err=%v len=%d", err, len(localDst))
						}
					}
				})
			}
			b.StopTimer()
			remapsAfter, deadAfter := m.RemapStats()
			evAfter, madAfter, cdAfter, rlAfter := m.SealedMmapEvictionStats()
			_, _, _, _, fallbacks := m.MmapReadStats()
			b.ReportMetric(float64(remapsAfter-remapsBefore), "remaps_delta")
			b.ReportMetric(float64(evAfter-evBefore), "evictions_delta")
			b.ReportMetric(float64(madAfter-madBefore), "madvise_delta")
			b.ReportMetric(float64(cdAfter-cdBefore), "cooldown_skips")
			b.ReportMetric(float64(rlAfter-rlBefore), "rate_limited")
			b.ReportMetric(float64(deadAfter), "dead_maps")
			b.ReportMetric(float64(fallbacks)/float64(max(1, b.N)), "readat_fb/op")
		})
	}
}
