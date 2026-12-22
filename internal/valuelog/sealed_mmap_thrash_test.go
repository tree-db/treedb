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

func setupSealedThrashFixture(tb testing.TB, numSegs, recordsPerSeg, payloadBytes, capSegs int) (*Manager, []sealedThrashSeg) {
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
	return m, segs
}

func TestSealedLazyMmap_ScanExceedingCapNoThrashStorm(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	const (
		numSegs = 24
		capSegs = 8
	)
	m, segs := setupSealedThrashFixture(t, numSegs, 8, 4096, capSegs)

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

	// Concurrent readers across all 24 segments must remain race-free with zero extra evictions.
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
	m, segs := setupSealedThrashFixture(t, 2, 2, 4096, 1)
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

	// Expire a's cooldown manually, re-admit a (must reuse dead mapping, evicting b),
	// then expire b and immediately evict a again -> cooldown doubles to 2s.
	expire := func(f *File) {
		m.sealedMmapEvictMu.Lock()
		entry := m.sealedMmapEvictCooldowns[f.ID]
		entry.blockedUntil = time.Now().Add(-time.Millisecond)
		m.sealedMmapEvictCooldowns[f.ID] = entry
		m.sealedMmapEvictMu.Unlock()
	}
	expire(a.file)
	if _, err := a.file.ReadAppend(a.ptr, false, nil); err != nil {
		t.Fatalf("re-read a: %v", err)
	}
	if rc := a.file.remapCount.Load(); rc != 1 {
		t.Fatalf("re-admission did not reuse dead mapping: remapCount=%d want 1", rc)
	}
	expire(b.file)
	if _, err := b.file.ReadAppend(b.ptr, false, nil); err != nil {
		t.Fatalf("re-read b: %v", err)
	}

	m.sealedMmapEvictMu.RLock()
	cd2 := m.sealedMmapEvictCooldowns[a.file.ID].cooldown
	m.sealedMmapEvictMu.RUnlock()
	if cd2 != 2*defaultSealedMmapEvictCooldown {
		t.Fatalf("rapid re-eviction cooldown=%v, want %v", cd2, 2*defaultSealedMmapEvictCooldown)
	}

	// Simulate a staying mapped >= 2*cooldown before eviction -> resets to baseline.
	expire(a.file)
	if _, err := a.file.ReadAppend(a.ptr, false, nil); err != nil {
		t.Fatalf("re-read a after backoff: %v", err)
	}
	m.sealedMmapEvictMu.Lock()
	entry := m.sealedMmapEvictCooldowns[a.file.ID]
	entry.lastAdmit = time.Now().Add(-3 * cd2)
	m.sealedMmapEvictCooldowns[a.file.ID] = entry
	m.sealedMmapEvictMu.Unlock()
	expire(b.file)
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
	m, segs := setupSealedThrashFixture(t, 2, 2, 4096, 1)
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
	_ = m
}

func TestSealedLazyMmap_EvictionRateLimiterCapsColdBurst(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	const (
		numSegs = 50
		capSegs = 4
	)
	m, segs := setupSealedThrashFixture(t, numSegs, 2, 4096, capSegs)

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
	m, segs := setupSealedThrashFixture(t, 2, 2, 4096, 1)
	a, b := segs[0], segs[1]

	if _, err := a.file.ReadAppend(a.ptr, false, nil); err != nil {
		t.Fatalf("read a: %v", err)
	}
	if _, err := b.file.ReadAppend(b.ptr, false, nil); err != nil {
		t.Fatalf("read b: %v", err)
	}

	clone := &File{ID: a.file.ID}
	if m.isSealedMmapEvictCooldownActive(clone, time.Now()) {
		t.Fatalf("different *File handle must not inherit cooldown for ID %d", a.file.ID)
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
		name     string
		parallel bool
	}{
		{name: "serial_ReadAppend", parallel: false},
		{name: "parallel_ReadAppend", parallel: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			m, segs := setupSealedThrashFixture(b, numSegs, recordsPerSeg, payloadBytes, capSegs)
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
