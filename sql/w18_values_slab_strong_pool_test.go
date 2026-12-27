package sql

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"
	"weak"

	"treedb.dev/query"
)

func resetValuesSlabStrongForTest(tb testing.TB) {
	tb.Helper()
	valuesSlabStrong.mu.Lock()
	savedBins := valuesSlabStrong.bins
	savedTotal := valuesSlabStrong.totalBytes
	valuesSlabStrong.bins = [valuesSlabPoolCount][]*pooledValuesSlab{}
	valuesSlabStrong.totalBytes = 0
	valuesSlabStrong.mu.Unlock()
	tb.Cleanup(func() {
		valuesSlabStrong.mu.Lock()
		valuesSlabStrong.bins = savedBins
		valuesSlabStrong.totalBytes = savedTotal
		valuesSlabStrong.mu.Unlock()
	})
}

func snapshotValuesSlabStrongStats() (counts [valuesSlabPoolCount]int, totalBytes int64) {
	valuesSlabStrong.mu.Lock()
	for i := range valuesSlabStrong.bins {
		counts[i] = len(valuesSlabStrong.bins[i])
	}
	totalBytes = valuesSlabStrong.totalBytes
	valuesSlabStrong.mu.Unlock()
	return counts, totalBytes
}

func checkValuesSlabZeroed(h *pooledValuesSlab, classCap int) (int, query.Value, bool) {
	full := h.buf[:classCap:classCap]
	var zero query.Value
	for i, v := range full {
		if v.Kind != zero.Kind || v.Bool != zero.Bool || v.I64 != zero.I64 || v.U64 != zero.U64 || v.F64 != zero.F64 || v.Bytes != nil || v.Elems != nil {
			return i, v, false
		}
	}
	return -1, zero, true
}

func assertValuesSlabZeroed(tb testing.TB, h *pooledValuesSlab, classCap int) {
	tb.Helper()
	if h == nil {
		tb.Fatal("expected non-nil pooledValuesSlab")
	}
	if cap(h.buf) != classCap {
		tb.Fatalf("cap(h.buf) = %d, want %d", cap(h.buf), classCap)
	}
	if h.budget != nil || h.slackBytes != 0 {
		tb.Fatalf("pooled handle retained budget state: budget=%v slackBytes=%d", h.budget, h.slackBytes)
	}
	if idx, v, ok := checkValuesSlabZeroed(h, classCap); !ok {
		tb.Fatalf("slot %d not zeroed: %+v", idx, v)
	}
}

func TestW18_ValuesSlabStrongSurvivesGC(t *testing.T) {
	resetValuesSlabStrongForTest(t)

	const reqN = 16384
	classIdx, classCap, ok := valuesSlabPoolClass(reqN)
	if !ok || classCap != reqN {
		t.Fatalf("unexpected class for %d: idx=%d cap=%d ok=%v", reqN, classIdx, classCap, ok)
	}

	slab1, h1 := getPooledValuesSlab(reqN)
	if len(slab1) != reqN || h1 == nil {
		t.Fatalf("getPooledValuesSlab(%d): len=%d h=%v", reqN, len(slab1), h1)
	}
	ptr1 := unsafe.SliceData(slab1)
	putPooledValuesSlab(h1)

	counts, totalBytes := snapshotValuesSlabStrongStats()
	wantBytes := int64(classCap) * valuesSlabElemByteSize
	if counts[classIdx] != 1 || totalBytes != wantBytes {
		t.Fatalf("after put: bin=%d totalBytes=%d, want bin=1 totalBytes=%d", counts[classIdx], totalBytes, wantBytes)
	}

	for range 5 {
		runtime.GC()
	}

	slab2, h2 := getPooledValuesSlab(reqN)
	if len(slab2) != reqN || h2 == nil {
		t.Fatalf("re-acquire getPooledValuesSlab(%d): len=%d h=%v", reqN, len(slab2), h2)
	}
	if h2 != h1 || unsafe.SliceData(slab2) != ptr1 {
		t.Fatalf("expected slab to survive GC and be reused: h1=%p h2=%p ptr1=%p ptr2=%p",
			h1, h2, ptr1, unsafe.SliceData(slab2))
	}
	putPooledValuesSlab(h2)

	allocs := testing.AllocsPerRun(5, func() {
		s, h := getPooledValuesSlab(reqN)
		runtime.GC()
		putPooledValuesSlab(h)
		_ = s
	})
	if allocs != 0 {
		t.Fatalf("AllocsPerRun across GC cycle = %v, want 0", allocs)
	}
}

func TestW18_ValuesSlabStrongZeroingAndNoPointerRetention(t *testing.T) {
	resetValuesSlabStrongForTest(t)

	const reqN = 12000 // rounds up to classCap = 16384 so tail slots beyond reqN are exercised
	classIdx, classCap, ok := valuesSlabPoolClass(reqN)
	if !ok || classCap <= reqN {
		t.Fatalf("expected rounding for %d: idx=%d cap=%d ok=%v", reqN, classIdx, classCap, ok)
	}

	budget := &memBudget{limit: 64 << 20}
	slab, h := acquireValuesSlabForBudget(budget, reqN, 1)
	if len(slab) != reqN || h == nil {
		t.Fatalf("acquireValuesSlabForBudget(%d): len=%d h=%v", reqN, len(slab), h)
	}
	wantSlack := int64(classCap-reqN) * valuesSlabElemByteSize
	if budget.used != wantSlack || h.budget != budget || h.slackBytes != wantSlack {
		t.Fatalf("unexpected slack accounting: used=%d h.budget=%v h.slack=%d want=%d",
			budget.used, h.budget, h.slackBytes, wantSlack)
	}

	// Retain distinct heap payloads in both active prefix and tail beyond reqN.
	activeSentinel := new([128]byte)
	tailSentinel := new([128]byte)
	activeWeak := weak.Make(activeSentinel)
	tailWeak := weak.Make(tailSentinel)
	elemSentinel := []query.Value{query.Int64Value(99)}

	full := h.buf[:classCap:classCap]
	for i := range full {
		full[i] = query.Int64Value(int64(i + 1))
	}
	full[0] = query.BytesValue(activeSentinel[:])
	full[reqN] = query.BytesValue(tailSentinel[:])
	full[classCap-1] = query.Value{Kind: query.KindArray, Elems: elemSentinel}

	activeSentinel = nil
	tailSentinel = nil
	elemSentinel = nil

	putPooledValuesSlab(h)

	if budget.used != 0 {
		t.Fatalf("budget.used after putPooledValuesSlab = %d, want 0", budget.used)
	}

	for range 5 {
		runtime.GC()
		if activeWeak.Value() == nil && tailWeak.Value() == nil {
			break
		}
	}
	if activeWeak.Value() != nil || tailWeak.Value() != nil {
		t.Fatalf("strong freelist retained dead payload pointers: activeAlive=%v tailAlive=%v",
			activeWeak.Value() != nil, tailWeak.Value() != nil)
	}

	slab2, h2 := getPooledValuesSlab(reqN)
	if len(slab2) != reqN || h2 != h {
		t.Fatalf("expected same slab reused after GC: len=%d h1=%p h2=%p", len(slab2), h, h2)
	}
	assertValuesSlabZeroed(t, h2, classCap)
	putPooledValuesSlab(h2)
}

func TestW18_ValuesSlabStrongCapsAndSpill(t *testing.T) {
	resetValuesSlabStrongForTest(t)

	// Part 1: strict per-class slot cap (valuesSlabStrongMaxPerClass == 4).
	const reqN = 16384
	classIdx, classCap, _ := valuesSlabPoolClass(reqN)
	slotBytes := int64(classCap) * valuesSlabElemByteSize

	const totalSlabs = valuesSlabStrongMaxPerClass + 3
	handles := make([]*pooledValuesSlab, totalSlabs)
	for i := range handles {
		s, h := getPooledValuesSlab(reqN)
		if len(s) != reqN || h == nil {
			t.Fatalf("acquire %d: len=%d h=%v", i, len(s), h)
		}
		handles[i] = h
	}
	for _, h := range handles {
		putPooledValuesSlab(h)
	}

	counts, totalBytes := snapshotValuesSlabStrongStats()
	wantClassBytes := int64(valuesSlabStrongMaxPerClass) * slotBytes
	if counts[classIdx] != valuesSlabStrongMaxPerClass || totalBytes != wantClassBytes {
		t.Fatalf("per-class cap violated: bin=%d totalBytes=%d, want bin=%d totalBytes=%d",
			counts[classIdx], totalBytes, valuesSlabStrongMaxPerClass, wantClassBytes)
	}

	// Drain the strong bin and confirm LIFO reuse of the first 4 returned handles.
	reacquired := make([]*pooledValuesSlab, 0, totalSlabs)
	for i := range valuesSlabStrongMaxPerClass {
		_, h := getPooledValuesSlab(reqN)
		if h != handles[valuesSlabStrongMaxPerClass-1-i] {
			t.Fatalf("strong pop %d got %p, want %p", i, h, handles[valuesSlabStrongMaxPerClass-1-i])
		}
		reacquired = append(reacquired, h)
	}
	counts, totalBytes = snapshotValuesSlabStrongStats()
	if counts[classIdx] != 0 || totalBytes != 0 {
		t.Fatalf("after draining strong bin: bin=%d totalBytes=%d, want 0/0", counts[classIdx], totalBytes)
	}
	// Overflow handles spilled to sync.Pool; acquiring another slab must not modify strong stats.
	_, overflow := getPooledValuesSlab(reqN)
	if overflow == nil {
		t.Fatal("expected non-nil overflow slab")
	}
	counts, totalBytes = snapshotValuesSlabStrongStats()
	if counts[classIdx] != 0 || totalBytes != 0 {
		t.Fatalf("overflow acquire altered strong stats: bin=%d totalBytes=%d", counts[classIdx], totalBytes)
	}
	putPooledValuesSlab(overflow)
	for _, h := range reacquired {
		putPooledValuesSlab(h)
	}

	// Part 2: strict global byte cap (valuesSlabStrongMaxBytes == 32 MiB) across classes.
	resetValuesSlabStrongForTest(t)

	var expectedTotal int64
	var expectedCounts [valuesSlabPoolCount]int
	globalRejected := 0

	for idx := valuesSlabPoolCount - 1; idx >= 0; idx-- {
		cCap := 1 << (minPooledValuesSlabShift + idx)
		sz := int64(cCap) * valuesSlabElemByteSize
		batch := make([]*pooledValuesSlab, valuesSlabStrongMaxPerClass+1)
		for i := range batch {
			_, h := getPooledValuesSlab(cCap)
			if h == nil {
				t.Fatalf("getPooledValuesSlab(%d) returned nil handle", cCap)
			}
			batch[i] = h
		}
		for _, h := range batch {
			putPooledValuesSlab(h)
			if expectedCounts[idx] < valuesSlabStrongMaxPerClass {
				if sz <= valuesSlabStrongMaxBytes-expectedTotal {
					expectedCounts[idx]++
					expectedTotal += sz
				} else {
					globalRejected++
				}
			}
			gotCounts, gotTotal := snapshotValuesSlabStrongStats()
			if gotCounts[idx] != expectedCounts[idx] || gotTotal != expectedTotal {
				t.Fatalf("class %d (cap=%d): got bin=%d total=%d, want bin=%d total=%d",
					idx, cCap, gotCounts[idx], gotTotal, expectedCounts[idx], expectedTotal)
			}
			if gotTotal > valuesSlabStrongMaxBytes {
				t.Fatalf("totalBytes %d exceeded valuesSlabStrongMaxBytes %d", gotTotal, valuesSlabStrongMaxBytes)
			}
		}
	}
	if globalRejected == 0 {
		t.Fatal("expected at least one slab to be rejected by valuesSlabStrongMaxBytes cap")
	}
}

func TestW18_ValuesSlabStrongDefensiveValidation(t *testing.T) {
	var p valuesSlabStrongPools

	makeHandle := func(idx, cCap int) *pooledValuesSlab {
		return &pooledValuesSlab{
			buf:      make([]query.Value, cCap),
			classIdx: uint8(idx),
		}
	}

	valid := makeHandle(0, 16)
	if p.put(-1, 16, valid) || p.put(valuesSlabPoolCount, 16, valid) || p.put(0, 16, nil) {
		t.Fatal("expected invalid index/nil put to return false")
	}
	if p.put(0, 32, valid) || p.put(1, 16, valid) {
		t.Fatal("expected mismatched classCap/classIdx put to return false")
	}
	if p.put(0, 32, makeHandle(0, 32)) {
		t.Fatal("expected handle with non-canonical classCap for bin 0 to be rejected")
	}
	withBudget := makeHandle(0, 16)
	withBudget.budget = &memBudget{limit: 1024}
	if p.put(0, 16, withBudget) {
		t.Fatal("expected handle with non-nil budget to be rejected")
	}
	withSlack := makeHandle(0, 16)
	withSlack.slackBytes = 8
	if p.put(0, 16, withSlack) {
		t.Fatal("expected handle with non-zero slackBytes to be rejected")
	}
	if p.totalBytes != 0 {
		t.Fatalf("rejected puts modified totalBytes: %d", p.totalBytes)
	}

	if p.get(-1, 16) != nil || p.get(valuesSlabPoolCount, 16) != nil || p.get(0, 0) != nil {
		t.Fatal("expected invalid get arguments to return nil")
	}

	// Non-canonical classCap on a populated bin must be rejected without mutating bin or totalBytes.
	if !p.put(0, 16, valid) {
		t.Fatal("expected valid put to succeed")
	}
	wantBytes := int64(16) * valuesSlabElemByteSize
	if got := p.get(0, 32); got != nil {
		t.Fatalf("expected non-canonical get(0, 32) to return nil, got %p", got)
	}
	if p.totalBytes != wantBytes {
		t.Fatalf("non-canonical get(0, 32) changed totalBytes: got %d, want %d", p.totalBytes, wantBytes)
	}
	if got := p.get(0, 16); got != valid {
		t.Fatalf("expected valid get(0, 16) to return %p, got %p", valid, got)
	}
	if p.totalBytes != 0 {
		t.Fatalf("expected totalBytes == 0 after popping valid handle, got %d", p.totalBytes)
	}

	// Defensive checks on get when a stored handle is unexpectedly mutated.
	mutations := []struct {
		name   string
		mutate func(*pooledValuesSlab)
	}{
		{"non_nil_budget", func(h *pooledValuesSlab) { h.budget = &memBudget{limit: 1024} }},
		{"nonzero_slack", func(h *pooledValuesSlab) { h.slackBytes = 16 }},
		{"wrong_class_idx", func(h *pooledValuesSlab) { h.classIdx = 2 }},
		{"nil_buf", func(h *pooledValuesSlab) { h.buf = nil }},
	}
	for _, tc := range mutations {
		h := makeHandle(0, 16)
		if !p.put(0, 16, h) {
			t.Fatalf("%s: expected valid put to succeed", tc.name)
		}
		tc.mutate(h)
		if got := p.get(0, 16); got != nil {
			t.Fatalf("%s: expected defensive get to return nil, got %p", tc.name, got)
		}
		if p.totalBytes != 0 {
			t.Fatalf("%s: expected totalBytes == 0 after rejected pop, got %d", tc.name, p.totalBytes)
		}
	}
}

func TestW18_ValuesSlabStrongConcurrentRace(t *testing.T) {
	resetValuesSlabStrongForTest(t)

	requests := []int{16, 17, 256, 10000, 16384, 50000, 65536}
	var stopGC atomic.Bool
	var gcWG sync.WaitGroup
	gcWG.Add(1)
	go func() {
		defer gcWG.Done()
		for !stopGC.Load() {
			runtime.GC()
			runtime.Gosched()
		}
	}()

	const workers = 8
	const iters = 64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(id int) {
			defer wg.Done()
			for i := range iters {
				reqN := requests[(id+i)%len(requests)]
				_, classCap, ok := valuesSlabPoolClass(reqN)
				if !ok {
					t.Errorf("valuesSlabPoolClass(%d) unexpectedly failed", reqN)
					return
				}
				slab, h := getPooledValuesSlab(reqN)
				if len(slab) != reqN || h == nil || cap(h.buf) != classCap {
					t.Errorf("invalid slab for reqN=%d: len=%d h=%v", reqN, len(slab), h)
					return
				}
				if h.budget != nil || h.slackBytes != 0 {
					t.Errorf("pooled handle retained budget state: budget=%v slackBytes=%d", h.budget, h.slackBytes)
					putPooledValuesSlab(h)
					return
				}
				if slotIdx, v, ok := checkValuesSlabZeroed(h, classCap); !ok {
					t.Errorf("reqN=%d slot %d not zeroed: %+v", reqN, slotIdx, v)
					putPooledValuesSlab(h)
					return
				}
				slab[0] = query.Int64Value(int64(id*1000 + i))
				slab[reqN-1] = query.StringValue("race_payload")
				if classCap > reqN {
					full := h.buf[:classCap:classCap]
					full[classCap-1] = query.Int64Value(-1)
				}
				putPooledValuesSlab(h)
			}
		}(w)
	}
	wg.Wait()
	stopGC.Store(true)
	gcWG.Wait()

	valuesSlabStrong.mu.Lock()
	defer valuesSlabStrong.mu.Unlock()
	var sum int64
	for idx, bin := range valuesSlabStrong.bins {
		if len(bin) > valuesSlabStrongMaxPerClass {
			t.Fatalf("bin %d length %d exceeded cap %d", idx, len(bin), valuesSlabStrongMaxPerClass)
		}
		cCap := 1 << (minPooledValuesSlabShift + idx)
		for _, h := range bin {
			if h == nil || cap(h.buf) != cCap || int(h.classIdx) != idx || h.budget != nil || h.slackBytes != 0 {
				t.Fatalf("bin %d contains invalid handle: %+v", idx, h)
			}
			sum += int64(cCap) * valuesSlabElemByteSize
		}
	}
	if sum != valuesSlabStrong.totalBytes {
		t.Fatalf("totalBytes=%d does not match sum of stored bins %d", valuesSlabStrong.totalBytes, sum)
	}
	if valuesSlabStrong.totalBytes < 0 || valuesSlabStrong.totalBytes > valuesSlabStrongMaxBytes {
		t.Fatalf("totalBytes=%d out of bounds [0, %d]", valuesSlabStrong.totalBytes, valuesSlabStrongMaxBytes)
	}
}

func BenchmarkW18_ValuesSlabWithPeriodicGC(b *testing.B) {
	const reqN = 16384
	const gcEvery = 16

	b.Run("strong_freelist_plus_sync_pool", func(b *testing.B) {
		resetValuesSlabStrongForTest(b)
		_, warm := getPooledValuesSlab(reqN)
		putPooledValuesSlab(warm)

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if i%gcEvery == 0 {
				runtime.GC()
			}
			slab, h := getPooledValuesSlab(reqN)
			slab[0] = query.Int64Value(int64(i))
			putPooledValuesSlab(h)
		}
	})

	b.Run("sync_pool_only_baseline", func(b *testing.B) {
		classIdx, classCap, _ := valuesSlabPoolClass(reqN)
		var pool sync.Pool
		pool.Put(&pooledValuesSlab{
			buf:      make([]query.Value, classCap),
			classIdx: uint8(classIdx),
		})

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if i%gcEvery == 0 {
				runtime.GC()
			}
			var h *pooledValuesSlab
			if v := pool.Get(); v != nil {
				h = v.(*pooledValuesSlab)
			} else {
				h = &pooledValuesSlab{
					buf:      make([]query.Value, classCap),
					classIdx: uint8(classIdx),
				}
			}
			h.buf[0] = query.Int64Value(int64(i))
			full := h.buf[:classCap:classCap]
			clear(full)
			h.buf = full
			pool.Put(h)
		}
	})
}
