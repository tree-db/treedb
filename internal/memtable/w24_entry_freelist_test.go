package memtable

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	btree "treedb.dev/internal/cowbtree"
)

func assertCowDeltaEntryFreelistInvariants(t *testing.T) {
	t.Helper()
	var smallSum, largeSum int64
	for cls := 0; cls < cowDeltaEntryPoolNumClasses; cls++ {
		p := &cowDeltaEntryPools.classes[cls]
		p.mu.Lock()
		n := len(p.stack)
		b := p.bytes
		p.mu.Unlock()

		wantBytes := int64(n) * int64(cowDeltaEntrySlabCharges[cls])
		if b != wantBytes {
			t.Fatalf("class %d: bytes=%d != len(stack)*charge=%d (len=%d)", cls, b, wantBytes, n)
		}
		perClassMax := cowDeltaEntryFreelistPerClassMax(cls)
		if b < 0 || b > perClassMax {
			t.Fatalf("class %d: bytes=%d out of [0, %d]", cls, b, perClassMax)
		}
		if cls < cowDeltaEntryFreelistLargeClassStart {
			smallSum += b
		} else {
			largeSum += b
		}
	}
	small := cowDeltaEntryFreelistSmallBytes.Load()
	if small != smallSum {
		t.Fatalf("small-tier bytes=%d != sum(small class bytes)=%d", small, smallSum)
	}
	if small < 0 || small > cowDeltaEntryFreelistSmallMaxBytes {
		t.Fatalf("small-tier bytes=%d out of [0, %d]", small, cowDeltaEntryFreelistSmallMaxBytes)
	}
	large := cowDeltaEntryFreelistLargeBytes.Load()
	if large != largeSum {
		t.Fatalf("large-tier bytes=%d != sum(large class bytes)=%d", large, largeSum)
	}
	if large < 0 || large > cowDeltaEntryFreelistLargeMaxBytes {
		t.Fatalf("large-tier bytes=%d out of [0, %d]", large, cowDeltaEntryFreelistLargeMaxBytes)
	}
	total := cowDeltaEntryFreelistTotalBytes()
	if total != smallSum+largeSum {
		t.Fatalf("global bytes=%d != sum(class bytes)=%d", total, smallSum+largeSum)
	}
	if total < 0 || total > cowDeltaEntryFreelistGlobalMaxBytes {
		t.Fatalf("global bytes=%d out of [0, %d]", total, cowDeltaEntryFreelistGlobalMaxBytes)
	}
}

func TestW24_CowDeltaEntryFreelist_SurvivesGCAndLIFO(t *testing.T) {
	drainCowDeltaEntryFreelist()
	defer drainCowDeltaEntryFreelist()

	if got := cowDeltaEntryFreelistTotalBytes(); got != 0 {
		t.Fatalf("after drain: global bytes=%d, want 0", got)
	}

	// Verify LIFO reuse and survival across multiple runtime.GC() cycles for all 14 classes.
	for cls := 0; cls < cowDeltaEntryPoolNumClasses; cls++ {
		wantCap := 1 << (cowDeltaEntryPoolMinShift + cls)
		charge := int64(cowDeltaEntrySlabCharges[cls])

		b1 := acquireCowDeltaEntryBacking(wantCap)
		b2 := acquireCowDeltaEntryBacking(wantCap)
		if b1 == nil || b2 == nil || b1 == b2 {
			t.Fatalf("class %d: expected two distinct cold slabs, got b1=%p b2=%p", cls, b1, b2)
		}
		b1.release()
		b2.release()

		if got := cowDeltaEntryFreelistTotalBytes(); got != 2*charge {
			t.Fatalf("class %d: global bytes=%d, want %d", cls, got, 2*charge)
		}

		runtime.GC()
		runtime.GC()

		if got := cowDeltaEntryFreelistTotalBytes(); got != 2*charge {
			t.Fatalf("class %d: global bytes after GC=%d, want %d", cls, got, 2*charge)
		}

		g1 := acquireCowDeltaEntryBacking(wantCap)
		g2 := acquireCowDeltaEntryBacking(wantCap)
		if g1 != b2 || g2 != b1 {
			t.Fatalf("class %d: expected LIFO reuse across GC (g1=%p want %p, g2=%p want %p)", cls, g1, b2, g2, b1)
		}
		if got := cowDeltaEntryFreelistTotalBytes(); got != 0 {
			t.Fatalf("class %d: global bytes after popping both=%d, want 0", cls, got)
		}

		g1.release()
		g2.release()
		drainCowDeltaEntryFreelist()
	}

	// Verify 0 allocs/op on warm re-acquire + release even after runtime.GC().
	for _, cls := range []int{0, 6, 10, 13} {
		drainCowDeltaEntryFreelist()
		wantCap := 1 << (cowDeltaEntryPoolMinShift + cls)
		warm := acquireCowDeltaEntryBacking(wantCap)
		warm.release()
		runtime.GC()
		runtime.GC()

		allocs := testing.AllocsPerRun(20, func() {
			b := acquireCowDeltaEntryBacking(wantCap)
			b.release()
		})
		if allocs != 0 {
			t.Fatalf("class %d (cap=%d): warm acquire/release after GC allocs=%.2f, want 0", cls, wantCap, allocs)
		}
		assertCowDeltaEntryFreelistInvariants(t)
	}
}

func TestW24_CowDeltaEntryFreelist_ClearOnAcceptAndOverflow(t *testing.T) {
	drainCowDeltaEntryFreelist()
	defer drainCowDeltaEntryFreelist()

	const cls = cowDeltaEntryPoolNumClasses - 1 // 131072 entries (~4 MiB)
	wantCap := 1 << (cowDeltaEntryPoolMinShift + cls)
	charge := int64(cowDeltaEntrySlabCharges[cls])
	maxPerClass := int(cowDeltaEntryFreelistPerClassMax(cls) / charge)
	if maxPerClass < 1 {
		t.Fatalf("class %d: maxPerClass=%d, want >= 1", cls, maxPerClass)
	}

	totalSlabs := maxPerClass + 2
	slabs := make([]*cowDeltaEntryBacking, totalSlabs)
	for i := 0; i < totalSlabs; i++ {
		b := acquireCowDeltaEntryBacking(wantCap)
		b.buf[0] = cowDeltaEntry{key: "head-key", value: cowValue("head-val")}
		b.buf[wantCap/2] = cowDeltaEntry{key: "mid-key", value: cowValue("mid-val")}
		b.buf[wantCap-1] = cowDeltaEntry{key: "tail-key", value: cowValue("tail-val")}
		slabs[i] = b
	}

	for i, b := range slabs {
		b.release()
		if b.buf[0] != (cowDeltaEntry{}) || b.buf[wantCap/2] != (cowDeltaEntry{}) || b.buf[wantCap-1] != (cowDeltaEntry{}) {
			t.Fatalf("slab %d: b.buf was not cleared on release", i)
		}
	}

	assertCowDeltaEntryFreelistInvariants(t)
	if got := cowDeltaEntryFreelistTotalBytes(); got != int64(maxPerClass)*charge {
		t.Fatalf("global bytes=%d, want %d (maxPerClass=%d)", got, int64(maxPerClass)*charge, maxPerClass)
	}
}

func TestW24_CowDeltaEntryFreelist_PerClassAndGlobalCapEnforcement(t *testing.T) {
	drainCowDeltaEntryFreelist()
	defer drainCowDeltaEntryFreelist()

	// 1. Per-class cap enforcement for large tier (9 MiB) and small/medium tier (4 MiB).
	for _, testCls := range []int{12, 8} {
		charge := int64(cowDeltaEntrySlabCharges[testCls])
		wantPerClass := int(cowDeltaEntryFreelistPerClassMax(testCls) / charge)
		wantCap := 1 << (cowDeltaEntryPoolMinShift + testCls)

		slabs := make([]*cowDeltaEntryBacking, wantPerClass+3)
		for i := range slabs {
			slabs[i] = acquireCowDeltaEntryBacking(wantCap)
		}
		for _, b := range slabs {
			b.release()
		}

		p := &cowDeltaEntryPools.classes[testCls]
		p.mu.Lock()
		gotStack := len(p.stack)
		gotBytes := p.bytes
		p.mu.Unlock()

		if gotStack != wantPerClass || gotBytes != int64(wantPerClass)*charge {
			t.Fatalf("class %d: stack=%d bytes=%d, want stack=%d bytes=%d", testCls, gotStack, gotBytes, wantPerClass, int64(wantPerClass)*charge)
		}
		if cowDeltaEntryPools.put(testCls, allocCowDeltaEntrySlab(testCls)) {
			t.Fatalf("class %d: put succeeded past per-class cap", testCls)
		}
		assertCowDeltaEntryFreelistInvariants(t)
	}

	// 2. Large-tier cap enforcement (20 MiB) across multiple large classes.
	drainCowDeltaEntryFreelist()
	largeClasses := []int{13, 12, 11, 10}
	for _, cls := range largeClasses {
		charge := int64(cowDeltaEntrySlabCharges[cls])
		wantCap := 1 << (cowDeltaEntryPoolMinShift + cls)
		n := int(cowDeltaEntryFreelistPerClassMax(cls)/charge) + 2
		batch := make([]*cowDeltaEntryBacking, n)
		for i := range batch {
			batch[i] = acquireCowDeltaEntryBacking(wantCap)
		}
		for _, b := range batch {
			b.release()
		}
		assertCowDeltaEntryFreelistInvariants(t)
	}

	largeTotal := cowDeltaEntryFreelistLargeBytes.Load()
	minLargeExpected := cowDeltaEntryFreelistLargeMaxBytes - int64(cowDeltaEntrySlabCharges[10])
	if largeTotal <= minLargeExpected || largeTotal > cowDeltaEntryFreelistLargeMaxBytes {
		t.Fatalf("large-tier bytes=%d, want in (%d, %d]", largeTotal, minLargeExpected, cowDeltaEntryFreelistLargeMaxBytes)
	}
	if smallTotal := cowDeltaEntryFreelistSmallBytes.Load(); smallTotal != 0 {
		t.Fatalf("small-tier bytes=%d, want 0", smallTotal)
	}

	// Popping a large class-13 slab frees large-tier budget for a smaller class-10 slab.
	popped := acquireCowDeltaEntryBacking(1 << (cowDeltaEntryPoolMinShift + 13))
	if !cowDeltaEntryPools.put(10, allocCowDeltaEntrySlab(10)) {
		t.Fatalf("expected class 10 put to succeed after popping class 13 slab")
	}
	popped.release()
	assertCowDeltaEntryFreelistInvariants(t)

	// 3. Small/medium-tier cap enforcement (12 MiB) while large tier is full,
	// keeping combined total strictly <= 32 MiB.
	smallClasses := []int{8, 7, 6, 5}
	for _, cls := range smallClasses {
		charge := int64(cowDeltaEntrySlabCharges[cls])
		wantCap := 1 << (cowDeltaEntryPoolMinShift + cls)
		n := int(cowDeltaEntryFreelistPerClassMax(cls)/charge) + 2
		batch := make([]*cowDeltaEntryBacking, n)
		for i := range batch {
			batch[i] = acquireCowDeltaEntryBacking(wantCap)
		}
		for _, b := range batch {
			b.release()
		}
		assertCowDeltaEntryFreelistInvariants(t)
	}

	smallTotal := cowDeltaEntryFreelistSmallBytes.Load()
	minSmallExpected := cowDeltaEntryFreelistSmallMaxBytes - int64(cowDeltaEntrySlabCharges[5])
	if smallTotal <= minSmallExpected || smallTotal > cowDeltaEntryFreelistSmallMaxBytes {
		t.Fatalf("small-tier bytes=%d, want in (%d, %d]", smallTotal, minSmallExpected, cowDeltaEntryFreelistSmallMaxBytes)
	}
	total := cowDeltaEntryFreelistTotalBytes()
	if total > cowDeltaEntryFreelistGlobalMaxBytes {
		t.Fatalf("global bytes=%d exceeded %d", total, cowDeltaEntryFreelistGlobalMaxBytes)
	}
	assertCowDeltaEntryFreelistInvariants(t)
}

func TestW25_4_CowDeltaEntryFreelist_LargeSlabsNeverStarveSmallMediumClasses(t *testing.T) {
	drainCowDeltaEntryFreelist()
	defer drainCowDeltaEntryFreelist()

	// Fill large classes (13, 12, 11, then 10, 9) until the 20 MiB large tier is completely full.
	for _, cls := range []int{13, 12, 11, 10, 9} {
		charge := int64(cowDeltaEntrySlabCharges[cls])
		wantCap := 1 << (cowDeltaEntryPoolMinShift + cls)
		n := int(cowDeltaEntryFreelistPerClassMax(cls)/charge) + 2
		batch := make([]*cowDeltaEntryBacking, n)
		for i := range batch {
			batch[i] = acquireCowDeltaEntryBacking(wantCap)
		}
		for _, b := range batch {
			b.release()
		}
	}
	assertCowDeltaEntryFreelistInvariants(t)

	largeBefore := cowDeltaEntryFreelistLargeBytes.Load()
	if largeBefore <= cowDeltaEntryFreelistLargeMaxBytes-int64(cowDeltaEntrySlabCharges[9]) {
		t.Fatalf("large-tier bytes=%d, expected saturated near %d", largeBefore, cowDeltaEntryFreelistLargeMaxBytes)
	}
	if cowDeltaEntryPools.put(11, allocCowDeltaEntrySlab(11)) {
		t.Fatalf("expected class 11 put to fail when large tier is saturated")
	}
	if cowDeltaEntryPools.put(9, allocCowDeltaEntrySlab(9)) {
		t.Fatalf("expected class 9 put to fail when large tier is saturated")
	}
	if got := cowDeltaEntryFreelistSmallBytes.Load(); got != 0 {
		t.Fatalf("small-tier bytes=%d before warming small/medium classes, want 0", got)
	}

	// Verify small/medium classes 5, 7, 8 are still accepted into the independent 12 MiB tier,
	// survive runtime.GC(), and achieve 0 allocs/op on warm re-acquire/release.
	targetClasses := []int{5, 7, 8}
	var wantSmallBytes int64
	for _, cls := range targetClasses {
		wantCap := 1 << (cowDeltaEntryPoolMinShift + cls)
		charge := int64(cowDeltaEntrySlabCharges[cls])
		b := acquireCowDeltaEntryBacking(wantCap)
		b.release()
		wantSmallBytes += charge
	}
	if got := cowDeltaEntryFreelistSmallBytes.Load(); got != wantSmallBytes {
		t.Fatalf("small-tier bytes=%d after warming classes %v, want %d", got, targetClasses, wantSmallBytes)
	}

	runtime.GC()
	runtime.GC()

	assertCowDeltaEntryFreelistInvariants(t)
	if got := cowDeltaEntryFreelistSmallBytes.Load(); got != wantSmallBytes {
		t.Fatalf("small-tier bytes after GC=%d, want %d", got, wantSmallBytes)
	}
	if got := cowDeltaEntryFreelistLargeBytes.Load(); got != largeBefore {
		t.Fatalf("large-tier bytes after GC=%d, want %d", got, largeBefore)
	}

	for _, cls := range targetClasses {
		wantCap := 1 << (cowDeltaEntryPoolMinShift + cls)
		allocs := testing.AllocsPerRun(20, func() {
			b := acquireCowDeltaEntryBacking(wantCap)
			b.release()
		})
		if allocs != 0 {
			t.Fatalf("class %d (cap=%d) with saturated large tier: warm acquire/release after GC allocs=%.2f, want 0", cls, wantCap, allocs)
		}
	}
	assertCowDeltaEntryFreelistInvariants(t)
}

func TestW24_CowDeltaEntryFreelist_ConcurrentRaceAndBounds(t *testing.T) {
	drainCowDeltaEntryFreelist()
	defer drainCowDeltaEntryFreelist()

	const (
		numWorkers = 8
		iters      = 250
	)
	classes := []int{0, 4, 8, 10, 11, 12, 13}

	var stopObserver atomic.Bool
	var boundErr atomic.Pointer[string]
	var obsWG sync.WaitGroup
	obsWG.Add(1)
	go func() {
		defer obsWG.Done()
		for !stopObserver.Load() {
			small := cowDeltaEntryFreelistSmallBytes.Load()
			if small < 0 || small > cowDeltaEntryFreelistSmallMaxBytes {
				msg := fmt.Sprintf("observed small-tier bytes=%d out of [0, %d]", small, cowDeltaEntryFreelistSmallMaxBytes)
				boundErr.CompareAndSwap(nil, &msg)
				return
			}
			large := cowDeltaEntryFreelistLargeBytes.Load()
			if large < 0 || large > cowDeltaEntryFreelistLargeMaxBytes {
				msg := fmt.Sprintf("observed large-tier bytes=%d out of [0, %d]", large, cowDeltaEntryFreelistLargeMaxBytes)
				boundErr.CompareAndSwap(nil, &msg)
				return
			}
			got := cowDeltaEntryFreelistTotalBytes()
			if got < 0 || got > cowDeltaEntryFreelistGlobalMaxBytes {
				msg := fmt.Sprintf("observed global bytes=%d out of [0, %d]", got, cowDeltaEntryFreelistGlobalMaxBytes)
				boundErr.CompareAndSwap(nil, &msg)
				return
			}
			runtime.Gosched()
		}
	}()

	var wg sync.WaitGroup
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			held := make([]*cowDeltaEntryBacking, 0, 4)
			for i := 0; i < iters; i++ {
				cls := classes[(id+i)%len(classes)]
				wantCap := 1 << (cowDeltaEntryPoolMinShift + cls)
				b := acquireCowDeltaEntryBacking(wantCap)
				if b == nil || b.refs.Load() != 1 || len(b.buf) != wantCap {
					msg := fmt.Sprintf("worker %d iter %d: invalid backing %+v", id, i, b)
					boundErr.CompareAndSwap(nil, &msg)
					return
				}
				b.buf[0] = cowDeltaEntry{key: "race-k", value: cowValue("race-v")}
				b.buf[wantCap-1] = cowDeltaEntry{key: "race-end", value: cowValue("race-ev")}
				if i%5 == 0 {
					b.retain()
					b.release()
				}
				held = append(held, b)
				if len(held) == cap(held) {
					for j, h := range held {
						h.release()
						held[j] = nil
					}
					held = held[:0]
				}
				if id == 0 && i == iters/2 {
					runtime.GC()
				}
			}
			for _, h := range held {
				h.release()
			}
		}(w)
	}

	wg.Wait()
	stopObserver.Store(true)
	obsWG.Wait()

	if errMsg := boundErr.Load(); errMsg != nil {
		t.Fatal(*errMsg)
	}
	assertCowDeltaEntryFreelistInvariants(t)
	drainCowDeltaEntryFreelist()
	if got := cowDeltaEntryFreelistTotalBytes(); got != 0 {
		t.Fatalf("after final drain: global bytes=%d, want 0", got)
	}
	if got := cowDeltaEntryFreelistSmallBytes.Load(); got != 0 {
		t.Fatalf("after final drain: small-tier bytes=%d, want 0", got)
	}
	if got := cowDeltaEntryFreelistLargeBytes.Load(); got != 0 {
		t.Fatalf("after final drain: large-tier bytes=%d, want 0", got)
	}
}

func BenchmarkW24_CowDeltaEntryFreelist_WarmAcrossGC(b *testing.B) {
	for _, cls := range []int{0, 6, 10, 13} {
		wantCap := 1 << (cowDeltaEntryPoolMinShift + cls)
		b.Run(fmt.Sprintf("class%d_cap%d", cls, wantCap), func(b *testing.B) {
			drainCowDeltaEntryFreelist()
			defer drainCowDeltaEntryFreelist()

			warm := acquireCowDeltaEntryBacking(wantCap)
			warm.release()
			runtime.GC()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s := acquireCowDeltaEntryBacking(wantCap)
				s.release()
			}
			b.StopTimer()
		})
	}
}

func BenchmarkW24_CowBulkBuildAppend_WarmAcrossGC(b *testing.B) {
	drainCowDeltaEntryFreelist()
	defer drainCowDeltaEntryFreelist()

	priv := new(btree.Map[string, cowValue])
	muts := w16MakeDeltaMutations(0, 256, 1)
	payload := w16AdmittedPayload(muts)
	plan, ok := cowBulkPlanAppend(nil, len(muts))
	if !ok {
		b.Fatal("cowBulkPlanAppend failed")
	}

	// Warm the freelist and force a GC cycle before measuring.
	warm, _, _, _ := cowBulkBuildAppend(priv, "", false, nil, muts, plan, payload, true, nil)
	warm.release()
	runtime.GC()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, _, _, _ := cowBulkBuildAppend(priv, "", false, nil, muts, plan, payload, true, nil)
		got.release()
	}
	b.StopTimer()
}
