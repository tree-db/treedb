package collections

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"unsafe"

	"treedb.dev/internal/memtable"
	"treedb.dev/internal/txnhistory"
)

func TestW24_3_DualPrimaryBatchLeaseFreelistSurvivesGCAndCapsAtMax(t *testing.T) {
	nativeDualPrimaryBatchLeasePool.drain()
	defer nativeDualPrimaryBatchLeasePool.drain()

	b := acquireNativeDualPrimaryBatchLease(1024, 256)
	if b.refs != 1 || b.liveBytes != 1024 || b.admittedBytes != 1024 || b.mapRemaining != 256 || !b.preparing {
		t.Fatalf("unexpected initial lease state: refs=%d live=%d admitted=%d mapRem=%d preparing=%v",
			b.refs, b.liveBytes, b.admittedBytes, b.mapRemaining, b.preparing)
	}
	b.engineSlice = nativeDualPrimaryLeaseSlice{parent: b, charge: 42}
	b.mapSliceCount = 1
	b.mapSlices[0] = nativeDualPrimaryLeaseSlice{parent: b, charge: 16}

	b.finishPrepare()

	if b.refs != 0 || b.liveBytes != 0 || b.admittedBytes != 0 || b.mapRemaining != 0 || b.preparing {
		t.Fatalf("core fields not scrubbed after finishPrepare: refs=%d live=%d admitted=%d mapRem=%d preparing=%v",
			b.refs, b.liveBytes, b.admittedBytes, b.mapRemaining, b.preparing)
	}
	if b.mapSliceCount != 0 || b.engineSlice != (nativeDualPrimaryLeaseSlice{}) || b.mapSlices[0] != (nativeDualPrimaryLeaseSlice{}) {
		t.Fatalf("lease fields not scrubbed before freelist push")
	}
	if got := nativeDualPrimaryBatchLeasePool.len(); got != 1 {
		t.Fatalf("freelist len=%d after release, want 1", got)
	}

	for i := 0; i < 5; i++ {
		runtime.GC()
	}
	if got := nativeDualPrimaryBatchLeasePool.len(); got != 1 {
		t.Fatalf("freelist len=%d after GC, want 1", got)
	}

	b2 := acquireNativeDualPrimaryBatchLease(512, 128)
	if b2 != b {
		t.Fatalf("dual-primary lease freelist did not survive GC with same pointer")
	}
	if got := nativeDualPrimaryBatchLeasePool.len(); got != 0 {
		t.Fatalf("freelist len=%d after pop, want 0", got)
	}
	b2.finishPrepare()

	allocs := testing.AllocsPerRun(50, func() {
		l := acquireNativeDualPrimaryBatchLease(256, 64)
		l.finishPrepare()
	})
	if allocs != 0 {
		t.Fatalf("dual-primary lease freelist round-trip allocated %.2f allocs/op, want 0", allocs)
	}

	// Verify hard cap (nativeDualPrimaryBatchLeaseFreelistMax = 512) and LIFO pop order.
	if nativeDualPrimaryBatchLeaseFreelistMax != 512 {
		t.Fatalf("nativeDualPrimaryBatchLeaseFreelistMax=%d, want 512", nativeDualPrimaryBatchLeaseFreelistMax)
	}
	nativeDualPrimaryBatchLeasePool.drain()
	const extra = 16
	held := make([]*nativeDualPrimaryBatchLease, nativeDualPrimaryBatchLeaseFreelistMax+extra)
	for i := range held {
		held[i] = acquireNativeDualPrimaryBatchLease(uint64(i+1), 0)
	}
	for _, l := range held {
		l.finishPrepare()
	}
	if got := nativeDualPrimaryBatchLeasePool.len(); got != nativeDualPrimaryBatchLeaseFreelistMax {
		t.Fatalf("freelist len=%d after %d releases, want cap %d", got, len(held), nativeDualPrimaryBatchLeaseFreelistMax)
	}
	top := acquireNativeDualPrimaryBatchLease(1, 0)
	if top != held[nativeDualPrimaryBatchLeaseFreelistMax-1] {
		t.Fatalf("expected LIFO pop of last admitted lease (index %d)", nativeDualPrimaryBatchLeaseFreelistMax-1)
	}
	top.finishPrepare()
}

func TestW24_3_DualPrimaryBatchLeaseFreelistRaceStress(t *testing.T) {
	nativeDualPrimaryBatchLeasePool.drain()
	defer nativeDualPrimaryBatchLeasePool.drain()

	const workers = 16
	const iters = 200

	stopGC := make(chan struct{})
	var gcWG sync.WaitGroup
	gcWG.Add(1)
	go func() {
		defer gcWG.Done()
		for {
			select {
			case <-stopGC:
				return
			default:
				runtime.GC()
				runtime.Gosched()
			}
		}
	}()

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				charge := uint64(id*1000 + i + 1)
				b := acquireNativeDualPrimaryBatchLease(charge, 64)
				b.mapSliceCount = 1
				b.mapSlices[0] = nativeDualPrimaryLeaseSlice{parent: b, charge: charge}
				if b.liveBytes != charge || b.mapSlices[0].charge != charge || b.mapSlices[0].parent != b {
					b.finishPrepare()
					errCh <- fmt.Errorf("worker %d iter %d detected lease aliasing", id, i)
					return
				}
				b.finishPrepare()
			}
		}(w)
	}
	wg.Wait()
	close(stopGC)
	gcWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if got := nativeDualPrimaryBatchLeasePool.len(); got < 0 || got > nativeDualPrimaryBatchLeaseFreelistMax {
		t.Fatalf("freelist len=%d out of [0, %d]", got, nativeDualPrimaryBatchLeaseFreelistMax)
	}
}

func TestW24_3_StrongPoolAllocCapRounding(t *testing.T) {
	cases := []struct {
		n, minCap, maxCap int
		want              int
	}{
		{0, 128, 16384, 0},
		{1, 128, 16384, 1},
		{64, 128, 16384, 64},
		{127, 128, 16384, 127},
		{128, 128, 16384, 128},
		{129, 128, 16384, 256},
		{256, 128, 16384, 256},
		{512, 128, 16384, 512},
		{712, 128, 16384, 1024},
		{731, 128, 16384, 1024},
		{749, 128, 16384, 1024},
		{800, 128, 16384, 1024},
		{950, 128, 16384, 1024},
		{1020, 128, 16384, 1024},
		{1023, 128, 16384, 1024},
		{1024, 128, 16384, 1024},
		{1025, 128, 16384, 2048},
		{8192, 128, 8192, 8192},
		{16384, 128, 16384, 16384},
		{712, 128, 1000, 1000},
		{16385, 128, 16384, 16385},
		{32768, 128, 16384, 32768},
		{0, 0, 16, 0},
		{1, 0, 16, 1},
		{3, 1, 16, 4},
	}
	for _, tc := range cases {
		if got := nativeStrongPoolAllocCap(tc.n, tc.minCap, tc.maxCap); got != tc.want {
			t.Fatalf("nativeStrongPoolAllocCap(%d, %d, %d) = %d, want %d", tc.n, tc.minCap, tc.maxCap, got, tc.want)
		}
	}
}

func TestW24_3_AllocPooledBatchSliceZipfZeroReallocs(t *testing.T) {
	w18DrainBatchStrongPools()
	defer w18DrainBatchStrongPools()

	// strongPool == nil must NOT round allocCap.
	var noPoolBuf []nativeJSONRow
	var noPoolUsed int
	var noPoolOverflow [][]nativeJSONRow
	noPoolOut := allocPooledBatchSlice(true, &noPoolBuf, &noPoolUsed, &noPoolOverflow, nil, 712, nativeJSONTxnBatchRowsPoolMaxCap, false)
	if len(noPoolOut) != 712 || cap(noPoolOut) != 712 || cap(noPoolBuf) != 712 {
		t.Fatalf("strongPool==nil unexpectedly rounded cap: out=(%d,%d) bufCap=%d", len(noPoolOut), cap(noPoolOut), cap(noPoolBuf))
	}

	zipfSizes := []int{712, 731, 749, 800, 950, 1020}

	tx := NativeJSONTxn{pooled: true}
	r0 := tx.allocBatchRows(zipfSizes[0])
	c0 := tx.allocBatchChanged(zipfSizes[0])
	m0 := tx.allocBatchMutations(zipfSizes[0])
	e0 := tx.allocBatchEffects(zipfSizes[0])

	if len(r0) != 712 || cap(r0) != 712 || len(c0) != 712 || cap(c0) != 712 ||
		len(m0) != 712 || cap(m0) != 712 || len(e0) != 712 || cap(e0) != 712 {
		t.Fatalf("returned 3-index slices did not match requested n=712")
	}
	if cap(tx.batchRows) != 1024 || cap(tx.batchChanged) != 1024 ||
		cap(tx.batchMutations) != 1024 || cap(tx.batchEffects) != 1024 {
		t.Fatalf("backing caps not rounded to 1024: rows=%d chg=%d muts=%d effs=%d",
			cap(tx.batchRows), cap(tx.batchChanged), cap(tx.batchMutations), cap(tx.batchEffects))
	}
	rPtr, cPtr, mPtr, ePtr := &r0[0], &c0[0], &m0[0], &e0[0]

	returnToStrong := func(cur *NativeJSONTxn) {
		cur.clearAndPromoteBatchBuffersLocked()
		rows, chg, muts, effs := cur.batchRows, cur.batchChanged, cur.batchMutations, cur.batchEffects
		cur.batchRows, cur.batchChanged, cur.batchMutations, cur.batchEffects = nil, nil, nil, nil
		if !nativeJSONTxnBatchRowsStrongPool.put(rows) ||
			!nativeJSONTxnBatchChangedStrongPool.put(chg) ||
			!nativeJSONTxnBatchMutStrongPool.put(muts) ||
			!nativeJSONTxnBatchEffStrongPool.put(effs) {
			t.Fatalf("failed to return 1024-cap batch slices to strong pools")
		}
	}
	returnToStrong(&tx)

	for i := 0; i < 3; i++ {
		runtime.GC()
	}
	if got, want := nativeJSONTxnBatchRowsStrongPool.retainedBytes(), int64(1024)*int64(unsafe.Sizeof(nativeJSONRow{})); got != want {
		t.Fatalf("rows strong pool retainedBytes=%d, want %d", got, want)
	}
	if got, want := nativeJSONTxnBatchChangedStrongPool.retainedBytes(), int64(1024)*int64(unsafe.Sizeof(preparedBatchUpdate{})); got != want {
		t.Fatalf("changed strong pool retainedBytes=%d, want %d", got, want)
	}
	if got, want := nativeJSONTxnBatchMutStrongPool.retainedBytes(), int64(1024)*int64(unsafe.Sizeof(memtable.COWMutation{})); got != want {
		t.Fatalf("muts strong pool retainedBytes=%d, want %d", got, want)
	}
	if got, want := nativeJSONTxnBatchEffStrongPool.retainedBytes(), int64(1024)*int64(unsafe.Sizeof(txnhistory.Effect{})); got != want {
		t.Fatalf("effs strong pool retainedBytes=%d, want %d", got, want)
	}

	// Subsequent fluctuating sizes up to 1020 must reuse exact 1024-cap backings with 0 reallocs.
	for _, n := range zipfSizes[1:] {
		fresh := NativeJSONTxn{pooled: true}
		r := fresh.allocBatchRows(n)
		c := fresh.allocBatchChanged(n)
		m := fresh.allocBatchMutations(n)
		e := fresh.allocBatchEffects(n)
		if len(r) != n || cap(r) != n || len(c) != n || cap(c) != n ||
			len(m) != n || cap(m) != n || len(e) != n || cap(e) != n {
			t.Fatalf("n=%d returned slice shape mismatch", n)
		}
		if &r[0] != rPtr || &c[0] != cPtr || &m[0] != mPtr || &e[0] != ePtr {
			t.Fatalf("n=%d reallocated instead of reusing 1024-cap strong-pooled slice", n)
		}
		returnToStrong(&fresh)
	}

	reuse := NativeJSONTxn{pooled: true}
	allocs := testing.AllocsPerRun(50, func() {
		for _, n := range zipfSizes {
			_ = reuse.allocBatchRows(n)
			_ = reuse.allocBatchChanged(n)
			_ = reuse.allocBatchMutations(n)
			_ = reuse.allocBatchEffects(n)
			returnToStrong(&reuse)
		}
	})
	if allocs != 0 {
		t.Fatalf("Zipf fluctuating batch slice cycle allocated %.2f allocs/op, want 0", allocs)
	}
}

func TestW24_3_GrowDependenciesZipfZeroReallocs(t *testing.T) {
	w19DrainStrongPools()
	defer w19DrainStrongPools()

	// Unpooled txn must NOT round cap.
	unpooled := NativeJSONTxn{pooled: false}
	unpooled.growDependencies(712)
	if cap(unpooled.dependencies) != 712 || unpooled.pooledDeps != nil {
		t.Fatalf("unpooled growDependencies(712) unexpected state: cap=%d pooledDeps=%v",
			cap(unpooled.dependencies), unpooled.pooledDeps != nil)
	}

	// Below minCap must NOT round cap.
	below := NativeJSONTxn{pooled: true}
	below.growDependencies(nativeJSONTxnDepsStrongMinCap - 1)
	if cap(below.dependencies) != nativeJSONTxnDepsStrongMinCap-1 || cap(below.pooledDeps) != nativeJSONTxnDepsStrongMinCap-1 {
		t.Fatalf("below-minCap growDependencies rounded cap: depsCap=%d pooledCap=%d",
			cap(below.dependencies), cap(below.pooledDeps))
	}

	zipfSizes := []int{712, 731, 749, 800, 950, 1020}

	tx := NativeJSONTxn{pooled: true}
	tx.dependencies = tx.inlineDeps[:0]
	tx.growDependencies(zipfSizes[0])
	if cap(tx.dependencies) != 712 {
		t.Fatalf("growDependencies(712) cap(tx.dependencies)=%d, want exact 712", cap(tx.dependencies))
	}
	if cap(tx.pooledDeps) != 1024 {
		t.Fatalf("growDependencies(712) cap(tx.pooledDeps)=%d, want rounded 1024", cap(tx.pooledDeps))
	}
	depPtr := &tx.dependencies[:1][0]

	returnDeps := func(cur *NativeJSONTxn) {
		cur.clearPooledDepsLocked()
		d := cur.pooledDeps
		cur.pooledDeps = nil
		if !nativeJSONTxnDepsStrongPool.put(d) {
			t.Fatalf("failed to return 1024-cap deps slice to strong pool")
		}
	}
	returnDeps(&tx)

	for i := 0; i < 3; i++ {
		runtime.GC()
	}
	wantBytes := int64(1024) * int64(unsafe.Sizeof(txnhistory.Dependency{}))
	if got := nativeJSONTxnDepsStrongPool.retainedBytes(); got != wantBytes {
		t.Fatalf("deps strong pool retainedBytes=%d, want %d", got, wantBytes)
	}

	for _, n := range zipfSizes[1:] {
		fresh := NativeJSONTxn{pooled: true}
		fresh.dependencies = fresh.inlineDeps[:0]
		fresh.growDependencies(n)
		if cap(fresh.dependencies) != n {
			t.Fatalf("n=%d cap(dependencies)=%d, want exact %d", n, cap(fresh.dependencies), n)
		}
		if cap(fresh.pooledDeps) != 1024 {
			t.Fatalf("n=%d cap(pooledDeps)=%d, want 1024", n, cap(fresh.pooledDeps))
		}
		if &fresh.dependencies[:1][0] != depPtr {
			t.Fatalf("n=%d reallocated instead of reusing 1024-cap deps backing", n)
		}
		returnDeps(&fresh)
	}

	reuse := NativeJSONTxn{pooled: true}
	allocs := testing.AllocsPerRun(50, func() {
		for _, n := range zipfSizes {
			reuse.dependencies = reuse.inlineDeps[:0]
			reuse.growDependencies(n)
			returnDeps(&reuse)
		}
	})
	if allocs != 0 {
		t.Fatalf("Zipf fluctuating growDependencies cycle allocated %.2f allocs/op, want 0", allocs)
	}
}

func BenchmarkW24_3_DualPrimaryBatchLease_PeriodicGC(b *testing.B) {
	nativeDualPrimaryBatchLeasePool.drain()
	defer nativeDualPrimaryBatchLeasePool.drain()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i&15 == 0 {
			runtime.GC()
		}
		l := acquireNativeDualPrimaryBatchLease(1024, 256)
		l.finishPrepare()
	}
}

func BenchmarkW24_3_StrongPoolZipfBatchAndDeps_PeriodicGC(b *testing.B) {
	w18DrainBatchStrongPools()
	w19DrainStrongPools()
	defer func() {
		w18DrainBatchStrongPools()
		w19DrainStrongPools()
	}()

	zipfSizes := [...]int{712, 731, 749, 800, 950, 1020}
	tx := NativeJSONTxn{pooled: true}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i&31 == 0 {
			runtime.GC()
		}
		n := zipfSizes[i%len(zipfSizes)]
		tx.dependencies = tx.inlineDeps[:0]
		tx.growDependencies(n)
		_ = tx.allocBatchRows(n)
		_ = tx.allocBatchChanged(n)
		_ = tx.allocBatchMutations(n)
		_ = tx.allocBatchEffects(n)

		tx.clearPooledDepsLocked()
		d := tx.pooledDeps
		tx.pooledDeps = nil
		_ = nativeJSONTxnDepsStrongPool.put(d)

		tx.clearAndPromoteBatchBuffersLocked()
		rows, chg, muts, effs := tx.batchRows, tx.batchChanged, tx.batchMutations, tx.batchEffects
		tx.batchRows, tx.batchChanged, tx.batchMutations, tx.batchEffects = nil, nil, nil, nil
		_ = nativeJSONTxnBatchRowsStrongPool.put(rows)
		_ = nativeJSONTxnBatchChangedStrongPool.put(chg)
		_ = nativeJSONTxnBatchMutStrongPool.put(muts)
		_ = nativeJSONTxnBatchEffStrongPool.put(effs)
	}
}
