package collections

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	"treedb.dev/internal/memtable"
	"treedb.dev/internal/txnhistory"
)

func w18DrainBatchStrongPools() {
	nativeJSONTxnBatchRowsStrongPool.drain()
	nativeJSONTxnBatchChangedStrongPool.drain()
	nativeJSONTxnBatchMutStrongPool.drain()
	nativeJSONTxnBatchEffStrongPool.drain()
}

func TestW18_1_StrongPoolSurvivesGCAndZeroAllocsOnReacquire(t *testing.T) {
	w18DrainBatchStrongPools()
	defer w18DrainBatchStrongPools()

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "w18_gc_survive")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	const n = 256
	if n < nativeJSONTxnBatchStrongMinCap {
		t.Fatalf("test n=%d must be >= minCap=%d", n, nativeJSONTxnBatchStrongMinCap)
	}

	tx, err := mgr.nativeJSON.beginPooled("w18_gc_survive")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	tx.batchRows, tx.batchChanged, tx.batchMutations, tx.batchEffects = nil, nil, nil, nil

	r1 := tx.allocBatchRows(n)
	c1 := tx.allocBatchChanged(n)
	m1 := tx.allocBatchMutations(n)
	e1 := tx.allocBatchEffects(n)

	if len(r1) != n || cap(r1) != n || len(c1) != n || cap(c1) != n ||
		len(m1) != n || cap(m1) != n || len(e1) != n || cap(e1) != n {
		_ = tx.releasePooled()
		t.Fatalf("unexpected 3-index slice shape: r=(%d,%d) c=(%d,%d) m=(%d,%d) e=(%d,%d)",
			len(r1), cap(r1), len(c1), cap(c1), len(m1), cap(m1), len(e1), cap(e1))
	}

	rPtr := &r1[0]
	cPtr := &c1[0]
	mPtr := &m1[0]
	ePtr := &e1[0]

	sentinel := []byte("w18-sentinel")
	for i := 0; i < n; i++ {
		r1[i].id = sentinel
		c1[i].documentID = sentinel
		m1[i].Key = sentinel
		e1[i].Key = sentinel
	}

	if err := tx.releasePooled(); err != nil {
		t.Fatalf("releasePooled: %v", err)
	}

	// Accepted slices must be detached from *tx so nativeJSONTxnPool never aliases strong pools.
	if tx.batchRows != nil || tx.batchChanged != nil || tx.batchMutations != nil || tx.batchEffects != nil {
		t.Fatalf("releasePooled retained strong-pooled slices on txn: rows=%v changed=%v muts=%v effs=%v",
			tx.batchRows != nil, tx.batchChanged != nil, tx.batchMutations != nil, tx.batchEffects != nil)
	}

	// Every slot [0:cap] must be strictly zero after releasePooled.
	for i := 0; i < n; i++ {
		if r1[i].id != nil || c1[i].documentID != nil || m1[i].Key != nil || e1[i].Key != nil {
			t.Fatalf("slot %d not zeroed after releasePooled", i)
		}
	}

	wantRowsBytes := int64(n) * int64(unsafe.Sizeof(nativeJSONRow{}))
	wantChangedBytes := int64(n) * int64(unsafe.Sizeof(preparedBatchUpdate{}))
	wantMutBytes := int64(n) * int64(unsafe.Sizeof(memtable.COWMutation{}))
	wantEffBytes := int64(n) * int64(unsafe.Sizeof(txnhistory.Effect{}))
	wantTotal := wantRowsBytes + wantChangedBytes + wantMutBytes + wantEffBytes

	// Force multiple GC cycles; strong pools must retain all 4 slices intact.
	for i := 0; i < 5; i++ {
		runtime.GC()
	}

	if got := nativeJSONTxnBatchRowsStrongPool.retainedBytes(); got != wantRowsBytes {
		t.Fatalf("rows retainedBytes=%d want %d", got, wantRowsBytes)
	}
	if got := nativeJSONTxnBatchChangedStrongPool.retainedBytes(); got != wantChangedBytes {
		t.Fatalf("changed retainedBytes=%d want %d", got, wantChangedBytes)
	}
	if got := nativeJSONTxnBatchMutStrongPool.retainedBytes(); got != wantMutBytes {
		t.Fatalf("muts retainedBytes=%d want %d", got, wantMutBytes)
	}
	if got := nativeJSONTxnBatchEffStrongPool.retainedBytes(); got != wantEffBytes {
		t.Fatalf("effs retainedBytes=%d want %d", got, wantEffBytes)
	}
	if got := nativeJSONTxnBatchStrongTotalBytes.Load(); got != wantTotal {
		t.Fatalf("global totalBytes=%d want %d", got, wantTotal)
	}

	// Re-acquire on a fresh NativeJSONTxn struct (independent of sync.Pool) and confirm exact backing reuse.
	fresh := NativeJSONTxn{pooled: true}
	r2 := fresh.allocBatchRows(n)
	c2 := fresh.allocBatchChanged(n)
	m2 := fresh.allocBatchMutations(n)
	e2 := fresh.allocBatchEffects(n)

	if &r2[0] != rPtr || &c2[0] != cPtr || &m2[0] != mPtr || &e2[0] != ePtr {
		t.Fatalf("strong pool did not survive GC with same backing pointers: r=%v c=%v m=%v e=%v",
			&r2[0] == rPtr, &c2[0] == cPtr, &m2[0] == mPtr, &e2[0] == ePtr)
	}
	if got := nativeJSONTxnBatchStrongTotalBytes.Load(); got != 0 {
		t.Fatalf("global totalBytes=%d after popping all slices, want 0", got)
	}

	// Clear and put back via strong pool directly, then verify 0 allocs/op on round-trip.
	fresh.clearAndPromoteBatchBuffersLocked()
	rows, chg, muts, effs := fresh.batchRows, fresh.batchChanged, fresh.batchMutations, fresh.batchEffects
	fresh.batchRows, fresh.batchChanged, fresh.batchMutations, fresh.batchEffects = nil, nil, nil, nil
	if !nativeJSONTxnBatchRowsStrongPool.put(rows) ||
		!nativeJSONTxnBatchChangedStrongPool.put(chg) ||
		!nativeJSONTxnBatchMutStrongPool.put(muts) ||
		!nativeJSONTxnBatchEffStrongPool.put(effs) {
		t.Fatalf("failed to return warmed slices to strong pools")
	}

	if !collectionsRaceEnabled {
		allocs := testing.AllocsPerRun(50, func() {
			rr := fresh.allocBatchRows(n)
			cc := fresh.allocBatchChanged(n)
			mm := fresh.allocBatchMutations(n)
			ee := fresh.allocBatchEffects(n)
			_, _, _, _ = rr, cc, mm, ee
			fresh.clearAndPromoteBatchBuffersLocked()
			rTmp, cTmp, mTmp, eTmp := fresh.batchRows, fresh.batchChanged, fresh.batchMutations, fresh.batchEffects
			fresh.batchRows, fresh.batchChanged, fresh.batchMutations, fresh.batchEffects = nil, nil, nil, nil
			if !nativeJSONTxnBatchRowsStrongPool.put(rTmp) ||
				!nativeJSONTxnBatchChangedStrongPool.put(cTmp) ||
				!nativeJSONTxnBatchMutStrongPool.put(mTmp) ||
				!nativeJSONTxnBatchEffStrongPool.put(eTmp) {
				t.Fatalf("round-trip put unexpectedly rejected")
			}
		})
		if allocs != 0 {
			t.Fatalf("strong pool round-trip allocated %.2f allocs/op, want 0", allocs)
		}
	}
}

func TestW18_1_StrongPoolMinCapExcluded(t *testing.T) {
	w18DrainBatchStrongPools()
	defer w18DrainBatchStrongPools()

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "w18_mincap")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	txSmall, err := mgr.nativeJSON.beginPooled("w18_mincap")
	if err != nil {
		t.Fatalf("beginPooled(small): %v", err)
	}
	txSmall.batchRows, txSmall.batchChanged, txSmall.batchMutations, txSmall.batchEffects = nil, nil, nil, nil

	smallN := nativeJSONTxnBatchStrongMinCap - 1
	_ = txSmall.allocBatchRows(smallN)
	_ = txSmall.allocBatchChanged(smallN)
	_ = txSmall.allocBatchMutations(smallN)
	_ = txSmall.allocBatchEffects(smallN)
	if err := txSmall.releasePooled(); err != nil {
		t.Fatalf("releasePooled(small): %v", err)
	}
	if got := nativeJSONTxnBatchStrongTotalBytes.Load(); got != 0 {
		t.Fatalf("below-minCap slices entered strong pool: totalBytes=%d", got)
	}
	if cap(txSmall.batchRows) != smallN || cap(txSmall.batchChanged) != smallN ||
		cap(txSmall.batchMutations) != smallN || cap(txSmall.batchEffects) != smallN {
		t.Fatalf("below-minCap slices were not retained on txn for sync.Pool")
	}

	txMin, err := mgr.nativeJSON.beginPooled("w18_mincap")
	if err != nil {
		t.Fatalf("beginPooled(min): %v", err)
	}
	txMin.batchRows, txMin.batchChanged, txMin.batchMutations, txMin.batchEffects = nil, nil, nil, nil

	_ = txMin.allocBatchRows(nativeJSONTxnBatchStrongMinCap)
	_ = txMin.allocBatchChanged(nativeJSONTxnBatchStrongMinCap)
	_ = txMin.allocBatchMutations(nativeJSONTxnBatchStrongMinCap)
	_ = txMin.allocBatchEffects(nativeJSONTxnBatchStrongMinCap)
	if err := txMin.releasePooled(); err != nil {
		t.Fatalf("releasePooled(min): %v", err)
	}
	if txMin.batchRows != nil || txMin.batchChanged != nil || txMin.batchMutations != nil || txMin.batchEffects != nil {
		t.Fatalf("minCap slices were not detached to strong pool on releasePooled")
	}
	if got := nativeJSONTxnBatchStrongTotalBytes.Load(); got == 0 {
		t.Fatalf("minCap slices were not retained in strong pool")
	}
}

func TestW18_1_StrongPoolStrictByteCapsAndOverflowFallback(t *testing.T) {
	// 1. Unit test strict per-type and global caps with exact accounting.
	elemSize := int64(unsafe.Sizeof(nativeJSONRow{}))
	const sliceCap = 1024
	sliceBytes := int64(sliceCap) * elemSize

	var globalBytes atomic.Int64
	poolA := nativeBatchSliceStrongPool[nativeJSONRow]{
		maxCap:         nativeJSONTxnBatchRowsPoolMaxCap,
		maxBytes:       3 * sliceBytes,
		elemSize:       elemSize,
		globalMaxBytes: 4 * sliceBytes,
		globalBytes:    &globalBytes,
	}
	poolB := nativeBatchSliceStrongPool[nativeJSONRow]{
		maxCap:         nativeJSONTxnBatchRowsPoolMaxCap,
		maxBytes:       3 * sliceBytes,
		elemSize:       elemSize,
		globalMaxBytes: 4 * sliceBytes,
		globalBytes:    &globalBytes,
	}

	// Reject nil, zero-cap, below-minCap, and >maxCap slices.
	if poolA.put(nil) {
		t.Fatalf("put(nil) succeeded")
	}
	if poolA.put(make([]nativeJSONRow, 0, nativeJSONTxnBatchStrongMinCap-1)) {
		t.Fatalf("put(minCap-1) succeeded")
	}
	if poolA.put(make([]nativeJSONRow, 0, poolA.maxCap+1)) {
		t.Fatalf("put(maxCap+1) succeeded")
	}

	a1 := make([]nativeJSONRow, 0, sliceCap)
	a2 := make([]nativeJSONRow, 0, sliceCap)
	a3 := make([]nativeJSONRow, 0, sliceCap)
	a4 := make([]nativeJSONRow, 0, sliceCap)
	if !poolA.put(a1) || !poolA.put(a2) || !poolA.put(a3) {
		t.Fatalf("poolA rejected slice within per-type and global caps")
	}
	if poolA.put(a4) {
		t.Fatalf("poolA accepted slice exceeding per-type cap")
	}
	if poolA.retainedBytes() != 3*sliceBytes || globalBytes.Load() != 3*sliceBytes {
		t.Fatalf("unexpected accounting after poolA fill: poolA=%d global=%d", poolA.retainedBytes(), globalBytes.Load())
	}

	b1 := make([]nativeJSONRow, 0, sliceCap)
	b2 := make([]nativeJSONRow, 0, sliceCap)
	if !poolB.put(b1) {
		t.Fatalf("poolB rejected slice within global cap")
	}
	if poolB.put(b2) {
		t.Fatalf("poolB accepted slice exceeding global cap")
	}
	if poolB.retainedBytes() != sliceBytes || globalBytes.Load() != 4*sliceBytes {
		t.Fatalf("unexpected accounting after global fill: poolB=%d global=%d", poolB.retainedBytes(), globalBytes.Load())
	}

	// Larger minCap miss must leave accounting unchanged.
	if got := poolA.get(sliceCap + 1); got != nil {
		t.Fatalf("poolA.get(%d) returned non-nil cap=%d", sliceCap+1, cap(got))
	}
	if poolA.retainedBytes() != 3*sliceBytes || globalBytes.Load() != 4*sliceBytes {
		t.Fatalf("failed get altered byte accounting")
	}

	// LIFO pop frees room for poolB.
	popped := poolA.get(sliceCap)
	if popped == nil || &popped[:1][0] != &a3[:1][0] {
		t.Fatalf("expected LIFO pop of a3")
	}
	if poolA.retainedBytes() != 2*sliceBytes || globalBytes.Load() != 3*sliceBytes {
		t.Fatalf("unexpected accounting after pop: poolA=%d global=%d", poolA.retainedBytes(), globalBytes.Load())
	}
	if !poolB.put(b2) {
		t.Fatalf("poolB rejected b2 after poolA pop freed global budget")
	}

	// Verify swap-remove with mixed capacities finds matching entry cleanly.
	poolA.drain()
	poolB.drain()
	if globalBytes.Load() != 0 || poolA.retainedBytes() != 0 || poolB.retainedBytes() != 0 {
		t.Fatalf("drain did not reset byte accounting to 0")
	}
	small := make([]nativeJSONRow, 0, 128)
	large := make([]nativeJSONRow, 0, 512)
	tiny := make([]nativeJSONRow, 0, 256)
	if !poolA.put(small) || !poolA.put(large) || !poolA.put(tiny) {
		t.Fatalf("mixed cap puts failed")
	}
	gotLarge := poolA.get(400)
	if gotLarge == nil || &gotLarge[:1][0] != &large[:1][0] {
		t.Fatalf("swap-remove get(400) did not return large slice")
	}
	gotTiny := poolA.get(200)
	if gotTiny == nil || &gotTiny[:1][0] != &tiny[:1][0] {
		t.Fatalf("swap-remove get(200) did not return tiny slice")
	}
	gotSmall := poolA.get(128)
	if gotSmall == nil || &gotSmall[:1][0] != &small[:1][0] {
		t.Fatalf("swap-remove get(128) did not return small slice")
	}
	if poolA.retainedBytes() != 0 || globalBytes.Load() != 0 {
		t.Fatalf("mixed pop accounting leak: poolA=%d global=%d", poolA.retainedBytes(), globalBytes.Load())
	}

	// 2. Verify real releasePooled() falls back to keeping slice on *t when strong pool is full.
	w18DrainBatchStrongPools()
	defer w18DrainBatchStrongPools()

	// Fill rows strong pool up to nativeJSONTxnBatchStrongPerTypeMaxBytes (8 MiB).
	fillCount := 0
	for {
		s := make([]nativeJSONRow, 0, nativeJSONTxnBatchRowsPoolMaxCap)
		if !nativeJSONTxnBatchRowsStrongPool.put(s) {
			break
		}
		fillCount++
		if fillCount > 32 {
			t.Fatalf("rows strong pool failed to enforce 8 MiB per-type cap")
		}
	}
	if got := nativeJSONTxnBatchRowsStrongPool.retainedBytes(); got > nativeJSONTxnBatchStrongPerTypeMaxBytes {
		t.Fatalf("rows strong pool exceeded 8 MiB cap: got=%d", got)
	}
	if got := nativeJSONTxnBatchStrongTotalBytes.Load(); got > nativeJSONTxnBatchStrongMaxBytes {
		t.Fatalf("global strong pool exceeded 32 MiB cap: got=%d", got)
	}

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "w18_cap_ovf")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()
	tx, err := mgr.nativeJSON.beginPooled("w18_cap_ovf")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	ovfRows := make([]nativeJSONRow, nativeJSONTxnBatchRowsPoolMaxCap)
	tx.batchRows = ovfRows
	tx.batchRowsUsed = len(ovfRows)
	if err := tx.releasePooled(); err != nil {
		t.Fatalf("releasePooled: %v", err)
	}
	if tx.batchRows == nil || cap(tx.batchRows) != cap(ovfRows) {
		t.Fatalf("expected full strong pool to fall back to retaining slice on *tx for sync.Pool")
	}
}

func TestW18_1_AllocBatchReturnsSmallerClearedSliceToStrongPool(t *testing.T) {
	w18DrainBatchStrongPools()
	defer w18DrainBatchStrongPools()

	tx := NativeJSONTxn{pooled: true}
	rSmall := tx.allocBatchRows(128)
	smallPtr := &rSmall[0]
	tx.clearAndPromoteBatchBuffersLocked()

	rLarge := tx.allocBatchRows(256)
	if len(rLarge) != 256 || cap(rLarge) != 256 {
		t.Fatalf("rLarge=(%d,%d), want (256,256)", len(rLarge), cap(rLarge))
	}
	wantSmallBytes := int64(128) * int64(unsafe.Sizeof(nativeJSONRow{}))
	if got := nativeJSONTxnBatchRowsStrongPool.retainedBytes(); got != wantSmallBytes {
		t.Fatalf("expected replaced smaller slice in strong pool: got=%d want=%d", got, wantSmallBytes)
	}
	reused := nativeJSONTxnBatchRowsStrongPool.get(128)
	if reused == nil || &reused[:1][0] != smallPtr {
		t.Fatalf("strong pool did not return the exact replaced smaller slice")
	}
}

func TestW18_1_ZeroPrefixPreservedWithoutScanningUntouchedTail(t *testing.T) {
	w18DrainBatchStrongPools()
	defer w18DrainBatchStrongPools()

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "w18_tail")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	tx, err := mgr.nativeJSON.beginPooled("w18_tail")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}

	const totalCap = 256
	const used = 4
	rows := make([]nativeJSONRow, totalCap)
	chg := make([]preparedBatchUpdate, totalCap)
	muts := make([]memtable.COWMutation, totalCap)
	effs := make([]txnhistory.Effect, totalCap)
	sentinel := []byte("keep-tail")
	for i := 0; i < totalCap; i++ {
		rows[i].id = sentinel
		chg[i].documentID = sentinel
		muts[i].Key = sentinel
		effs[i].Key = sentinel
	}
	tx.batchRows = rows[:used]
	tx.batchRowsUsed = used
	tx.batchChanged = chg[:used]
	tx.batchChangedUsed = used
	tx.batchMutations = muts[:used]
	tx.batchMutationsUsed = used
	tx.batchEffects = effs[:used]
	tx.batchEffectsUsed = used

	if err := tx.releasePooled(); err != nil {
		t.Fatalf("releasePooled: %v", err)
	}
	if tx.batchRows != nil || tx.batchChanged != nil || tx.batchMutations != nil || tx.batchEffects != nil {
		t.Fatalf("strong-pooled slices remained attached to *tx")
	}

	for i := 0; i < used; i++ {
		if rows[i].id != nil || chg[i].documentID != nil || muts[i].Key != nil || effs[i].Key != nil {
			t.Fatalf("used prefix slot %d was not cleared", i)
		}
	}
	for i := used; i < totalCap; i++ {
		if rows[i].id == nil || chg[i].documentID == nil || muts[i].Key == nil || effs[i].Key == nil {
			t.Fatalf("untouched tail slot %d was redundantly cleared", i)
		}
	}
	// Clean sentinel references before draining.
	clear(rows[used:])
	clear(chg[used:])
	clear(muts[used:])
	clear(effs[used:])
}

func TestW18_1_ConcurrentRaceStress(t *testing.T) {
	w18DrainBatchStrongPools()
	defer w18DrainBatchStrongPools()

	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "w18_race")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()

	const workers = 8
	const iters = 100
	sizes := [...]int{64, 128, 256, 512, 1024}

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			marker := []byte(fmt.Sprintf("w%d", id))
			for i := 0; i < iters; i++ {
				n := sizes[(id+i)%len(sizes)]
				tx, err := mgr.nativeJSON.beginPooled("w18_race")
				if err != nil {
					errCh <- err
					return
				}
				r := tx.allocBatchRows(n)
				c := tx.allocBatchChanged(n)
				m := tx.allocBatchMutations(n)
				e := tx.allocBatchEffects(n)

				for j := 0; j < n; j++ {
					r[j].id = marker
					c[j].documentID = marker
					m[j].Key = marker
					e[j].Key = marker
				}
				// Verify no concurrent aliasing corrupted our slices before release.
				if string(r[0].id) != string(marker) || string(r[n-1].id) != string(marker) ||
					string(c[0].documentID) != string(marker) || string(m[0].Key) != string(marker) ||
					string(e[0].Key) != string(marker) {
					_ = tx.releasePooled()
					errCh <- fmt.Errorf("worker %d iter %d detected backing slice aliasing", id, i)
					return
				}
				if err := tx.releasePooled(); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if got := nativeJSONTxnBatchStrongTotalBytes.Load(); got < 0 || got > nativeJSONTxnBatchStrongMaxBytes {
		t.Fatalf("global totalBytes out of bounds after race stress: %d", got)
	}
	if got := nativeJSONTxnBatchRowsStrongPool.retainedBytes(); got < 0 || got > nativeJSONTxnBatchStrongPerTypeMaxBytes {
		t.Fatalf("rows retainedBytes out of bounds: %d", got)
	}
	if got := nativeJSONTxnBatchChangedStrongPool.retainedBytes(); got < 0 || got > nativeJSONTxnBatchStrongPerTypeMaxBytes {
		t.Fatalf("changed retainedBytes out of bounds: %d", got)
	}
	if got := nativeJSONTxnBatchMutStrongPool.retainedBytes(); got < 0 || got > nativeJSONTxnBatchStrongPerTypeMaxBytes {
		t.Fatalf("muts retainedBytes out of bounds: %d", got)
	}
	if got := nativeJSONTxnBatchEffStrongPool.retainedBytes(); got < 0 || got > nativeJSONTxnBatchStrongPerTypeMaxBytes {
		t.Fatalf("effs retainedBytes out of bounds: %d", got)
	}
}

func TestW18_1_StrongPoolLargerSliceDisplacesSmallerEntries(t *testing.T) {
	elemSize := int64(unsafe.Sizeof(nativeJSONRow{}))
	var globalBytes atomic.Int64

	// 1. Per-type displacement: full pool of cap=128 slices rejects same-size put,
	//    evicts strictly smaller entries smallest-first for a larger cap=512 slice.
	poolA := nativeBatchSliceStrongPool[nativeJSONRow]{
		maxCap:         nativeJSONTxnBatchRowsPoolMaxCap,
		maxBytes:       8 * 128 * elemSize,
		elemSize:       elemSize,
		globalMaxBytes: 16 * 128 * elemSize,
		globalBytes:    &globalBytes,
	}
	for i := 0; i < 8; i++ {
		if !poolA.put(make([]nativeJSONRow, 0, 128)) {
			t.Fatalf("failed to seed poolA small slice %d", i)
		}
	}
	if poolA.put(make([]nativeJSONRow, 0, 128)) {
		t.Fatalf("same-size put unexpectedly displaced existing entries")
	}
	large := make([]nativeJSONRow, 0, 512)
	if !poolA.put(large) {
		t.Fatalf("larger cap=512 slice failed to displace cap=128 entries")
	}
	if poolA.retainedBytes() != 8*128*elemSize || globalBytes.Load() != 8*128*elemSize {
		t.Fatalf("unexpected accounting after per-type displacement: poolA=%d global=%d",
			poolA.retainedBytes(), globalBytes.Load())
	}
	gotLarge := poolA.get(512)
	if gotLarge == nil || &gotLarge[:1][0] != &large[:1][0] {
		t.Fatalf("get(512) did not return displaced larger slice")
	}

	// 2. Failed displacement must leave existing entries untouched.
	poolA.drain()
	s256 := make([]nativeJSONRow, 0, 256)
	s768 := make([]nativeJSONRow, 0, 768)
	if !poolA.put(s256) || !poolA.put(s768) {
		t.Fatalf("failed to seed mixed poolA")
	}
	if poolA.put(make([]nativeJSONRow, 0, 512)) {
		t.Fatalf("put(512) succeeded despite only 256 strictly smaller capacity")
	}
	if poolA.retainedBytes() != 1024*elemSize || globalBytes.Load() != 1024*elemSize {
		t.Fatalf("failed displacement mutated byte accounting: poolA=%d global=%d",
			poolA.retainedBytes(), globalBytes.Load())
	}
	got768 := poolA.get(768)
	got256 := poolA.get(256)
	if got768 == nil || &got768[:1][0] != &s768[:1][0] || got256 == nil || &got256[:1][0] != &s256[:1][0] {
		t.Fatalf("failed displacement evicted existing entries")
	}

	// 3. Global-cap displacement: poolA evicts only its own strictly smaller entries
	//    without touching poolB when globalBytes is full.
	poolA.drain()
	globalBytes.Store(0)
	poolA.maxBytes = 12 * 128 * elemSize
	poolA.globalMaxBytes = 16 * 128 * elemSize
	poolB := nativeBatchSliceStrongPool[nativeJSONRow]{
		maxCap:         nativeJSONTxnBatchRowsPoolMaxCap,
		maxBytes:       12 * 128 * elemSize,
		elemSize:       elemSize,
		globalMaxBytes: 16 * 128 * elemSize,
		globalBytes:    &globalBytes,
	}
	for i := 0; i < 4; i++ {
		if !poolA.put(make([]nativeJSONRow, 0, 256)) {
			t.Fatalf("failed to seed poolA cap=256[%d]", i)
		}
	}
	bKeep := make([]nativeJSONRow, 0, 1024)
	if !poolB.put(bKeep) {
		t.Fatalf("failed to seed poolB cap=1024")
	}
	if globalBytes.Load() != 16*128*elemSize {
		t.Fatalf("expected global cap to be full: got=%d want=%d", globalBytes.Load(), 16*128*elemSize)
	}
	aBig := make([]nativeJSONRow, 0, 512)
	if !poolA.put(aBig) {
		t.Fatalf("poolA.put(512) failed to displace poolA's own smaller entries under global cap")
	}
	if poolA.retainedBytes() != 1024*elemSize || poolB.retainedBytes() != 1024*elemSize || globalBytes.Load() != 16*128*elemSize {
		t.Fatalf("unexpected accounting after global displacement: poolA=%d poolB=%d global=%d",
			poolA.retainedBytes(), poolB.retainedBytes(), globalBytes.Load())
	}
	gotABig := poolA.get(512)
	gotBKeep := poolB.get(1024)
	if gotABig == nil || &gotABig[:1][0] != &aBig[:1][0] || gotBKeep == nil || &gotBKeep[:1][0] != &bKeep[:1][0] {
		t.Fatalf("global displacement corrupted poolA or poolB entries")
	}

	// 4. End-to-end NativeJSONTxn workload shift from cap=128 to cap=4096.
	w18DrainBatchStrongPools()
	defer w18DrainBatchStrongPools()

	for {
		if !nativeJSONTxnBatchRowsStrongPool.put(make([]nativeJSONRow, 0, 128)) {
			break
		}
	}
	_, mgr, _, closeAll := openNativeJSONPoolTestManager(t, "w18_displace")
	defer func() {
		if err := closeAll(); err != nil {
			t.Fatalf("closeAll: %v", err)
		}
	}()
	tx, err := mgr.nativeJSON.beginPooled("w18_displace")
	if err != nil {
		t.Fatalf("beginPooled: %v", err)
	}
	tx.batchRows = nil
	rBig := tx.allocBatchRows(4096)
	bigPtr := &rBig[0]
	if err := tx.releasePooled(); err != nil {
		t.Fatalf("releasePooled: %v", err)
	}
	if tx.batchRows != nil {
		t.Fatalf("larger cap=4096 slice was not admitted by displacing cap=128 entries")
	}
	if got := nativeJSONTxnBatchRowsStrongPool.retainedBytes(); got > nativeJSONTxnBatchStrongPerTypeMaxBytes {
		t.Fatalf("rows strong pool exceeded 8 MiB after displacement: got=%d", got)
	}
	runtime.GC()
	fresh := NativeJSONTxn{pooled: true}
	reused := fresh.allocBatchRows(4096)
	if &reused[0] != bigPtr {
		t.Fatalf("displacing cap=4096 slice did not survive GC for reacquire")
	}
}

func BenchmarkW18_1_BatchSliceAllocWithGC(b *testing.B) {
	w18DrainBatchStrongPools()
	defer w18DrainBatchStrongPools()

	const n = 4096
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i&15 == 0 {
			runtime.GC()
		}
		tx := NativeJSONTxn{pooled: true}
		r := tx.allocBatchRows(n)
		c := tx.allocBatchChanged(n)
		m := tx.allocBatchMutations(n)
		e := tx.allocBatchEffects(n)
		if len(r) != n || len(c) != n || len(m) != n || len(e) != n {
			b.Fatalf("unexpected lengths")
		}
		tx.clearAndPromoteBatchBuffersLocked()
		rows, chg, muts, effs := tx.batchRows, tx.batchChanged, tx.batchMutations, tx.batchEffects
		tx.batchRows, tx.batchChanged, tx.batchMutations, tx.batchEffects = nil, nil, nil, nil
		if rows != nil && nativeJSONTxnBatchRowsStrongPool.put(rows) {
			rows = nil
		}
		if chg != nil && nativeJSONTxnBatchChangedStrongPool.put(chg) {
			chg = nil
		}
		if muts != nil && nativeJSONTxnBatchMutStrongPool.put(muts) {
			muts = nil
		}
		if effs != nil && nativeJSONTxnBatchEffStrongPool.put(effs) {
			effs = nil
		}
	}
}
