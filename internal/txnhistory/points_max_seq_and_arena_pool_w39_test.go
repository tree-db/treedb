package txnhistory

import (
	"fmt"
	"testing"
	"unsafe"
)

func TestPointsMaxSeqSkipsStaleAndEmptyIndexCorrectly(t *testing.T) {
	h, err := New(64, 1<<20, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer h.Close()

	ns := Namespace{Kind: CollectionNamespace, Collection: 1}
	if h.points != 0 || h.pointsMaxSeq != 0 {
		t.Fatalf("initial points=%d pointsMaxSeq=%d, want 0/0", h.points, h.pointsMaxSeq)
	}
	if h.pointWrittenAfter(0, ns, "k1") {
		t.Fatal("empty history reported conflict")
	}

	// Inline singleton path updates pointsMaxSeq.
	p1, err := h.PrepareEffects(nil, nil, false, []Effect{{Kind: PointEffect, Namespace: ns, Key: []byte("k1")}})
	if err != nil {
		t.Fatalf("PrepareEffects(inline): %v", err)
	}
	if !h.Install(p1, 10) {
		t.Fatal("Install(inline) failed")
	}
	if h.points != 1 || h.pointsMaxSeq != 10 {
		t.Fatalf("after inline install: points=%d pointsMaxSeq=%d, want 1/10", h.points, h.pointsMaxSeq)
	}
	if !h.pointWrittenAfter(9, ns, "k1") {
		t.Fatal("expected conflict for start=9 < seq=10")
	}
	if h.pointWrittenAfter(10, ns, "k1") {
		t.Fatal("unexpected conflict for start=10 == seq=10")
	}
	if h.pointWrittenAfter(15, ns, "k1") {
		t.Fatal("unexpected conflict for start=15 > pointsMaxSeq=10")
	}

	// General non-bulk loop updates pointsMaxSeq on both insert and overwrite.
	batch2 := []Effect{
		{Kind: PointEffect, Namespace: ns, Key: []byte("k1")},
		{Kind: PointEffect, Namespace: ns, Key: []byte("k2")},
	}
	p2, err := h.PrepareEffects(nil, nil, false, batch2)
	if err != nil {
		t.Fatalf("PrepareEffects(batch2): %v", err)
	}
	if !h.Install(p2, 25) {
		t.Fatal("Install(batch2) failed")
	}
	if h.points != 2 || h.pointsMaxSeq != 25 {
		t.Fatalf("after batch2 install: points=%d pointsMaxSeq=%d, want 2/25", h.points, h.pointsMaxSeq)
	}
	if !h.pointWrittenAfter(24, ns, "k2") || h.pointWrittenAfter(25, ns, "k2") {
		t.Fatal("pointWrittenAfter mismatch after batch2")
	}

	// Evicting all indexed points resets pointsMaxSeq to 0 via removeSlot.
	for h.points > 0 {
		h.Evict()
	}
	if h.pointsMaxSeq != 0 {
		t.Fatalf("pointsMaxSeq after evicting all points = %d, want 0", h.pointsMaxSeq)
	}
	if h.pointWrittenAfter(0, ns, "k1") {
		t.Fatal("unexpected conflict after evicting all points")
	}

	// Close resets pointsMaxSeq as well.
	p3, err := h.PrepareEffects(nil, nil, false, []Effect{{Kind: PointEffect, Namespace: ns, Key: []byte("k3")}})
	if err != nil {
		t.Fatalf("PrepareEffects(k3): %v", err)
	}
	if !h.Install(p3, 40) {
		t.Fatal("Install(k3) failed")
	}
	if h.pointsMaxSeq != 40 {
		t.Fatalf("pointsMaxSeq before Close = %d, want 40", h.pointsMaxSeq)
	}
	h.Close()
	if h.pointsMaxSeq != 0 {
		t.Fatalf("pointsMaxSeq after Close = %d, want 0", h.pointsMaxSeq)
	}
}

func TestPrepareEffectsPooledArenaParityAndLifecycle(t *testing.T) {
	ns := Namespace{Kind: CollectionNamespace, Collection: 7}
	n := bulkPointChunkThreshold + 8
	effects := make([]Effect, n)
	var keyBytes uint64
	for i := range effects {
		k := []byte(fmt.Sprintf("w39-arena-key-%06d", i))
		keyBytes += uint64(len(k))
		effects[i] = Effect{Kind: PointEffect, Namespace: ns, Key: k}
	}

	wantBucket, wantArenaCap, ok := prebuiltArenaPoolBucket(keyBytes)
	if !ok {
		t.Fatalf("expected keyBytes=%d to hit prebuiltArenaPoolBucket", keyBytes)
	}
	wantSizes := [5]uint64{0, 0, uint64(wantArenaCap), uint64(unsafe.Sizeof([]byte{})), 0}
	gotSizes := PreparationAllocationSizes(1024, 64<<20, nil, nil, false, effects)
	if gotSizes != wantSizes {
		t.Fatalf("PreparationAllocationSizes = %v, want %v", gotSizes, wantSizes)
	}

	var admitted [5]uint64
	leaseClosed := 0
	admitFn := func(a, b, c, d, e uint64) (Lease, error) {
		admitted = [5]uint64{a, b, c, d, e}
		return testW39Lease(func() { leaseClosed++ }), nil
	}

	h, err := New(1024, 64<<20, admitFn)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer h.Close()

	// 1. Cancel / clearPending(true) path returns pooled arena and closes lease cleanly.
	pAbort, err := h.PrepareEffects(nil, nil, false, effects)
	if err != nil {
		t.Fatalf("PrepareEffects(abort): %v", err)
	}
	if admitted != wantSizes {
		t.Fatalf("admitted = %v, want %v (must match PreparationAllocationSizes)", admitted, wantSizes)
	}
	if h.pending.pooledArena == nil || h.pending.arenaBucket != int8(wantBucket) {
		t.Fatalf("expected pooledArena bucket=%d, got ptr=%v bucket=%d", wantBucket, h.pending.pooledArena, h.pending.arenaBucket)
	}
	pAbort.Cancel()
	if h.pending.pooledArena != nil || leaseClosed != 1 {
		t.Fatalf("after cancel: pooledArena=%v leaseClosed=%d", h.pending.pooledArena, leaseClosed)
	}

	// 2. Compact-arena bulk Install transfers pooledArena to bulkChunk and evictBulkPointsHead returns it.
	p1, err := h.PrepareEffects(nil, nil, false, effects)
	if err != nil {
		t.Fatalf("PrepareEffects(p1): %v", err)
	}
	if !h.Install(p1, 100) {
		t.Fatal("Install(p1) failed")
	}
	if h.pending.pooledArena != nil {
		t.Fatal("expected pending.pooledArena cleared after transfer to bulkChunk")
	}
	if h.bulkCount != 1 {
		t.Fatalf("bulkCount = %d, want 1", h.bulkCount)
	}
	ch := &h.bulkChunks[h.bulkHead]
	if !ch.compactArena || ch.pooledArena == nil || ch.arenaBucket != int8(wantBucket) {
		t.Fatalf("unexpected bulkChunk state: compact=%v pooled=%v bucket=%d", ch.compactArena, ch.pooledArena, ch.arenaBucket)
	}
	if !h.pointWrittenAfter(99, ns, string(effects[0].Key)) ||
		!h.pointWrittenAfter(99, ns, string(effects[n-1].Key)) ||
		h.pointWrittenAfter(100, ns, string(effects[0].Key)) {
		t.Fatal("bulk compactArena lookup parity mismatch")
	}
	h.evictBulkPointsHead()
	if h.bulkCount != 0 || leaseClosed != 2 {
		t.Fatalf("after evictBulkPointsHead: bulkCount=%d leaseClosed=%d", h.bulkCount, leaseClosed)
	}

	// 3. Single-record Evict() path returns pooledArena when pointsCount hits 0.
	p2, err := h.PrepareEffects(nil, nil, false, effects)
	if err != nil {
		t.Fatalf("PrepareEffects(p2): %v", err)
	}
	if !h.Install(p2, 200) {
		t.Fatal("Install(p2) failed")
	}
	for i := 0; i < n; i++ {
		h.Evict()
	}
	if h.bulkCount != 0 || leaseClosed != 3 {
		t.Fatalf("after per-record Evict: bulkCount=%d leaseClosed=%d", h.bulkCount, leaseClosed)
	}

	// 4. Close() path returns pooledArena cleanly for still-resident bulk chunks.
	p3, err := h.PrepareEffects(nil, nil, false, effects)
	if err != nil {
		t.Fatalf("PrepareEffects(p3): %v", err)
	}
	if !h.Install(p3, 300) {
		t.Fatal("Install(p3) failed")
	}
	h.Close()
	// 4 preparation leases + 1 History control lease allocated by New().
	if leaseClosed != 5 {
		t.Fatalf("after Close: leaseClosed=%d, want 5", leaseClosed)
	}

	// 5. Non-compact bulk fallback (!useCompactArena) must clear pending.pooledArena
	// without transferring or returning the backing slice to prebuiltArenaPools.
	hNC, err := New(1024, 64<<20, nil)
	if err != nil {
		t.Fatalf("New(hNC): %v", err)
	}
	defer hNC.Close()
	pNC, err := hNC.PrepareEffects(nil, nil, false, effects)
	if err != nil {
		t.Fatalf("PrepareEffects(pNC): %v", err)
	}
	if hNC.pending.pooledArena == nil {
		t.Fatal("expected pooledArena before non-compact Install")
	}
	// Force the non-compact else branch in Install (strings referencing arena enter j.records).
	hNC.pending.allPoints = false
	if !hNC.Install(pNC, 400) {
		t.Fatal("Install(pNC) failed")
	}
	if hNC.pending.pooledArena != nil {
		t.Fatal("expected pending.pooledArena cleared on non-compact Install")
	}
	if hNC.bulkCount != 1 {
		t.Fatalf("hNC bulkCount = %d, want 1", hNC.bulkCount)
	}
	ncCh := &hNC.bulkChunks[hNC.bulkHead]
	if ncCh.compactArena || ncCh.pooledArena != nil {
		t.Fatalf("non-compact chunk must not retain pooledArena: compact=%v pooled=%v", ncCh.compactArena, ncCh.pooledArena)
	}
	if !hNC.pointWrittenAfter(399, ns, string(effects[0].Key)) ||
		!hNC.pointWrittenAfter(399, ns, string(effects[n-1].Key)) {
		t.Fatal("non-compact bulk lookup failed")
	}
}

type testW39Lease func()

func (l testW39Lease) Close() {
	if l != nil {
		l()
	}
}
