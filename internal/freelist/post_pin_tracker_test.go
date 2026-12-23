package freelist

import (
	"math"
	"testing"
)

func TestIntervalCapability_BoundaryMatrix(t *testing.T) {
	// Single point pin at p = 50, oldestRecoverable = 50, no ray floor.
	cap, err := NewIntervalCapability(50, []uint64{50}, 0, false, false)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		b, r uint64
		want bool
	}{
		{"strictly_before_pin", 10, 49, true},
		{"r_equals_pin_blocked", 10, 50, false},
		{"spans_pin_blocked", 49, 51, false},
		{"b_equals_pin_blocked", 50, 55, false},
		{"b_equals_r_equals_pin_blocked", 50, 50, false},
		{"strictly_after_pin", 51, 60, true},
		{"single_commit_after_pin", 51, 51, true},
		{"b_zero_before_pin", 0, 49, true},
		{"b_zero_at_pin_blocked", 0, 50, false},
		{"b_zero_after_pin_blocked", 0, 60, false},
		{"degenerate_b_gt_r_blocked", 60, 55, false},
		{"zero_r_blocked", 51, 0, false},
	}
	for _, tc := range cases {
		if got := cap.PermitsInterval(tc.b, tc.r); got != tc.want {
			t.Errorf("%s: PermitsInterval(%d,%d)=%v, want %v", tc.name, tc.b, tc.r, got, tc.want)
		}
	}

	// Zero point pin conservatively blocks all reuse.
	zeroPin, err := NewIntervalCapability(50, []uint64{50, 0}, 0, false, false)
	if err != nil {
		t.Fatal(err)
	}
	if zeroPin.PermitsInterval(51, 60) || zeroPin.PermitsInterval(10, 20) {
		t.Fatalf("zero point pin must block all reuse")
	}

	// Ray bounds (historyFloor / in-flight acquire floor) block all r >= rayFloor even when p < b.
	rayCap, err := NewIntervalCapability(50, []uint64{50}, 70, false, false)
	if err != nil {
		t.Fatal(err)
	}
	if !rayCap.PermitsInterval(51, 69) {
		t.Fatalf("expected (51,69) permitted below rayFloor=70")
	}
	if rayCap.PermitsInterval(51, 70) || rayCap.PermitsInterval(71, 80) {
		t.Fatalf("expected r>=70 blocked by rayFloor=70")
	}

	// In-flight acquire floor acts as a ray bound (blocks r >= floor even when p < b).
	inFlightCap, err := NewIntervalCapability(10, []uint64{10}, 40, false, false)
	if err != nil {
		t.Fatal(err)
	}
	if !inFlightCap.PermitsInterval(11, 39) {
		t.Fatalf("expected (11,39) allowed below in-flight floor 40")
	}
	if inFlightCap.PermitsInterval(11, 40) || inFlightCap.PermitsInterval(41, 45) {
		t.Fatalf("expected r>=40 blocked by in-flight acquire floor 40")
	}

	// Explicit blockAll blocks everything.
	blockCap, err := NewIntervalCapability(100, []uint64{100}, 0, false, true)
	if err != nil {
		t.Fatal(err)
	}
	if blockCap.PermitsInterval(1, 2) || blockCap.PermitsInterval(200, 210) {
		t.Fatalf("blockAll must deny all intervals")
	}

	// Missing oldestRecoverable errors.
	if _, err := NewIntervalCapability(0, []uint64{10}, 0, false, false); err == nil {
		t.Fatalf("expected error for oldestRecoverable==0")
	}
}

func TestIntervalCapability_MultiPinAndOverflow(t *testing.T) {
	// 2 pins, 10 pins, 256 pins, and >256 pins.
	for _, count := range []int{2, 10, MaxIntervalPointPins} {
		pins := make([]uint64, 0, count)
		for i := 0; i < count; i++ {
			pins = append(pins, uint64(10*(i+1)))
		}
		cap, err := NewIntervalCapability(10, pins, 0, false, false)
		if err != nil {
			t.Fatalf("count=%d: %v", count, err)
		}
		if cap.fallbackWatermark {
			t.Fatalf("count=%d unexpectedly fell back to watermark", count)
		}
		// Strictly between pin 10 and pin 20.
		if !cap.PermitsInterval(11, 19) {
			t.Fatalf("count=%d expected (11,19) allowed", count)
		}
		// Touches pin 20.
		if cap.PermitsInterval(11, 20) || cap.PermitsInterval(20, 25) {
			t.Fatalf("count=%d expected intervals touching 20 blocked", count)
		}
		// Strictly after max pin.
		maxP := uint64(10 * count)
		if !cap.PermitsInterval(maxP+1, maxP+5) {
			t.Fatalf("count=%d expected (%d,%d) allowed", count, maxP+1, maxP+5)
		}
	}

	// 257 distinct pins must fall back to single watermark (min = 10).
	pins := make([]uint64, 0, MaxIntervalPointPins+1)
	for i := 0; i < MaxIntervalPointPins+1; i++ {
		pins = append(pins, uint64(10*(i+1)))
	}
	overCap, err := NewIntervalCapability(10, pins, 0, false, false)
	if err != nil {
		t.Fatal(err)
	}
	if !overCap.fallbackWatermark {
		t.Fatalf("expected fallbackWatermark for %d distinct pins", len(pins))
	}
	if overCap.PermitsInterval(11, 19) {
		t.Fatalf("overflowed cap must block post-pin (11,19)")
	}
	if !overCap.PermitsInterval(5, 9) {
		t.Fatalf("overflowed cap must still allow pre-watermark (5,9)")
	}

	// Explicit overflow flag may have omitted a lower active pin, so it must fail closed.
	flagOver, err := NewIntervalCapability(100, []uint64{80}, 0, true, false)
	if err != nil {
		t.Fatal(err)
	}
	if !flagOver.blockAll || flagOver.PermitsInterval(11, 19) || flagOver.PermitsInterval(0, 50) || flagOver.PermitsInterval(101, 105) {
		t.Fatalf("overflow=true must fail closed with blockAll")
	}
	if reuse := flagOver.ToReuseCapability(); reuse.permits(50) || reuse.permits(1) {
		t.Fatalf("overflow=true ToReuseCapability must block all reuse")
	}
}

func TestIntervalCapability_StalledSlot0AdvancingSlot1AndDataFloor(t *testing.T) {
	// Simulate stalled slotCommit[0]=10, advancing slotCommit[1]=500,
	// dataFloor=[10, 480, 490, 500], plus reader pin=250.
	pointPins := []uint64{10, 500, 10, 480, 490, 500, 250}
	cap, err := NewIntervalCapability(10, pointPins, 0, false, false)
	if err != nil {
		t.Fatal(err)
	}
	// Strictly between 10 and 250 -> safe.
	if !cap.PermitsInterval(11, 249) {
		t.Fatalf("expected (11,249) allowed between slot0 and reader pin")
	}
	// Crosses reader pin 250 -> blocked.
	if cap.PermitsInterval(240, 260) {
		t.Fatalf("expected (240,260) blocked by reader pin 250")
	}
	// Between 250 and dataFloor 480 -> safe.
	if !cap.PermitsInterval(251, 479) {
		t.Fatalf("expected (251,479) allowed between reader pin and dataFloor")
	}
	// Touches dataFloor 480 -> blocked.
	if cap.PermitsInterval(470, 480) {
		t.Fatalf("expected (470,480) blocked by dataFloor 480")
	}
	// Strictly after slotCommit[1]=500 -> safe.
	if !cap.PermitsInterval(501, 510) {
		t.Fatalf("expected (501,510) allowed after slotCommit[1]")
	}
}

func TestPostPinTracker_LazyActivationReallocResetAndDeactivation(t *testing.T) {
	// Default off: zero activation, zero tracking.
	off := NewPostPinTracker(PostPinTrackerOptions{})
	if off.UpdateActivation(1000, 10) || off.Active() {
		t.Fatalf("default-off tracker must stay inactive")
	}
	off.RecordAlloc(10, 50)
	if off.BornSeq(10) != 0 {
		t.Fatalf("inactive tracker must not track bornSeq")
	}

	tr := NewPostPinTracker(PostPinTrackerOptions{Enabled: true, LagThreshold: 64})
	if tr.UpdateActivation(73, 10) {
		t.Fatalf("lag 63 < 64 must remain inactive")
	}
	if !tr.UpdateActivation(74, 10) || !tr.Active() {
		t.Fatalf("lag 64 >= 64 must activate")
	}
	// Record alloc, then simulate re-allocation at a later commit.
	tr.RecordAlloc(100, 74)
	if got := tr.BornSeq(100); got != 74 {
		t.Fatalf("BornSeq(100)=%d, want 74", got)
	}
	tr.RecordAlloc(100, 120)
	if got := tr.BornSeq(100); got != 120 {
		t.Fatalf("after realloc BornSeq(100)=%d, want 120", got)
	}
	// Reset to unknown (0).
	tr.RecordAlloc(100, 0)
	if got := tr.BornSeq(100); got != 0 {
		t.Fatalf("after reset BornSeq(100)=%d, want 0", got)
	}
	// Underflow/no-pin deactivates the active ring while retaining bornChunks continuously.
	tr.RecordAlloc(100, 130)
	if tr.UpdateActivation(100, math.MaxUint64) || tr.Active() {
		t.Fatalf("expected deactivation when no pins remain")
	}
	if tr.Stats().RingLen != 0 {
		t.Fatalf("expected cleared ring after deactivation, got %+v", tr.Stats())
	}
	if tr.BornSeq(100) != 130 || tr.Stats().BornChunks == 0 {
		t.Fatalf("expected bornChunks retained across deactivation, got born=%d stats=%+v", tr.BornSeq(100), tr.Stats())
	}
	tr.Reset()
	if tr.Stats().BornChunks != 0 || tr.Stats().RingLen != 0 {
		t.Fatalf("expected cleared state after Reset(), got %+v", tr.Stats())
	}
}

func TestPostPinTracker_PruneRollbackAndSnapshotPageUnused(t *testing.T) {
	tr := NewPostPinTracker(PostPinTrackerOptions{Enabled: true, LagThreshold: 10})
	tr.UpdateActivation(100, 10) // lag 90 >= 10

	ledger := NewReservationLedger()
	g := MustNewFreelistGenerationV1(100, 64, nil, map[uint64]uint64{2: 5}) // pre-existing page 2 retired at 5 (b=0)
	txn := NewFreelistTxn(g, ledger)

	// Allocate post-pin pages 64 and 65 at commit 101, retire at 105.
	id1, err := txn.Allocate(0)
	if err != nil {
		t.Fatal(err)
	}
	tr.RecordAlloc(id1, 101)
	id2, err := txn.Allocate(0)
	if err != nil {
		t.Fatal(err)
	}
	tr.RecordAlloc(id2, 101)
	txn.Retire(id1, 105)
	tr.RecordRetire(id1, 105)
	txn.Retire(id2, 105)
	tr.RecordRetire(id2, 105)

	// Snapshot before candidate prune for rollback test (matching PrepareCOWCandidate / AbortCOWCandidateV1).
	snap := tr.Snapshot()
	rollbackTxn := txn
	staged, err := rollbackTxn.cloneForPrivateAllocatorPrepare()
	if err != nil {
		t.Fatal(err)
	}
	cap, err := NewIntervalCapability(10, []uint64{10}, 0, false, false)
	if err != nil {
		t.Fatal(err)
	}
	promoted := tr.PruneTxnWithIntervalCapability(staged, cap)
	if promoted != 2 {
		t.Fatalf("promoted=%d, want 2", promoted)
	}
	if !staged.rootAllocatable(id1) || !staged.rootAllocatable(id2) {
		t.Fatalf("expected post-pin pages %d and %d to be free", id1, id2)
	}
	// Pre-existing page 2 (b=0, r=5 < 10) must also be freed via watermark.
	if !staged.rootAllocatable(2) {
		t.Fatalf("expected pre-existing page 2 (r=5 < 10) to be freed")
	}

	// Simulate AbortCOWCandidateV1 rollback: discard staged txn and restore tracker snapshot.
	txn = rollbackTxn
	tr.Restore(snap)
	if tr.Stats().RingLen != 2 || tr.BornSeq(id1) != 101 {
		t.Fatalf("rollback failed: stats=%+v born(%d)=%d", tr.Stats(), id1, tr.BornSeq(id1))
	}
	if txn.rootAllocatable(id1) || txn.rootAllocatable(id2) {
		t.Fatalf("rollback must restore retired state")
	}

	// Verify SnapshotPageUnusedV1 remains conservative while retired at r=105 > pin 10.
	postGen := &FreelistGenerationV1{generationID: 106, commitSeq: 106, highWater: txn.highWater, root: txn.root}
	unused, err := postGen.SnapshotPageUnusedV1(id1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if unused {
		t.Fatalf("retired page at r=105 must remain conservatively non-unused for snapshot pin 10")
	}

	// Verify ReservationLedger prevents reusing a reserved freed page.
	promoted = tr.PruneTxnWithIntervalCapability(txn, cap)
	if promoted != 2 {
		t.Fatalf("re-prune promoted=%d, want 2", promoted)
	}
	cid := candidateIDFromString("reserve-id1")
	if err := ledger.reserve(cid, []uint64{id1}); err != nil {
		t.Fatal(err)
	}
	nextID, err := txn.Allocate(0)
	if err != nil {
		t.Fatal(err)
	}
	if nextID == id1 {
		t.Fatalf("allocator reused ledger-reserved page %d", id1)
	}
	if nextID != id2 {
		t.Fatalf("expected allocator to reuse unreserved post-pin page %d, got %d", id2, nextID)
	}
	if err := ledger.Abandon(cid); err != nil {
		t.Fatal(err)
	}
}

func TestPostPinTracker_ClearedBirthBlocksIntervalReuse(t *testing.T) {
	tr := NewPostPinTracker(PostPinTrackerOptions{Enabled: true, LagThreshold: 10})
	tr.UpdateActivation(100, 10)

	g := MustNewFreelistGenerationV1(100, 64, nil, nil)
	txn := NewFreelistTxn(g, NewReservationLedger())

	id1, err := txn.Allocate(0)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := txn.Allocate(0)
	if err != nil {
		t.Fatal(err)
	}
	tr.RecordAlloc(id1, 101)
	tr.RecordAlloc(id2, 101)
	txn.Retire(id1, 105)
	txn.Retire(id2, 105)
	tr.RecordRetire(id1, 105)
	tr.RecordRetire(id2, 105)

	// Clear births after enqueue via both ResetBorn and RecordAlloc(id, 0).
	tr.ResetBorn(id1)
	tr.RecordAlloc(id2, 0)

	cap, err := NewIntervalCapability(10, []uint64{10}, 0, false, false)
	if err != nil {
		t.Fatal(err)
	}
	if promoted := tr.PruneTxnWithIntervalCapability(txn, cap); promoted != 0 {
		t.Fatalf("expected 0 promoted after birth cleared, got %d", promoted)
	}
	if txn.rootAllocatable(id1) || txn.rootAllocatable(id2) {
		t.Fatalf("pages with cleared birth must remain retired under post-pin pruning")
	}
	if st := tr.Stats(); st.StaleDropped != 2 || st.RingLen != 0 {
		t.Fatalf("expected 2 stale entries dropped and empty ring, got %+v", st)
	}
}

func TestPostPinTracker_BloatComparison(t *testing.T) {
	const (
		pinnedCommit = uint64(10)
		numCommits   = 500
		pagesPerTx   = 16
	)
	run := func(useOptionC bool) (highWater uint64, reused uint64) {
		g := MustNewFreelistGenerationV1(pinnedCommit, 64, nil, nil)
		ledger := NewReservationLedger()
		tr := NewPostPinTracker(PostPinTrackerOptions{Enabled: useOptionC, LagThreshold: 16})
		for step := uint64(1); step <= numCommits; step++ {
			seq := pinnedCommit + step
			tr.UpdateActivation(seq, pinnedCommit)
			txn := NewFreelistTxn(g, ledger)
			cap, err := NewIntervalCapability(pinnedCommit, []uint64{pinnedCommit}, 0, false, false)
			if err != nil {
				t.Fatal(err)
			}
			if useOptionC {
				tr.PruneTxnWithIntervalCapability(txn, cap)
			} else {
				txn.PruneWithCapability(cap.ToReuseCapability())
			}
			ids := make([]uint64, pagesPerTx)
			for i := 0; i < pagesPerTx; i++ {
				id, err := txn.Allocate(0)
				if err != nil {
					t.Fatal(err)
				}
				tr.RecordAlloc(id, seq)
				ids[i] = id
			}
			reused += txn.Stats().ReuseAllocations
			for _, id := range ids {
				txn.Retire(id, seq)
				tr.RecordRetire(id, seq)
			}
			g = &FreelistGenerationV1{generationID: seq, commitSeq: seq, parentGenerationID: g.generationID, parentCommitSeq: g.commitSeq, highWater: txn.highWater, root: txn.root}
		}
		return g.HighWater(), reused
	}
	baseHW, baseReused := run(false)
	optCHW, optCReused := run(true)
	t.Logf("bloat comparison (1 pin @ %d, %d commits x %d pages): baseline HW=%d reused=%d | optionC HW=%d reused=%d",
		pinnedCommit, numCommits, pagesPerTx, baseHW, baseReused, optCHW, optCReused)
	if optCHW >= baseHW/4 {
		t.Fatalf("expected Option C high-water (%d) much lower than baseline (%d)", optCHW, baseHW)
	}
	if optCReused == 0 {
		t.Fatalf("expected Option C to reuse post-pin pages")
	}
}

func BenchmarkPostPinTracker_Bloat(b *testing.B) {
	const (
		pinnedCommit = uint64(10)
		numCommits   = 500
		pagesPerTx   = 16
	)
	for _, tc := range []struct {
		name       string
		useOptionC bool
	}{
		{name: "baseline", useOptionC: false},
		{name: "optionC", useOptionC: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var lastHW, lastReused uint64
			for iter := 0; iter < b.N; iter++ {
				g := MustNewFreelistGenerationV1(pinnedCommit, 64, nil, nil)
				ledger := NewReservationLedger()
				tr := NewPostPinTracker(PostPinTrackerOptions{Enabled: tc.useOptionC, LagThreshold: 16})
				var reused uint64
				for step := uint64(1); step <= numCommits; step++ {
					seq := pinnedCommit + step
					tr.UpdateActivation(seq, pinnedCommit)
					txn := NewFreelistTxn(g, ledger)
					cap, err := NewIntervalCapability(pinnedCommit, []uint64{pinnedCommit}, 0, false, false)
					if err != nil {
						b.Fatal(err)
					}
					if tc.useOptionC {
						tr.PruneTxnWithIntervalCapability(txn, cap)
					} else {
						txn.PruneWithCapability(cap.ToReuseCapability())
					}
					ids := make([]uint64, pagesPerTx)
					for i := 0; i < pagesPerTx; i++ {
						id, err := txn.Allocate(0)
						if err != nil {
							b.Fatal(err)
						}
						tr.RecordAlloc(id, seq)
						ids[i] = id
					}
					reused += txn.Stats().ReuseAllocations
					for _, id := range ids {
						txn.Retire(id, seq)
						tr.RecordRetire(id, seq)
					}
					g = &FreelistGenerationV1{generationID: seq, commitSeq: seq, parentGenerationID: g.generationID, parentCommitSeq: g.commitSeq, highWater: txn.highWater, root: txn.root}
				}
				lastHW = g.HighWater()
				lastReused = reused
			}
			b.ReportMetric(float64(lastHW), "high-water")
			b.ReportMetric(float64(lastReused), "reuse-alloc-pages")
		})
	}
}

func TestPostPinTracker_RingOverflowFallsBackToDirtyChunkQueue(t *testing.T) {
	const (
		pinnedCommit = uint64(10)
		numPages     = 70000 // > DefaultPostPinRetiredRingCap (65,536)
	)
	retired := make(map[uint64]uint64, numPages)
	for i := uint64(0); i < numPages; i++ {
		retired[2+i] = pinnedCommit + 10
	}
	g := MustNewFreelistGenerationV1(pinnedCommit+20, numPages+16, nil, retired)
	tr := NewPostPinTracker(PostPinTrackerOptions{
		Enabled:        true,
		LagThreshold:   1,
		RetiredRingCap: DefaultPostPinRetiredRingCap,
		MaxScan:        4096,
		MaxPromote:     1024,
	})
	tr.UpdateActivation(pinnedCommit+20, pinnedCommit)
	for i := uint64(0); i < numPages; i++ {
		id := 2 + i
		tr.RecordAlloc(id, pinnedCommit+5)
		tr.RecordRetire(id, pinnedCommit+10)
	}
	if st := tr.Stats(); st.RingDropped == 0 {
		t.Fatalf("expected RingDropped > 0 for %d-page burst with cap %d, got %+v", numPages, DefaultPostPinRetiredRingCap, st)
	}

	cap, err := NewIntervalCapability(pinnedCommit, []uint64{pinnedCommit, pinnedCommit + 20}, 0, false, false)
	if err != nil {
		t.Fatal(err)
	}
	txn := NewFreelistTxn(g, NewReservationLedger())
	var totalPromoted uint64
	for iter := 0; iter < 512; iter++ {
		promoted := tr.PruneTxnWithIntervalCapability(txn, cap)
		totalPromoted += promoted
		if totalPromoted == numPages {
			break
		}
		if promoted == 0 {
			break
		}
	}
	if totalPromoted != numPages {
		t.Fatalf("expected all %d post-pin retired pages promoted despite ring overflow, got %d (stats=%+v)", numPages, totalPromoted, tr.Stats())
	}
}
