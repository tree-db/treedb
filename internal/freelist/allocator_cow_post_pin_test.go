package freelist

import (
	"path/filepath"
	"testing"

	"treedb.dev/internal/pager"
)

func openTestCOWAllocator(t *testing.T, initialPages uint64) (*Allocator, *pager.Pager) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "index.db")
	p, err := pager.Open(path, 64*4096)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })
	if err := p.Truncate(initialPages); err != nil {
		t.Fatalf("pager.Truncate(%d): %v", initialPages, err)
	}
	a := New(p, 0)
	gen := MustNewFreelistGenerationV1(100, initialPages, nil, nil)
	if err := a.EnableCOWV1(gen, NewReservationLedger()); err != nil {
		t.Fatalf("EnableCOWV1: %v", err)
	}
	return a, p
}

func TestAllocatorCOWPostPinTracker_LifecycleRollbackAndRayFloor(t *testing.T) {
	a, p := openTestCOWAllocator(t, 8)
	a.ConfigurePostPinTracker(PostPinTrackerOptions{
		Enabled:        true,
		LagThreshold:   10,
		RetiredRingCap: 1024,
	})

	// Lag below threshold stays inactive.
	capLowLag, err := NewIntervalCapability(100, []uint64{95, 100}, 0, false, false)
	if err != nil {
		t.Fatalf("NewIntervalCapability: %v", err)
	}
	if _, err := a.PrepareCOWCandidateRetiringWithIntervalLimitsV1(2, 101, CandidateIDV1{1}, capLowLag, nil, 1, NewCandidatePageSinkV1(), nil); err != nil {
		t.Fatalf("prepare low lag: %v", err)
	}
	if a.PostPinTrackerStats().Active {
		t.Fatal("expected tracker inactive when lag < threshold")
	}
	a.mu.Lock()
	prep := a.cow.prepared
	a.mu.Unlock()
	if err := a.AbortCOWCandidateV1(prep); err != nil {
		t.Fatalf("abort low lag: %v", err)
	}

	// Lag >= threshold activates tracker on prepare; abort restores inactive state.
	capLag, err := NewIntervalCapability(100, []uint64{50, 100}, 0, false, false)
	if err != nil {
		t.Fatalf("NewIntervalCapability lag: %v", err)
	}
	prep2, err := a.PrepareCOWCandidateRetiringWithIntervalLimitsV1(2, 120, CandidateIDV1{2}, capLag, nil, 1, NewCandidatePageSinkV1(), nil)
	if err != nil {
		t.Fatalf("prepare lag: %v", err)
	}
	if !a.PostPinTrackerStats().Active {
		t.Fatal("expected tracker active when lag >= threshold")
	}
	if err := a.AbortCOWCandidateV1(prep2); err != nil {
		t.Fatalf("abort lag: %v", err)
	}
	if a.PostPinTrackerStats().Active {
		t.Fatal("expected AbortCOWCandidateV1 to restore inactive tracker state")
	}

	// Prepare + publish with lag activates tracker; subsequent alloc/retire are tracked.
	prep3, err := a.PrepareCOWCandidateRetiringWithIntervalLimitsV1(2, 120, CandidateIDV1{3}, capLag, nil, 0, NewCandidatePageSinkV1(), nil)
	if err != nil {
		t.Fatalf("prepare publish lag: %v", err)
	}
	materializeAllocatorCOWCandidateForTest(t, p, prep3)
	if err := a.ActivateCOWCandidateV1(prep3); err != nil {
		t.Fatalf("activate prep3: %v", err)
	}
	if err := a.PublishActivatedCOWPrefixWithIntervalV1([]*PreparedCOWCandidateV1{prep3}, capLag); err != nil {
		t.Fatalf("publish prep3: %v", err)
	}
	if !a.PostPinTrackerStats().Active {
		t.Fatal("expected tracker active after publish with lag >= threshold")
	}

	// Allocate two pages at generation CommitSeq=120 -> bornSeq=121.
	postID, err := a.Alloc(0)
	if err != nil {
		t.Fatalf("Alloc: %v", err)
	}
	appendID, err := a.AllocAppend()
	if err != nil {
		t.Fatalf("AllocAppend: %v", err)
	}
	if err := a.RetireCOWV1([]uint64{postID, appendID}, 125); err != nil {
		t.Fatalf("RetireCOWV1: %v", err)
	}
	if got := a.PostPinTrackerStats().RingLen; got != 2 {
		t.Fatalf("RingLen=%d, want 2", got)
	}

	// With rayFloor=125 (<= lastReachable=125), pages MUST remain blocked.
	capRayBlock, err := NewIntervalCapability(130, []uint64{50, 130}, 125, false, false)
	if err != nil {
		t.Fatalf("NewIntervalCapability rayBlock: %v", err)
	}
	prepRay, err := a.PrepareCOWCandidateRetiringWithIntervalLimitsV1(3, 131, CandidateIDV1{4}, capRayBlock, nil, 0, NewCandidatePageSinkV1(), nil)
	if err != nil {
		t.Fatalf("prepare rayBlock: %v", err)
	}
	if got := prepRay.Candidate().Generation().FreeCount(); got != 0 {
		t.Fatalf("rayFloor=125 freed %d pages with last=125, want 0", got)
	}
	if err := a.AbortCOWCandidateV1(prepRay); err != nil {
		t.Fatalf("abort rayBlock: %v", err)
	}

	// Once rayFloor clears (or > 125), with point pins [50, 130] bracketing [121, 125],
	// BOTH post-pin retired pages are promoted to free even while pin at 50 is held!
	capPromote, err := NewIntervalCapability(130, []uint64{50, 130}, 130, false, false)
	if err != nil {
		t.Fatalf("NewIntervalCapability promote: %v", err)
	}
	prepPromote, err := a.PrepareCOWCandidateRetiringWithIntervalLimitsV1(3, 131, CandidateIDV1{5}, capPromote, nil, 0, NewCandidatePageSinkV1(), nil)
	if err != nil {
		t.Fatalf("prepare promote: %v", err)
	}
	if got := prepPromote.Candidate().Generation().FreeCount(); got != 2 {
		t.Fatalf("promote FreeCount=%d, want 2 (postID=%d appendID=%d)", got, postID, appendID)
	}
	if st := a.PostPinTrackerStats(); st.Promoted != 2 || st.RingLen != 0 {
		t.Fatalf("unexpected stats after promote: %+v", st)
	}
	// Abort restores ring entries so they are not lost if publication fails.
	if err := a.AbortCOWCandidateV1(prepPromote); err != nil {
		t.Fatalf("abort promote: %v", err)
	}
	if st := a.PostPinTrackerStats(); st.RingLen != 2 {
		t.Fatalf("RingLen after abort=%d, want 2", st.RingLen)
	}

	// Reset discards ephemeral state cleanly (reopen semantics).
	a.ResetPostPinTracker()
	if st := a.PostPinTrackerStats(); st.Active || st.RingLen != 0 || st.BornChunks != 0 {
		t.Fatalf("unexpected stats after ResetPostPinTracker: %+v", st)
	}
}

func TestAllocatorCOWPostPinTracker_BoundedRollbackAndSingleWatermarkRingOnly(t *testing.T) {
	a, _ := openTestCOWAllocator(t, 16)
	a.ConfigurePostPinTracker(PostPinTrackerOptions{
		Enabled:        true,
		LagThreshold:   1,
		RetiredRingCap: 4096,
	})
	a.mu.Lock()
	a.cow.postPin.UpdateActivation(200, 100)
	// Record an active birth and retired entry, then verify single-watermark
	// prepare uses zero-alloc ring truncation on rollback.
	a.cow.postPin.RecordAlloc(2, 150)
	a.cow.postPin.RecordRetire(2, 155)
	a.mu.Unlock()

	singleCap, err := NewReuseCapability(180, 100, 0)
	if err != nil {
		t.Fatal(err)
	}
	a.mu.Lock()
	a.cow.postPin.RecordAlloc(3, 150)
	a.mu.Unlock()
	prepSingle, err := a.PrepareCOWCandidateRetiringWithLimitsV1(2, 201, CandidateIDV1{11}, singleCap, []COWRetirementV1{{PageIDs: []uint64{3}, LastReachableCommitSeq: 160}}, 0, NewCandidatePageSinkV1(), nil)
	if err != nil {
		t.Fatalf("prepare single: %v", err)
	}
	if !prepSingle.rollbackPostPinUndo.active || prepSingle.rollbackPostPin != nil {
		t.Fatalf("expected O(delta) undo rollback on single-watermark prepare, got undoActive=%v snap=%v", prepSingle.rollbackPostPinUndo.active, prepSingle.rollbackPostPin)
	}
	if st := a.PostPinTrackerStats(); st.RingLen != 2 {
		t.Fatalf("RingLen after single prepare=%d, want 2", st.RingLen)
	}
	if err := a.AbortCOWCandidateV1(prepSingle); err != nil {
		t.Fatalf("abort single: %v", err)
	}
	if st := a.PostPinTrackerStats(); !st.Active || st.RingLen != 1 {
		t.Fatalf("expected active tracker with RingLen=1 after O(delta) rollback, got %+v", st)
	}

	// Exceeding the old snapshot budget must NOT deep-copy or call Reset() on
	// abort even when limits is nil (ordinary durable-root prepares); O(delta)
	// undo preserves Active and all retained birth chunks across aborts.
	for _, tc := range []struct {
		name   string
		limits *COWPrepareLimitsV1
		cid    CandidateIDV1
		seq    uint64
	}{
		{name: "nil_limits", limits: nil, cid: CandidateIDV1{12}, seq: 202},
		{name: "non_nil_limits", limits: &COWPrepareLimitsV1{
			MaxHighWater:                ^uint64(0),
			MaxRetiredPages:             ^uint64(0),
			MaxAllocatedPages:           ^uint64(0),
			MaxAbandonedAppendExtents:   ^uint64(0),
			MaxChangedChunks:            ^uint64(0),
			MaxReplacedMetadataPages:    ^uint64(0),
			MaxBaseReservationExtents:   ^uint64(0),
			MaxBaseMetadataPages:        ^uint64(0),
			MaxLedgerOwners:             ^uint64(0),
			MaxLedgerCandidates:         ^uint64(0),
			MaxLedgerBurnedTailRanges:   ^uint64(0),
			MaxLedgerHighestReservedEnd: ^uint64(0),
			MaxRetirementPages:          ^uint64(0),
			MaxAuxiliaryPages:           ^uint64(0),
		}, cid: CandidateIDV1{13}, seq: 203},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a.mu.Lock()
			a.cow.postPin.UpdateActivation(200, 100)
			for i := 0; i <= maxPostPinLimitedSnapshotChunks; i++ {
				pageID := uint64(i)*freelistChunkSize + 2
				a.cow.postPin.RecordAlloc(pageID, 150)
			}
			beforeChunks := a.cow.postPin.Stats().BornChunks
			a.mu.Unlock()
			intervalCap, err := NewIntervalCapability(180, []uint64{100, 180}, 0, false, false)
			if err != nil {
				t.Fatal(err)
			}
			prepLim, err := a.PrepareCOWCandidateRetiringWithIntervalLimitsV1(2, tc.seq, tc.cid, intervalCap, nil, 0, NewCandidatePageSinkV1(), tc.limits)
			if err != nil {
				t.Fatalf("prepare %s: %v", tc.name, err)
			}
			if !prepLim.rollbackPostPinUndo.active || prepLim.rollbackPostPin != nil {
				t.Fatalf("expected O(delta) undo rollback for %s, got undoActive=%v snap=%v", tc.name, prepLim.rollbackPostPinUndo.active, prepLim.rollbackPostPin)
			}
			if err := a.AbortCOWCandidateV1(prepLim); err != nil {
				t.Fatalf("abort %s: %v", tc.name, err)
			}
			if st := a.PostPinTrackerStats(); !st.Active || st.BornChunks != beforeChunks || st.RingLen != 1 {
				t.Fatalf("expected O(delta) rollback preserving %d born chunks and RingLen=1 after %s abort, got %+v", beforeChunks, tc.name, st)
			}
		})
	}
}

func TestPostPinTracker_BoundedScanAndRotatingCursor(t *testing.T) {
	// Ring has 2 blocked prefix entries (born=50, last=60; blocked by pin=55),
	// followed by 2 promotable entries (born=70, last=75; strictly between 55 and 100).
	// With MaxScan=2 and MaxPromote=1, call 1 scans only the blocked prefix (0 promoted),
	// call 2 resumes from the rotating cursor and promotes 1, and call 3 promotes the other.
	g := MustNewFreelistGenerationV1(100, 16, nil, map[uint64]uint64{
		2: 60,
		3: 60,
		4: 75,
		5: 75,
	})
	p := NewPostPinTracker(PostPinTrackerOptions{
		Enabled:        true,
		LagThreshold:   1,
		RetiredRingCap: 16,
		MaxScan:        2,
		MaxPromote:     1,
	})
	p.UpdateActivation(100, 55)
	for _, item := range []struct {
		id, born, last uint64
	}{
		{2, 50, 60},
		{3, 50, 60},
		{4, 70, 75},
		{5, 70, 75},
	} {
		p.RecordAlloc(item.id, item.born)
		p.RecordRetire(item.id, item.last)
	}

	cap, err := NewIntervalCapability(100, []uint64{55, 100}, 0, false, false)
	if err != nil {
		t.Fatal(err)
	}
	txn := NewFreelistTxn(g, NewReservationLedger())

	if got := p.PruneTxnWithIntervalCapability(txn, cap); got != 0 {
		t.Fatalf("call 1 promoted=%d, want 0 (blocked prefix)", got)
	}
	if got := p.PruneTxnWithIntervalCapability(txn, cap); got != 1 {
		t.Fatalf("call 2 promoted=%d, want 1 (rotating cursor reached promotable suffix capped by MaxPromote=1)", got)
	}
	if got := p.PruneTxnWithIntervalCapability(txn, cap); got != 1 {
		t.Fatalf("call 3 promoted=%d, want 1 (remaining promotable entry)", got)
	}
	if st := p.Stats(); st.Promoted != 2 || st.RingLen != 2 {
		t.Fatalf("unexpected stats after bounded rotating sweeps: %+v", st)
	}
}

func TestPostPinTracker_PrePinAllocatedPagesRetainBirthAcrossLagCatchup(t *testing.T) {
	a, p := openTestCOWAllocator(t, 16)
	a.ConfigurePostPinTracker(PostPinTrackerOptions{
		Enabled:        true,
		LagThreshold:   16,
		RetiredRingCap: 4096,
	})

	// 1. Allocate pages while unpinned (lag == 0); births must be retained continuously.
	preID1, err := a.Alloc(0)
	if err != nil {
		t.Fatalf("pre Alloc 1: %v", err)
	}
	preID2, err := a.AllocAppend()
	if err != nil {
		t.Fatalf("pre AllocAppend 2: %v", err)
	}
	a.mu.Lock()
	preBorn1 := a.cow.postPin.BornSeq(preID1)
	preBorn2 := a.cow.postPin.BornSeq(preID2)
	a.mu.Unlock()
	if preBorn1 == 0 || preBorn2 == 0 {
		t.Fatalf("expected non-zero bornSeq for pages allocated while unpinned (lag==0), got (%d,%d)", preBorn1, preBorn2)
	}

	// 2. Verify unpinned prepare does NOT deep-copy bornChunks via Snapshot().
	capNoLag, err := NewIntervalCapability(100, []uint64{100}, 0, false, false)
	if err != nil {
		t.Fatal(err)
	}
	prepUnpinned, err := a.PrepareCOWCandidateRetiringWithIntervalLimitsV1(2, 105, CandidateIDV1{20}, capNoLag, nil, 0, NewCandidatePageSinkV1(), nil)
	if err != nil {
		t.Fatalf("prepare unpinned: %v", err)
	}
	if prepUnpinned.rollbackPostPin != nil {
		t.Fatalf("expected zero full-map postPin Snapshot() on unpinned prepare, got %+v", prepUnpinned.rollbackPostPin)
	}
	if err := a.AbortCOWCandidateV1(prepUnpinned); err != nil {
		t.Fatalf("abort unpinned: %v", err)
	}
	a.mu.Lock()
	if a.cow.postPin.undo != nil {
		a.mu.Unlock()
		t.Fatal("expected postPin.undo detached (nil) after AbortCOWCandidateV1")
	}
	a.mu.Unlock()

	// 3. Activate via lag >= threshold, then clear lag (lag == 0): pre-pin bornSeq MUST survive.
	a.mu.Lock()
	if !a.cow.postPin.UpdateActivation(200, 100) {
		a.mu.Unlock()
		t.Fatal("expected activation at lag=100")
	}
	if a.cow.postPin.UpdateActivation(200, 199) {
		a.mu.Unlock()
		t.Fatal("expected deactivation at lag=1")
	}
	afterCatchup1 := a.cow.postPin.BornSeq(preID1)
	afterCatchup2 := a.cow.postPin.BornSeq(preID2)
	a.mu.Unlock()
	if afterCatchup1 != preBorn1 || afterCatchup2 != preBorn2 {
		t.Fatalf("bornSeq wiped on lag catch-up: before=(%d,%d) after=(%d,%d)", preBorn1, preBorn2, afterCatchup1, afterCatchup2)
	}

	// 4. Acquire a long-lived snapshot pin at commit 200 and overwrite pages across 500 commits;
	// verify post-pin allocated pages are reclaimed while pre-pin pages remain protected.
	const pinnedCommit = uint64(200)
	const numCommits = 500
	genID := uint64(2)
	live := []uint64{preID1, preID2}
	var lastHW uint64
	var totalPromoted uint64
	for step := uint64(1); step <= numCommits; step++ {
		seq := pinnedCommit + step
		capPin, err := NewIntervalCapability(pinnedCommit, []uint64{pinnedCommit, seq}, 0, false, false)
		if err != nil {
			t.Fatal(err)
		}
		var newIDs []uint64
		for i := 0; i < 4; i++ {
			id, err := a.Alloc(0)
			if err != nil {
				t.Fatalf("step %d Alloc %d: %v", step, i, err)
			}
			newIDs = append(newIDs, id)
		}
		var retires []COWRetirementV1
		if step > 1 {
			retires = []COWRetirementV1{{PageIDs: live, LastReachableCommitSeq: seq - 1}}
		} else {
			retires = []COWRetirementV1{{PageIDs: []uint64{preID1, preID2}, LastReachableCommitSeq: seq - 1}}
		}
		live = newIDs
		genID++
		prep, err := a.PrepareCOWCandidateRetiringWithIntervalLimitsV1(genID, seq, CandidateIDV1{byte(step), byte(step >> 8)}, capPin, retires, 0, NewCandidatePageSinkV1(), nil)
		if err != nil {
			t.Fatalf("step %d prepare: %v", step, err)
		}
		if prep.rollbackPostPin != nil {
			t.Fatalf("step %d unexpectedly took full-map postPin Snapshot()", step)
		}
		materializeAllocatorCOWCandidateForTest(t, p, prep)
		if err := a.ActivateCOWCandidateV1(prep); err != nil {
			t.Fatalf("step %d activate: %v", step, err)
		}
		if err := a.PublishActivatedCOWPrefixWithIntervalV1([]*PreparedCOWCandidateV1{prep}, capPin); err != nil {
			t.Fatalf("step %d publish: %v", step, err)
		}
		a.mu.Lock()
		if a.cow.postPin.undo != nil {
			a.mu.Unlock()
			t.Fatalf("step %d: expected postPin.undo detached (nil) after ActivateCOWCandidateV1", step)
		}
		a.mu.Unlock()
		lastHW = prep.Candidate().Generation().HighWater()
		totalPromoted = a.PostPinTrackerStats().Promoted
	}
	if totalPromoted == 0 {
		t.Fatalf("expected post-pin pages reclaimed across 500 commits, got promoted=0 highWater=%d", lastHW)
	}
	if lastHW >= 500 {
		t.Fatalf("expected bounded highWater with post-pin reuse across 500x4 overwrites, got %d", lastHW)
	}
}
