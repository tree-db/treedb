package freelist

import (
	"errors"
	"path/filepath"
	"testing"

	"treedb.dev/internal/pager"
)

func openEphemeralTestCOWAllocator(t *testing.T, base *FreelistGenerationV1) (*Allocator, *pager.Pager, *ReservationLedger) {
	t.Helper()
	p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 64*4096)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })
	if err := p.Truncate(base.HighWater()); err != nil {
		t.Fatalf("pager.Truncate: %v", err)
	}
	ledger := NewReservationLedger()
	a := New(p, 0)
	if err := a.EnableCOWV1(base, ledger); err != nil {
		t.Fatalf("EnableCOWV1: %v", err)
	}
	return a, p, ledger
}

func TestEphemeralCOW_NetAllocatedDeduplicatesAndRemovesRefreed(t *testing.T) {
	base := MustNewFreelistGenerationV1(100, 10, []uint64{4, 5}, nil)
	a, _, _ := openEphemeralTestCOWAllocator(t, base)
	a.ConfigurePostPinTracker(PostPinTrackerOptions{Enabled: true, LagThreshold: 1})

	// Commit 101: activate PostPinTracker (lag 101 - 100 >= 1).
	cap101, err := NewIntervalCapability(100, []uint64{100}, 100, false, false)
	if err != nil {
		t.Fatal(err)
	}
	eph101, hw101, err := a.PrepareEphemeralCOWCommitWithIntervalLimitsV1(101, cap101, nil, nil)
	if err != nil || hw101 != 10 {
		t.Fatalf("PrepareEphemeralCOWCommit 101: hw=%d err=%v", hw101, err)
	}
	if err := a.ApplyEphemeralCOWCommitV1(eph101); err != nil {
		t.Fatalf("ApplyEphemeralCOWCommit 101: %v", err)
	}

	// Verify currentPostPinAllocSeqLocked advanced past base.CommitSeq (100 -> 102).
	a.mu.Lock()
	nextAllocSeq := a.currentPostPinAllocSeqLocked()
	a.mu.Unlock()
	if nextAllocSeq != 102 {
		t.Fatalf("currentPostPinAllocSeqLocked=%d want 102", nextAllocSeq)
	}

	// Commit 102: append transient page P (10 >= base.highWater), recorded with bornSeq=102.
	p1, err := a.AllocAppend()
	if err != nil {
		t.Fatalf("AllocAppend: %v", err)
	}
	if p1 != 10 {
		t.Fatalf("p1=%d want 10", p1)
	}
	if a.cow.txn.allocatedKindForPage(p1) != ReservationAppendedData {
		t.Fatalf("expected p1 to be ReservationAppendedData")
	}

	// Also allocate a reused page (< base.highWater) in commit 102.
	pReused, err := a.Alloc(0)
	if err != nil {
		t.Fatalf("Alloc reused: %v", err)
	}
	if pReused >= base.HighWater() {
		t.Fatalf("expected reused page < %d, got %d", base.HighWater(), pReused)
	}

	cap102, err := NewIntervalCapability(100, []uint64{100}, 101, false, false)
	if err != nil {
		t.Fatal(err)
	}
	eph102, _, err := a.PrepareEphemeralCOWCommitWithIntervalLimitsV1(102, cap102, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.ApplyEphemeralCOWCommitV1(eph102); err != nil {
		t.Fatal(err)
	}

	// Commit 103: retire p1 (lastReachable=102, born=102).
	cap103, err := NewIntervalCapability(100, []uint64{100}, 102, false, false)
	if err != nil {
		t.Fatal(err)
	}
	eph103, _, err := a.PrepareEphemeralCOWCommitWithIntervalLimitsV1(103, cap103, []COWRetirementV1{
		{PageIDs: []uint64{p1}, LastReachableCommitSeq: 102},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.ApplyEphemeralCOWCommitV1(eph103); err != nil {
		t.Fatal(err)
	}

	// Commit 104: rayFloor=103 promotes p1 (born=102, last=102) to Free and removes it from t.allocated!
	cap104, err := NewIntervalCapability(100, []uint64{100}, 103, false, false)
	if err != nil {
		t.Fatal(err)
	}
	eph104, _, err := a.PrepareEphemeralCOWCommitWithIntervalLimitsV1(104, cap104, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.ApplyEphemeralCOWCommitV1(eph104); err != nil {
		t.Fatal(err)
	}

	// Verify p1 is Free AND NOT in t.allocated!
	if a.cow.txn.hasAllocated(p1) {
		t.Fatalf("re-freed transient page %d must be removed from t.allocated", p1)
	}
	if !a.cow.txn.rootAllocatable(p1) {
		t.Fatalf("expected transient page %d to be Free in t.root", p1)
	}

	// Verify alternating AllocAppend + Alloc + Prune kept allocatedIndex clean (O(1), no dirty rebuilds).
	if a.cow.txn.allocatedIndexDirty {
		t.Fatalf("expected allocatedIndexDirty=false after alternating append/reuse/prune")
	}

	// Verify Prepare-only buffers are released after ApplyEphemeralCOWCommitV1.
	if eph104.retirements != nil || len(eph104.intervalCap.pointPins) != 0 {
		t.Fatalf("expected ephemeral buffers released after apply")
	}

	// Commit 105: reallocate p1 immediately without touching ReservationLedger!
	var reused []uint64
	a.SetOnReusePage(func(id uint64) { reused = append(reused, id) })
	pRealloc, err := a.Alloc(p1)
	if err != nil {
		t.Fatalf("Alloc realloc: %v", err)
	}
	if len(reused) != 1 || reused[0] != pRealloc {
		t.Fatalf("onReusePage=%v want [%d]", reused, pRealloc)
	}
	if pRealloc != p1 {
		t.Fatalf("expected immediate intra-epoch reuse of %d, got %d", p1, pRealloc)
	}
	// Verify p1 is listed ONCE with ReservationAppendedData (since p1 >= base.highWater).
	count := 0
	var gotKind ReservationKindV1
	for _, entry := range a.cow.txn.allocated {
		if entry.id == p1 {
			count++
			gotKind = entry.kind
		}
	}
	if count != 1 || gotKind != ReservationAppendedData {
		t.Fatalf("allocated entry for p1: count=%d kind=%d want count=1 kind=%d", count, gotKind, ReservationAppendedData)
	}

	// Verify Free / FreeMany use currentPostPinAllocSeqLocked (including ephemeralCommitSeq)
	// so abandoned allocations after unsealed commits remain interval-reclaimable.
	pAbandoned, err := a.AllocAppend()
	if err != nil {
		t.Fatalf("AllocAppend abandoned: %v", err)
	}
	if err := a.Free(pAbandoned); err != nil {
		t.Fatalf("Free abandoned: %v", err)
	}
	cap105, err := NewIntervalCapability(100, []uint64{100}, 106, false, false)
	if err != nil {
		t.Fatal(err)
	}
	eph105, _, err := a.PrepareEphemeralCOWCommitWithIntervalLimitsV1(105, cap105, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.ApplyEphemeralCOWCommitV1(eph105); err != nil {
		t.Fatal(err)
	}
	if !a.cow.txn.rootAllocatable(pAbandoned) {
		t.Fatalf("expected abandoned page %d freed after ephemeral commit to be promoted via interval reuse", pAbandoned)
	}

	// Materialize one coalesced seal generation and validate!
	sealCap, err := NewReuseCapability(100, 100, 0)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := a.PrepareCOWCandidateRetiringV1(101, 105, candidateIDFromString("eph-seal-105"), sealCap, nil, 0, NewCandidatePageSinkV1())
	if err != nil {
		t.Fatalf("PrepareCOWCandidateRetiringV1: %v", err)
	}
	g := prepared.Candidate().Generation()
	if err := g.Validate(); err != nil {
		t.Fatalf("seal generation Validate: %v", err)
	}
	// No Free page may appear as ReservationReusedData or ReservationAppendedData.
	for _, ext := range g.ReservationRecord().Entries() {
		if ext.Kind != ReservationReusedData && ext.Kind != ReservationAppendedData {
			continue
		}
		for id := ext.StartPageID; id < ext.StartPageID+uint64(ext.Count); id++ {
			if g.Allocatable(id) {
				t.Fatalf("ReservationRecord lists Free page %d as kind %d", id, ext.Kind)
			}
		}
	}
}

func TestEphemeralCOW_DoesNotMutateBeforeApplyAndValidatesPhysicalTail(t *testing.T) {
	base := MustNewFreelistGenerationV1(10, 12, []uint64{4, 5}, nil)
	a, p, _ := openEphemeralTestCOWAllocator(t, base)

	// onReusePage must NOT fire for append allocations.
	var reuseCalls int
	a.SetOnReusePage(func(uint64) { reuseCalls++ })
	if _, err := a.AllocAppend(); err != nil {
		t.Fatal(err)
	}
	if reuseCalls != 0 {
		t.Fatalf("onReusePage fired %d times on AllocAppend, want 0", reuseCalls)
	}

	// Wave 2 seam: ValidateCOWPhysicalTailV1 accepts pageCount >= requiredHighWater,
	// and rejects pageCount < requiredHighWater.
	if err := p.Truncate(16); err != nil {
		t.Fatal(err)
	}
	if err := a.ValidateCOWPhysicalTailV1(12); err != nil {
		t.Fatalf("expected slack physical tail (16 >= 12) to be valid, got %v", err)
	}
	if err := a.ValidateCOWPhysicalTailV1(17); !errors.Is(err, ErrGenerationFormat) {
		t.Fatalf("expected short physical tail (16 < 17) to fail ErrGenerationFormat, got %v", err)
	}

	// PrepareEphemeralCOWCommit must not mutate live txn before Apply.
	cap, err := NewReuseCapability(10, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	beforeFree := a.ReuseFloorStats().FreeIDs
	beforeRetired := a.ReuseFloorStats().RetiredIDs
	_, _, err = a.PrepareEphemeralCOWCommitWithLimitsV1(11, cap, []COWRetirementV1{
		{PageIDs: []uint64{6, 7}, LastReachableCommitSeq: 10},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	afterStats := a.ReuseFloorStats()
	if afterStats.FreeIDs != beforeFree || afterStats.RetiredIDs != beforeRetired {
		t.Fatalf("PrepareEphemeralCOWCommit mutated live stats: free %d->%d retired %d->%d",
			beforeFree, afterStats.FreeIDs, beforeRetired, afterStats.RetiredIDs)
	}

	// Invalid page ID < 2 must fail cleanly without mutating.
	if _, _, err := a.PrepareEphemeralCOWCommitWithLimitsV1(11, cap, []COWRetirementV1{
		{PageIDs: []uint64{1}, LastReachableCommitSeq: 10},
	}, nil); err == nil {
		t.Fatal("expected error for retiring page ID 1")
	}

	// AllocAppend must honor accepted physical slack (pager=16, highWater=13 -> returns 13)
	// and still grow the pager once past physical PageCount.
	gotSlack, err := a.AllocAppend()
	if err != nil {
		t.Fatalf("AllocAppend within physical slack: %v", err)
	}
	if gotSlack != 13 || p.PageCount() != 16 {
		t.Fatalf("AllocAppend within slack got id=%d pageCount=%d, want id=13 pageCount=16", gotSlack, p.PageCount())
	}
	// Alloc with preferAppend inside physical slack must be classified as append, not reuse.
	a.SetPreferAppend(true)
	beforeReuseStats := a.Counters()
	var slackReuseCalls int
	a.SetOnReusePage(func(uint64) { slackReuseCalls++ })
	gotPreferSlack, err := a.Alloc(0)
	a.SetPreferAppend(false)
	if err != nil {
		t.Fatalf("Alloc(preferAppend) within physical slack: %v", err)
	}
	afterReuseStats := a.Counters()
	if gotPreferSlack != 14 || p.PageCount() != 16 {
		t.Fatalf("Alloc(preferAppend) within slack got id=%d pageCount=%d, want id=14 pageCount=16", gotPreferSlack, p.PageCount())
	}
	if slackReuseCalls != 0 || afterReuseStats.ReuseAllocPages != beforeReuseStats.ReuseAllocPages || afterReuseStats.AppendAllocPages != beforeReuseStats.AppendAllocPages+1 {
		t.Fatalf("append into physical slack misclassified as reuse: calls=%d reuse %d->%d append %d->%d",
			slackReuseCalls, beforeReuseStats.ReuseAllocPages, afterReuseStats.ReuseAllocPages, beforeReuseStats.AppendAllocPages, afterReuseStats.AppendAllocPages)
	}
	// Advance logical highWater through and past physical PageCount to verify virtual-tail grow.
	if id, err := a.AllocAppend(); err != nil || id != 15 {
		t.Fatalf("AllocAppend(15): id=%d err=%v", id, err)
	}
	if id, err := a.AllocAppend(); err != nil || id != 16 || p.PageCount() != 17 {
		t.Fatalf("AllocAppend past slack: id=%d pageCount=%d err=%v, want id=16 pageCount=17", id, p.PageCount(), err)
	}
}
