package freelist

import (
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"treedb.dev/engine/page"
)

func TestFreelistGenerationV1_FragmentedSinglePageHolesReuseMetadataWithoutHighWaterGrowth(t *testing.T) {
	// Populate 200 alternating free/live pages: 2, 4, 6, ..., 400.
	// Max contiguous free run is strictly 1 page across chunks 0 and 1.
	const totalFree = 200
	free := make([]uint64, 0, totalFree)
	for i := uint64(0); i < totalFree; i++ {
		free = append(free, 2+i*2)
	}
	const initialHW = uint64(2 + totalFree*2 + 1) // 403 (page 402 is live)
	base := MustNewFreelistGenerationV1(1, initialHW, free, nil)
	store := NewMemoryPageStoreV1()
	ledger := NewReservationLedger()

	// Seed generation 2 so base has materialized metadata before the 100-gen loop.
	g := base
	var slotSeq [2]uint64
	var slotPages [2][]uint64
	for step := uint64(2); step <= 101; step++ {
		target := step % 2
		txn := NewFreelistTxn(g, ledger)
		if g.CommitSeq() > 2 && slotSeq[target] != 0 {
			oldest := slotSeq[1-target]
			if oldest == 0 {
				oldest = slotSeq[target]
			}
			cap, err := NewReuseCapability(oldest, oldest, 0)
			if err != nil {
				t.Fatal(err)
			}
			txn.PruneWithCapability(cap)
		}
		// Keep metadata rotating cleanly through the fragmented holes without
		// consuming new tail space.
		candID := candidateIDFromString(fmt.Sprintf("scatter-gen-%d", step))
		cand, err := txn.MaterializeCandidate(step, step, candID, &overwritingMetadataSink4627{store: store, remaining: -1})
		if err != nil {
			t.Fatalf("step %d MaterializeCandidate: %v", step, err)
		}
		decoded, err := LoadGenerationV1(store, cand.GenerationRef())
		if err != nil {
			t.Fatalf("step %d LoadGenerationV1: %v", step, err)
		}
		if decoded.HighWater() != initialHW {
			t.Fatalf("step %d highWater=%d grew from %d (free=%d retired=%d dirty=%v)",
				step, decoded.HighWater(), initialHW, decoded.FreeCount(), decoded.RetiredCount(), cand.DirtyPageIDs())
		}
		if err := ledger.MarkVisible(candID); err != nil {
			t.Fatal(err)
		}
		if err := ledger.Publish(candID); err != nil {
			t.Fatal(err)
		}
		for _, id := range cand.DirtyPageIDs() {
			if decoded.Allocatable(id) {
				t.Fatalf("step %d metadata page %d marked free in its own generation", step, id)
			}
		}
		slotSeq[target] = step
		slotPages[target] = cand.DirtyPageIDs()
		g = decoded
	}
	if g.HighWater() != initialHW {
		t.Fatalf("final highWater=%d want %d (0 growth)", g.HighWater(), initialHW)
	}
	// Verify the final generation's metadata actually landed inside the fragmented
	// pool and used multiple ReservationTargetMetadata extents when non-contiguous.
	var metaExtents int
	for _, e := range g.ReservationRecord().Entries() {
		if e.Kind == ReservationTargetMetadata {
			metaExtents++
		}
	}
	if metaExtents < 2 {
		t.Fatalf("expected multi-extent ReservationTargetMetadata for fragmented free pool, got %d extents: %+v",
			metaExtents, g.ReservationRecord().Entries())
	}
}

func TestFreelistGenerationV1_NonContiguousReservationChainValidation(t *testing.T) {
	extents := make([]ReservationExtentV1, 0, reservationEntriesPerPage+4)
	for i := 0; i < reservationEntriesPerPage+3; i++ {
		extents = append(extents, ReservationExtentV1{
			StartPageID: 20 + uint64(i)*2,
			Count:       1,
			Kind:        ReservationReusedData,
		})
	}
	extents = append(extents, ReservationExtentV1{
		StartPageID: 5,
		Count:       1,
		Kind:        ReservationTargetMetadata,
	})
	extents = append(extents, ReservationExtentV1{
		StartPageID: 11,
		Count:       1,
		Kind:        ReservationTargetMetadata,
	})
	normalized, err := normalizeExtents(extents)
	if err != nil {
		t.Fatal(err)
	}
	store := NewMemoryPageStoreV1()
	rec := ReservationRecordV1{
		CandidateID:  candidateIDFromString("non-contig-chain"),
		GenerationID: 3,
		BaseID:       2,
		Extents:      normalized,
	}
	// Encode with non-contiguous page IDs 5 and 11.
	pages, encoded, err := encodeNormalizedReservationPagesAt([]uint64{5, 11}, rec)
	if err != nil {
		t.Fatalf("encodeNormalizedReservationPagesAt: %v", err)
	}
	for i, id := range encoded.PageIDs() {
		if err := store.WritePage(id, pages[i]); err != nil {
			t.Fatal(err)
		}
	}
	loaded, err := loadReservationRecord(store, 5, 1024)
	if err != nil {
		t.Fatalf("loadReservationRecord non-contiguous chain: %v", err)
	}
	if len(loaded.PageIDs()) != 2 || loaded.PageIDs()[0] != 5 || loaded.PageIDs()[1] != 11 {
		t.Fatalf("loaded pageIDs=%v want [5 11]", loaded.PageIDs())
	}

	// Self-loop cycle must be rejected with ErrGenerationFormat.
	cycStore := NewMemoryPageStoreV1()
	p0 := append([]byte(nil), pages[0]...)
	binary.LittleEndian.PutUint64(p0[64:72], 5) // points back to self
	page.UpdateChecksum(p0)
	cycStore.Pages[5] = p0
	cycStore.Pages[11] = append([]byte(nil), pages[1]...)
	if _, err := loadReservationRecord(cycStore, 5, 1024); !errors.Is(err, ErrGenerationFormat) {
		t.Fatalf("self-loop err=%v want ErrGenerationFormat", err)
	}

	// Out-of-bounds next pointer must be rejected with ErrGenerationFormat.
	oobStore := NewMemoryPageStoreV1()
	pOOB := append([]byte(nil), pages[0]...)
	binary.LittleEndian.PutUint64(pOOB[64:72], 2048) // >= highWater 1024
	page.UpdateChecksum(pOOB)
	oobStore.Pages[5] = pOOB
	oobStore.Pages[11] = append([]byte(nil), pages[1]...)
	if _, err := loadReservationRecord(oobStore, 5, 1024); !errors.Is(err, ErrGenerationFormat) {
		t.Fatalf("out-of-bounds next err=%v want ErrGenerationFormat", err)
	}

	// Two-node cycle (5 -> 11 -> 5) with pageCount=3 must be rejected.
	c3Pages, c3Rec, err := encodeNormalizedReservationPagesAt([]uint64{5, 11, 17}, ReservationRecordV1{
		CandidateID:  candidateIDFromString("cycle-3"),
		GenerationID: 3,
		BaseID:       2,
		Extents:      append(normalized, ReservationExtentV1{StartPageID: 17, Count: 1, Kind: ReservationTargetMetadata}),
	})
	if err == nil {
		// Only reachable if entry count > 2*perPage; construct a synthetic 3-page cycle instead.
		_ = c3Pages
		_ = c3Rec
	}
	synthStore := NewMemoryPageStoreV1()
	s0 := append([]byte(nil), pages[0]...)
	binary.LittleEndian.PutUint16(s0[78:80], 3)
	page.UpdateChecksum(s0)
	s1 := append([]byte(nil), pages[1]...)
	binary.LittleEndian.PutUint16(s1[78:80], 3)
	binary.LittleEndian.PutUint64(s1[64:72], 5) // cycle back to page 0
	page.UpdateChecksum(s1)
	synthStore.Pages[5] = s0
	synthStore.Pages[11] = s1
	if _, err := loadReservationRecord(synthStore, 5, 1024); !errors.Is(err, ErrGenerationFormat) {
		t.Fatalf("2-node cycle err=%v want ErrGenerationFormat", err)
	}
}

func TestFreelistGenerationV1_TailContractionShrinksHighWaterAfterBurst(t *testing.T) {
	// Live region [2..512), burst/retired upper 50% [512..1024).
	const burstStart = uint64(512)
	const peakHW = uint64(1024)
	retired := make(map[uint64]uint64, peakHW-burstStart)
	for id := burstStart; id < peakHW; id++ {
		retired[id] = 1
	}
	store := NewMemoryPageStoreV1()
	ledger := NewReservationLedger()
	base := materializeTestGeneration(t, MustNewFreelistGenerationV1(1, peakHW, nil, retired), 2, store)
	if base.HighWater() < peakHW {
		t.Fatalf("base highWater=%d want >= %d", base.HighWater(), peakHW)
	}
	seededHW := base.HighWater()

	// Slot 1 still protects commitSeq 1 -> cannot contract yet.
	txn1 := NewFreelistTxn(base, ledger)
	blockedCap, err := NewReuseCapability(1, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	txn1.PruneWithCapability(blockedCap)
	c1ID := candidateIDFromString("tail-contract-1")
	c1, err := txn1.MaterializeCandidate(3, 3, c1ID, store)
	if err != nil {
		t.Fatal(err)
	}
	if c1.Generation().HighWater() < seededHW {
		t.Fatalf("premature contraction while top 50%% retired: got %d want >= %d", c1.Generation().HighWater(), seededHW)
	}
	if err := ledger.MarkVisible(c1ID); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Publish(c1ID); err != nil {
		t.Fatal(err)
	}

	// Advance past both durable slots so [512..1024) transitions to Free.
	// Step 2 reuses pages inside the lower free area (below peakHW) or contracts
	// trailing free pages while base (gen 2) metadata is retired.
	g := c1.Generation()
	for step := uint64(4); step <= 6; step++ {
		txn := NewFreelistTxn(g, ledger)
		cap, err := NewReuseCapability(g.CommitSeq(), g.CommitSeq(), 0)
		if err != nil {
			t.Fatal(err)
		}
		txn.PruneWithCapability(cap)
		cid := candidateIDFromString(fmt.Sprintf("tail-contract-%d", step))
		cand, err := txn.MaterializeCandidate(step, step, cid, &overwritingMetadataSink4627{store: store, remaining: -1})
		if err != nil {
			t.Fatalf("step %d MaterializeCandidate: %v", step, err)
		}
		decoded, err := LoadGenerationV1(store, cand.GenerationRef())
		if err != nil {
			t.Fatalf("step %d LoadGenerationV1: %v", step, err)
		}
		if err := ledger.MarkVisible(cid); err != nil {
			t.Fatal(err)
		}
		if err := ledger.Publish(cid); err != nil {
			t.Fatal(err)
		}
		g = decoded
	}

	// Logical HighWater must contract substantially from 1024 toward 512.
	if g.HighWater() >= peakHW-256 {
		t.Fatalf("expected logical highWater contraction below %d, got %d (free=%d retired=%d)",
			peakHW-256, g.HighWater(), g.FreeCount(), g.RetiredCount())
	}
	if err := g.Validate(); err != nil {
		t.Fatalf("contracted generation invalid: %v", err)
	}

	// Verify ReservationLedger.highestReservedEndLocked prevents contracting below reserved tail.
	resLedger := NewReservationLedger()
	blocker := candidateIDFromString("tail-blocker")
	if err := resLedger.reserve(blocker, []uint64{900}); err != nil {
		t.Fatal(err)
	}
	freeTail := make([]uint64, 0, peakHW-burstStart)
	for id := burstStart; id < peakHW; id++ {
		freeTail = append(freeTail, id)
	}
	blockedTxn := NewFreelistTxn(MustNewFreelistGenerationV1(10, peakHW, freeTail, nil), resLedger)
	if got := blockedTxn.contractTrailingFreeTail(0); got != 901 {
		t.Fatalf("contractTrailingFreeTail ignored ledger reservation at 900: got %d want 901", got)
	}
	if err := resLedger.Abandon(blocker); err != nil {
		t.Fatal(err)
	}
	if got := blockedTxn.contractTrailingFreeTail(700); got != 700 {
		t.Fatalf("contractTrailingFreeTail ignored minHighWater 700: got %d want 700", got)
	}
	if got := blockedTxn.contractTrailingFreeTail(0); got != burstStart {
		t.Fatalf("contractTrailingFreeTail got %d want %d", got, burstStart)
	}
}

func TestFreelistGenerationV1_ScatterGatherAcrossMultipleChunksAndAtomicClaim(t *testing.T) {
	// Place only 6 isolated single-page holes in each of chunks 0..3 (24 total,
	// max contiguous run = 1) so no single chunk can hold metadata alone.
	var free []uint64
	for c := uint64(0); c < 4; c++ {
		base := c << freelistChunkShift
		for i := uint64(0); i < 6; i++ {
			free = append(free, base+2+i*2)
		}
	}
	const initialHW = uint64(1024)
	store := NewMemoryPageStoreV1()
	ledger := NewReservationLedger()
	base := materializeTestGeneration(t, MustNewFreelistGenerationV1(1, initialHW, free, nil), 2, store)
	txn := NewFreelistTxn(base, ledger)
	// Start cursor at chunk 2 to exercise the wrap-to-0 combined pass too.
	ledger.nextReuseChunk = 2
	cid := candidateIDFromString("multi-chunk-scatter")
	cand, err := txn.MaterializeCandidate(3, 3, cid, store)
	if err != nil {
		t.Fatalf("MaterializeCandidate: %v", err)
	}
	if cand.Generation().HighWater() != base.HighWater() {
		t.Fatalf("highWater grew %d -> %d despite 24 scattered free pages across 4 chunks",
			base.HighWater(), cand.Generation().HighWater())
	}
	decoded, err := LoadGenerationV1(store, cand.GenerationRef())
	if err != nil {
		t.Fatalf("LoadGenerationV1: %v", err)
	}
	var metaExtents int
	for _, e := range decoded.ReservationRecord().Entries() {
		if e.Kind == ReservationTargetMetadata {
			metaExtents++
		}
	}
	if metaExtents < 2 {
		t.Fatalf("expected multi-extent ReservationTargetMetadata across chunks, got %d", metaExtents)
	}
	for _, id := range cand.DirtyPageIDs() {
		if decoded.Allocatable(id) {
			t.Fatalf("metadata page %d remained free", id)
		}
	}
	if err := ledger.MarkVisible(cid); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Publish(cid); err != nil {
		t.Fatal(err)
	}
	if ledger.Reservations() != 0 {
		t.Fatalf("reservations=%d want 0 after Publish", ledger.Reservations())
	}

	// Verify claimReusedMetadataPages atomicity, duplicate/overlap rejection,
	// write-attempted Abandon rejection, and non-burning RollbackPreVisible.
	claimLedger := NewReservationLedger()
	one, two := candidateIDFromString("scatter-one"), candidateIDFromString("scatter-two")
	if claimLedger.claimReusedMetadataPages(one, []uint64{10, 10, 20}, 512, nil, nil) {
		t.Fatal("accepted duplicate metadata page IDs")
	}
	if claimLedger.claimReusedMetadataPages(one, []uint64{10, 20}, 512, []allocatedPage{{id: 20, kind: ReservationReusedData}}, nil) {
		t.Fatal("accepted own-data overlap with metadata")
	}
	if !claimLedger.claimReusedMetadataPages(one, []uint64{10, 20, 300}, 512, []allocatedPage{{id: 40, kind: ReservationReusedData}}, nil) {
		t.Fatal("valid scattered claim rejected")
	}
	if claimLedger.Reservations() != 4 {
		t.Fatalf("reservations=%d want 4", claimLedger.Reservations())
	}
	if claimLedger.claimReusedMetadataPages(two, []uint64{20, 50}, 512, nil, nil) {
		t.Fatal("accepted overlapping scattered candidate")
	}
	if err := claimLedger.markTailWriteAttempted(one); err != nil {
		t.Fatalf("markTailWriteAttempted: %v", err)
	}
	if err := claimLedger.Abandon(one); err == nil {
		t.Fatal("write-attempted scattered Abandon allowed")
	}
	if err := claimLedger.RollbackPreVisible(one); err != nil {
		t.Fatalf("RollbackPreVisible: %v", err)
	}
	if claimLedger.Reservations() != 0 || len(claimLedger.burnedTails) != 0 {
		t.Fatalf("rollback leaked or burned scattered claim: res=%d burned=%d",
			claimLedger.Reservations(), len(claimLedger.burnedTails))
	}
	if !claimLedger.claimReusedMetadataPages(two, []uint64{20, 50}, 512, nil, nil) {
		t.Fatal("released scattered pages unavailable")
	}
}
