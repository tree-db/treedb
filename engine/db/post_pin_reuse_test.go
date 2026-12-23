package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/freelist"
	"treedb.dev/internal/lifecycle"
	"treedb.dev/internal/rootpublication"
)

func TestPostPinReuse_DefaultOnForZeroOptions(t *testing.T) {
	d, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("Open(default): %v", err)
	}
	defer func() { _ = d.Close() }()
	if pp := d.PinAndFreelistFloorSnapshot().PostPin; !pp.Enabled {
		t.Fatalf("expected PostPin tracker Enabled=true by default for Options{}, got %+v", pp)
	}
	if got := d.Stats()["treedb.freelist.post_pin.enabled"]; got != "true" {
		t.Fatalf("expected treedb.freelist.post_pin.enabled=true by default, got %q", got)
	}

	disabled, err := Open(Options{Dir: t.TempDir(), DisablePostPinReuse: true})
	if err != nil {
		t.Fatalf("Open(DisablePostPinReuse): %v", err)
	}
	defer func() { _ = disabled.Close() }()
	if pp := disabled.PinAndFreelistFloorSnapshot().PostPin; pp.Enabled {
		t.Fatalf("expected PostPin tracker Enabled=false when DisablePostPinReuse=true, got %+v", pp)
	}
	if got := disabled.Stats()["treedb.freelist.post_pin.enabled"]; got != "false" {
		t.Fatalf("expected treedb.freelist.post_pin.enabled=false when DisablePostPinReuse=true, got %q", got)
	}
}

func TestPostPinReuse_DeferredPhysicalSnapshotCutKeepsBetweenPinPagesInRayFloor(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
		PostPinLagThreshold:    1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Seed keys and take point pin p1.
	val1 := bytes.Repeat([]byte("a"), 256)
	for i := 0; i < 32; i++ {
		if err := d.SetSync([]byte(fmt.Sprintf("k-%04d", i)), val1); err != nil {
			t.Fatalf("seed SetSync %d: %v", i, err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint seed: %v", err)
	}
	p1 := d.AcquireSnapshot()
	if p1 == nil {
		t.Fatal("AcquireSnapshot p1 returned nil")
	}
	defer func() { _ = p1.Close() }()
	p1Seq := p1.State().CommitSeq

	// Overwrite keys several times strictly after p1, then capture a deferred
	// PhysicalSnapshotCutV1 whose oldest floor sits after p1.
	val2 := bytes.Repeat([]byte("b"), 256)
	for round := 0; round < 6; round++ {
		b := d.NewBatch()
		for i := 0; i < 32; i++ {
			if err := b.Set([]byte(fmt.Sprintf("k-%04d", i)), val2); err != nil {
				t.Fatalf("round %d Set: %v", round, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("round %d WriteSync: %v", round, err)
		}
		_ = b.Close()
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint pre-cut: %v", err)
	}

	cut, err := d.CapturePhysicalSnapshotCutV1(context.Background())
	if err != nil {
		t.Fatalf("CapturePhysicalSnapshotCutV1: %v", err)
	}
	defer func() { _ = cut.Close() }()
	cutOldest := cut.oldest

	// Create pages born and retired strictly after cutOldest and BEFORE p2.
	val3 := bytes.Repeat([]byte("c"), 256)
	for round := 0; round < 8; round++ {
		b := d.NewBatch()
		for i := 0; i < 32; i++ {
			if err := b.Set([]byte(fmt.Sprintf("k-%04d", i)), val3); err != nil {
				t.Fatalf("post-cut round %d Set: %v", round, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("post-cut round %d WriteSync: %v", round, err)
		}
		_ = b.Close()
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint post-cut: %v", err)
	}

	p2 := d.AcquireSnapshot()
	if p2 == nil {
		t.Fatal("AcquireSnapshot p2 returned nil")
	}
	defer func() { _ = p2.Close() }()
	p2Seq := p2.State().CommitSeq
	if !(p1Seq < cutOldest && cutOldest < p2Seq) {
		t.Fatalf("expected p1Seq(%d) < cutOldest(%d) < p2Seq(%d)", p1Seq, cutOldest, p2Seq)
	}

	// Verify durableRootReusePlanV1 and durableRootReusePlanForPublishV1 route
	// PinOwnerRecoverableRoot into rayFloor so a page born strictly after p1 and
	// retired strictly between cutOldest and p2 CANNOT be reused while cut is open.
	d.durablePublishMu.Lock()
	plan, err := d.durableRootReusePlanV1(d.durableRoot)
	planPub, errPub := d.durableRootReusePlanForPublishV1(d.durableRoot)
	d.durablePublishMu.Unlock()
	if err != nil || errPub != nil {
		t.Fatalf("reuse plan errs: v1=%v pub=%v", err, errPub)
	}
	if !plan.useInterval || !planPub.useInterval {
		t.Fatalf("expected useInterval=true for both plans: v1=%v pub=%v", plan.useInterval, planPub.useInterval)
	}
	betweenBorn := cutOldest + 1
	betweenRetired := p2Seq - 1
	if betweenBorn > betweenRetired {
		betweenBorn = cutOldest
		betweenRetired = cutOldest
	}
	if plan.interval.PermitsInterval(betweenBorn, betweenRetired) {
		t.Fatalf("durableRootReusePlanV1 permitted page [%d,%d] while PhysicalSnapshotCutV1 oldest=%d is open", betweenBorn, betweenRetired, cutOldest)
	}
	if planPub.interval.PermitsInterval(betweenBorn, betweenRetired) {
		t.Fatalf("durableRootReusePlanForPublishV1 permitted page [%d,%d] while PhysicalSnapshotCutV1 oldest=%d is open", betweenBorn, betweenRetired, cutOldest)
	}

	// Deferred export must still produce a valid readable database image matching val2.
	exportDir := t.TempDir()
	exportFile, err := os.Create(filepath.Join(exportDir, indexFileName))
	if err != nil {
		t.Fatalf("create exported index.db: %v", err)
	}
	if err := cut.WriteToContext(context.Background(), exportFile); err != nil {
		_ = exportFile.Close()
		t.Fatalf("cut.WriteToContext: %v", err)
	}
	if err := exportFile.Close(); err != nil {
		t.Fatalf("close exported index.db: %v", err)
	}
	if fmtBytes, err := os.ReadFile(filepath.Join(dir, "format.json")); err == nil {
		if err := os.WriteFile(filepath.Join(exportDir, "format.json"), fmtBytes, 0o600); err != nil {
			t.Fatalf("copy format.json: %v", err)
		}
	}
	exportedDB, err := Open(Options{Dir: exportDir, ReadOnly: true})
	if err != nil {
		t.Fatalf("reopen exported cut: %v", err)
	}
	gotCut, err := exportedDB.Get([]byte("k-0000"))
	_ = exportedDB.Close()
	if err != nil || !bytes.Equal(gotCut, val2) {
		t.Fatalf("exported cut Get(k-0000) mismatch: err=%v len=%d want=%d", err, len(gotCut), len(val2))
	}

	// Verify p1 still sees val1 and p2 still sees val3.
	if got, err := p1.Get([]byte("k-0000")); err != nil || !bytes.Equal(got, val1) {
		t.Fatalf("p1.Get mismatch: err=%v len=%d", err, len(got))
	}
	if got, err := p2.Get([]byte("k-0000")); err != nil || !bytes.Equal(got, val3) {
		t.Fatalf("p2.Get mismatch: err=%v len=%d", err, len(got))
	}
}

func TestPostPinReuse_OverflowFallsBackToSingleWatermark(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
		PostPinLagThreshold:    1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	for i := 0; i < 4; i++ {
		if err := d.SetSync([]byte(fmt.Sprintf("k-%d", i)), []byte("val")); err != nil {
			t.Fatalf("SetSync: %v", err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	idx := d.idx.Load()
	var handles []int64
	for i := 0; i < lifecycle.MaxPinnedSeqs+2; i++ {
		h, err := idx.registry.RegisterWithOwner(uint64(1000+i), lifecycle.PinOwnerSnapshot)
		if err != nil {
			t.Fatal(err)
		}
		handles = append(handles, h)
	}
	defer func() {
		for _, h := range handles {
			idx.registry.Unregister(h)
		}
	}()

	d.durablePublishMu.Lock()
	plan, err := d.durableRootReusePlanV1(d.durableRoot)
	planPub, errPub := d.durableRootReusePlanForPublishV1(d.durableRoot)
	d.durablePublishMu.Unlock()
	if err != nil || errPub != nil {
		t.Fatalf("reuse plan errs: v1=%v pub=%v", err, errPub)
	}
	if plan.useInterval || planPub.useInterval {
		t.Fatalf("expected single-watermark fallback on overflow, got useInterval v1=%v pub=%v", plan.useInterval, planPub.useInterval)
	}
	// Must NOT fail closed with blockAll=true; oldest recoverable page should still be checkable.
	expectedSingle := freelist.ReuseCapability{}
	if plan.single == expectedSingle || planPub.single == expectedSingle {
		t.Fatalf("expected non-zero single-watermark capability on overflow")
	}
	// Verify retired seq strictly below oldest is permitted (not blockAll=true).
	oldest, _ := oldestRecoverableSlotCommitV1(d.durableRoot.slotCommit)
	if oldest > 1 {
		g := freelist.MustNewFreelistGenerationV1(oldest, 8, nil, map[uint64]uint64{2: 1})
		txn := freelist.NewFreelistTxn(g, freelist.NewReservationLedger())
		txn.PruneWithCapability(plan.single)
		cand, err := txn.MaterializeCandidate(oldest+1, oldest+1, freelist.CandidateIDV1{7}, freelist.NewMemoryPageStoreV1())
		if err != nil {
			t.Fatalf("MaterializeCandidate: %v", err)
		}
		if cand.Generation().FreeCount() != 1 {
			t.Fatalf("overflow fallback blocked page below oldest=%d (FreeCount=%d, want 1)", oldest, cand.Generation().FreeCount())
		}
	}
}

func TestPostPinReuse_OnePinOverwriteBloatAndReopen(t *testing.T) {
	runScenario := func(t *testing.T, enable bool) (pages uint64, promoted uint64, dir string) {
		t.Helper()
		dir = filepath.Join(t.TempDir(), "db")
		d, err := Open(Options{
			Dir:                    dir,
			DisableBackgroundPrune: true,
			DisablePostPinReuse:    !enable,
			PostPinLagThreshold:    8,
		})
		if err != nil {
			t.Fatalf("Open(enable=%v): %v", enable, err)
		}

		// Populate a steady working set of 64 keys across multiple internal/leaf pages.
		const numKeys = 128
		payload := make([]byte, 512)
		for i := 0; i < numKeys; i++ {
			fill := byte('a' + (i % 26))
			for j := range payload {
				payload[j] = fill
			}
			if err := d.Set([]byte(fmt.Sprintf("key-%04d", i)), payload); err != nil {
				t.Fatalf("seed Set: %v", err)
			}
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("seed Checkpoint: %v", err)
		}

		snap := d.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}

		// Execute many hot overwrite commits while holding snap open.
		const rounds = 200
		for r := 0; r < rounds; r++ {
			b := d.NewBatch()
			fill := byte('A' + (r % 26))
			for j := range payload {
				payload[j] = fill
			}
			for i := 0; i < numKeys; i++ {
				if err := b.Set([]byte(fmt.Sprintf("key-%04d", i)), payload); err != nil {
					t.Fatalf("round %d Set: %v", r, err)
				}
			}
			if err := b.WriteSync(); err != nil {
				t.Fatalf("round %d WriteSync: %v", r, err)
			}
			_ = b.Close()
		}

		floor := d.PinAndFreelistFloorSnapshot()
		debt, ok := d.IndexVacuumFreelistDebtSnapshot()
		if !ok {
			t.Fatal("IndexVacuumFreelistDebtSnapshot returned false")
		}
		if debt.FreelistRetiredIDs != floor.RetiredIDs {
			t.Logf("note: debt.FreelistRetiredIDs=%d floor.RetiredIDs=%d", debt.FreelistRetiredIDs, floor.RetiredIDs)
		}
		pages = floor.HighWater
		promoted = floor.PostPin.Promoted

		// Pinned snapshot must still see original seeded value.
		gotSnap, err := snap.Get([]byte("key-0000"))
		if err != nil {
			t.Fatalf("snap.Get: %v", err)
		}
		if len(gotSnap) != len(payload) || gotSnap[0] != 'a' {
			t.Fatalf("snap.Get corrupted: len=%d first=%q want 'a'", len(gotSnap), gotSnap[0])
		}
		if err := snap.Close(); err != nil {
			t.Fatalf("snap.Close: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("final Checkpoint: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Reopen and verify all keys match the final round (ephemeral tracker resets cleanly).
		wantByte := byte('A' + ((rounds - 1) % 26))
		reopened, err := Open(Options{
			Dir:                    dir,
			DisableBackgroundPrune: true,
			DisablePostPinReuse:    !enable,
			PostPinLagThreshold:    8,
		})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() { _ = reopened.Close() }()
		for i := 0; i < numKeys; i++ {
			got, err := reopened.Get([]byte(fmt.Sprintf("key-%04d", i)))
			if err != nil {
				t.Fatalf("reopened.Get(%d): %v", i, err)
			}
			if len(got) != len(payload) || got[0] != wantByte {
				t.Fatalf("reopened.Get(%d) mismatch: len=%d first=%q want %q", i, len(got), got[0], wantByte)
			}
		}
		if pp := reopened.PinAndFreelistFloorSnapshot().PostPin; pp.Active || pp.BornChunks != 0 || pp.RingLen != 0 {
			t.Fatalf("expected fresh inactive PostPin tracker after reopen, got %+v", pp)
		}
		return pages, promoted, dir
	}

	basePages, basePromoted, _ := runScenario(t, false)
	optCPages, optCPromoted, _ := runScenario(t, true)
	t.Logf("1-pin + 200-overwrite high_water: baseline=%d pages (promoted=%d) vs optionC=%d pages (promoted=%d)",
		basePages, basePromoted, optCPages, optCPromoted)
	if optCPromoted == 0 {
		t.Fatalf("expected Option C to promote post-pin retired pages while snapshot was held, got promoted=0 (base=%d optC=%d)", basePages, optCPages)
	}
	if optCPages >= basePages {
		t.Fatalf("expected Option C high_water (%d) < baseline (%d)", optCPages, basePages)
	}
}

func TestIndexVacuumFreelistDebtSnapshot_ExposesRetiredIDs(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	payload := bytes.Repeat([]byte("z"), 512)
	for i := 0; i < 64; i++ {
		if err := d.Set([]byte(fmt.Sprintf("r-%04d", i)), payload); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	snap := d.AcquireSnapshot()
	defer func() { _ = snap.Close() }()

	for round := 0; round < 20; round++ {
		b := d.NewBatch()
		for i := 0; i < 64; i++ {
			if err := b.Set([]byte(fmt.Sprintf("r-%04d", i)), bytes.Repeat([]byte{byte('a' + round%26)}, 512)); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.WriteSync(); err != nil {
			t.Fatal(err)
		}
		_ = b.Close()
	}

	debt, ok := d.IndexVacuumFreelistDebtSnapshot()
	if !ok {
		t.Fatal("IndexVacuumFreelistDebtSnapshot returned false")
	}
	if debt.FreelistRetiredIDs == 0 {
		t.Fatalf("expected FreelistRetiredIDs > 0 while lagging snapshot is held, got %+v", debt)
	}
}

func TestPostPinReuse_ActiveSealProtectedAcrossAllReusePlans(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
		PostPinLagThreshold:    1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Advance past commit 10 so slots sit well above our synthetic active seal.
	for i := 0; i < 12; i++ {
		if err := d.SetSync([]byte(fmt.Sprintf("s-%02d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	oldestSlot, err := oldestRecoverableSlotCommitV1(d.durableRoot.slotCommit)
	if err != nil || oldestSlot < 8 {
		t.Fatalf("unexpected oldestSlot=%d err=%v", oldestSlot, err)
	}
	// Simulate an in-flight durable seal (commit + PRIMARY data commit) owned by
	// a replacement publisher strictly below the current durable slots and visible
	// floor. Disposing an older publisher MUST NOT clear the replacement's pin.
	sealCommit := oldestSlot - 4
	sealDataCommit := oldestSlot - 6
	oldPublisher := &rootPublicationRuntimeV1{db: d}
	newPublisher := &rootPublicationRuntimeV1{db: d}
	newPublisher.setActiveSealLocked(&rootPublicationSealV1{
		latestSequence: sealCommit,
		primary: &primaryPublicationSealV5{
			projection: rootpublication.PrimaryProjectionV5{DataCommitSeq: sealDataCommit},
		},
	})
	// Old publisher clearing its own nil seal must leave newPublisher's pin intact.
	oldPublisher.setActiveSealLocked(nil)
	defer newPublisher.setActiveSealLocked(nil)

	d.durablePublishMu.Lock()
	plan, err := d.durableRootReusePlanV1(d.durableRoot)
	planPub, errPub := d.durableRootReusePlanForPublishV1(d.durableRoot)
	capV1, errCap := d.durableRootReuseCapabilityV1(d.durableRoot)
	capPub, errCapPub := d.durableRootReuseCapabilityForPublishV1(d.durableRoot)
	d.durablePublishMu.Unlock()
	if err != nil || errPub != nil || errCap != nil || errCapPub != nil {
		t.Fatalf("errs: plan=%v planPub=%v cap=%v capPub=%v", err, errPub, errCap, errCapPub)
	}
	if !plan.useInterval || !planPub.useInterval {
		t.Fatalf("expected interval capabilities: v1=%v pub=%v", plan.useInterval, planPub.useInterval)
	}
	// Pages intersecting sealCommit or sealDataCommit MUST be blocked by both interval plans.
	for _, tc := range []struct {
		name string
		b, r uint64
	}{
		{"sealCommit", sealCommit - 1, sealCommit},
		{"sealDataCommit", sealDataCommit, sealDataCommit + 1},
	} {
		if plan.interval.PermitsInterval(tc.b, tc.r) {
			t.Fatalf("durableRootReusePlanV1 permitted %s [%d,%d]", tc.name, tc.b, tc.r)
		}
		if planPub.interval.PermitsInterval(tc.b, tc.r) {
			t.Fatalf("durableRootReusePlanForPublishV1 permitted %s [%d,%d]", tc.name, tc.b, tc.r)
		}
	}
	// Watermark fallback capabilities must also block pages >= sealDataCommit.
	for _, tc := range []struct {
		name string
		cap  freelist.ReuseCapability
	}{
		{"durableRootReuseCapabilityV1", capV1},
		{"durableRootReuseCapabilityForPublishV1", capPub},
	} {
		g := freelist.MustNewFreelistGenerationV1(oldestSlot, 8, nil, map[uint64]uint64{2: sealDataCommit, 3: sealDataCommit - 1})
		txn := freelist.NewFreelistTxn(g, freelist.NewReservationLedger())
		txn.PruneWithCapability(tc.cap)
		cand, err := txn.MaterializeCandidate(oldestSlot+1, oldestSlot+1, freelist.CandidateIDV1{9}, freelist.NewMemoryPageStoreV1())
		if err != nil {
			t.Fatalf("%s MaterializeCandidate: %v", tc.name, err)
		}
		if cand.Generation().FreeCount() != 1 {
			t.Fatalf("%s FreeCount=%d, want 1 (only seq < sealDataCommit=%d)", tc.name, cand.Generation().FreeCount(), sealDataCommit)
		}
	}
}

func TestPostPinReuse_RealPrimaryInFlightSealPinnedAtDurabilityCut(t *testing.T) {
	dir := t.TempDir()
	opts := primarySingleCutOptionsV6(dir)
	opts.PostPinLagThreshold = 1
	d, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	allJoined := true
	defer func() {
		if d != nil && allJoined {
			_ = d.Close()
		}
	}()

	if err := d.SetSync([]byte("key"), []byte("A")); err != nil {
		t.Fatal(err)
	}
	oldSnap := d.AcquireSnapshot()
	defer oldSnap.Close()

	held := make(chan struct{}, 1)
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	defer releaseOnce()

	staged := false
	restore := sync.OnceFunc(durabilitycut.Install(func(e durabilitycut.Event) error {
		if filepath.Base(e.Path) != primaryIndexFileName {
			return nil
		}
		if e.Point == durabilitycut.AfterMetaWrite {
			staged = true
		}
		if e.Point == durabilitycut.BeforeIndexDataSync && staged {
			select {
			case held <- struct{}{}:
			default:
			}
			<-release
		}
		return nil
	}))
	defer restore()

	done := make(chan error, 1)
	joined := make(chan struct{})
	allJoined = false
	go func() {
		defer close(joined)
		done <- d.SetSync([]byte("key"), []byte("B"))
	}()
	defer func() {
		releaseOnce()
		select {
		case <-joined:
			allJoined = true
		case <-time.After(10 * time.Second):
			t.Errorf("in-flight primary SetSync did not join after releasing durability cut")
		}
	}()

	select {
	case <-held:
	case err := <-done:
		t.Fatalf("SetSync finished before durability cut fired: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for primary seal durability cut")
	}

	sealCommit, sealDataCommit := d.activeSealProtectedCommitsV1()
	if sealCommit == 0 {
		t.Fatal("expected non-zero activeSealPin commitSeq while primary seal is paused at durability cut")
	}
	d.durablePublishMu.Lock()
	plan, err := d.durableRootReusePlanV1(d.durableRoot)
	planPub, errPub := d.durableRootReusePlanForPublishV1(d.durableRoot)
	capV1, errCap := d.durableRootReuseCapabilityV1(d.durableRoot)
	capPub, errCapPub := d.durableRootReuseCapabilityForPublishV1(d.durableRoot)
	d.durablePublishMu.Unlock()
	if err != nil || errPub != nil || errCap != nil || errCapPub != nil {
		t.Fatalf("reuse plan errs: plan=%v planPub=%v cap=%v capPub=%v", err, errPub, errCap, errCapPub)
	}
	if !plan.useInterval || !planPub.useInterval {
		t.Fatalf("expected interval plans: v1=%v pub=%v", plan.useInterval, planPub.useInterval)
	}
	if plan.interval.PermitsInterval(sealCommit, sealCommit) || planPub.interval.PermitsInterval(sealCommit, sealCommit) {
		t.Fatalf("in-flight primary sealCommit=%d was not protected in interval plans", sealCommit)
	}
	if sealDataCommit != 0 && (plan.interval.PermitsInterval(sealDataCommit, sealDataCommit) || planPub.interval.PermitsInterval(sealDataCommit, sealDataCommit)) {
		t.Fatalf("in-flight primary sealDataCommit=%d was not protected in interval plans", sealDataCommit)
	}
	// Watermark fallback must also block the in-flight seal's commit (and DATA commit).
	blockSeq := sealCommit
	if sealDataCommit != 0 && sealDataCommit < blockSeq {
		blockSeq = sealDataCommit
	}
	for _, tc := range []struct {
		name string
		cap  freelist.ReuseCapability
	}{
		{"durableRootReuseCapabilityV1", capV1},
		{"durableRootReuseCapabilityForPublishV1", capPub},
	} {
		g := freelist.MustNewFreelistGenerationV1(blockSeq+4, 8, nil, map[uint64]uint64{2: blockSeq})
		txn := freelist.NewFreelistTxn(g, freelist.NewReservationLedger())
		txn.PruneWithCapability(tc.cap)
		cand, err := txn.MaterializeCandidate(blockSeq+5, blockSeq+5, freelist.CandidateIDV1{15}, freelist.NewMemoryPageStoreV1())
		if err != nil {
			t.Fatalf("%s MaterializeCandidate: %v", tc.name, err)
		}
		if cand.Generation().FreeCount() != 0 {
			t.Fatalf("%s freed page at in-flight seal seq=%d", tc.name, blockSeq)
		}
	}

	releaseOnce()
	if err := <-done; err != nil {
		t.Fatalf("SetSync after release: %v", err)
	}
	if got, _ := d.activeSealProtectedCommitsV1(); got != 0 {
		t.Fatalf("expected activeSealPin cleared after primary seal finished, got %d", got)
	}
	if got, err := oldSnap.Get([]byte("key")); err != nil || string(got) != "A" {
		t.Fatalf("oldSnap.Get=%q err=%v want A", got, err)
	}
	if got, err := d.Get([]byte("key")); err != nil || string(got) != "B" {
		t.Fatalf("d.Get=%q err=%v want B", got, err)
	}
}

func BenchmarkPostPinReuse_OnePinOverwriteBloat(b *testing.B) {
	for _, tc := range []struct {
		name   string
		enable bool
	}{
		{name: "baseline", enable: false},
		{name: "optionC", enable: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			const (
				numKeys = 256
				rounds  = 300
			)
			payload := make([]byte, 512)
			for i := 0; i < b.N; i++ {
				dir := b.TempDir()
				d, err := Open(Options{
					Dir:                    dir,
					DisableBackgroundPrune: true,
					DisablePostPinReuse:    !tc.enable,
					PostPinLagThreshold:    16,
				})
				if err != nil {
					b.Fatalf("Open: %v", err)
				}
				for k := 0; k < numKeys; k++ {
					payload[0] = byte('a' + (k % 26))
					if err := d.Set([]byte(fmt.Sprintf("k-%04d", k)), payload); err != nil {
						b.Fatal(err)
					}
				}
				if err := d.Checkpoint(); err != nil {
					b.Fatal(err)
				}
				snap := d.AcquireSnapshot()
				for r := 0; r < rounds; r++ {
					batch := d.NewBatch()
					fill := byte('A' + (r % 26))
					for j := range payload {
						payload[j] = fill
					}
					for k := 0; k < numKeys; k++ {
						if err := batch.Set([]byte(fmt.Sprintf("k-%04d", k)), payload); err != nil {
							b.Fatal(err)
						}
					}
					if err := batch.WriteSync(); err != nil {
						b.Fatal(err)
					}
					_ = batch.Close()
				}
				floor := d.PinAndFreelistFloorSnapshot()
				b.ReportMetric(float64(floor.HighWater), "high_water_pages")
				b.ReportMetric(float64(floor.HighWater*4096)/(1024*1024), "index_mib")
				b.ReportMetric(float64(floor.FreeIDs), "free_pages")
				b.ReportMetric(float64(floor.RetiredIDs), "retired_pages")
				b.ReportMetric(float64(floor.PostPin.Promoted), "post_pin_promoted")
				_ = snap.Close()
				_ = d.Close()
			}
		})
	}
}

func openSeededPostPinBenchDB(b *testing.B, disablePostPinReuse bool, numKeys int) (*DB, [][]byte, [][]byte) {
	b.Helper()
	d, err := Open(Options{
		Dir:                    b.TempDir(),
		DisableBackgroundPrune: true,
		DisablePostPinReuse:    disablePostPinReuse,
	})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	keys := make([][]byte, numKeys)
	payloads := make([][]byte, 26)
	for p := range payloads {
		payloads[p] = bytes.Repeat([]byte{byte('A' + p)}, 512)
	}
	batch := d.NewBatch()
	for k := 0; k < numKeys; k++ {
		key := []byte(fmt.Sprintf("k-%04d", k))
		keys[k] = key
		if err := batch.Set(key, payloads[k%len(payloads)]); err != nil {
			_ = batch.Close()
			_ = d.Close()
			b.Fatalf("seed Set %d: %v", k, err)
		}
	}
	if err := batch.WriteSync(); err != nil {
		_ = batch.Close()
		_ = d.Close()
		b.Fatalf("seed WriteSync: %v", err)
	}
	_ = batch.Close()
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		b.Fatalf("Checkpoint: %v", err)
	}
	return d, keys, payloads
}

func BenchmarkPostPinReuse_NoLaggingReaderCommit(b *testing.B) {
	const numKeys = 256
	for _, tc := range []struct {
		name    string
		disable bool
	}{
		{name: "disabled", disable: true},
		{name: "default_on", disable: false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			d, keys, payloads := openSeededPostPinBenchDB(b, tc.disable, numKeys)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := d.SetSync(keys[i%numKeys], payloads[i%len(payloads)]); err != nil {
					b.Fatalf("SetSync %d: %v", i, err)
				}
			}
			b.StopTimer()
			floor := d.PinAndFreelistFloorSnapshot()
			if floor.PostPin.Enabled != !tc.disable {
				b.Fatalf("PostPin.Enabled=%v want %v", floor.PostPin.Enabled, !tc.disable)
			}
			if floor.PostPin.Active || floor.PostPin.Activations != 0 {
				b.Fatalf("expected inactive PostPin tracker without lagging readers, got %+v", floor.PostPin)
			}
			if err := d.Close(); err != nil {
				b.Fatalf("Close: %v", err)
			}
		})
	}
}

func BenchmarkPostPinReuse_NoLaggingReaderReusePlan(b *testing.B) {
	const numKeys = 256
	for _, tc := range []struct {
		name    string
		disable bool
	}{
		{name: "disabled", disable: true},
		{name: "default_on", disable: false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			d, _, _ := openSeededPostPinBenchDB(b, tc.disable, numKeys)
			d.durablePublishMu.Lock()
			current := d.durableRoot
			var sink durableRootReusePlanV1
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				plan, err := d.durableRootReusePlanForPublishV1(current)
				if err != nil {
					d.durablePublishMu.Unlock()
					_ = d.Close()
					b.Fatalf("durableRootReusePlanForPublishV1: %v", err)
				}
				sink = plan
			}
			b.StopTimer()
			d.durablePublishMu.Unlock()
			if sink.useInterval != !tc.disable {
				b.Fatalf("useInterval=%v want %v", sink.useInterval, !tc.disable)
			}
			floor := d.PinAndFreelistFloorSnapshot()
			if floor.PostPin.Enabled != !tc.disable {
				b.Fatalf("PostPin.Enabled=%v want %v", floor.PostPin.Enabled, !tc.disable)
			}
			if floor.PostPin.Active || floor.PostPin.Activations != 0 {
				b.Fatalf("expected inactive PostPin tracker without lagging readers, got %+v", floor.PostPin)
			}
			if err := d.Close(); err != nil {
				b.Fatalf("Close: %v", err)
			}
		})
	}
}

func TestCheckpoint_ConvergesLaggingSlotUnderHighRetiredPageDebt(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = d.Close()
		}
	}()

	// Seed enough keys to produce substantial retired page debt (>= 10% of highWater).
	const numKeys = 4096
	val1 := bytes.Repeat([]byte("a"), 256)
	b := d.NewBatch()
	for i := 0; i < numKeys; i++ {
		if err := b.Set([]byte(fmt.Sprintf("k-%05d", i)), val1); err != nil {
			t.Fatalf("seed Set %d: %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("seed WriteSync: %v", err)
	}
	_ = b.Close()
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("seed Checkpoint: %v", err)
	}

	// Overwrite every key twice so the sealed slot leaves high retired page debt against the prior slot.
	for round := 0; round < 2; round++ {
		val := bytes.Repeat([]byte{byte('b' + round)}, 256)
		b = d.NewBatch()
		for i := 0; i < numKeys; i++ {
			if err := b.Set([]byte(fmt.Sprintf("k-%05d", i)), val); err != nil {
				t.Fatalf("overwrite %d Set %d: %v", round, i, err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("overwrite %d Write: %v", round, err)
		}
		_ = b.Close()
	}

	beforeSeq := d.State().CommitSeq
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	afterSeq := d.State().CommitSeq
	if afterSeq != beforeSeq {
		t.Fatalf("Checkpoint advanced CommitSeq: got=%d want=%d", afterSeq, beforeSeq)
	}

	d.durablePublishMu.Lock()
	commits := d.durableRoot.slotCommit
	d.durablePublishMu.Unlock()
	oldest, err := oldestRecoverableSlotCommitV1(commits)
	if err != nil {
		t.Fatalf("oldestRecoverableSlotCommitV1(%v): %v", commits, err)
	}
	if commits[0] != afterSeq || commits[1] != afterSeq || oldest != afterSeq {
		t.Fatalf("expected Checkpoint to converge both slots and oldestRecoverableCommitSeq to %d, got slots=%v oldest=%d (floor=%+v)",
			afterSeq, commits, oldest, d.PinAndFreelistFloorSnapshot())
	}

	d.durablePublishMu.Lock()
	rec1 := d.durableRoot.record
	meta1 := d.durableRoot.meta
	d.durablePublishMu.Unlock()
	if rec1.ParentRecordPageID != 0 {
		if err := validateDurableRootLineageV1(d.idx.Load().pager, rec1); err != nil {
			t.Fatalf("cycle 1 validateDurableRootLineageV1 failed: %v", err)
		}
		if gen := d.idx.Load().allocator.COWGenerationV1(); gen != nil && gen.Allocatable(rec1.ParentRecordPageID) {
			t.Fatalf("cycle 1 ParentRecordPageID %d became allocatable while referenced by commit %d", rec1.ParentRecordPageID, rec1.CommitSeq)
		}
	}

	// Run a second high-debt overwrite + checkpoint cycle and verify the
	// previous converged root record (meta1.RootRecordPageID) stays protected
	// as rec2.ParentRecordPageID and lineage remains valid after extra churn.
	for round := 0; round < 2; round++ {
		val := bytes.Repeat([]byte{byte('d' + round)}, 256)
		b = d.NewBatch()
		for i := 0; i < numKeys; i++ {
			if err := b.Set([]byte(fmt.Sprintf("k-%05d", i)), val); err != nil {
				t.Fatalf("cycle2 overwrite %d Set %d: %v", round, i, err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("cycle2 overwrite %d Write: %v", round, err)
		}
		_ = b.Close()
	}
	beforeSeq2 := d.State().CommitSeq
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("cycle2 Checkpoint: %v", err)
	}
	if got := d.State().CommitSeq; got != beforeSeq2 {
		t.Fatalf("cycle2 Checkpoint advanced CommitSeq: got=%d want=%d", got, beforeSeq2)
	}
	d.durablePublishMu.Lock()
	commits2 := d.durableRoot.slotCommit
	rec2 := d.durableRoot.record
	d.durablePublishMu.Unlock()
	if commits2[0] != beforeSeq2 || commits2[1] != beforeSeq2 {
		t.Fatalf("cycle2 expected both slots converged to %d, got %v", beforeSeq2, commits2)
	}
	if rec2.ParentRecordPageID != meta1.RootRecordPageID {
		t.Fatalf("cycle2 ParentRecordPageID=%d, want cycle1 RootRecordPageID=%d", rec2.ParentRecordPageID, meta1.RootRecordPageID)
	}
	if err := validateDurableRootLineageV1(d.idx.Load().pager, rec2); err != nil {
		t.Fatalf("cycle2 validateDurableRootLineageV1 failed: %v", err)
	}
	if gen := d.idx.Load().allocator.COWGenerationV1(); gen != nil && gen.Allocatable(rec2.ParentRecordPageID) {
		t.Fatalf("cycle2 ParentRecordPageID %d became allocatable while referenced by commit %d", rec2.ParentRecordPageID, rec2.CommitSeq)
	}
	// Allocate extra churn so any mistakenly freed parent page would be overwritten.
	b = d.NewBatch()
	extraVal := bytes.Repeat([]byte("z"), 256)
	for i := 0; i < numKeys; i++ {
		if err := b.Set([]byte(fmt.Sprintf("x-%05d", i)), extraVal); err != nil {
			t.Fatalf("extra Set %d: %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("extra WriteSync: %v", err)
	}
	_ = b.Close()
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("extra Checkpoint: %v", err)
	}

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true

	reopened, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	wantVal := bytes.Repeat([]byte{'e'}, 256)
	got, err := reopened.Get([]byte("k-00000"))
	if err != nil || !bytes.Equal(got, wantVal) {
		t.Fatalf("reopened.Get mismatch: err=%v len=%d want=%d", err, len(got), len(wantVal))
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("reopened.Close: %v", err)
	}
	// Verify snapshot StoreID rebind mirrors the converged duplicate sibling slot cleanly.
	if err := RebindDurableRootSnapshotV1(dir); err != nil {
		t.Fatalf("RebindDurableRootSnapshotV1 on converged slots failed: %v", err)
	}
	rebound, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("reopen after rebind: %v", err)
	}
	defer func() { _ = rebound.Close() }()
	got, err = rebound.Get([]byte("k-00000"))
	if err != nil || !bytes.Equal(got, wantVal) {
		t.Fatalf("rebound.Get mismatch: err=%v len=%d want=%d", err, len(got), len(wantVal))
	}
}

func TestCheckpoint_FallbackConvergencePoisonsOnMetaWriteError(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	const numKeys = 4096
	val1 := bytes.Repeat([]byte("a"), 256)
	b := d.NewBatch()
	for i := 0; i < numKeys; i++ {
		if err := b.Set([]byte(fmt.Sprintf("k-%05d", i)), val1); err != nil {
			t.Fatalf("seed Set %d: %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("seed WriteSync: %v", err)
	}
	_ = b.Close()
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("seed Checkpoint: %v", err)
	}

	for round := 0; round < 2; round++ {
		val := bytes.Repeat([]byte{byte('b' + round)}, 256)
		b = d.NewBatch()
		for i := 0; i < numKeys; i++ {
			if err := b.Set([]byte(fmt.Sprintf("k-%05d", i)), val); err != nil {
				t.Fatalf("overwrite %d Set %d: %v", round, i, err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("overwrite %d Write: %v", round, err)
		}
		_ = b.Close()
	}

	injected := fmt.Errorf("injected fallback meta write error")
	prevHook := testConvergeFallbackWriteHook
	testConvergeFallbackWriteHook = func(uint64) error { return injected }
	defer func() { testConvergeFallbackWriteHook = prevHook }()

	err = d.Checkpoint()
	if err == nil || !errors.Is(err, ErrRecoveryRequired) || !errors.Is(err, injected) {
		t.Fatalf("expected error wrapping injected and ErrRecoveryRequired, got %v", err)
	}
	if !d.publicationPoisoned.Load() {
		t.Fatal("expected db.publicationPoisoned=true after fallback meta write error")
	}
	d.mu.RLock()
	rt := d.rootPublication
	d.mu.RUnlock()
	if rt != nil {
		rt.mu.Lock()
		poison := rt.poison
		rt.mu.Unlock()
		if poison == nil || !errors.Is(poison, ErrRecoveryRequired) {
			t.Fatalf("expected runtime.poison wrapping ErrRecoveryRequired, got %v", poison)
		}
	}
}
