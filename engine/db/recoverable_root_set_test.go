package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"treedb.dev/internal/rootpublication"
)

func TestRecoverableRootSetIncludesBothDurableSlotsAndRevalidates(t *testing.T) {
	database, err := Open(Options{Dir: t.TempDir(), DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	if err := database.SetSync([]byte("one"), []byte("1")); err != nil {
		t.Fatalf("SetSync one: %v", err)
	}
	if err := database.SetSync([]byte("two"), []byte("2")); err != nil {
		t.Fatalf("SetSync two: %v", err)
	}

	set, err := database.CaptureRecoverableRootSet(context.Background())
	if err != nil {
		t.Fatalf("CaptureRecoverableRootSet: %v", err)
	}
	defer set.Release()
	if err := set.Revalidate(); err != nil {
		t.Fatalf("Revalidate unchanged set: %v", err)
	}

	roots := set.Roots()
	for slot, record := range database.durableRoot.slotRecord {
		if record.CommitSeq == 0 {
			t.Fatalf("durable slot %d is empty after two synchronous writes", slot)
		}
		found := false
		for _, root := range roots {
			if root.CommitSeq == record.CommitSeq && root.UserRootPageID == record.UserRootPageID && root.SystemRootPageID == record.SystemRootPageID && root.Durable {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("durable slot %d record %+v missing from roots %+v", slot, record, roots)
		}
	}
	for _, root := range roots {
		snapshot := set.AcquireSnapshotForRoot(root)
		if snapshot == nil {
			t.Fatalf("AcquireSnapshotForRoot(%+v) returned nil", root)
		}
		state, ok := snapshot.StateToken()
		if !ok || state.CommitSeq != root.CommitSeq || state.RootPageID != root.UserRootPageID || state.SystemRootPageID != root.SystemRootPageID {
			_ = snapshot.Close()
			t.Fatalf("root snapshot state=%+v ok=%v want %+v", state, ok, root)
		}
		if err := snapshot.Close(); err != nil {
			t.Fatalf("Close root snapshot: %v", err)
		}
	}
}

func TestRecoverableRootSetKeepsDistinctReplayFrontiersForSamePages(t *testing.T) {
	durable := recoverableDurableBasis{slotRecord: [2]rootpublication.DurableRootRecordV1{
		{CommitSeq: 7, UserRootPageID: 11, SystemRootPageID: 13, AppliedCommandLSN: 3, MaxEntryRevision: 17},
	}}
	roots := recoverableRootsForBasis(StateToken{
		CommitSeq: 7, RootPageID: 11, SystemRootPageID: 13, AppliedCommandLSN: 5, MaxEntryRevision: 19,
	}, durable, rootpublication.ReachabilitySnapshot{})
	if len(roots) != 2 {
		t.Fatalf("roots=%+v want distinct durable and visible replay frontiers", roots)
	}
	set := &RecoverableRootSet{roots: roots}
	for _, root := range roots {
		if !set.containsRoot(root) {
			t.Fatalf("captured root rejected: %+v", root)
		}
	}
	mutated := roots[0]
	mutated.AppliedCommandLSN++
	if set.containsRoot(mutated) {
		t.Fatalf("uncaptured replay frontier accepted: %+v", mutated)
	}
}

func TestRecoverableRootSetRejectsWriteAfterCapture(t *testing.T) {
	database, err := Open(Options{Dir: t.TempDir(), DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	set, err := database.CaptureRecoverableRootSet(context.Background())
	if err != nil {
		t.Fatalf("CaptureRecoverableRootSet: %v", err)
	}
	defer set.Release()
	if err := database.Set([]byte("after"), []byte("capture")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := set.Revalidate(); !errors.Is(err, ErrRecoverableRootSetStale) {
		t.Fatalf("Revalidate after write=%v want ErrRecoverableRootSetStale", err)
	}
}

func TestRecoverableRootSetRejectsDurableAdvanceAfterCapture(t *testing.T) {
	database, err := Open(Options{
		Dir:                       t.TempDir(),
		DisableBackgroundPrune:    true,
		rootPublicationFixedDelay: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	if err := database.Set([]byte("visible"), []byte("not-yet-durable")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	set, err := database.CaptureRecoverableRootSet(context.Background())
	if err != nil {
		t.Fatalf("CaptureRecoverableRootSet: %v", err)
	}
	defer set.Release()
	if err := set.Revalidate(); err != nil {
		t.Fatalf("Revalidate before durable advance: %v", err)
	}
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := set.Revalidate(); !errors.Is(err, ErrRecoverableRootSetStale) {
		t.Fatalf("Revalidate after durable advance=%v want ErrRecoverableRootSetStale", err)
	}
}

func TestRecoverableRootSetExactFilePinBlocksDeleteUntilRelease(t *testing.T) {
	database, err := Open(Options{Dir: t.TempDir(), DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	set, err := database.CaptureRecoverableRootSet(context.Background())
	if err != nil {
		t.Fatalf("CaptureRecoverableRootSet: %v", err)
	}
	path := filepath.Join(t.TempDir(), "segment")
	if err := os.WriteFile(path, []byte("stable"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open file: %v", err)
	}
	identity, err := rootpublication.StableIdentityFromFile(file)
	if err != nil {
		_ = file.Close()
		t.Fatalf("StableIdentityFromFile: %v", err)
	}
	identity.Generation = 0
	if err := set.PinStableFile(file); err != nil {
		_ = file.Close()
		t.Fatalf("PinStableFile: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("Close file: %v", err)
	}

	registry := database.StableResourceIdentityPinRegistry()
	if _, err := registry.BeginDeleteAt(identity, "recoverable-root-set/test-segment"); !errors.Is(err, rootpublication.ErrResourcePinned) {
		t.Fatalf("BeginDeleteAt while pinned=%v want ErrResourcePinned", err)
	}
	set.Release()
	lease, err := registry.BeginDeleteAt(identity, "recoverable-root-set/test-segment")
	if err != nil {
		t.Fatalf("BeginDeleteAt after release: %v", err)
	}
	lease.Abort()
}

func TestRecoverableRootSetCaptureConvergesAcrossInFlightDurablePublish(t *testing.T) {
	for _, tc := range []struct {
		name    string
		capture func(context.Context, *DB) (*RecoverableRootSet, error)
	}{
		{
			name:    "maintenance",
			capture: func(ctx context.Context, d *DB) (*RecoverableRootSet, error) { return d.CaptureRecoverableRootSet(ctx) },
		},
		{
			name: "inspection",
			capture: func(ctx context.Context, d *DB) (*RecoverableRootSet, error) {
				return d.CaptureRecoverableRootSetForInspection(ctx)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database, err := Open(Options{
				Dir:                       t.TempDir(),
				DisableBackgroundPrune:    true,
				rootPublicationFixedDelay: 100 * time.Millisecond,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = database.Close() }()

			if err := database.Set([]byte("visible"), []byte("pending-durable")); err != nil {
				t.Fatalf("Set: %v", err)
			}
			state, ok := database.StateToken()
			if !ok {
				t.Fatal("StateToken unavailable")
			}
			targetSeq := state.CommitSeq
			if stats := database.rootPublication.coordinator.Stats(); stats.DurableCommitSeq >= targetSeq {
				t.Fatalf("expected pending durable publication: durable=%d target=%d", stats.DurableCommitSeq, targetSeq)
			}

			entered := make(chan struct{})
			release := make(chan struct{})
			database.stagedSystemOpsMu.Lock()
			database.stagedSystemSyncWaiters = append(database.stagedSystemSyncWaiters, stagedSystemSyncWaiter{
				commitSeq: targetSeq,
				onDurable: func() {
					close(entered)
					<-release
				},
			})
			database.stagedSystemSyncWaitersCount.Store(int32(len(database.stagedSystemSyncWaiters)))
			database.stagedSystemOpsMu.Unlock()

			publishDone := make(chan error, 1)
			go func() {
				publishDone <- database.rootPublication.coordinator.WaitThrough(context.Background(), targetSeq)
			}()

			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				close(release)
				t.Fatal("background durable publication did not enter post-commit window")
			}

			type captureResult struct {
				set *RecoverableRootSet
				err error
			}
			captureDone := make(chan captureResult, 1)
			go func() {
				set, captureErr := tc.capture(context.Background(), database)
				captureDone <- captureResult{set: set, err: captureErr}
			}()

			// Allow the capture goroutine to observe the split durable window
			// (db.durableRoot at targetSeq while coordinator.durable still lags)
			// before releasing the in-flight publication to complete.
			select {
			case res := <-captureDone:
				close(release)
				<-publishDone
				if res.set != nil {
					res.set.Release()
				}
				t.Fatalf("capture exited before in-flight durable publication completed: set=%v err=%v", res.set != nil, res.err)
			case <-time.After(20 * time.Millisecond):
			}

			close(release)
			if err := <-publishDone; err != nil {
				t.Fatalf("WaitThrough: %v", err)
			}

			var res captureResult
			select {
			case res = <-captureDone:
			case <-time.After(5 * time.Second):
				t.Fatal("capture did not finish after durable publication completed")
			}
			if res.err != nil {
				t.Fatalf("capture across in-flight durable publish: %v", res.err)
			}
			defer res.set.Release()

			if err := res.set.Revalidate(); err != nil {
				t.Fatalf("Revalidate captured set: %v", err)
			}
			found := false
			for _, root := range res.set.Roots() {
				if root.CommitSeq == targetSeq && root.Durable {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("captured roots=%+v missing durable commitSeq=%d", res.set.Roots(), targetSeq)
			}
		})
	}
}

func TestRecoverableRootSetCaptureHonorsContextCancelAcrossInFlightDurablePublish(t *testing.T) {
	database, err := Open(Options{
		Dir:                       t.TempDir(),
		DisableBackgroundPrune:    true,
		rootPublicationFixedDelay: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	if err := database.Set([]byte("visible"), []byte("pending-durable")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	state, ok := database.StateToken()
	if !ok {
		t.Fatal("StateToken unavailable")
	}
	targetSeq := state.CommitSeq

	entered := make(chan struct{})
	release := make(chan struct{})
	database.stagedSystemOpsMu.Lock()
	database.stagedSystemSyncWaiters = append(database.stagedSystemSyncWaiters, stagedSystemSyncWaiter{
		commitSeq: targetSeq,
		onDurable: func() {
			close(entered)
			<-release
		},
	})
	database.stagedSystemSyncWaitersCount.Store(int32(len(database.stagedSystemSyncWaiters)))
	database.stagedSystemOpsMu.Unlock()

	publishDone := make(chan error, 1)
	go func() {
		publishDone <- database.rootPublication.coordinator.WaitThrough(context.Background(), targetSeq)
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("background durable publication did not enter post-commit window")
	}

	owner := database.StableResourceIdentityPinRegistry().MetadataOwner()
	beforeBytes := owner.Bytes()

	ctx, cancel := context.WithCancel(context.Background())
	captureDone := make(chan error, 1)
	go func() {
		set, captureErr := database.CaptureRecoverableRootSet(ctx)
		if set != nil {
			set.Release()
		}
		captureDone <- captureErr
	}()

	time.Sleep(10 * time.Millisecond)
	cancel()

	select {
	case err := <-captureDone:
		if !errors.Is(err, context.Canceled) {
			close(release)
			<-publishDone
			t.Fatalf("capture after cancel=%v want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		close(release)
		<-publishDone
		t.Fatal("capture did not honor context cancellation while waiting for in-flight publish")
	}

	if got := owner.Bytes(); got != beforeBytes {
		close(release)
		<-publishDone
		t.Fatalf("canceled capture leaked metadata charge: before=%d after=%d", beforeBytes, got)
	}

	close(release)
	if err := <-publishDone; err != nil {
		t.Fatalf("WaitThrough: %v", err)
	}
}

func TestRecoverableRootsForBasisExcludesSupersededPendingCommits(t *testing.T) {
	durable := recoverableDurableBasis{slotRecord: [2]rootpublication.DurableRootRecordV1{
		{CommitSeq: 10, UserRootPageID: 100, SystemRootPageID: 3, AppliedCommandLSN: 10, MaxEntryRevision: 10},
		{CommitSeq: 12, UserRootPageID: 120, SystemRootPageID: 3, AppliedCommandLSN: 12, MaxEntryRevision: 12},
	}}
	coord := rootpublication.ReachabilitySnapshot{
		Durable: rootpublication.NewFrontier(12, 120, 3, 12, 12),
		Visible: rootpublication.NewFrontier(16, 160, 3, 16, 16),
		Pending: []rootpublication.Frontier{
			rootpublication.NewFrontier(13, 130, 3, 13, 13), // superseded
			rootpublication.NewFrontier(14, 140, 3, 14, 14), // in-flight activeSeal
			rootpublication.NewFrontier(15, 150, 3, 15, 15), // superseded
			rootpublication.NewFrontier(16, 160, 3, 16, 16), // visible tail
		},
	}
	state := StateToken{CommitSeq: 16, RootPageID: 160, SystemRootPageID: 3, AppliedCommandLSN: 16, MaxEntryRevision: 16}

	roots := recoverableRootsForBasisInto(nil, state, durable, coord, 14)
	seen := make(map[uint64]bool, len(roots))
	for _, r := range roots {
		seen[r.CommitSeq] = true
	}
	for _, want := range []uint64{10, 12, 14, 16} {
		if !seen[want] {
			t.Fatalf("missing expected commitSeq %d in roots=%+v", want, roots)
		}
	}
	for _, forbid := range []uint64{13, 15} {
		if seen[forbid] {
			t.Fatalf("superseded pending commitSeq %d must not appear in roots=%+v", forbid, roots)
		}
	}
}

func TestRecoverableRootSet_PostPinReuseExcludesSupersededPendingRoots(t *testing.T) {
	database, err := Open(Options{
		Dir:                    t.TempDir(),
		DisableBackgroundPrune: true,
		PostPinLagThreshold:    4,
		rootPublicationClock:   rootpublication.NewFakeClock(time.Now()),
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	payload := bytes.Repeat([]byte("a"), 256)
	for i := 0; i < 64; i++ {
		if err := database.Set([]byte(fmt.Sprintf("k-%03d", i)), payload); err != nil {
			t.Fatalf("seed Set %d: %v", i, err)
		}
	}
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("seed Checkpoint: %v", err)
	}
	snap := database.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	// Perform un-synced overwrite commits so multiple commits queue in
	// coordinator.Pending behind the durable slots while snap lags.
	for r := 0; r < 24; r++ {
		b := database.NewBatch()
		val := bytes.Repeat([]byte{byte('b' + (r % 20))}, 256)
		for i := 0; i < 64; i++ {
			if err := b.Set([]byte(fmt.Sprintf("k-%03d", i)), val); err != nil {
				t.Fatalf("round %d Set: %v", r, err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("round %d Write: %v", r, err)
		}
		_ = b.Close()
	}

	view, err := database.rootPublication.coordinator.CaptureReachability()
	if err != nil {
		t.Fatalf("CaptureReachability: %v", err)
	}
	pendingCount := len(view.Pending)
	if view.Resources != nil {
		view.Resources.Release()
	}
	if pendingCount < 2 {
		t.Fatalf("expected queued superseded pending commits, got pending=%d", pendingCount)
	}
	if pp := database.PinAndFreelistFloorSnapshot().PostPin; pp.Promoted == 0 {
		t.Fatalf("expected PostPinTracker to promote pages from superseded pending commits, got %+v", pp)
	}

	set, err := database.CaptureRecoverableRootSet(context.Background())
	if err != nil {
		t.Fatalf("CaptureRecoverableRootSet: %v", err)
	}
	defer set.Release()

	// Every root in RecoverableRootSet must be durable, visible, or the active
	// seal — never a superseded intermediate pending commit.
	var maxDurable uint64
	for _, r := range set.Roots() {
		if r.Durable && r.CommitSeq > maxDurable {
			maxDurable = r.CommitSeq
		}
	}
	visibleSeq := set.visible.CommitSeq
	activeSealCommit, _ := database.activeSealProtectedCommitsV1()
	for _, r := range set.Roots() {
		if !r.Durable && r.CommitSeq > maxDurable && r.CommitSeq < visibleSeq && r.CommitSeq != activeSealCommit {
			t.Fatalf("superseded pending root leaked into RecoverableRootSet: %+v (maxDurable=%d visible=%d activeSeal=%d)",
				r, maxDurable, visibleSeq, activeSealCommit)
		}
	}

	// Walking the captured recoverable root set must succeed even after
	// PostPinTracker has promoted pages from superseded pending commits.
	if _, _, _, err := database.referencedValueLogSegmentsAndVisibleCountsForRecoverableRootSet(context.Background(), set, false); err != nil {
		t.Fatalf("referencedValueLogSegmentsAndVisibleCountsForRecoverableRootSet: %v", err)
	}
	if got, err := snap.Get([]byte("k-000")); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("pinned snapshot corrupted: err=%v len=%d", err, len(got))
	}
}
