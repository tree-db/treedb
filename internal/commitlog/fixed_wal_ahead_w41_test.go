package commitlog

import (
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/internal/rootpublication"
)

func installW41TestAheadSlot(
	t *testing.T,
	j *CommandJournal,
	reason fixedWALRotationReason,
	capacity int64,
	recycledV4 bool,
	relaxed bool,
	freshFallocated bool,
	ready bool,
	namespaceDelta uint64,
) *fixedWALAheadSlot {
	t.Helper()

	j.mu.Lock()
	w := j.writer
	current := w.fixed
	info, err := w.f.Stat()
	if err != nil {
		j.mu.Unlock()
		t.Fatalf("stat active wal: %v", err)
	}
	parentGen, err := rootpublication.StableNamespaceParentGeneration(j.stableParent)
	if err != nil {
		j.mu.Unlock()
		t.Fatalf("parent generation: %v", err)
	}
	parent, err := rootpublication.DuplicateStableFile(j.stableParent)
	if err != nil {
		j.mu.Unlock()
		t.Fatalf("duplicate parent: %v", err)
	}
	name := fmt.Sprintf("%s%032x", fixedWALAheadPrefix, j.fixedAheadGeneration+1)
	file, err := rootpublication.OpenStableChildFile(parent, name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		_ = parent.Close()
		j.mu.Unlock()
		t.Fatalf("create private ahead reserve: %v", err)
	}

	var state *fixedWAL
	if recycledV4 {
		if err := file.Truncate(capacity); err == nil {
			state, err = writeRecycledFixedWALCancelableWithStoreID(file, capacity, w.storeID, nil)
		}
	} else {
		state, err = writeInitializedFixedWALCancelableWithStoreID(file, capacity, w.storeID, nil)
	}
	if err != nil {
		_ = file.Close()
		_ = rootpublication.RemoveStableChildFile(parent, name)
		_ = parent.Close()
		j.mu.Unlock()
		t.Fatalf("init private ahead reserve (recycledV4=%v): %v", recycledV4, err)
	}
	if state.v4 != recycledV4 || state.tailZeroed == recycledV4 {
		_ = file.Close()
		_ = rootpublication.RemoveStableChildFile(parent, name)
		_ = parent.Close()
		j.mu.Unlock()
		t.Fatalf("unexpected reserve state: recycledV4=%v got v4=%v tailZeroed=%v", recycledV4, state.v4, state.tailZeroed)
	}

	j.fixedAheadGeneration++
	slot := &fixedWALAheadSlot{
		generation:       j.fixedAheadGeneration,
		sequence:         j.segmentSeq,
		namespace:        j.namespaceGeneration - namespaceDelta,
		parentGeneration: parentGen,
		reason:           reason,
		currentInfo:      info,
		identity:         current.identity,
		capacity:         current.capacity,
		plannedCapacity:  capacity,
		budget:           w.fixedBudget,
		target:           j.segmentTargetBytes,
		reserve: &fixedWALAheadReserve{
			parent:          parent,
			file:            file,
			name:            name,
			state:           state,
			freshFallocated: freshFallocated,
		},
		signal:          make(chan struct{}),
		initDone:        make(chan struct{}),
		relaxed:         relaxed,
		freshFallocated: freshFallocated,
		ready:           ready,
	}
	if ready {
		close(slot.initDone)
	}
	j.fixedAhead = slot
	j.fixedAheadWorkers++
	j.mu.Unlock()

	go func(s *fixedWALAheadSlot) {
		<-s.signal
		j.mu.Lock()
		claimed := s.claimed
		j.mu.Unlock()
		if !claimed {
			_ = s.reserve.dispose()
		}
		j.mu.Lock()
		s.done = true
		j.fixedAheadWorkers--
		if j.syncCond != nil {
			j.syncCond.Broadcast()
		}
		j.mu.Unlock()
	}(slot)

	return slot
}

func TestFixedWALAheadW41_ReuseReadyPressureForForcedCheckpoint(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}

	const pressureCap = 8 << 20

	for _, tc := range []struct {
		name       string
		recycledV4 bool
	}{
		{name: "recycled_tdbwal4", recycledV4: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			j, err := openFixedTestCommandJournal(dir, CommandJournalOptions{CaptureStableResources: true})
			if err != nil {
				t.Fatalf("openFixedTestCommandJournal: %v", err)
			}
			defer func() {
				if err := j.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
			}()

			// Keep active segment below half capacity so AppendCommand doesn't
			// auto-start a competing ahead worker before we install the slot.
			if _, err := j.AppendCommand(fixedWALLifecycleFrame(t, 4096)); err != nil {
				t.Fatalf("AppendCommand: %v", err)
			}
			if err := j.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			slot := installW41TestAheadSlot(t, j, fixedWALPressureRotation, pressureCap, tc.recycledV4, false, false, true, 0)
			j.mu.Lock()
			preparedInfo, statErr := slot.reserve.file.Stat()
			j.mu.Unlock()
			if statErr != nil {
				t.Fatalf("stat prepared reserve: %v", statErr)
			}

			if err := j.PrepareFixedWALCheckpointReserve(); err != nil {
				t.Fatalf("PrepareFixedWALCheckpointReserve: %v", err)
			}
			j.mu.Lock()
			kept := j.fixedAhead == slot && !slot.cancelled && !slot.done && j.pendingCheckpointReserveSeq == 0
			j.mu.Unlock()
			if !kept {
				t.Fatalf("PrepareFixedWALCheckpointReserve cancelled/replaced reusable ready %s pressure slot", tc.name)
			}

			before := j.WriterDurabilityStats().FixedRotation

			// Rotating synchronously must adopt the ready pressure slot with zero
			// extra reserve writes and zero AheadMismatches.
			oldWrite := fixedWALInitializeWrite
			var writes atomic.Int64
			fixedWALInitializeWrite = func(f io.WriterAt, p []byte, off int64) error {
				writes.Add(1)
				return oldWrite(f, p, off)
			}
			defer func() { fixedWALInitializeWrite = oldWrite }()

			if err := j.RotateActiveSegment(false); err != nil {
				t.Fatalf("RotateActiveSegment(false): %v", err)
			}
			fixedWALInitializeWrite = oldWrite

			if got := writes.Load(); got != 0 {
				t.Fatalf("expected 0 fallback reserve writes on %s reuse, got %d", tc.name, got)
			}

			j.mu.Lock()
			activeInfo, activeStatErr := j.writer.f.Stat()
			activeCap := j.writer.fixed.capacity
			j.mu.Unlock()
			if activeStatErr != nil {
				t.Fatalf("stat active rotated segment: %v", activeStatErr)
			}
			if !os.SameFile(preparedInfo, activeInfo) {
				t.Fatalf("forced checkpoint rotation did not adopt ready %s pressure reserve", tc.name)
			}
			if activeCap != pressureCap {
				t.Fatalf("adopted capacity=%d want %d", activeCap, pressureCap)
			}

			after := j.WriterDurabilityStats().FixedRotation
			if after.AheadMismatches != before.AheadMismatches {
				t.Fatalf("AheadMismatches incremented: before=%d after=%d", before.AheadMismatches, after.AheadMismatches)
			}
			if after.AheadClaims != before.AheadClaims+1 {
				t.Fatalf("AheadClaims=%d want %d", after.AheadClaims, before.AheadClaims+1)
			}
		})
	}
}

func TestFixedWALAheadW41_RejectsUnsafeOrMismatchedPressureSlots(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}

	const pressureCap = 8 << 20

	for _, tc := range []struct {
		name            string
		recycledV4      bool
		relaxed         bool
		freshFallocated bool
		ready           bool
		namespaceDelta  uint64
		checkTake       bool
	}{
		{name: "zero_init_tdbwal3", recycledV4: false, relaxed: false, freshFallocated: false, ready: true, checkTake: true},
		{name: "fresh_fallocated_v4", recycledV4: true, relaxed: false, freshFallocated: true, ready: true, checkTake: true},
		{name: "relaxed_v4", recycledV4: true, relaxed: true, freshFallocated: false, ready: true, checkTake: true},
		{name: "relaxed_tdbwal3", recycledV4: false, relaxed: true, freshFallocated: false, ready: true, checkTake: true},
		{name: "namespace_mismatch_v4", recycledV4: true, relaxed: false, freshFallocated: false, ready: true, namespaceDelta: 1, checkTake: true},
		{name: "unready_pressure_slot", recycledV4: false, relaxed: false, freshFallocated: false, ready: false, checkTake: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Verify PrepareFixedWALCheckpointReserve cancels the slot.
			dir1 := t.TempDir()
			j1, err := openFixedTestCommandJournal(dir1, CommandJournalOptions{CaptureStableResources: true})
			if err != nil {
				t.Fatalf("openFixedTestCommandJournal: %v", err)
			}
			defer func() { _ = j1.Close() }()
			if _, err := j1.AppendCommand(fixedWALLifecycleFrame(t, 4096)); err != nil {
				t.Fatalf("AppendCommand: %v", err)
			}
			if err := j1.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			slot1 := installW41TestAheadSlot(t, j1, fixedWALPressureRotation, pressureCap, tc.recycledV4, tc.relaxed, tc.freshFallocated, tc.ready, tc.namespaceDelta)
			if err := j1.PrepareFixedWALCheckpointReserve(); err != nil {
				t.Fatalf("PrepareFixedWALCheckpointReserve: %v", err)
			}
			j1.mu.Lock()
			cancelled := slot1.cancelled
			pendingSeq := j1.pendingCheckpointReserveSeq
			expectedSeq := j1.segmentSeq
			j1.mu.Unlock()
			if !cancelled || pendingSeq != expectedSeq {
				t.Fatalf("expected slot cancelled (got %v) and pendingCheckpointReserveSeq=%d (got %d)", cancelled, expectedSeq, pendingSeq)
			}

			if !tc.checkTake {
				return
			}

			// Verify takeFixedWALAheadLocked also rejects and increments AheadMismatches.
			dir2 := t.TempDir()
			j2, err := openFixedTestCommandJournal(dir2, CommandJournalOptions{CaptureStableResources: true})
			if err != nil {
				t.Fatalf("openFixedTestCommandJournal: %v", err)
			}
			defer func() { _ = j2.Close() }()
			if _, err := j2.AppendCommand(fixedWALLifecycleFrame(t, 4096)); err != nil {
				t.Fatalf("AppendCommand: %v", err)
			}
			if err := j2.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			slot2 := installW41TestAheadSlot(t, j2, fixedWALPressureRotation, pressureCap, tc.recycledV4, tc.relaxed, tc.freshFallocated, tc.ready, tc.namespaceDelta)
			before := j2.WriterDurabilityStats().FixedRotation

			j2.mu.Lock()
			j2.writer.fixedRotationReason = fixedWALForcedRotation
			j2.writer.fixedRelaxedRotation = false
			plan, planErr := fixedSuccessorSizePlan(j2.writer.fixed, j2.writer.fixedBudget, fixedWALForcedRotation, 0)
			if planErr != nil {
				j2.mu.Unlock()
				t.Fatalf("fixedSuccessorSizePlan: %v", planErr)
			}
			reserve, takeErr := j2.takeFixedWALAheadLocked(plan)
			cancelled2 := slot2.cancelled
			j2.mu.Unlock()

			if takeErr != nil {
				t.Fatalf("takeFixedWALAheadLocked unexpected err: %v", takeErr)
			}
			if reserve != nil {
				t.Fatalf("expected unsafe/mismatched slot to be rejected, got reserve")
			}
			if !cancelled2 {
				t.Fatal("expected rejected slot to be cancelled")
			}
			after := j2.WriterDurabilityStats().FixedRotation
			if after.AheadMismatches != before.AheadMismatches+1 {
				t.Fatalf("AheadMismatches=%d want %d", after.AheadMismatches, before.AheadMismatches+1)
			}
		})
	}
}

func TestFixedWALAheadW41_ReserveCapOKOnWait(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}

	for _, tc := range []struct {
		name       string
		recycledV4 bool
		wantAccept bool
	}{
		{name: "accepts_larger_recycled_tdbwal4", recycledV4: true, wantAccept: true},
		{name: "rejects_larger_tailzeroed_tdbwal3", recycledV4: false, wantAccept: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			j, err := openFixedTestCommandJournal(dir, CommandJournalOptions{CaptureStableResources: true})
			if err != nil {
				t.Fatalf("openFixedTestCommandJournal: %v", err)
			}
			defer func() { _ = j.Close() }()

			if _, err := j.AppendCommand(fixedWALLifecycleFrame(t, 4096)); err != nil {
				t.Fatalf("AppendCommand: %v", err)
			}
			if err := j.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			// Simulate a matching-reason forced slot whose planned capacity equals 4 MiB,
			// initialized with a larger 8 MiB reserve, still marked !ready when
			// takeFixedWALAheadLocked starts waiting.
			slot := installW41TestAheadSlot(t, j, fixedWALForcedRotation, 8<<20, tc.recycledV4, false, false, false, 0)
			j.mu.Lock()
			slot.plannedCapacity = fixedWALDefaultCapacity
			j.writer.fixedRotationReason = fixedWALForcedRotation
			j.writer.fixedRelaxedRotation = false
			plan, err := fixedSuccessorSizePlan(j.writer.fixed, j.writer.fixedBudget, fixedWALForcedRotation, 0)
			j.mu.Unlock()
			if err != nil {
				t.Fatalf("fixedSuccessorSizePlan: %v", err)
			}

			go func() {
				time.Sleep(10 * time.Millisecond)
				close(slot.initDone)
			}()

			j.mu.Lock()
			reserve, takeErr := j.takeFixedWALAheadLocked(plan)
			cancelled := slot.cancelled
			j.mu.Unlock()
			if takeErr != nil {
				t.Fatalf("takeFixedWALAheadLocked: %v", takeErr)
			}
			if tc.wantAccept {
				if reserve == nil {
					t.Fatal("expected takeFixedWALAheadLocked to accept larger recycled TDBWAL4 reserve via reserveCapOK")
				}
				j.mu.Lock()
				_ = j.disposeFixedWALAheadLocked(reserve)
				j.mu.Unlock()
				return
			}
			if reserve != nil {
				j.mu.Lock()
				_ = j.disposeFixedWALAheadLocked(reserve)
				j.mu.Unlock()
				t.Fatal("expected takeFixedWALAheadLocked to reject larger non-v4 TDBWAL3 reserve on wait")
			}
			if !cancelled {
				t.Fatal("expected rejected non-v4 slot to be cancelled")
			}
		})
	}
}

func TestFixedWALAheadW41_ConcurrentPrepareWhileInitializing_Race(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}

	for _, tc := range []struct {
		name    string
		relaxed bool
	}{
		{name: "durable", relaxed: false},
		{name: "relaxed", relaxed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			j, err := openFixedTestCommandJournal(dir, CommandJournalOptions{CaptureStableResources: true})
			if err != nil {
				t.Fatalf("openFixedTestCommandJournal: %v", err)
			}
			defer func() { _ = j.Close() }()

			if _, err := j.AppendCommand(fixedWALLifecycleFrame(t, 4096)); err != nil {
				t.Fatalf("AppendCommand: %v", err)
			}
			if err := j.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			entered := make(chan struct{})
			release := make(chan struct{})
			var enteredOnce sync.Once
			j.mu.Lock()
			j.testFixedWALAheadInitGate = func(slot *fixedWALAheadSlot) {
				if slot.reason == fixedWALPressureRotation {
					enteredOnce.Do(func() { close(entered) })
					<-release
				}
			}
			if err := j.startFixedWALAheadSlotLocked(fixedWALPressureRotation, 8<<20, tc.relaxed); err != nil {
				j.mu.Unlock()
				close(release)
				t.Fatalf("startFixedWALAheadSlotLocked(relaxed=%v): %v", tc.relaxed, err)
			}
			pressureSlot := j.fixedAhead
			wantSeq := j.segmentSeq
			j.mu.Unlock()

			// Wait until the real pressure worker goroutine is paused inside init.
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				close(release)
				t.Fatalf("pressure worker (relaxed=%v) did not reach init gate", tc.relaxed)
			}

			// Call PrepareFixedWALCheckpointReserve while the pressure slot is still unready/initializing.
			if err := j.PrepareFixedWALCheckpointReserve(); err != nil {
				close(release)
				t.Fatalf("PrepareFixedWALCheckpointReserve(relaxed=%v): %v", tc.relaxed, err)
			}

			j.mu.Lock()
			cancelled := pressureSlot.cancelled
			cancelledAtom := pressureSlot.cancelledAtomic.Load()
			ready := pressureSlot.ready
			pendingSeq := j.pendingCheckpointReserveSeq
			j.mu.Unlock()
			if ready {
				close(release)
				t.Fatalf("expected pressure slot (relaxed=%v) to remain unready while paused at init gate", tc.relaxed)
			}
			if !cancelled || !cancelledAtom {
				close(release)
				t.Fatalf("expected unready pressure slot (relaxed=%v) cancelled before release: cancelled=%v atomic=%v", tc.relaxed, cancelled, cancelledAtom)
			}
			if pendingSeq != wantSeq {
				close(release)
				t.Fatalf("expected pendingCheckpointReserveSeq=%d, got %d", wantSeq, pendingSeq)
			}

			close(release)

			// Wait deterministically for the cancelled pressure worker to finish
			// disposal. Note that pendingCheckpointReserveSeq causes it to spawn
			// a replacement forced checkpoint reserve worker on exit.
			deadline := time.Now().Add(3 * time.Second)
			for {
				j.mu.Lock()
				done := pressureSlot.done
				aheadErr := j.fixedAheadErr
				j.mu.Unlock()
				if done {
					if aheadErr != nil {
						t.Fatalf("unexpected fixedAheadErr after cancelling pressure worker (relaxed=%v): %v", tc.relaxed, aheadErr)
					}
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("cancelled pressure worker (relaxed=%v) did not finish disposal", tc.relaxed)
				}
				time.Sleep(2 * time.Millisecond)
			}
		})
	}
}
