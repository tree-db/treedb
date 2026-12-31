package kv

import (
	"fmt"
	"sync"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/rootpublication"
)

func makeW36WaveCompletions(count, bytesEach int, durable bool) []*nativePublicCommandWALCompletion {
	comps := make([]*nativePublicCommandWALCompletion, count)
	for i := range comps {
		comps[i] = &nativePublicCommandWALCompletion{
			bytes:   bytesEach,
			durable: durable,
		}
	}
	return comps
}

func TestW36RegisterCollectedWave_SealsWhenNoOtherInFlight(t *testing.T) {
	t.Run("exact_zero_other_inflight", func(t *testing.T) {
		var group publicCommandWALGroupCommit
		group.durableIntents.Store(2)

		comps := makeW36WaveCompletions(2, 128, true)
		firstTicket, firstLeader, err := group.registerCollectedWave(comps, true, rootpublication.AcceptedTicket{})
		if err != nil {
			t.Fatalf("registerCollectedWave: %v", err)
		}
		if firstTicket != 1 || !firstLeader {
			t.Fatalf("got firstTicket=%d firstLeader=%v, want 1 true", firstTicket, firstLeader)
		}
		if !group.pendingSealed {
			t.Fatalf("pendingSealed=false, want true for 2-member wave with otherInFlight=0")
		}
		if !group.pendingTriggered {
			t.Fatalf("pendingTriggered=false, want true")
		}
		if got := group.triggerSealed.Load(); got != 1 {
			t.Fatalf("triggerSealed=%d, want 1", got)
		}
		if got := group.triggerCommits.Load(); got != 0 {
			t.Fatalf("triggerCommits=%d, want 0", got)
		}
		if got := group.triggerBytes.Load(); got != 0 {
			t.Fatalf("triggerBytes=%d, want 0", got)
		}
	})

	t.Run("negative_other_inflight_still_seals", func(t *testing.T) {
		var group publicCommandWALGroupCommit
		// Direct unit callers may not pre-populate durableIntents.
		group.durableIntents.Store(0)

		comps := makeW36WaveCompletions(2, 128, true)
		if _, _, err := group.registerCollectedWave(comps, true, rootpublication.AcceptedTicket{}); err != nil {
			t.Fatalf("registerCollectedWave: %v", err)
		}
		if !group.pendingSealed || group.triggerSealed.Load() != 1 {
			t.Fatalf("got pendingSealed=%v triggerSealed=%d, want true 1", group.pendingSealed, group.triggerSealed.Load())
		}
	})

	t.Run("runLeader_skips_peerWaitLoop_when_sealed", func(t *testing.T) {
		if !commitlog.NativeWritevSupported() && !commitlog.FixedWALCreationSupported() {
			t.Skip("vectored native wave append not supported on this platform")
		}
		w10_5_RegisterNoopNativeCommand()

		opts := OptionsFor(ProfileCommandWALDurable, t.TempDir())
		opts.MemtableMode = "cow_btree"
		opts.FlushThreshold = 64 << 20
		opts.ValueLog.PointerThreshold = 1 << 30
		database, err := Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if err := database.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}()

		backend, err := database.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		guard, err := backend.LockPrivateCOWStagingGuard(database.txnOwner)
		if err != nil {
			t.Fatalf("LockPrivateCOWStagingGuard: %v", err)
		}
		guardReleased := false
		releaseGuard := func() {
			if !guardReleased {
				guardReleased = true
				guard.Release()
			}
		}
		defer releaseGuard()

		prefix, _, err := backend.PrivateCOWAcceptedPrefix(database.txnOwner)
		if err != nil {
			t.Fatalf("PrivateCOWAcceptedPrefix: %v", err)
		}

		const m = 2
		comps := make([]backenddb.NativeCommandWALCompletion, m)
		members := make([]backenddb.NativeCommandWALWaveMember, m)
		acquireGuard := func() (*backenddb.CommandWALStagingGuardV1, error) {
			return guard, nil
		}
		for i := 0; i < m; i++ {
			c, err := database.PrepareNativeCommandWAL(128, true)
			if err != nil {
				t.Fatalf("PrepareNativeCommandWAL[%d]: %v", i, err)
			}
			sp, err := prefix.ReserveAccepted(false)
			if err != nil {
				t.Fatalf("ReserveAccepted[%d]: %v", i, err)
			}
			intent := makeKVWaveIntent(t, backend, fmt.Sprintf("w36-seal-%d", i), 64)
			comps[i] = c
			members[i] = backenddb.NativeCommandWALWaveMember{
				Completion:  c,
				Intent:      intent,
				SharesGuard: true,
				Spare:       sp,
				AppendFrame: func(bool) (uint64, error) {
					t.Fatalf("AppendFrame fallback must not execute for eligible vectored wave")
					return 0, nil
				},
			}
		}

		waveComp := comps[0].(backenddb.NativeCommandWALVectoredWaveCompletion)
		assigned, unlock, err := waveComp.RegisterNativeCommandWALWaveWithGuard(members, acquireGuard)
		releaseWave := func() {
			releaseGuard()
			if unlock != nil {
				fn := unlock
				unlock = nil
				fn()
			}
		}
		defer releaseWave()
		if err != nil {
			t.Fatalf("RegisterNativeCommandWALWaveWithGuard: %v", err)
		}
		if assigned != m {
			t.Fatalf("assigned=%d, want %d", assigned, m)
		}
		firstLSN := comps[0].(*nativePublicCommandWALCompletion).registration.assignedLSN
		recordTestAcceptedRange(t, prefix, firstLSN, firstLSN+uint64(m)-1)
		releaseWave()

		group := &database.commandWALGroupCommit
		group.mu.Lock()
		sealed := group.pendingSealed
		group.mu.Unlock()
		if !sealed {
			t.Fatalf("expected pendingSealed=true after 2-member wave with otherInFlight=0")
		}
		if got := group.triggerSealed.Load(); got != 1 {
			t.Fatalf("triggerSealed=%d, want 1", got)
		}

		// Announce an extra in-flight writer before runLeader claims the epoch:
		// because pendingSealed is already true, runLeader must still take the
		// immediate path without entering peerWaitLoop or arrival wait.
		group.durableIntents.Add(1)
		defer group.releaseDurableIntent()

		errCh := make(chan error, m)
		for i := 0; i < m; i++ {
			go func(c backenddb.NativeCommandWALCompletion) {
				res, cerr := c.CompleteNativeCommandWAL(nil)
				if cerr != nil {
					errCh <- cerr
					return
				}
				if !res.PhysicalCompleted || res.AssignedLSN == 0 {
					errCh <- fmt.Errorf("incomplete completion result: %+v", res)
					return
				}
				errCh <- nil
			}(comps[i])
		}
		for i := 0; i < m; i++ {
			if err := <-errCh; err != nil {
				t.Fatalf("CompleteNativeCommandWAL: %v", err)
			}
		}
		if got := group.peerWaitNsTotal.Load(); got != 0 {
			t.Fatalf("peerWaitNsTotal=%d, want 0 for sealed wave", got)
		}
		if got := group.arrivalWaitNsTotal.Load(); got != 0 {
			t.Fatalf("arrivalWaitNsTotal=%d, want 0 for sealed wave", got)
		}
	})
}

func TestW36RegisterCollectedWave_TinyWaveWithOtherInFlightDoesNotSeal(t *testing.T) {
	t.Run("two_member_tiny_wave", func(t *testing.T) {
		var group publicCommandWALGroupCommit
		// 2 members in wave + 1 other announced durable writer in flight.
		group.durableIntents.Store(3)

		comps := makeW36WaveCompletions(2, 512, true)
		if _, _, err := group.registerCollectedWave(comps, true, rootpublication.AcceptedTicket{}); err != nil {
			t.Fatalf("registerCollectedWave: %v", err)
		}
		if group.pendingSealed {
			t.Fatalf("pendingSealed=true, want false for tiny 2-member wave with otherInFlight=1")
		}
		if group.pendingTriggered {
			t.Fatalf("pendingTriggered=true, want false")
		}
		if got := group.triggerSealed.Load(); got != 0 {
			t.Fatalf("triggerSealed=%d, want 0", got)
		}
	})

	t.Run("five_members_just_below_byte_threshold", func(t *testing.T) {
		var group publicCommandWALGroupCommit
		// 5 members in wave + 1 other announced durable writer in flight.
		group.durableIntents.Store(6)

		// 5 * 52428 + 3 = 262143 == (256<<10) - 1.
		comps := []*nativePublicCommandWALCompletion{
			{bytes: 52429, durable: true},
			{bytes: 52429, durable: true},
			{bytes: 52429, durable: true},
			{bytes: 52428, durable: true},
			{bytes: 52428, durable: true},
		}
		if _, _, err := group.registerCollectedWave(comps, true, rootpublication.AcceptedTicket{}); err != nil {
			t.Fatalf("registerCollectedWave: %v", err)
		}
		if group.pendingBytes != (256<<10)-1 {
			t.Fatalf("pendingBytes=%d, want %d", group.pendingBytes, (256<<10)-1)
		}
		if group.pendingSealed {
			t.Fatalf("pendingSealed=true, want false for 5-member <256KiB wave with otherInFlight=1")
		}
		if got := group.triggerSealed.Load(); got != 0 {
			t.Fatalf("triggerSealed=%d, want 0", got)
		}
	})
}

func TestW36RegisterCollectedWave_SubstantialWaveWithOtherInFlightSeals(t *testing.T) {
	t.Run("six_durable_commits", func(t *testing.T) {
		var group publicCommandWALGroupCommit
		group.durableIntents.Store(8) // otherInFlight = 2

		comps := makeW36WaveCompletions(6, 64, true)
		if _, _, err := group.registerCollectedWave(comps, true, rootpublication.AcceptedTicket{}); err != nil {
			t.Fatalf("registerCollectedWave: %v", err)
		}
		if !group.pendingSealed || !group.pendingTriggered || group.triggerSealed.Load() != 1 {
			t.Fatalf("got sealed=%v triggered=%v triggerSealed=%d, want true true 1",
				group.pendingSealed, group.pendingTriggered, group.triggerSealed.Load())
		}
	})

	t.Run("bytes_at_256kib_threshold", func(t *testing.T) {
		var group publicCommandWALGroupCommit
		group.durableIntents.Store(4) // otherInFlight = 2

		comps := makeW36WaveCompletions(2, 128<<10, true)
		if _, _, err := group.registerCollectedWave(comps, true, rootpublication.AcceptedTicket{}); err != nil {
			t.Fatalf("registerCollectedWave: %v", err)
		}
		if group.pendingBytes != 256<<10 {
			t.Fatalf("pendingBytes=%d, want %d", group.pendingBytes, 256<<10)
		}
		if !group.pendingSealed || !group.pendingTriggered || group.triggerSealed.Load() != 1 {
			t.Fatalf("got sealed=%v triggered=%v triggerSealed=%d, want true true 1",
				group.pendingSealed, group.pendingTriggered, group.triggerSealed.Load())
		}
	})

	t.Run("cumulative_pending_commits_reach_six", func(t *testing.T) {
		var group publicCommandWALGroupCommit
		group.durableIntents.Store(6) // prior 3 + wave 2 + 1 other in flight

		if _, _, err := group.registerCollected(64, true, false, false, true, rootpublication.AcceptedTicket{}); err != nil {
			t.Fatalf("seed registerCollected: %v", err)
		}
		// Add a 3-member wave first (total 4 commits, still below 6).
		group.durableIntents.Store(5) // wave 3 + 2 other
		if _, _, err := group.registerCollectedWave(makeW36WaveCompletions(3, 64, true), true, rootpublication.AcceptedTicket{}); err != nil {
			t.Fatalf("registerCollectedWave(3): %v", err)
		}
		if group.pendingSealed || group.triggerSealed.Load() != 0 {
			t.Fatalf("expected unsealed at 4 commits, got sealed=%v triggerSealed=%d", group.pendingSealed, group.triggerSealed.Load())
		}
		// Now add a 2-member wave (total 6 commits -> seals).
		group.durableIntents.Store(4) // wave 2 + 2 other
		if _, _, err := group.registerCollectedWave(makeW36WaveCompletions(2, 64, true), true, rootpublication.AcceptedTicket{}); err != nil {
			t.Fatalf("registerCollectedWave(2): %v", err)
		}
		if !group.pendingSealed || group.triggerSealed.Load() != 1 {
			t.Fatalf("expected sealed at 6 cumulative commits, got sealed=%v triggerSealed=%d", group.pendingSealed, group.triggerSealed.Load())
		}
	})

	t.Run("cumulative_pending_bytes_reach_256kib", func(t *testing.T) {
		var group publicCommandWALGroupCommit
		group.durableIntents.Store(5) // otherInFlight > 0

		if _, _, err := group.registerCollected((256<<10)-128, true, false, false, true, rootpublication.AcceptedTicket{}); err != nil {
			t.Fatalf("seed registerCollected: %v", err)
		}
		comps := makeW36WaveCompletions(2, 64, true)
		if _, _, err := group.registerCollectedWave(comps, true, rootpublication.AcceptedTicket{}); err != nil {
			t.Fatalf("registerCollectedWave: %v", err)
		}
		if !group.pendingSealed || group.triggerSealed.Load() != 1 {
			t.Fatalf("expected sealed at cumulative 256KiB, got sealed=%v triggerSealed=%d", group.pendingSealed, group.triggerSealed.Load())
		}
	})

	t.Run("seal_trigger_precedes_max_commits_and_bytes", func(t *testing.T) {
		var group publicCommandWALGroupCommit
		group.maxCommits = 2
		group.maxBytes = 100
		group.durableIntents.Store(4) // otherInFlight = 2

		comps := makeW36WaveCompletions(2, 128<<10, true)
		if _, _, err := group.registerCollectedWave(comps, true, rootpublication.AcceptedTicket{}); err != nil {
			t.Fatalf("registerCollectedWave: %v", err)
		}
		if !group.pendingSealed {
			t.Fatalf("pendingSealed=false, want true")
		}
		if got := group.triggerSealed.Load(); got != 1 {
			t.Fatalf("triggerSealed=%d, want 1", got)
		}
		if got := group.triggerCommits.Load(); got != 0 {
			t.Fatalf("triggerCommits=%d, want 0", got)
		}
		if got := group.triggerBytes.Load(); got != 0 {
			t.Fatalf("triggerBytes=%d, want 0", got)
		}
	})
}

func TestW36RegisterCollectedWave_RelaxedOnlyDoesNotSeal(t *testing.T) {
	t.Run("idle_bypass_path", func(t *testing.T) {
		var group publicCommandWALGroupCommit
		comps := makeW36WaveCompletions(4, 128<<10, false)
		if _, _, err := group.registerCollectedWave(comps, true, rootpublication.AcceptedTicket{}); err != nil {
			t.Fatalf("registerCollectedWave: %v", err)
		}
		if group.pendingSealed || group.triggerSealed.Load() != 0 {
			t.Fatalf("got sealed=%v triggerSealed=%d, want false 0", group.pendingSealed, group.triggerSealed.Load())
		}
	})

	t.Run("pending_epoch_path_with_active_leader", func(t *testing.T) {
		var group publicCommandWALGroupCommit
		group.leaderActive = true
		group.durableIntents.Store(0)

		comps := makeW36WaveCompletions(8, 128<<10, false)
		if _, _, err := group.registerCollectedWave(comps, true, rootpublication.AcceptedTicket{}); err != nil {
			t.Fatalf("registerCollectedWave: %v", err)
		}
		if group.pendingSealed || group.triggerSealed.Load() != 0 {
			t.Fatalf("got sealed=%v triggerSealed=%d, want false 0 for relaxed-only wave", group.pendingSealed, group.triggerSealed.Load())
		}
		if group.pendingCount != 8 || group.pendingCommits != 0 {
			t.Fatalf("got pendingCount=%d pendingCommits=%d, want 8 0", group.pendingCount, group.pendingCommits)
		}
	})

	t.Run("preserves_prior_sealed_without_rebumping", func(t *testing.T) {
		var group publicCommandWALGroupCommit
		group.durableIntents.Store(2)
		if _, _, err := group.registerCollectedWave(makeW36WaveCompletions(2, 128, true), true, rootpublication.AcceptedTicket{}); err != nil {
			t.Fatalf("durable registerCollectedWave: %v", err)
		}
		if _, _, err := group.registerCollectedWave(makeW36WaveCompletions(2, 128, false), true, rootpublication.AcceptedTicket{}); err != nil {
			t.Fatalf("relaxed registerCollectedWave: %v", err)
		}
		if !group.pendingSealed || group.triggerSealed.Load() != 1 {
			t.Fatalf("got sealed=%v triggerSealed=%d, want true 1", group.pendingSealed, group.triggerSealed.Load())
		}
	})
}

func TestW36RegisterCollectedWave_SingleMemberDoesNotSeal(t *testing.T) {
	var group publicCommandWALGroupCommit
	group.durableIntents.Store(1) // otherInFlight = 0

	comps := makeW36WaveCompletions(1, 512<<10, true)
	if _, _, err := group.registerCollectedWave(comps, true, rootpublication.AcceptedTicket{}); err != nil {
		t.Fatalf("registerCollectedWave: %v", err)
	}
	if group.pendingSealed {
		t.Fatalf("pendingSealed=true, want false for single-member wave")
	}
	if group.pendingTriggered {
		t.Fatalf("pendingTriggered=true, want false")
	}
	if got := group.triggerSealed.Load(); got != 0 {
		t.Fatalf("triggerSealed=%d, want 0", got)
	}
}

func TestW36RegisterCollectedWave_ConcurrentDurableIntentsRace(t *testing.T) {
	var group publicCommandWALGroupCommit
	var wg sync.WaitGroup
	stop := make(chan struct{})

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					group.durableIntents.Add(1)
					group.releaseDurableIntent()
				}
			}
		}()
	}

	for iter := 0; iter < 200; iter++ {
		group.durableIntents.Add(2)
		comps := makeW36WaveCompletions(2, 256, true)
		if _, _, err := group.registerCollectedWave(comps, true, rootpublication.AcceptedTicket{}); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("registerCollectedWave[%d]: %v", iter, err)
		}
		group.releaseDurableIntent()
		group.releaseDurableIntent()

		group.mu.Lock()
		_ = group.detachPendingLocked()
		group.mu.Unlock()
	}

	close(stop)
	wg.Wait()
}
