package kv

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/rootpublication"
)

func makeKVWaveIntent(t testing.TB, backend *backenddb.DB, id string, padLen int) *backenddb.CommandWALIntent {
	t.Helper()
	doc := bytes.Repeat([]byte("x"), padLen)
	payload, err := commitlog.EncodeCollectionInsertBatchByIDPayload("wave_kv", []commitlog.CollectionDocument{{
		ID:       []byte(id),
		Document: []byte(fmt.Sprintf(`{"id":%q,"p":%q}`, id, doc)),
	}})
	if err != nil {
		t.Fatalf("encode payload: %v", err)
	}
	intent, err := backend.NewTrustedCommandWALIntent(
		commitlog.CommandKindCollectionInsertBatchByID,
		commitlog.CommandScopeCollection,
		commitlog.PayloadFormatCollectionInsertBatchByIDV1,
		payload,
	)
	if err != nil {
		t.Fatalf("NewTrustedCommandWALIntent: %v", err)
	}
	intent.PrecomputePayloadCRC()
	return intent
}

func recordTestAcceptedRange(t *testing.T, prefix *rootpublication.Coordinator, firstLSN, lastLSN uint64) {
	t.Helper()
	tk, err := prefix.ReserveAccepted(false)
	if err != nil {
		t.Fatalf("ReserveAccepted(record [%d,%d]): %v", firstLSN, lastLSN, err)
	}
	if err := tk.RecordAssignedRange(firstLSN, lastLSN, nil, false); err != nil {
		t.Fatalf("RecordAssignedRange([%d,%d]): %v", firstLSN, lastLSN, err)
	}
	if err := tk.InstallAccepted(rootpublication.AcceptedDescriptor{
		Sequence:    prefix.LogicalFrontiers().V,
		RootNeutral: true,
	}); err != nil {
		t.Fatalf("InstallAccepted([%d,%d]): %v", firstLSN, lastLSN, err)
	}
}

func TestRegisterPublicCommandWALNativeWave_VectoredBatchAndSparePreservation(t *testing.T) {
	w10_5_RegisterNoopNativeCommand()

	t.Run("pre_lsn_reject_preserves_spares", func(t *testing.T) {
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

		const badM = 4
		badComps := make([]backenddb.NativeCommandWALCompletion, badM)
		badMembers := make([]backenddb.NativeCommandWALWaveMember, badM)
		for i := 0; i < badM; i++ {
			c, err := database.PrepareNativeCommandWAL(256, true)
			if err != nil {
				t.Fatalf("PrepareNativeCommandWAL[%d]: %v", i, err)
			}
			defer c.ReleaseNativeCommandWAL()
			sp, err := prefix.ReserveAccepted(false)
			if err != nil {
				t.Fatalf("ReserveAccepted[%d]: %v", i, err)
			}
			intent := makeKVWaveIntent(t, backend, fmt.Sprintf("bad-%d", i), 64)
			badComps[i] = c
			badMembers[i] = backenddb.NativeCommandWALWaveMember{
				Completion: c,
				Guard:      guard,
				Intent:     intent,
				Spare:      sp,
				AppendFrame: func(bool) (uint64, error) {
					t.Fatalf("AppendFrame should not run on non-fallback validation error")
					return 0, nil
				},
			}
		}
		preRng, err := guard.AppendNativeWaveParticipant(badMembers[2].Intent, true, false)
		if err != nil {
			t.Fatalf("pre-append badMembers[2]: %v", err)
		}
		recordTestAcceptedRange(t, prefix, preRng.First, preRng.Last)

		waveComp := badComps[0].(backenddb.NativeCommandWALWaveCompletion)
		assigned, unlock, err := waveComp.RegisterNativeCommandWALWave(badMembers)
		releaseGuard()
		if unlock != nil {
			unlock()
		}
		if err == nil || assigned != 0 {
			t.Fatalf("expected pre-LSN reject with assigned=0: assigned=%d err=%v", assigned, err)
		}
		for i := range badMembers {
			if !badMembers[i].Spare.Valid() {
				t.Fatalf("badMembers[%d].Spare was unexpectedly consumed/cancelled on assignedCount=0", i)
			}
			if cerr := badMembers[i].Spare.CancelAccepted(); cerr != nil {
				t.Fatalf("cancel preserved spare[%d]: %v", i, cerr)
			}
		}
	})

	t.Run("valid_vectored_wave_adopts_one_spare_and_completes", func(t *testing.T) {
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

		const m = 16
		comps := make([]backenddb.NativeCommandWALCompletion, m)
		members := make([]backenddb.NativeCommandWALWaveMember, m)
		for i := 0; i < m; i++ {
			c, err := database.PrepareNativeCommandWAL(256, true)
			if err != nil {
				t.Fatalf("PrepareNativeCommandWAL[%d]: %v", i, err)
			}
			sp, err := prefix.ReserveAccepted(false)
			if err != nil {
				t.Fatalf("ReserveAccepted[%d]: %v", i, err)
			}
			intent := makeKVWaveIntent(t, backend, fmt.Sprintf("ok-%02d", i), 256)
			comps[i] = c
			members[i] = backenddb.NativeCommandWALWaveMember{
				Completion: c,
				Guard:      guard,
				Intent:     intent,
				Spare:      sp,
				AppendFrame: func(bool) (uint64, error) {
					t.Fatalf("AppendFrame fallback must not execute for eligible vectored wave")
					return 0, nil
				},
			}
		}
		waveComp := comps[0].(backenddb.NativeCommandWALWaveCompletion)
		assigned, unlock, err := waveComp.RegisterNativeCommandWALWave(members)
		if err != nil {
			releaseGuard()
			if unlock != nil {
				unlock()
			}
			t.Fatalf("RegisterNativeCommandWALWave(m=%d): %v", m, err)
		}
		firstLSN := comps[0].(*nativePublicCommandWALCompletion).registration.assignedLSN
		recordTestAcceptedRange(t, prefix, firstLSN, firstLSN+uint64(m)-1)
		releaseGuard()
		unlock()

		if assigned != m {
			t.Fatalf("assigned = %d, want %d", assigned, m)
		}
		for i := range members {
			if members[i].Spare.Valid() {
				t.Fatalf("members[%d].Spare still valid after successful wave registration", i)
			}
		}
		database.commandWALGroupCommit.mu.Lock()
		hasPendingBarrier := database.commandWALGroupCommit.pendingBarrier.Valid()
		pendingCount := database.commandWALGroupCommit.pendingCount
		database.commandWALGroupCommit.mu.Unlock()
		if !hasPendingBarrier {
			t.Fatalf("expected group.pendingBarrier to hold adopted spare")
		}
		if pendingCount != m {
			t.Fatalf("pendingCount = %d, want %d", pendingCount, m)
		}
		firstTicket := comps[0].(*nativePublicCommandWALCompletion).registration.ticket
		for i := 0; i < m; i++ {
			mc := comps[i].(*nativePublicCommandWALCompletion)
			if mc.registration.assignedLSN != firstLSN+uint64(i) {
				t.Fatalf("member %d LSN = %d, want %d", i, mc.registration.assignedLSN, firstLSN+uint64(i))
			}
			if mc.registration.ticket != firstTicket+uint64(i) {
				t.Fatalf("member %d ticket = %d, want %d", i, mc.registration.ticket, firstTicket+uint64(i))
			}
		}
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
			if cerr := <-errCh; cerr != nil {
				t.Fatalf("CompleteNativeCommandWAL: %v", cerr)
			}
		}

		// Fallback compatibility: Intent == nil uses AppendFrame loop cleanly.
		fbComp, err := database.PrepareNativeCommandWAL(64, false)
		if err != nil {
			t.Fatalf("PrepareNativeCommandWAL(fb): %v", err)
		}
		defer fbComp.ReleaseNativeCommandWAL()
		fbComp2, err := database.PrepareNativeCommandWAL(64, false)
		if err != nil {
			t.Fatalf("PrepareNativeCommandWAL(fb2): %v", err)
		}
		defer fbComp2.ReleaseNativeCommandWAL()
		fbCalls := 0
		fbMembers := []backenddb.NativeCommandWALWaveMember{
			{
				Completion: fbComp,
				AppendFrame: func(bool) (uint64, error) {
					fbCalls++
					return firstLSN + m, nil
				},
				Spare: rootpublication.AcceptedTicket{},
			},
			{
				Completion: fbComp2,
				AppendFrame: func(bool) (uint64, error) {
					fbCalls++
					return firstLSN + m + 1, nil
				},
				Spare: rootpublication.AcceptedTicket{},
			},
		}
		fbWave := fbComp.(backenddb.NativeCommandWALWaveCompletion)
		assigned, unlock, err = fbWave.RegisterNativeCommandWALWave(fbMembers)
		if unlock != nil {
			unlock()
		}
		if err != nil || assigned != 2 || fbCalls != 2 {
			t.Fatalf("fallback wave: assigned=%d fbCalls=%d err=%v", assigned, fbCalls, err)
		}
		if _, err := fbComp.CompleteNativeCommandWAL(nil); err != nil {
			t.Fatalf("complete fbComp: %v", err)
		}
		if _, err := fbComp2.CompleteNativeCommandWAL(nil); err != nil {
			t.Fatalf("complete fbComp2: %v", err)
		}
	})
}

func TestRegisterPublicCommandWALNativeWave_PostAssignFailurePoisonsGroup(t *testing.T) {
	w10_5_RegisterNoopNativeCommand()
	opts := OptionsFor(ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 64 << 20
	opts.ValueLog.PointerThreshold = 1 << 30
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()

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

	// Poison the ticket space right before the wave so AppendNativeWaveParticipants
	// succeeds (assigned > 0) and registerCollectedWave fails post-assignment.
	database.commandWALGroupCommit.mu.Lock()
	database.commandWALGroupCommit.nextTicket = publicCommandWALFastRelaxedAppendedTicket - 2
	database.commandWALGroupCommit.mu.Unlock()

	const m = 4
	comps := make([]backenddb.NativeCommandWALCompletion, m)
	members := make([]backenddb.NativeCommandWALWaveMember, m)
	for i := 0; i < m; i++ {
		c, err := database.PrepareNativeCommandWAL(256, true)
		if err != nil {
			t.Fatalf("PrepareNativeCommandWAL[%d]: %v", i, err)
		}
		defer c.ReleaseNativeCommandWAL()
		sp, err := prefix.ReserveAccepted(false)
		if err != nil {
			t.Fatalf("ReserveAccepted[%d]: %v", i, err)
		}
		intent := makeKVWaveIntent(t, backend, fmt.Sprintf("poison-%d", i), 64)
		comps[i] = c
		members[i] = backenddb.NativeCommandWALWaveMember{
			Completion: c,
			Guard:      guard,
			Intent:     intent,
			Spare:      sp,
			AppendFrame: func(bool) (uint64, error) {
				t.Fatalf("AppendFrame must not run")
				return 0, nil
			},
		}
	}

	waveComp := comps[0].(backenddb.NativeCommandWALWaveCompletion)
	assigned, unlock, err := waveComp.RegisterNativeCommandWALWave(members)
	if unlock != nil {
		unlock()
	}
	if err == nil || assigned != m {
		t.Fatalf("expected post-assign failure with assigned=%d: assigned=%d err=%v", m, assigned, err)
	}
	for i := range members {
		if members[i].Spare.Valid() {
			t.Fatalf("members[%d].Spare was not cancelled after post-assign poison", i)
		}
	}
	database.commandWALGroupCommit.mu.Lock()
	termErr := database.commandWALGroupCommit.terminalErr
	database.commandWALGroupCommit.mu.Unlock()
	if termErr == nil {
		t.Fatalf("expected group.terminalErr to be poisoned after post-assign failure")
	}
	// Verify no false ACK on any member completion.
	for i, c := range comps {
		res, cerr := c.CompleteNativeCommandWAL(nil)
		if cerr == nil || res.PhysicalCompleted {
			t.Fatalf("member %d expected poisoned completion error, got res=%+v err=%v", i, res, cerr)
		}
	}
}

func BenchmarkNativeWaveCommandWALAppend(b *testing.B) {
	w10_5_RegisterNoopNativeCommand()
	for _, m := range []int{1, 8, 32} {
		for _, mode := range []string{"sequential", "vectored"} {
			b.Run(fmt.Sprintf("mode=%s/m=%d", mode, m), func(b *testing.B) {
				opts := OptionsFor(ProfileCommandWALDurable, b.TempDir())
				opts.MemtableMode = "cow_btree"
				opts.FlushThreshold = 64 << 20
				opts.ValueLog.PointerThreshold = 1 << 30
				database, err := Open(opts)
				if err != nil {
					b.Fatalf("Open: %v", err)
				}
				defer func() { _ = database.Close() }()

				backend, err := database.NativeSemanticBackend()
				if err != nil {
					b.Fatalf("NativeSemanticBackend: %v", err)
				}
				guard, err := backend.LockPrivateCOWStagingGuard(database.txnOwner)
				if err != nil {
					b.Fatalf("LockPrivateCOWStagingGuard: %v", err)
				}
				releaseGuard := func() {
					if guard != nil {
						guard.Release()
						guard = nil
					}
				}
				defer releaseGuard()

				payloads := make([][]byte, m)
				pad := bytes.Repeat([]byte("a"), 512)
				for i := 0; i < m; i++ {
					payload, err := commitlog.EncodeCollectionInsertBatchByIDPayload("bench", []commitlog.CollectionDocument{{
						ID:       []byte(fmt.Sprintf("id-%02d", i)),
						Document: []byte(fmt.Sprintf(`{"id":"id-%02d","p":"%s"}`, i, pad)),
					}})
					if err != nil {
						b.Fatalf("encode: %v", err)
					}
					payloads[i] = payload
				}

				comps := make([]backenddb.NativeCommandWALCompletion, m)
				members := make([]backenddb.NativeCommandWALWaveMember, m)
				intents := make([]*backenddb.CommandWALIntent, m)
				// Flush/rotate periodically outside timer so fixed-container WAL stays
				// inside its active 4 MiB segment and never hits a segment-boundary
				// fallback inside the timed region.
				flushEvery := max(1, 1024/m)
				var fbCalls int
				b.ResetTimer()
				b.ReportAllocs()
				for iter := 0; iter < b.N; iter++ {
					b.StopTimer()
					if iter > 0 && iter%flushEvery == 0 {
						releaseGuard()
						if rerr := backend.RotateCommandWALActiveSegment(false); rerr != nil {
							b.Fatalf("RotateCommandWALActiveSegment: %v", rerr)
						}
						guard, err = backend.LockPrivateCOWStagingGuard(database.txnOwner)
						if err != nil {
							b.Fatalf("re-LockPrivateCOWStagingGuard: %v", err)
						}
					}
					for i := 0; i < m; i++ {
						c, err := database.PrepareNativeCommandWAL(len(payloads[i]), true)
						if err != nil {
							b.Fatalf("Prepare: %v", err)
						}
						intent, err := backend.NewTrustedCommandWALIntent(
							commitlog.CommandKindCollectionInsertBatchByID,
							commitlog.CommandScopeCollection,
							commitlog.PayloadFormatCollectionInsertBatchByIDV1,
							payloads[i],
						)
						if err != nil {
							b.Fatalf("NewTrustedCommandWALIntent: %v", err)
						}
						intent.PrecomputePayloadCRC()
						comps[i] = c
						intents[i] = intent
						idx := i
						members[i] = backenddb.NativeCommandWALWaveMember{
							Completion: c,
							AppendFrame: func(syncOrCap bool) (uint64, error) {
								fbCalls++
								r, err := guard.AppendNativeWaveParticipant(intents[idx], true, syncOrCap)
								return r.First, err
							},
						}
						if mode == "vectored" {
							members[i].Guard = guard
							members[i].Intent = intent
						}
					}
					waveComp := comps[0].(backenddb.NativeCommandWALWaveCompletion)
					b.StartTimer()
					assigned, unlock, err := waveComp.RegisterNativeCommandWALWave(members)
					if unlock != nil {
						unlock()
					}
					b.StopTimer()
					if err != nil || assigned != m {
						b.Fatalf("RegisterNativeCommandWALWave: assigned=%d err=%v", assigned, err)
					}
					if mode == "vectored" && m >= 2 && fbCalls != 0 {
						b.Fatalf("vectored benchmark unexpectedly hit AppendFrame fallback (%d calls)", fbCalls)
					}
					// Reset pending wave state between iterations without fsyncing so
					// the benchmark isolates wave WAL append + group-commit registration.
					database.commandWALGroupCommit.mu.Lock()
					bar := database.commandWALGroupCommit.pendingBarrier
					database.commandWALGroupCommit.pendingBarrier = rootpublication.AcceptedTicket{}
					database.commandWALGroupCommit.pendingCount = 0
					database.commandWALGroupCommit.pendingCommits = 0
					database.commandWALGroupCommit.pendingBytes = 0
					database.commandWALGroupCommit.pendingFirstTicket = 0
					database.commandWALGroupCommit.pendingDeadline = time.Time{}
					database.commandWALGroupCommit.pendingLastJoin = time.Time{}
					database.commandWALGroupCommit.pendingQueuedBehindLeader = false
					database.commandWALGroupCommit.pendingBulkCohort = false
					database.commandWALGroupCommit.pendingSealed = false
					database.commandWALGroupCommit.pendingTriggered = false
					database.commandWALGroupCommit.setCompletedTicketLocked(database.commandWALGroupCommit.nextTicket)
					database.commandWALGroupCommit.setPublishTicketLocked(database.commandWALGroupCommit.nextTicket + 1)
					database.commandWALGroupCommit.mu.Unlock()
					if bar.Valid() {
						if cerr := bar.CancelAccepted(); cerr != nil {
							b.Fatalf("cancel bench barrier: %v", cerr)
						}
					}
					for i := 0; i < m; i++ {
						mc := comps[i].(*nativePublicCommandWALCompletion)
						mc.registration = publicCommandWALRegistration{}
						mc.db = nil
					}
				}
				b.ReportMetric(float64(fbCalls)/float64(b.N), "fallbacks/op")
			})
		}
	}
}
