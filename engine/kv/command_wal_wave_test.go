package kv

import (
	"bytes"
	"errors"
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
		acquireGuard := func() (*backenddb.CommandWALStagingGuardV1, error) {
			return guard, nil
		}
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
				Completion:  c,
				Intent:      intent,
				SharesGuard: true,
				Spare:       sp,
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

		waveComp := badComps[0].(backenddb.NativeCommandWALVectoredWaveCompletion)
		assigned, unlock, err := waveComp.RegisterNativeCommandWALWaveWithGuard(badMembers, acquireGuard)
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
		recorded := make([]backenddb.CommandWALLSNRange, m)
		acquireGuard := func() (*backenddb.CommandWALStagingGuardV1, error) {
			return guard, nil
		}
		nativeWaveSupported := commitlog.NativeWritevSupported() || commitlog.FixedWALCreationSupported()
		fbCalls := 0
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
			idx := i
			comps[i] = c
			members[i] = backenddb.NativeCommandWALWaveMember{
				Completion:  c,
				Intent:      intent,
				SharesGuard: true,
				Spare:       sp,
				RecordAssigned: func(r backenddb.CommandWALLSNRange, rerr error) error {
					if rerr != nil {
						return fmt.Errorf("unexpected append err for member %d: %w", idx, rerr)
					}
					recorded[idx] = r
					return nil
				},
				AppendFrame: func(syncOrCap bool) (uint64, error) {
					if nativeWaveSupported {
						t.Fatalf("AppendFrame fallback must not execute for eligible vectored wave")
					}
					fbCalls++
					r, err := guard.AppendNativeWaveParticipant(intent, true, syncOrCap)
					recorded[idx] = r
					return r.First, err
				},
			}
		}
		waveComp := comps[0].(backenddb.NativeCommandWALVectoredWaveCompletion)
		assigned, unlock, err := waveComp.RegisterNativeCommandWALWaveWithGuard(members, acquireGuard)
		waveUnlock := unlock
		releaseWave := func() {
			releaseGuard()
			if waveUnlock != nil {
				fn := waveUnlock
				waveUnlock = nil
				fn()
			}
		}
		defer releaseWave()
		if err != nil {
			releaseWave()
			t.Fatalf("RegisterNativeCommandWALWave(m=%d): %v", m, err)
		}
		firstLSN := comps[0].(*nativePublicCommandWALCompletion).registration.assignedLSN
		for i := 0; i < m; i++ {
			want := backenddb.CommandWALLSNRange{First: firstLSN + uint64(i), Last: firstLSN + uint64(i)}
			if recorded[i] != want {
				t.Fatalf("RecordAssigned[%d] = %+v, want %+v", i, recorded[i], want)
			}
		}
		recordTestAcceptedRange(t, prefix, firstLSN, firstLSN+uint64(m)-1)
		releaseWave()

		if assigned != m {
			t.Fatalf("assigned = %d, want %d", assigned, m)
		}
		if nativeWaveSupported && fbCalls != 0 {
			t.Fatalf("fbCalls = %d, want 0", fbCalls)
		}
		if !nativeWaveSupported && fbCalls != m {
			t.Fatalf("unsupported platform expected fbCalls = %d, got %d", m, fbCalls)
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
		fbCalls = 0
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

	t.Run("all_relaxed_vectored_wave_uses_has_bridge_true", func(t *testing.T) {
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

		const m = 8
		comps := make([]backenddb.NativeCommandWALCompletion, m)
		members := make([]backenddb.NativeCommandWALWaveMember, m)
		recorded := make([]backenddb.CommandWALLSNRange, m)
		acquireGuard := func() (*backenddb.CommandWALStagingGuardV1, error) {
			return guard, nil
		}
		nativeWaveSupported := commitlog.NativeWritevSupported() || commitlog.FixedWALCreationSupported()
		fbCalls := 0
		for i := 0; i < m; i++ {
			c, err := database.PrepareNativeCommandWAL(256, false)
			if err != nil {
				t.Fatalf("PrepareNativeCommandWAL[%d]: %v", i, err)
			}
			intent := makeKVWaveIntent(t, backend, fmt.Sprintf("rel-%02d", i), 128)
			idx := i
			comps[i] = c
			members[i] = backenddb.NativeCommandWALWaveMember{
				Completion:  c,
				Intent:      intent,
				SharesGuard: true,
				RecordAssigned: func(r backenddb.CommandWALLSNRange, rerr error) error {
					if rerr != nil {
						return rerr
					}
					recorded[idx] = r
					return nil
				},
				AppendFrame: func(syncOrCap bool) (uint64, error) {
					if nativeWaveSupported {
						t.Fatalf("all-relaxed wave must NOT fall back to AppendFrame")
					}
					fbCalls++
					r, err := guard.AppendNativeWaveParticipant(intent, true, syncOrCap)
					recorded[idx] = r
					return r.First, err
				},
			}
		}
		waveComp := comps[0].(backenddb.NativeCommandWALVectoredWaveCompletion)
		assigned, unlock, err := waveComp.RegisterNativeCommandWALWaveWithGuard(members, acquireGuard)
		waveUnlock := unlock
		releaseWave := func() {
			releaseGuard()
			if waveUnlock != nil {
				fn := waveUnlock
				waveUnlock = nil
				fn()
			}
		}
		defer releaseWave()
		if err != nil {
			releaseWave()
			t.Fatalf("RegisterNativeCommandWALWave(relaxed m=%d): %v", m, err)
		}
		firstLSN := comps[0].(*nativePublicCommandWALCompletion).registration.assignedLSN
		recordTestAcceptedRange(t, prefix, firstLSN, firstLSN+uint64(m)-1)
		releaseWave()
		if assigned != m {
			t.Fatalf("assigned = %d, want %d", assigned, m)
		}
		if nativeWaveSupported && fbCalls != 0 {
			t.Fatalf("fbCalls = %d, want 0", fbCalls)
		}
		if !nativeWaveSupported && fbCalls != m {
			t.Fatalf("unsupported platform expected fbCalls = %d, got %d", m, fbCalls)
		}
		for i := 0; i < m; i++ {
			want := backenddb.CommandWALLSNRange{First: firstLSN + uint64(i), Last: firstLSN + uint64(i)}
			if recorded[i] != want {
				t.Fatalf("RecordAssigned[%d] = %+v, want %+v", i, recorded[i], want)
			}
			if _, cerr := comps[i].CompleteNativeCommandWAL(nil); cerr != nil {
				t.Fatalf("CompleteNativeCommandWAL[%d]: %v", i, cerr)
			}
		}
	})

	t.Run("record_assigned_error_poisons_group_and_cancels_spares", func(t *testing.T) {
		if !commitlog.NativeWritevSupported() && !commitlog.FixedWALCreationSupported() {
			t.Skip("vectored command WAL wave unsupported on this platform")
		}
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

		const m = 4
		injected := errors.New("injected RecordAssigned failure")
		comps := make([]backenddb.NativeCommandWALCompletion, m)
		members := make([]backenddb.NativeCommandWALWaveMember, m)
		calls := 0
		acquireGuard := func() (*backenddb.CommandWALStagingGuardV1, error) {
			return guard, nil
		}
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
			intent := makeKVWaveIntent(t, backend, fmt.Sprintf("rec-err-%d", i), 64)
			idx := i
			comps[i] = c
			members[i] = backenddb.NativeCommandWALWaveMember{
				Completion:  c,
				Intent:      intent,
				SharesGuard: true,
				Spare:       sp,
				RecordAssigned: func(backenddb.CommandWALLSNRange, error) error {
					calls++
					if idx == 2 {
						return injected
					}
					return nil
				},
				AppendFrame: func(bool) (uint64, error) {
					t.Fatalf("AppendFrame must not run")
					return 0, nil
				},
			}
		}
		waveComp := comps[0].(backenddb.NativeCommandWALVectoredWaveCompletion)
		assigned, unlock, err := waveComp.RegisterNativeCommandWALWaveWithGuard(members, acquireGuard)
		releaseGuard()
		if unlock != nil {
			unlock()
		}
		if !errors.Is(err, injected) || assigned != m {
			t.Fatalf("expected injected RecordAssigned error with assigned=%d: assigned=%d err=%v", m, assigned, err)
		}
		if calls != m {
			t.Fatalf("RecordAssigned calls = %d, want %d (must record every assigned member)", calls, m)
		}
		for i := range members {
			if members[i].Spare.Valid() {
				t.Fatalf("members[%d].Spare still valid after post-assign RecordAssigned error", i)
			}
		}
		database.commandWALGroupCommit.mu.Lock()
		termErr := database.commandWALGroupCommit.terminalErr
		database.commandWALGroupCommit.mu.Unlock()
		if !errors.Is(termErr, injected) {
			t.Fatalf("group.terminalErr = %v, want %v", termErr, injected)
		}
		for i, c := range comps {
			res, cerr := c.CompleteNativeCommandWAL(nil)
			if cerr == nil || res.PhysicalCompleted {
				t.Fatalf("member %d expected fail-closed error, got res=%+v err=%v", i, res, cerr)
			}
		}
	})

	t.Run("record_assigned_panic_poisons_group_and_cancels_spares", func(t *testing.T) {
		if !commitlog.NativeWritevSupported() && !commitlog.FixedWALCreationSupported() {
			t.Skip("vectored command WAL wave unsupported on this platform")
		}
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
		defer guard.Release()

		prefix, _, err := backend.PrivateCOWAcceptedPrefix(database.txnOwner)
		if err != nil {
			t.Fatalf("PrivateCOWAcceptedPrefix: %v", err)
		}

		const m = 4
		comps := make([]backenddb.NativeCommandWALCompletion, m)
		members := make([]backenddb.NativeCommandWALWaveMember, m)
		acquireGuard := func() (*backenddb.CommandWALStagingGuardV1, error) {
			return guard, nil
		}
		var recCalls int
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
			intent := makeKVWaveIntent(t, backend, fmt.Sprintf("rec-panic-%d", i), 64)
			idx := i
			comps[i] = c
			members[i] = backenddb.NativeCommandWALWaveMember{
				Completion:  c,
				Intent:      intent,
				SharesGuard: true,
				Spare:       sp,
				RecordAssigned: func(backenddb.CommandWALLSNRange, error) error {
					recCalls++
					if idx == 1 {
						panic("injected RecordAssigned panic")
					}
					return nil
				},
				AppendFrame: func(bool) (uint64, error) {
					t.Fatalf("AppendFrame must not run")
					return 0, nil
				},
			}
		}

		liveBefore := database.commandWALLiveFrames.Load()
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_, _, _ = comps[0].(backenddb.NativeCommandWALVectoredWaveCompletion).RegisterNativeCommandWALWaveWithGuard(members, acquireGuard)
		}()
		if recovered != "injected RecordAssigned panic" {
			t.Fatalf("panic = %v, want injected RecordAssigned panic", recovered)
		}
		if recCalls != 2 {
			t.Fatalf("RecordAssigned calls = %d, want 2 (must not re-enter after panic)", recCalls)
		}
		if gotDelta := database.commandWALLiveFrames.Load() - liveBefore; gotDelta != m {
			t.Fatalf("commandWALLiveFrames delta = %d, want %d (must not double-count on panic unwind)", gotDelta, m)
		}
		// Verify public gates were released cleanly on unwind.
		database.commandWALPublicOperationGate.Lock()
		database.commandWALPublicPublishMu.Lock()
		database.commandWALPublicPublishMu.Unlock()
		database.commandWALPublicOperationGate.Unlock()

		for i := range members {
			if members[i].Spare.Valid() {
				t.Fatalf("members[%d].Spare still valid after post-assign RecordAssigned panic", i)
			}
		}
		database.commandWALGroupCommit.mu.Lock()
		termErr := database.commandWALGroupCommit.terminalErr
		database.commandWALGroupCommit.mu.Unlock()
		if !errors.Is(termErr, backenddb.ErrCommandWALRejected) {
			t.Fatalf("group.terminalErr = %v, want %v", termErr, backenddb.ErrCommandWALRejected)
		}
		for i, c := range comps {
			res, cerr := c.CompleteNativeCommandWAL(nil)
			if cerr == nil || res.PhysicalCompleted {
				t.Fatalf("member %d expected fail-closed error after panic, got res=%+v err=%v", i, res, cerr)
			}
		}
	})

	t.Run("cross_db_guard_rejected_fail_closed", func(t *testing.T) {
		opts1 := OptionsFor(ProfileCommandWALDurable, t.TempDir())
		opts1.MemtableMode = "cow_btree"
		opts1.FlushThreshold = 64 << 20
		opts1.ValueLog.PointerThreshold = 1 << 30
		db1, err := Open(opts1)
		if err != nil {
			t.Fatalf("Open db1: %v", err)
		}
		defer func() { _ = db1.Close() }()

		opts2 := OptionsFor(ProfileCommandWALDurable, t.TempDir())
		opts2.MemtableMode = "cow_btree"
		opts2.FlushThreshold = 64 << 20
		opts2.ValueLog.PointerThreshold = 1 << 30
		db2, err := Open(opts2)
		if err != nil {
			t.Fatalf("Open db2: %v", err)
		}
		defer func() { _ = db2.Close() }()

		b1, err := db1.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("db1 NativeSemanticBackend: %v", err)
		}
		b2, err := db2.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("db2 NativeSemanticBackend: %v", err)
		}
		guard2, err := b2.LockPrivateCOWStagingGuard(db2.txnOwner)
		if err != nil {
			t.Fatalf("db2 LockPrivateCOWStagingGuard: %v", err)
		}
		defer guard2.Release()

		prefix1, _, err := b1.PrivateCOWAcceptedPrefix(db1.txnOwner)
		if err != nil {
			t.Fatalf("db1 PrivateCOWAcceptedPrefix: %v", err)
		}
		next1Before := b1.CommandWALNextLSN()
		next2Before := b2.CommandWALNextLSN()

		const m = 2
		comps := make([]backenddb.NativeCommandWALCompletion, m)
		members := make([]backenddb.NativeCommandWALWaveMember, m)
		acquireGuard2 := func() (*backenddb.CommandWALStagingGuardV1, error) {
			return guard2, nil
		}
		for i := 0; i < m; i++ {
			c, err := db1.PrepareNativeCommandWAL(256, true)
			if err != nil {
				t.Fatalf("PrepareNativeCommandWAL[%d]: %v", i, err)
			}
			defer c.ReleaseNativeCommandWAL()
			sp, err := prefix1.ReserveAccepted(false)
			if err != nil {
				t.Fatalf("ReserveAccepted[%d]: %v", i, err)
			}
			intent := makeKVWaveIntent(t, b1, fmt.Sprintf("xdb-%d", i), 64)
			comps[i] = c
			members[i] = backenddb.NativeCommandWALWaveMember{
				Completion:  c,
				Intent:      intent,
				SharesGuard: true,
				Spare:       sp,
				AppendFrame: func(bool) (uint64, error) {
					t.Fatalf("AppendFrame must not run on cross-DB guard mismatch")
					return 0, nil
				},
			}
		}

		waveComp := comps[0].(backenddb.NativeCommandWALVectoredWaveCompletion)
		assigned, unlock, err := waveComp.RegisterNativeCommandWALWaveWithGuard(members, acquireGuard2)
		if unlock != nil {
			unlock()
		}
		if !errors.Is(err, backenddb.ErrCommandWALRejected) || assigned != 0 {
			t.Fatalf("cross-DB guard expected ErrCommandWALRejected with assigned=0: assigned=%d err=%v", assigned, err)
		}
		if b1.CommandWALNextLSN() != next1Before || b2.CommandWALNextLSN() != next2Before {
			t.Fatalf("cross-DB guard advanced LSNs: db1 %d->%d db2 %d->%d", next1Before, b1.CommandWALNextLSN(), next2Before, b2.CommandWALNextLSN())
		}
		for i := range members {
			if !members[i].Spare.Valid() {
				t.Fatalf("members[%d].Spare unexpectedly consumed on cross-DB guard reject", i)
			}
			if cerr := members[i].Spare.CancelAccepted(); cerr != nil {
				t.Fatalf("cancel spare[%d]: %v", i, cerr)
			}
		}
	})

	t.Run("acquire_guard_runs_under_public_gates_and_preserves_spares_on_error", func(t *testing.T) {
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
		prefix, _, err := backend.PrivateCOWAcceptedPrefix(database.txnOwner)
		if err != nil {
			t.Fatalf("PrivateCOWAcceptedPrefix: %v", err)
		}

		// (a) AcquireGuard error returns assignedCount==0 with all spares intact.
		acqErr := errors.New("injected AcquireGuard failure")
		const m = 4
		errComps := make([]backenddb.NativeCommandWALCompletion, m)
		errMembers := make([]backenddb.NativeCommandWALWaveMember, m)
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
			intent := makeKVWaveIntent(t, backend, fmt.Sprintf("acq-err-%d", i), 64)
			errComps[i] = c
			errMembers[i] = backenddb.NativeCommandWALWaveMember{
				Completion:  c,
				Intent:      intent,
				SharesGuard: true,
				Spare:       sp,
				AppendFrame: func(bool) (uint64, error) {
					t.Fatalf("AppendFrame must not run on AcquireGuard error")
					return 0, nil
				},
			}
		}
		assigned, unlock, err := errComps[0].(backenddb.NativeCommandWALVectoredWaveCompletion).RegisterNativeCommandWALWaveWithGuard(
			errMembers,
			func() (*backenddb.CommandWALStagingGuardV1, error) {
				return nil, acqErr
			},
		)
		if unlock != nil {
			unlock()
		}
		if !errors.Is(err, acqErr) || assigned != 0 {
			t.Fatalf("AcquireGuard error expected assigned=0: assigned=%d err=%v", assigned, err)
		}
		for i := range errMembers {
			if !errMembers[i].Spare.Valid() {
				t.Fatalf("errMembers[%d].Spare unexpectedly consumed", i)
			}
			if cerr := errMembers[i].Spare.CancelAccepted(); cerr != nil {
				t.Fatalf("cancel spare[%d]: %v", i, cerr)
			}
		}

		// (b) Valid AcquireGuard succeeds via vectored path without AppendFrame.
		var heldGuard *backenddb.CommandWALStagingGuardV1
		acqCalls := 0
		comps := make([]backenddb.NativeCommandWALCompletion, m)
		members := make([]backenddb.NativeCommandWALWaveMember, m)
		recorded := make([]backenddb.CommandWALLSNRange, m)
		acquire := func() (*backenddb.CommandWALStagingGuardV1, error) {
			acqCalls++
			g, err := backend.LockPrivateCOWStagingGuard(database.txnOwner)
			if err != nil {
				return nil, err
			}
			heldGuard = g
			return g, nil
		}
		nativeWaveSupported := commitlog.NativeWritevSupported() || commitlog.FixedWALCreationSupported()
		for i := 0; i < m; i++ {
			c, err := database.PrepareNativeCommandWAL(256, true)
			if err != nil {
				t.Fatalf("PrepareNativeCommandWAL[%d]: %v", i, err)
			}
			sp, err := prefix.ReserveAccepted(false)
			if err != nil {
				t.Fatalf("ReserveAccepted[%d]: %v", i, err)
			}
			intent := makeKVWaveIntent(t, backend, fmt.Sprintf("acq-ok-%d", i), 128)
			idx := i
			comps[i] = c
			members[i] = backenddb.NativeCommandWALWaveMember{
				Completion:  c,
				Intent:      intent,
				SharesGuard: true,
				Spare:       sp,
				RecordAssigned: func(r backenddb.CommandWALLSNRange, rerr error) error {
					if rerr != nil {
						return rerr
					}
					recorded[idx] = r
					return nil
				},
				AppendFrame: func(syncOrCap bool) (uint64, error) {
					if nativeWaveSupported {
						t.Fatalf("AppendFrame must not run when AcquireGuard succeeds")
					}
					r, err := heldGuard.AppendNativeWaveParticipant(intent, true, syncOrCap)
					recorded[idx] = r
					return r.First, err
				},
			}
		}
		assigned, unlock, err = comps[0].(backenddb.NativeCommandWALVectoredWaveCompletion).RegisterNativeCommandWALWaveWithGuard(members, acquire)
		waveUnlock := unlock
		releaseWave := func() {
			if heldGuard != nil {
				g := heldGuard
				heldGuard = nil
				g.Release()
			}
			if waveUnlock != nil {
				fn := waveUnlock
				waveUnlock = nil
				fn()
			}
		}
		defer releaseWave()
		if err != nil {
			releaseWave()
			t.Fatalf("RegisterNativeCommandWALWave(AcquireGuard): %v", err)
		}
		firstLSN := comps[0].(*nativePublicCommandWALCompletion).registration.assignedLSN
		recordTestAcceptedRange(t, prefix, firstLSN, firstLSN+uint64(m)-1)
		releaseWave()
		if assigned != m || acqCalls != 1 {
			t.Fatalf("assigned=%d acqCalls=%d, want %d and 1", assigned, acqCalls, m)
		}
		for i := 0; i < m; i++ {
			want := backenddb.CommandWALLSNRange{First: firstLSN + uint64(i), Last: firstLSN + uint64(i)}
			if recorded[i] != want {
				t.Fatalf("recorded[%d] = %+v, want %+v", i, recorded[i], want)
			}
			res, cerr := comps[i].CompleteNativeCommandWAL(nil)
			if cerr != nil || !res.PhysicalCompleted {
				t.Fatalf("CompleteNativeCommandWAL[%d]: res=%+v err=%v", i, res, cerr)
			}
		}
	})

	t.Run("missing_shares_guard_falls_back_sequential", func(t *testing.T) {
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
		prefix, _, err := backend.PrivateCOWAcceptedPrefix(database.txnOwner)
		if err != nil {
			t.Fatalf("PrivateCOWAcceptedPrefix: %v", err)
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

		const m = 2
		comps := make([]backenddb.NativeCommandWALCompletion, m)
		members := make([]backenddb.NativeCommandWALWaveMember, m)
		fbCalls := 0
		for i := 0; i < m; i++ {
			c, err := database.PrepareNativeCommandWAL(256, true)
			if err != nil {
				t.Fatalf("PrepareNativeCommandWAL[%d]: %v", i, err)
			}
			sp, err := prefix.ReserveAccepted(false)
			if err != nil {
				t.Fatalf("ReserveAccepted[%d]: %v", i, err)
			}
			intent := makeKVWaveIntent(t, backend, fmt.Sprintf("nog-%d", i), 64)
			comps[i] = c
			members[i] = backenddb.NativeCommandWALWaveMember{
				Completion:  c,
				Intent:      intent,
				SharesGuard: i == 0, // member 1 does NOT declare shared guard membership
				Spare:       sp,
				AppendFrame: func(bool) (uint64, error) {
					fbCalls++
					r, err := guard.AppendNativeWaveParticipant(intent, true, false)
					return r.First, err
				},
			}
		}
		assigned, unlock, err := comps[0].(backenddb.NativeCommandWALVectoredWaveCompletion).RegisterNativeCommandWALWaveWithGuard(
			members,
			func() (*backenddb.CommandWALStagingGuardV1, error) {
				t.Fatalf("acquireGuard must NOT be called when member lacks SharesGuard membership")
				return nil, nil
			},
		)
		waveUnlock := unlock
		releaseWave := func() {
			releaseGuard()
			if waveUnlock != nil {
				fn := waveUnlock
				waveUnlock = nil
				fn()
			}
		}
		defer releaseWave()
		if err != nil || assigned != m || fbCalls != m {
			t.Fatalf("expected sequential fallback: assigned=%d fbCalls=%d err=%v", assigned, fbCalls, err)
		}
		firstLSN := comps[0].(*nativePublicCommandWALCompletion).registration.assignedLSN
		recordTestAcceptedRange(t, prefix, firstLSN, firstLSN+uint64(m)-1)
		releaseWave()
		for i := 0; i < m; i++ {
			if _, cerr := comps[i].CompleteNativeCommandWAL(nil); cerr != nil {
				t.Fatalf("CompleteNativeCommandWAL[%d]: %v", i, cerr)
			}
		}
	})
}

func TestRegisterPublicCommandWALNativeWave_PostAssignFailurePoisonsGroup(t *testing.T) {
	if !commitlog.NativeWritevSupported() && !commitlog.FixedWALCreationSupported() {
		t.Skip("vectored command WAL wave unsupported on this platform")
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
	acquireGuard := func() (*backenddb.CommandWALStagingGuardV1, error) {
		return guard, nil
	}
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
			Completion:  c,
			Intent:      intent,
			SharesGuard: true,
			Spare:       sp,
			AppendFrame: func(bool) (uint64, error) {
				t.Fatalf("AppendFrame must not run")
				return 0, nil
			},
		}
	}

	waveComp := comps[0].(backenddb.NativeCommandWALVectoredWaveCompletion)
	assigned, unlock, err := waveComp.RegisterNativeCommandWALWaveWithGuard(members, acquireGuard)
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

				acquireGuard := func() (*backenddb.CommandWALStagingGuardV1, error) {
					return guard, nil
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
							members[i].Intent = intent
							members[i].SharesGuard = true
						}
					}
					b.StartTimer()
					var (
						assigned int
						unlock   func()
					)
					if mode == "vectored" {
						waveComp := comps[0].(backenddb.NativeCommandWALVectoredWaveCompletion)
						assigned, unlock, err = waveComp.RegisterNativeCommandWALWaveWithGuard(members, acquireGuard)
					} else {
						waveComp := comps[0].(backenddb.NativeCommandWALWaveCompletion)
						assigned, unlock, err = waveComp.RegisterNativeCommandWALWave(members)
					}
					if unlock != nil {
						unlock()
					}
					b.StopTimer()
					if err != nil || assigned != m {
						b.Fatalf("RegisterNativeCommandWALWave: assigned=%d err=%v", assigned, err)
					}
					nativeWaveSupported := commitlog.NativeWritevSupported() || commitlog.FixedWALCreationSupported()
					if mode == "vectored" && m >= 2 && nativeWaveSupported && fbCalls != 0 {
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
