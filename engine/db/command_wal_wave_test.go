package db

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"

	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/transactionowner"
)

var waveTestRegisterOnce sync.Once

func registerWaveTestNativeCommand() {
	waveTestRegisterOnce.Do(func() {
		defer func() { _ = recover() }()
		RegisterCommandWALReplayHandlerWithOptions(
			commitlog.CommandKindCollectionInsertBatchByID,
			func(*DB, commitlog.CommandEnvelope) error { return nil },
			CommandWALReplayHandlerOptions{
				NativePrepare: func(*DB, commitlog.CommandEnvelope, NativeSemanticState, *Snapshot, *StableResourceCaptureLease) (*NativePreparedPublication, error) {
					return nil, ErrNativeSemanticUnsupported
				},
			},
		)
	})
}

func openWaveTestDB(t *testing.T) (*DB, *transactionowner.Owner) {
	t.Helper()
	registerWaveTestNativeCommand()
	dir := t.TempDir()
	if err := SaveFormatConfig(dir, FormatConfig{
		RequiredFeatures:  []string{RequiredFeatureCommandWALV1},
		DurabilityProfile: ProfileCommandWALDurable,
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	owner := transactionowner.New()
	d, err := OpenForNativeSemanticOwner(Options{
		Dir:                    dir,
		CommandWAL:             true,
		Durability:             DurabilityDurable,
		ResolvedProfile:        ProfileCommandWALDurable,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("OpenForNativeSemanticOwner: %v", err)
	}
	if err := d.BindPrivateCOWOwner(owner); err != nil {
		_ = d.Close()
		t.Fatalf("BindPrivateCOWOwner: %v", err)
	}
	basis, ok := d.StateToken()
	if !ok {
		_ = d.Close()
		t.Fatalf("StateToken unavailable")
	}
	if err := d.ActivatePrivateCOWSemanticOwner(owner, basis); err != nil {
		_ = d.Close()
		t.Fatalf("ActivatePrivateCOWSemanticOwner: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d, owner
}

func makeWaveTestIntent(t *testing.T, d *DB, id string) *CommandWALIntent {
	t.Helper()
	payload, err := commitlog.EncodeCollectionInsertBatchByIDPayload("wave_db", []commitlog.CollectionDocument{{
		ID:       []byte(id),
		Document: []byte(fmt.Sprintf(`{"id":%q}`, id)),
	}})
	if err != nil {
		t.Fatalf("encode payload %s: %v", id, err)
	}
	intent, err := d.NewTrustedCommandWALIntent(
		commitlog.CommandKindCollectionInsertBatchByID,
		commitlog.CommandScopeCollection,
		commitlog.PayloadFormatCollectionInsertBatchByIDV1,
		payload,
	)
	if err != nil {
		t.Fatalf("NewTrustedCommandWALIntent(%s): %v", id, err)
	}
	intent.PrecomputePayloadCRC()
	return intent
}

func TestAppendNativeWaveParticipants_PreLSNRejectAndRecoveryParity(t *testing.T) {
	d, owner := openWaveTestDB(t)

	guard, err := d.LockPrivateCOWStagingGuard(owner)
	if err != nil {
		t.Fatalf("LockPrivateCOWStagingGuard: %v", err)
	}
	defer guard.Release()

	// 1. Pre-LSN rejection when member k > 0 is invalid (already staged / nil / duplicate).
	intentsBad := make([]*CommandWALIntent, 4)
	for i := range intentsBad {
		intentsBad[i] = makeWaveTestIntent(t, d, fmt.Sprintf("bad-%d", i))
	}
	intentsBad[2].inner.staged = true

	rng, assigned, err := guard.AppendNativeWaveParticipants(intentsBad, true, false)
	if err == nil || assigned != 0 || rng.First != 0 || rng.Last != 0 {
		t.Fatalf("staged member k=2 expected pre-LSN reject: rng=%+v assigned=%d err=%v", rng, assigned, err)
	}
	for i, it := range intentsBad {
		if it.AssignedLSN() != 0 {
			t.Fatalf("intent[%d] got LSN %d after pre-LSN reject", i, it.AssignedLSN())
		}
	}

	// Duplicate pointer check.
	dupIntent := makeWaveTestIntent(t, d, "dup")
	rng, assigned, err = guard.AppendNativeWaveParticipants([]*CommandWALIntent{dupIntent, dupIntent}, true, false)
	if err == nil || assigned != 0 || rng.First != 0 || dupIntent.AssignedLSN() != 0 {
		t.Fatalf("duplicate intent expected pre-LSN reject: rng=%+v assigned=%d err=%v", rng, assigned, err)
	}

	// 2. Valid m=16 wave appends contiguously under one guard hold and survives flush+scan.
	beforeAppendCount := d.commandWALAppendCount.Load()
	beforePayloadCount := d.commandWALAppendPayloadCount.Load()
	beforeLiveAccepted := d.commandWALLiveAccepted.Load()
	const m = 16
	intents := make([]*CommandWALIntent, m)
	for i := range intents {
		intents[i] = makeWaveTestIntent(t, d, fmt.Sprintf("ok-%02d", i))
	}
	rng, assigned, err = guard.AppendNativeWaveParticipants(intents, true, false)
	if !commitlog.NativeWritevSupported() && !commitlog.FixedWALCreationSupported() {
		if !errors.Is(err, commitlog.ErrCommandWaveFallback) || assigned != 0 || rng.First != 0 {
			t.Fatalf("unsupported platform expected ErrCommandWaveFallback with assigned=0: rng=%+v assigned=%d err=%v", rng, assigned, err)
		}
		return
	}
	if err != nil {
		t.Fatalf("AppendNativeWaveParticipants(m=%d): %v", m, err)
	}
	if assigned != m || rng.First == 0 || rng.Last != rng.First+m-1 {
		t.Fatalf("unexpected range/assigned: rng=%+v assigned=%d", rng, assigned)
	}
	if got := d.commandWALAppendCount.Load() - beforeAppendCount; got != m {
		t.Fatalf("commandWALAppendCount delta = %d, want %d", got, m)
	}
	if got := d.commandWALAppendPayloadCount.Load() - beforePayloadCount; got != m {
		t.Fatalf("commandWALAppendPayloadCount delta = %d, want %d", got, m)
	}
	if got := d.commandWALLiveAccepted.Load() - beforeLiveAccepted; got != m {
		t.Fatalf("commandWALLiveAccepted delta = %d, want %d", got, m)
	}
	if got := d.commandWALLiveAcceptedMax.Load(); got != rng.Last {
		t.Fatalf("commandWALLiveAcceptedMax = %d, want %d", got, rng.Last)
	}
	st := d.Stats()
	if got := st["treedb.command_wal.live_accepted_frames"]; got != fmt.Sprintf("%d", beforeLiveAccepted+m) {
		t.Fatalf("live_accepted_frames = %q, want %q", got, fmt.Sprintf("%d", beforeLiveAccepted+m))
	}
	if got := st["treedb.command_wal.live_accepted_max_lsn"]; got != fmt.Sprintf("%d", rng.Last) {
		t.Fatalf("live_accepted_max_lsn = %q, want %q", got, fmt.Sprintf("%d", rng.Last))
	}
	for i, it := range intents {
		wantLSN := rng.First + uint64(i)
		if it.AssignedLSN() != wantLSN {
			t.Fatalf("intent[%d].AssignedLSN()=%d, want %d", i, it.AssignedLSN(), wantLSN)
		}
		if !it.staged() {
			t.Fatalf("intent[%d] not marked staged", i)
		}
	}
	walPath := d.commandJournal.Path()
	if err := d.commandJournal.FlushObserved(true); err != nil {
		t.Fatalf("FlushObserved: %v", err)
	}
	frames, err := commitlog.ScanCommandFramesV2(walPath, commitlog.Options{})
	if err != nil {
		t.Fatalf("ScanCommandFramesV2: %v", err)
	}
	if len(frames) != m {
		t.Fatalf("scanned %d frames, want %d", len(frames), m)
	}
	for i := 0; i < m; i++ {
		if frames[i].LSN != rng.First+uint64(i) || !bytes.Equal(frames[i].Payload, intents[i].inner.payload) {
			t.Fatalf("frame %d mismatch", i)
		}
	}
}
