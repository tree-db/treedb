package db

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/rootpublication"
)

func TestRefreshDurableRootFallback_ForwardAdvancePredicate(t *testing.T) {
	r := func(lsn uint64) rootpublication.DurableRootRecordV1 {
		return rootpublication.DurableRootRecordV1{AppliedCommandLSN: lsn}
	}
	cases := []struct {
		name            string
		commandWAL      bool
		hasOwner        bool
		want            uint64
		selected        uint64
		fallback        uint64
		rootsEqual      bool
		wantConverged   bool
		wantShouldRetry bool
	}{
		{
			name:            "forward advance with fallback at want",
			commandWAL:      true,
			want:            4950,
			selected:        4951,
			fallback:        4950,
			rootsEqual:      false,
			wantShouldRetry: true,
		},
		{
			name:          "forward advance already converged at newer lsn",
			commandWAL:    true,
			want:          4950,
			selected:      4951,
			fallback:      4951,
			rootsEqual:    true,
			wantConverged: true,
		},
		{
			name:            "forward advance same newer lsn but diverged roots",
			commandWAL:      true,
			want:            4950,
			selected:        4951,
			fallback:        4951,
			rootsEqual:      false,
			wantShouldRetry: true,
		},
		{
			name:       "same lsn non-convergence fails closed",
			commandWAL: true,
			want:       4950,
			selected:   4950,
			fallback:   4949,
			rootsEqual: false,
		},
		{
			name:       "same lsn diverged roots fails closed",
			commandWAL: true,
			want:       4950,
			selected:   4950,
			fallback:   4950,
			rootsEqual: false,
		},
		{
			name:       "selected regression fails closed",
			commandWAL: true,
			want:       4950,
			selected:   4949,
			fallback:   4949,
			rootsEqual: true,
		},
		{
			name:       "fallback below want fails closed",
			commandWAL: true,
			want:       4950,
			selected:   4951,
			fallback:   4949,
			rootsEqual: false,
		},
		{
			name:       "private cow owner never retries",
			commandWAL: true,
			hasOwner:   true,
			want:       4950,
			selected:   4951,
			fallback:   4950,
			rootsEqual: false,
		},
		{
			name:       "non command wal never retries",
			commandWAL: false,
			want:       4950,
			selected:   4951,
			fallback:   4950,
			rootsEqual: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotConverged, gotRetry := durableRootFallbackForwardAdvanceAction(
				tc.commandWAL, tc.hasOwner, tc.want, r(tc.selected), r(tc.fallback), tc.rootsEqual,
			)
			if gotConverged != tc.wantConverged || gotRetry != tc.wantShouldRetry {
				t.Fatalf("got (converged=%v, retry=%v), want (%v, %v)", gotConverged, gotRetry, tc.wantConverged, tc.wantShouldRetry)
			}
		})
	}
}

func TestRefreshDurableRootFallback_ForwardLSNAdvanceConverges(t *testing.T) {
	dir := t.TempDir()
	enableCommandWALFormat(t, dir)
	d, err := Open(Options{Dir: dir, CommandWAL: true, DisableBackgroundPrune: true, ChunkSize: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = d.Close()
		}
	}()

	if err := d.SetSync([]byte("alpha"), []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := d.SetSync([]byte("beta"), []byte("two")); err != nil {
		t.Fatal(err)
	}
	wantLSN := d.state.Load().AppliedCommandLSN
	if wantLSN == 0 {
		t.Fatal("expected nonzero AppliedCommandLSN")
	}

	waitDurable := func() {
		d.mu.RLock()
		rt := d.rootPublication
		st := d.state.Load()
		d.mu.RUnlock()
		if rt != nil && rt.coordinator != nil && st != nil {
			if err := rt.coordinator.WaitThrough(context.Background(), st.CommitSeq); err != nil {
				t.Fatalf("WaitThrough: %v", err)
			}
		}
	}

	hookCalls := 0
	var advancedLSN uint64
	afterPublish := func() {
		hookCalls++
		if hookCalls > 1 {
			return
		}
		waitDurable()
		// Borrow the held raw-publish guard to simulate an already-appended
		// forward command-WAL publication landing after publishCommandWALRootsWithMode
		// releases durablePublishMu and before the post-publish verification read.
		payload, err := commitlog.EncodeRawKVBatchPayload(nil)
		if err != nil {
			t.Fatal(err)
		}
		intent, err := d.NewCommandWALIntent(commitlog.CommandKindRawKVBatch, commitlog.CommandScopeRawKV, commitlog.PayloadFormatRawKVBatchV1, payload)
		if err != nil {
			t.Fatal(err)
		}
		advancedLSN, err = d.AppendStagedCommandWALIntent(intent, true)
		if err != nil {
			t.Fatal(err)
		}
		if err := d.PublishStagedCommandWALNoop(intent, true); err != nil {
			t.Fatal(err)
		}
		waitDurable()
		d.durablePublishMu.Lock()
		sel := d.durableRoot.slotRecord[d.durableRoot.slot]
		fb := d.durableRoot.slotRecord[d.durableRoot.slot^1]
		d.durablePublishMu.Unlock()
		if sel.AppliedCommandLSN != wantLSN+1 || fb.AppliedCommandLSN != wantLSN {
			t.Fatalf("unexpected injected slot state: selected=%d fallback=%d want=%d", sel.AppliedCommandLSN, fb.AppliedCommandLSN, wantLSN)
		}
	}

	if err := d.refreshDurableRootFallbackWithOwnerAndHook(nil, afterPublish); err != nil {
		t.Fatalf("refreshDurableRootFallbackWithOwnerAndHook failed: %v", err)
	}
	if hookCalls != 2 {
		t.Fatalf("hookCalls=%d, want 2 (initial publish + single forward-advance retry)", hookCalls)
	}
	if advancedLSN != wantLSN+1 {
		t.Fatalf("advancedLSN=%d, want %d", advancedLSN, wantLSN+1)
	}

	d.durablePublishMu.Lock()
	sel := d.durableRoot.slotRecord[d.durableRoot.slot]
	fb := d.durableRoot.slotRecord[d.durableRoot.slot^1]
	rootsEqual := d.commandWALCheckpointRootsEqualLocked(sel, fb)
	d.durablePublishMu.Unlock()
	if sel.AppliedCommandLSN != advancedLSN || fb.AppliedCommandLSN != advancedLSN || !rootsEqual {
		t.Fatalf("slots did not converge to %d: selected=%d fallback=%d rootsEqual=%v", advancedLSN, sel.AppliedCommandLSN, fb.AppliedCommandLSN, rootsEqual)
	}

	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true

	reopened, err := Open(Options{Dir: dir, CommandWAL: true, DisableBackgroundPrune: true, ChunkSize: 4 << 20})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Fatalf("reopened Close: %v", err)
		}
	}()
	for _, tc := range []struct {
		k, v string
	}{{"alpha", "one"}, {"beta", "two"}} {
		got, err := reopened.Get([]byte(tc.k))
		if err != nil {
			t.Fatalf("Get(%q): %v", tc.k, err)
		}
		if !bytes.Equal(got, []byte(tc.v)) {
			t.Fatalf("Get(%q)=%q, want %q", tc.k, got, tc.v)
		}
	}
}

func TestRefreshDurableRootFallback_ForwardLSNAdvanceExhausts(t *testing.T) {
	dir := t.TempDir()
	enableCommandWALFormat(t, dir)
	d, err := Open(Options{Dir: dir, CommandWAL: true, DisableBackgroundPrune: true, ChunkSize: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	if err := d.SetSync([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := d.SetSync([]byte("k2"), []byte("v2")); err != nil {
		t.Fatal(err)
	}

	hookCalls := 0
	afterPublish := func() {
		hookCalls++
		payload, err := commitlog.EncodeRawKVBatchPayload(nil)
		if err != nil {
			t.Fatal(err)
		}
		intent, err := d.NewCommandWALIntent(commitlog.CommandKindRawKVBatch, commitlog.CommandScopeRawKV, commitlog.PayloadFormatRawKVBatchV1, payload)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := d.AppendStagedCommandWALIntent(intent, true); err != nil {
			t.Fatal(err)
		}
		if err := d.PublishStagedCommandWALNoop(intent, true); err != nil {
			t.Fatal(err)
		}
	}

	err = d.refreshDurableRootFallbackWithOwnerAndHook(nil, afterPublish)
	if !errors.Is(err, errDurableRootFallbackDidNotConverge) {
		t.Fatalf("err=%v, want errDurableRootFallbackDidNotConverge", err)
	}
	if hookCalls != 2 {
		t.Fatalf("hookCalls=%d, want 2", hookCalls)
	}
}
