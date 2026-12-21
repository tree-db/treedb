package db

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"testing"

	"treedb.dev/internal/commitlog"
)

func TestCompactStorageFallbackStops(t *testing.T) {
	for _, mode := range []string{"cancel", "exhaust", "io"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if runtime.GOOS == "windows" {
				t.Skip("online vacuum unavailable")
			}
			dir := t.TempDir()
			enableCommandWALFormat(t, dir)
			db, err := Open(Options{Dir: dir, CommandWAL: true, DisableBackgroundPrune: true, ChunkSize: 4 << 20})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			put := func(i byte) {
				if err := db.SetSync([]byte("key"), []byte{i}); err != nil {
					t.Fatal(err)
				}
			}
			for i := range 16 {
				put(byte(i))
			}
			attempts := 0
			var want uint64
			db.compactStorageBeforePhase = func(name string) {
				if name != "checkpoint-after-index-vacuum" {
					return
				}
				put(17)
				put(18)
				// Force a real intervening publication after sampling and before
				// writeMu. Borrow the refresh's teardown/raw guard in this hook.
				var intervene func()
				intervene = func() {
					attempts++
					if mode == "io" {
						db.testFailWriteMeta.Store(true)
						return
					}
					db.testCommandWALAfterBuilderAcquireHook = nil
					payload, err := commitlog.EncodeRawKVBatchPayload(nil)
					if err != nil {
						t.Fatal(err)
					}
					intent, err := db.NewCommandWALIntent(commitlog.CommandKindRawKVBatch, commitlog.CommandScopeRawKV, commitlog.PayloadFormatRawKVBatchV1, payload)
					if err != nil {
						t.Fatal(err)
					}
					want, err = db.AppendStagedCommandWALIntent(intent, true)
					if err != nil {
						t.Fatal(err)
					}
					if err := db.PublishStagedCommandWALNoop(intent, true); err != nil {
						t.Fatal(err)
					}
					if mode == "cancel" {
						cancel()
					}
					db.testCommandWALAfterBuilderAcquireHook = intervene
				}
				db.testCommandWALAfterBuilderAcquireHook = intervene
			}
			_, err = db.CompactStorage(ctx, CompactStorageOptions{})
			db.testCommandWALAfterBuilderAcquireHook = nil
			db.testFailWriteMeta.Store(false)
			t.Logf("mode=%s attempts=%d last=%d err=%v", mode, attempts, want, err)
			switch mode {
			case "cancel":
				if attempts != 1 || !errors.Is(err, context.Canceled) {
					t.Fail()
				}
			case "exhaust":
				if attempts != 2 || !errors.Is(err, ErrCommandWALAppliedLSNRegression) {
					t.Fail()
				}
			case "io":
				if attempts != 1 || !errors.Is(err, errTestWriteMetaFailpoint) {
					t.Fail()
				}
			}
		})
	}
}

func TestCompactStorageFallbackRetryPredicate(t *testing.T) {
	direct := wrapFinalizeCommitError(fmt.Errorf("%w: current=19 next=18", ErrCommandWALAppliedLSNRegression), true)
	unsafe := wrapFinalizeCommitError(fmt.Errorf("%w: current=19 next=18", ErrCommandWALAppliedLSNRegression), false)
	accepted := wrapAcceptedFinalizeCommitError(fmt.Errorf("%w: current=19 next=18", ErrCommandWALAppliedLSNRegression))
	s18 := &DBState{AppliedCommandLSN: 18}
	s19 := &DBState{AppliedCommandLSN: 19}
	cases := []struct {
		name           string
		before         *DBState
		after          *DBState
		err            error
		alreadyRetried bool
		want           bool
	}{
		{name: "direct safe regression with forward lsn", before: s18, after: s19, err: direct, want: true},
		{name: "already retried", before: s18, after: s19, err: direct, alreadyRetried: true, want: false},
		{name: "equal lsn no progress", before: s18, after: s18, err: direct, want: false},
		{name: "backward lsn no progress", before: s19, after: s18, err: direct, want: false},
		{name: "nil before", before: nil, after: s19, err: direct, want: false},
		{name: "nil after", before: s18, after: nil, err: direct, want: false},
		{name: "unsafe cleanup", before: s18, after: s19, err: unsafe, want: false},
		{name: "accepted publication", before: s18, after: s19, err: accepted, want: false},
		{name: "outer wrapped", before: s18, after: s19, err: fmt.Errorf("outer: %w", direct), want: false},
		{name: "joined outer", before: s18, after: s19, err: errors.Join(direct, errDurableRootCandidateStale), want: false},
		{name: "joined inner", before: s18, after: s19, err: wrapFinalizeCommitError(errors.Join(ErrCommandWALAppliedLSNRegression, errDurableRootCandidateStale), true), want: false},
		{name: "bare sentinel", before: s18, after: s19, err: ErrCommandWALAppliedLSNRegression, want: false},
		{name: "convergence", before: s18, after: s19, err: errDurableRootFallbackDidNotConverge, want: false},
		{name: "unrelated", before: s18, after: s19, err: wrapFinalizeCommitError(errDurableRootCandidateStale, true), want: false},
		{name: "nil err", before: s18, after: s19, err: nil, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := compactStorageShouldRetryCommandWALFallback(tc.before, tc.after, tc.err, tc.alreadyRetried); got != tc.want {
				t.Fatalf("got %v, want %v for err=%v before=%v after=%v alreadyRetried=%v", got, tc.want, tc.err, tc.before, tc.after, tc.alreadyRetried)
			}
		})
	}
}
