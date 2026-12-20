package caching

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/transactionowner"
	"treedb.dev/internal/valuelog"
)

type cowLeafPackBackoffTestBackend struct {
	*privateCOWPackHeldBackend
	packFn func(ctx context.Context, opts backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error)
}

func (b *cowLeafPackBackoffTestBackend) LeafGenerationPackRunOnceForPrivateCOW(owner *transactionowner.Owner, ctx context.Context, opts backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
	b.calls++
	b.lastOpts = opts
	if b.packFn != nil {
		stats, err := b.packFn(ctx, opts)
		b.last = stats
		return stats, err
	}
	return b.privateCOWPackHeldBackend.LeafGenerationPackRunOnceForPrivateCOW(owner, ctx, opts)
}

func newCOWLeafPackBackoffFixture(t *testing.T) (*DB, *cowLeafPackBackoffTestBackend) {
	t.Helper()
	cache, base := privateCOWPackFixture(t)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	base.forceNoop = true
	base.overrideDebt = true
	base.debtGenerations = privateCOWLeafPackDebtGenerations
	base.debtBytes = privateCOWLeafPackDebtBytes
	wrapped := &cowLeafPackBackoffTestBackend{privateCOWPackHeldBackend: base}
	cache.backend = wrapped
	return cache, wrapped
}

func TestPrivateCOWLeafPackDebtTimeoutKeepsDebtCadenceAndShrinksAIMD(t *testing.T) {
	cache, backend := newCOWLeafPackBackoffFixture(t)

	interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy()
	if interval != privateCOWLeafPackDebtInterval || maxGens != privateCOWLeafPackDebtGenerationsBatch || maxCopy != privateCOWLeafPackDebtCopyBytes {
		t.Fatalf("initial debt policy=(%v,%d,%d) want (%v,%d,%d)",
			interval, maxGens, maxCopy,
			privateCOWLeafPackDebtInterval, privateCOWLeafPackDebtGenerationsBatch, privateCOWLeafPackDebtCopyBytes)
	}

	steps := []struct {
		name         string
		packErr      error
		wantInGens   int
		wantInCopy   int64
		wantInterval time.Duration
		wantErrored  bool
		wantNextGens int
		wantNextCopy int64
	}{
		{
			name:         "timeout_1_halves_to_3_32MiB",
			packErr:      context.DeadlineExceeded,
			wantInGens:   6,
			wantInCopy:   64 << 20,
			wantInterval: privateCOWLeafPackDebtInterval,
			wantErrored:  false,
			wantNextGens: 3,
			wantNextCopy: 32 << 20,
		},
		{
			name:         "timeout_2_wrapped_halves_to_1_16MiB",
			packErr:      fmt.Errorf("pack slice: %w", context.DeadlineExceeded),
			wantInGens:   3,
			wantInCopy:   32 << 20,
			wantInterval: privateCOWLeafPackDebtInterval,
			wantErrored:  false,
			wantNextGens: 1,
			wantNextCopy: 16 << 20,
		},
		{
			name:         "timeout_3_halves_to_floor_1_8MiB",
			packErr:      context.DeadlineExceeded,
			wantInGens:   1,
			wantInCopy:   16 << 20,
			wantInterval: privateCOWLeafPackDebtInterval,
			wantErrored:  false,
			wantNextGens: 1,
			wantNextCopy: 8 << 20,
		},
		{
			name:         "timeout_4_already_at_floor_backs_off_30s",
			packErr:      context.DeadlineExceeded,
			wantInGens:   1,
			wantInCopy:   8 << 20,
			wantInterval: privateCOWLeafPackInterval,
			wantErrored:  true,
			wantNextGens: 1,
			wantNextCopy: 8 << 20,
		},
	}

	for _, tc := range steps {
		t.Run(tc.name, func(t *testing.T) {
			backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
				return backenddb.LeafGenerationPackRunOnceStats{}, tc.packErr
			}
			cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
			attempted, err := cache.runPrivateCOWLeafPackSlice()
			if !attempted || err != nil {
				t.Fatalf("runPrivateCOWLeafPackSlice: attempted=%v err=%v want true, nil", attempted, err)
			}
			if backend.lastOpts.MaxGenerations != tc.wantInGens || backend.lastOpts.MaxBytesToCopy != tc.wantInCopy {
				t.Fatalf("slice opts=(%d,%d) want (%d,%d)",
					backend.lastOpts.MaxGenerations, backend.lastOpts.MaxBytesToCopy, tc.wantInGens, tc.wantInCopy)
			}
			if got := cache.vlogGenerationLeafPackLastAttemptErrored.Load(); got != tc.wantErrored {
				t.Fatalf("LastAttemptErrored=%v want %v", got, tc.wantErrored)
			}
			gotInterval, gotGens, gotCopy := cache.privateCOWLeafPackPolicy()
			if gotInterval != tc.wantInterval {
				t.Fatalf("interval=%v want %v", gotInterval, tc.wantInterval)
			}
			if gotGens != tc.wantNextGens || gotCopy != tc.wantNextCopy {
				t.Fatalf("next policy=(%d,%d) want (%d,%d)", gotGens, gotCopy, tc.wantNextGens, tc.wantNextCopy)
			}
		})
	}

	// Admission skip overwriting lastSkipReason must keep both the 30s floor
	// timeout backoff and the shrunk floor limits.
	cache.observeVlogGenerationLeafPackAdmissionSkip("write_burst")
	if gotInterval, gotGens, gotCopy := cache.privateCOWLeafPackPolicy(); gotInterval != privateCOWLeafPackInterval || gotGens != 1 || gotCopy != 8<<20 {
		t.Fatalf("after write_burst skip policy=(%v,%d,%d) want (%v,1,%d)",
			gotInterval, gotGens, gotCopy, privateCOWLeafPackInterval, 8<<20)
	}

	// A quiet codec-upgrade slice must not re-inflate maxCopyBytes above the
	// shrunk AIMD limit while timeout backoff is active.
	t.Setenv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis, "500")
	t.Setenv(envVlogCodecUpgradeReadQuietMillis, "500")
	quietAt := time.Now().Add(-5 * time.Second).UnixNano()
	cache.valueLogCompressionMode = uint8(vlogCompressionBlock)
	cache.valueLogBlockCodec = valuelog.BlockCodecZSTD
	cache.lastForegroundWriteUnixNano.Store(quietAt)
	cache.lastForegroundReadUnixNano.Store(quietAt)
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("codec-upgrade debt timeout slice: attempted=%v err=%v", attempted, err)
	}
	if !backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected RepackCodecUpgradeToZSTD=true during quiet codec-upgrade debt slice")
	}
	if backend.lastOpts.MaxBytesToCopy != 8<<20 {
		t.Fatalf("codec-upgrade inflated shrunk MaxBytesToCopy=%d want %d", backend.lastOpts.MaxBytesToCopy, 8<<20)
	}

	// A subsequent successful slice resets the batch scale back up to full debt
	// limits while keeping the 3s debt cadence.
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{Ran: true}, nil
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	attempted, err := cache.runPrivateCOWLeafPackSlice()
	if !attempted || err != nil {
		t.Fatalf("recovery slice: attempted=%v err=%v want true, nil", attempted, err)
	}
	if cache.vlogGenerationLeafPackLastAttemptErrored.Load() {
		t.Fatal("successful slice left LastAttemptErrored=true")
	}
	gotInterval, gotGens, gotCopy := cache.privateCOWLeafPackPolicy()
	if gotInterval != privateCOWLeafPackDebtInterval || gotGens != privateCOWLeafPackDebtGenerationsBatch || gotCopy != privateCOWLeafPackDebtCopyBytes {
		t.Fatalf("post-success policy=(%v,%d,%d) want (%v,%d,%d)",
			gotInterval, gotGens, gotCopy,
			privateCOWLeafPackDebtInterval, privateCOWLeafPackDebtGenerationsBatch, privateCOWLeafPackDebtCopyBytes)
	}
}

func TestPrivateCOWLeafPackHardErrorNonDebtAndCanceledBackOff(t *testing.T) {
	t.Run("hard_error_after_debt_timeout_backs_off_30s", func(t *testing.T) {
		cache, backend := newCOWLeafPackBackoffFixture(t)
		backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
			return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
		}
		cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
		if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
			t.Fatalf("debt timeout slice: attempted=%v err=%v", attempted, err)
		}
		hardErr := errors.New("synthetic io error")
		backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
			return backenddb.LeafGenerationPackRunOnceStats{}, hardErr
		}
		cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
		attempted, err := cache.runPrivateCOWLeafPackSlice()
		if !attempted || !errors.Is(err, hardErr) {
			t.Fatalf("hard error slice: attempted=%v err=%v want true, %v", attempted, err, hardErr)
		}
		if !cache.vlogGenerationLeafPackLastAttemptErrored.Load() {
			t.Fatal("hard error did not mark LastAttemptErrored")
		}
		if interval, _, _ := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval {
			t.Fatalf("hard error interval=%v want %v", interval, privateCOWLeafPackInterval)
		}
	})

	t.Run("non_debt_deadline_exceeded_backs_off_30s", func(t *testing.T) {
		cache, backend := newCOWLeafPackBackoffFixture(t)
		backend.debtGenerations = 1
		backend.debtBytes = 1 << 20
		backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
			return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
		}
		cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
		attempted, err := cache.runPrivateCOWLeafPackSlice()
		if !attempted || err != nil {
			t.Fatalf("non-debt timeout slice: attempted=%v err=%v", attempted, err)
		}
		if !cache.vlogGenerationLeafPackLastAttemptErrored.Load() {
			t.Fatal("non-debt DeadlineExceeded did not mark LastAttemptErrored")
		}
		backend.debtGenerations = privateCOWLeafPackDebtGenerations
		backend.debtBytes = privateCOWLeafPackDebtBytes
		if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval || maxGens != privateCOWLeafPackDebtGenerationsBatch || maxCopy != privateCOWLeafPackDebtCopyBytes {
			t.Fatalf("non-debt timeout policy after debt rose=(%v,%d,%d) want (%v,%d,%d)",
				interval, maxGens, maxCopy,
				privateCOWLeafPackInterval, privateCOWLeafPackDebtGenerationsBatch, privateCOWLeafPackDebtCopyBytes)
		}
	})

	t.Run("context_canceled_under_debt_backs_off_without_shrinking", func(t *testing.T) {
		cache, backend := newCOWLeafPackBackoffFixture(t)
		backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
			return backenddb.LeafGenerationPackRunOnceStats{}, context.Canceled
		}
		cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
		attempted, err := cache.runPrivateCOWLeafPackSlice()
		if !attempted || err != nil {
			t.Fatalf("canceled slice: attempted=%v err=%v", attempted, err)
		}
		if !cache.vlogGenerationLeafPackLastAttemptErrored.Load() {
			t.Fatal("context.Canceled did not mark LastAttemptErrored")
		}
		if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval || maxGens != privateCOWLeafPackDebtGenerationsBatch || maxCopy != privateCOWLeafPackDebtCopyBytes {
			t.Fatalf("canceled policy=(%v,%d,%d) want (%v,%d,%d)",
				interval, maxGens, maxCopy,
				privateCOWLeafPackInterval, privateCOWLeafPackDebtGenerationsBatch, privateCOWLeafPackDebtCopyBytes)
		}
	})

	t.Run("no_progress_skip_after_debt_timeout_backs_off_30s", func(t *testing.T) {
		cache, backend := newCOWLeafPackBackoffFixture(t)
		backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
			return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
		}
		cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
		if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
			t.Fatalf("debt timeout slice: attempted=%v err=%v", attempted, err)
		}
		backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
			return backenddb.LeafGenerationPackRunOnceStats{SkipReason: "plan_admission:reclaim_below_threshold"}, nil
		}
		cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
		if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
			t.Fatalf("no-progress skip slice: attempted=%v err=%v", attempted, err)
		}
		if interval, _, _ := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval {
			t.Fatalf("no-progress skip after debt timeout interval=%v want %v", interval, privateCOWLeafPackInterval)
		}
	})

	t.Run("drain_pending_preserved_on_debt_timeout", func(t *testing.T) {
		cache, backend := newCOWLeafPackBackoffFixture(t)
		backend.debtGenerations = 1
		backend.debtBytes = 1 << 20
		cache.vlogCodecUpgrade.leafPackDrainPending.Store(true)
		backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
			return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
		}
		cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
		if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
			t.Fatalf("drain-pending timeout slice: attempted=%v err=%v", attempted, err)
		}
		if !cache.vlogCodecUpgrade.leafPackDrainPending.Load() {
			t.Fatal("debt-mode DeadlineExceeded cleared leafPackDrainPending")
		}
		interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy()
		if interval != privateCOWLeafPackDebtInterval || maxGens != 3 || maxCopy != 32<<20 {
			t.Fatalf("drain-pending timeout policy=(%v,%d,%d) want (%v,3,%d)",
				interval, maxGens, maxCopy, privateCOWLeafPackDebtInterval, 32<<20)
		}
	})

	t.Run("gc_deadline_exceeded_still_backs_off_30s", func(t *testing.T) {
		cache, backend := newCOWLeafPackBackoffFixture(t)
		backend.gcFailure = context.DeadlineExceeded
		backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
			return backenddb.LeafGenerationPackRunOnceStats{SkipReason: "plan_admission:no_candidates"}, nil
		}
		cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
		if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
			t.Fatalf("gc timeout slice: attempted=%v err=%v", attempted, err)
		}
		if !cache.vlogGenerationLeafPackLastAttemptErrored.Load() {
			t.Fatal("GC DeadlineExceeded did not mark LastAttemptErrored")
		}
		if interval, _, _ := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval {
			t.Fatalf("GC DeadlineExceeded interval=%v want %v", interval, privateCOWLeafPackInterval)
		}
	})
}

func TestPrivateCOWLeafPackRecoversBudgetOnOversizeSelectionSkip(t *testing.T) {
	cache, backend := newCOWLeafPackBackoffFixture(t)

	const (
		candidateBytesToCopy = int64(33 << 20)
		candidateBytesDead   = int64(16 << 20)
		candidateID          = uint64(42)
	)
	plan := backenddb.LeafGenerationPlan{
		Admission: "eligible",
		Candidates: []backenddb.LeafGenerationPlanGeneration{
			{
				GenerationID: candidateID,
				BytesTotal:   candidateBytesToCopy + candidateBytesDead,
				BytesLive:    candidateBytesToCopy,
				BytesDead:    candidateBytesDead,
				BytesToCopy:  candidateBytesToCopy,
			},
		},
	}

	// Drive two debt-mode timeouts so the copy budget shrinks 64 -> 32 -> 16 MiB.
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
	}
	for i := 0; i < 2; i++ {
		cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
		if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
			t.Fatalf("timeout %d: attempted=%v err=%v", i+1, attempted, err)
		}
	}
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackDebtInterval || maxGens != 1 || maxCopy != 16<<20 {
		t.Fatalf("after 2 timeouts policy=(%v,%d,%d) want (%v,1,%d)",
			interval, maxGens, maxCopy, privateCOWLeafPackDebtInterval, 16<<20)
	}

	// Wire real candidate selection matching leafGenerationPackRunOnceWithOwner.
	backend.packFn = func(ctx context.Context, opts backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		stats := backenddb.LeafGenerationPackRunOnceStats{Plan: plan}
		sel, err := backenddb.SelectLeafGenerationPackCandidatesWithContext(ctx, plan, backenddb.LeafGenerationPackSelectOptions{
			MaxGenerations:             opts.MaxGenerations,
			MaxBytesToCopy:             opts.MaxBytesToCopy,
			MinReclaimPerByteCopiedPPM: opts.MinReclaimPerByteCopiedPPM,
		})
		if err != nil {
			stats.SkipReason = fmt.Sprintf("selection:%v", err)
			return stats, nil
		}
		stats.Selection = sel
		stats.Ran = true
		return stats, nil
	}

	// Slice at 16 MiB fails selection -> keeps slower 30s cadence, steps byte budget up to 32 MiB while retaining single-gen cap.
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("16 MiB selection slice: attempted=%v err=%v", attempted, err)
	}
	if backend.last.Ran {
		t.Fatal("16 MiB slice unexpectedly packed 33 MiB candidate")
	}
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval || maxGens != 1 || maxCopy != 32<<20 {
		t.Fatalf("after 16 MiB skip policy=(%v,%d,%d) want (%v,1,%d)",
			interval, maxGens, maxCopy, privateCOWLeafPackInterval, 32<<20)
	}

	// Slice at 32 MiB still cannot fit 33 MiB -> keeps slower 30s cadence, steps byte budget up to 64 MiB while retaining single-gen cap.
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("32 MiB selection slice: attempted=%v err=%v", attempted, err)
	}
	if backend.last.Ran {
		t.Fatal("32 MiB slice unexpectedly packed 33 MiB candidate")
	}
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval || maxGens != 1 || maxCopy != 64<<20 {
		t.Fatalf("after 32 MiB skip policy=(%v,%d,%d) want (%v,1,%d)",
			interval, maxGens, maxCopy, privateCOWLeafPackInterval, 64<<20)
	}

	// Slice at 64 MiB admits the 33 MiB candidate, packs cleanly, and restores 3s debt cadence.
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("64 MiB recovery slice: attempted=%v err=%v", attempted, err)
	}
	if !backend.last.Ran || len(backend.last.Selection.GenerationIDs) != 1 || backend.last.Selection.GenerationIDs[0] != candidateID {
		t.Fatalf("64 MiB recovery slice did not pack candidate %d: ran=%v ids=%v skip=%q",
			candidateID, backend.last.Ran, backend.last.Selection.GenerationIDs, backend.last.SkipReason)
	}
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackDebtInterval || maxGens != privateCOWLeafPackDebtGenerationsBatch || maxCopy != privateCOWLeafPackDebtCopyBytes {
		t.Fatalf("post-recovery policy=(%v,%d,%d) want (%v,%d,%d)",
			interval, maxGens, maxCopy,
			privateCOWLeafPackDebtInterval, privateCOWLeafPackDebtGenerationsBatch, privateCOWLeafPackDebtCopyBytes)
	}
}

func TestPrivateCOWLeafPackRestoresCodecUpgradeHeadroomAfterDebtClears(t *testing.T) {
	cache, backend := newCOWLeafPackBackoffFixture(t)
	t.Setenv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis, "500")
	t.Setenv(envVlogCodecUpgradeReadQuietMillis, "500")
	cache.valueLogCompressionMode = uint8(vlogCompressionBlock)
	cache.valueLogBlockCodec = valuelog.BlockCodecZSTD
	cache.valueLogGenerationLeafTarget = 32 << 20
	quietAt := time.Now().Add(-5 * time.Second).UnixNano()
	cache.lastForegroundWriteUnixNano.Store(quietAt)
	cache.lastForegroundReadUnixNano.Store(quietAt)

	// Force debt-mode timeout backoff while debt is high.
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("debt timeout slice: attempted=%v err=%v", attempted, err)
	}
	if shift := cache.privateCOWLeafPackTimeoutShift(); shift != 1 {
		t.Fatalf("timeoutShift=%d want 1", shift)
	}

	// Debt drops below threshold (single 32 MiB + overshoot sealed generation).
	backend.debtGenerations = 1
	backend.debtBytes = (32 << 20) + (64 << 10)
	cache.vlogGenerationLeafPackLastAttemptErrored.Store(false)
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("quiet post-debt slice: attempted=%v err=%v", attempted, err)
	}
	if shift := cache.privateCOWLeafPackTimeoutShift(); shift != 0 {
		t.Fatalf("stale timeoutShift=%d after debt cleared, want 0", shift)
	}
	if !backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected RepackCodecUpgradeToZSTD=true in quiet post-debt slice")
	}
	if backend.lastOpts.MaxBytesToCopy != privateCOWLeafPackCodecUpgradeMinCopyBytes {
		t.Fatalf("quiet post-debt MaxBytesToCopy=%d want %d", backend.lastOpts.MaxBytesToCopy, privateCOWLeafPackCodecUpgradeMinCopyBytes)
	}
}

func TestPrivateCOWLeafPackDrainPendingPreservedOnOversizeSkip(t *testing.T) {
	cache, backend := newCOWLeafPackBackoffFixture(t)
	// Below both numeric debt thresholds (< 6 gens and < 64 MiB); debt mode
	// is active solely because leafPackDrainPending is true.
	backend.debtGenerations = 1
	backend.debtBytes = 49 << 20
	cache.vlogCodecUpgrade.leafPackDrainPending.Store(true)

	const (
		candidateBytesToCopy = int64(33 << 20)
		candidateBytesDead   = int64(16 << 20)
		candidateID          = uint64(77)
	)
	plan := backenddb.LeafGenerationPlan{
		Admission: "eligible",
		Candidates: []backenddb.LeafGenerationPlanGeneration{
			{
				GenerationID: candidateID,
				BytesTotal:   candidateBytesToCopy + candidateBytesDead,
				BytesLive:    candidateBytesToCopy,
				BytesDead:    candidateBytesDead,
				BytesToCopy:  candidateBytesToCopy,
			},
		},
	}

	// Slice 1 times out under pending drain -> shrinks 64 -> 32 MiB while keeping drainPending.
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("pending-drain timeout slice: attempted=%v err=%v", attempted, err)
	}
	if !cache.vlogCodecUpgrade.leafPackDrainPending.Load() {
		t.Fatal("timeout cleared leafPackDrainPending")
	}
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackDebtInterval || maxGens != 3 || maxCopy != 32<<20 {
		t.Fatalf("after timeout policy=(%v,%d,%d) want (%v,3,%d)",
			interval, maxGens, maxCopy, privateCOWLeafPackDebtInterval, 32<<20)
	}

	// Slice 2 at 32 MiB rejects the 33 MiB candidate via real selection: must
	// step timeoutShift back to 0 AND preserve leafPackDrainPending so the next
	// attempt receives the enlarged 64 MiB debt budget instead of reverting to 32 MiB.
	backend.packFn = func(ctx context.Context, opts backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		stats := backenddb.LeafGenerationPackRunOnceStats{Plan: plan}
		sel, err := backenddb.SelectLeafGenerationPackCandidatesWithContext(ctx, plan, backenddb.LeafGenerationPackSelectOptions{
			MaxGenerations:             opts.MaxGenerations,
			MaxBytesToCopy:             opts.MaxBytesToCopy,
			MinReclaimPerByteCopiedPPM: opts.MinReclaimPerByteCopiedPPM,
		})
		if err != nil {
			stats.SkipReason = fmt.Sprintf("selection:%v", err)
			return stats, nil
		}
		stats.Selection = sel
		stats.Ran = true
		return stats, nil
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("32 MiB oversize skip slice: attempted=%v err=%v", attempted, err)
	}
	if backend.last.Ran {
		t.Fatal("32 MiB slice unexpectedly packed 33 MiB candidate")
	}
	if !cache.vlogCodecUpgrade.leafPackDrainPending.Load() {
		t.Fatal("oversize selection skip step-down cleared leafPackDrainPending")
	}
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval || maxGens != privateCOWLeafPackDebtMinGenerations || maxCopy != privateCOWLeafPackDebtCopyBytes {
		t.Fatalf("after step-down policy=(%v,%d,%d) want (%v,%d,%d)",
			interval, maxGens, maxCopy,
			privateCOWLeafPackInterval, privateCOWLeafPackDebtMinGenerations, privateCOWLeafPackDebtCopyBytes)
	}

	// Slice 3 receives the enlarged 64 MiB budget, packs cleanly, and clears drainPending.
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("64 MiB recovery slice: attempted=%v err=%v", attempted, err)
	}
	if backend.lastOpts.MaxBytesToCopy != privateCOWLeafPackDebtCopyBytes {
		t.Fatalf("recovery slice MaxBytesToCopy=%d want %d", backend.lastOpts.MaxBytesToCopy, privateCOWLeafPackDebtCopyBytes)
	}
	if !backend.last.Ran || len(backend.last.Selection.GenerationIDs) != 1 || backend.last.Selection.GenerationIDs[0] != candidateID {
		t.Fatalf("recovery slice did not pack candidate %d: ran=%v ids=%v skip=%q",
			candidateID, backend.last.Ran, backend.last.Selection.GenerationIDs, backend.last.SkipReason)
	}
	if cache.vlogCodecUpgrade.leafPackDrainPending.Load() {
		t.Fatal("expected leafPackDrainPending=false after draining sole candidate")
	}

	// If timeoutShift is already 0, an oversize selection skip does not keep drainPending stuck.
	cache.vlogCodecUpgrade.leafPackDrainPending.Store(true)
	plan.Candidates[0].BytesToCopy = 80 << 20
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("80 MiB unselectable skip slice: attempted=%v err=%v", attempted, err)
	}
	if cache.vlogCodecUpgrade.leafPackDrainPending.Load() {
		t.Fatal("expected leafPackDrainPending=false when timeoutShift was already 0")
	}
}

func TestPrivateCOWLeafPackDebtTimeoutDelaysFromCompletion(t *testing.T) {
	cache, backend := newCOWLeafPackBackoffFixture(t)
	quietAt := time.Now().Add(-5 * time.Second).UnixNano()
	cache.lastForegroundWriteUnixNano.Store(quietAt)
	cache.lastForegroundReadUnixNano.Store(quietAt)

	// Simulate a pack attempt whose start timestamp is already older than the
	// 3s debt interval (mirroring a real 5s context.DeadlineExceeded timeout).
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-10 * time.Second).UnixNano())
		return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("full-duration debt timeout slice: attempted=%v err=%v", attempted, err)
	}
	if age := time.Since(time.Unix(0, cache.vlogGenerationPrivateCOWPackLastAttemptNS.Load())); age >= privateCOWLeafPackDebtInterval {
		t.Fatalf("lastAttempt not refreshed to completion time: age=%v >= interval=%v", age, privateCOWLeafPackDebtInterval)
	}
	callsAfterTimeout := backend.calls

	// Immediate retry must be rejected so another maintenance task gets a turn.
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); attempted || err != nil {
		t.Fatalf("immediate retry after debt timeout: attempted=%v err=%v want false, nil", attempted, err)
	}
	if backend.calls != callsAfterTimeout {
		t.Fatalf("immediate retry invoked backend: calls=%d want %d", backend.calls, callsAfterTimeout)
	}
	attemptsAfterTimeout := cache.vlogGenerationLeafPackAttempts.Load()
	ran := cache.maybeRunPeriodicVlogGenerationMaintenance(false)
	if backend.calls != callsAfterTimeout || cache.vlogGenerationLeafPackAttempts.Load() != attemptsAfterTimeout {
		t.Fatalf("scheduler retry invoked leaf pack before 3s delay: calls=%d (want %d) attempts=%d (want %d)",
			backend.calls, callsAfterTimeout, cache.vlogGenerationLeafPackAttempts.Load(), attemptsAfterTimeout)
	}
	if !ran {
		t.Fatal("expected scheduler to fall through to another maintenance task after leaf-pack delay")
	}
}

func TestPrivateCOWLeafPackCodecUpgradeRetainsSingleGenCapAfterOversizeSkip(t *testing.T) {
	cache, backend := newCOWLeafPackBackoffFixture(t)
	t.Setenv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis, "500")
	t.Setenv(envVlogCodecUpgradeReadQuietMillis, "500")
	cache.valueLogCompressionMode = uint8(vlogCompressionBlock)
	cache.valueLogBlockCodec = valuelog.BlockCodecZSTD
	cache.valueLogGenerationLeafTarget = 128 << 20 // 132 MiB codec-upgrade copy budget
	quietAt := time.Now().Add(-5 * time.Second).UnixNano()
	cache.lastForegroundWriteUnixNano.Store(quietAt)
	cache.lastForegroundReadUnixNano.Store(quietAt)

	const (
		genBytesToCopy = int64(50 << 20)
		genBytesDead   = int64(15 << 20)
	)
	plan := backenddb.LeafGenerationPlan{
		Admission:              "eligible",
		CodecUpgradeCandidates: 2,
		Candidates: []backenddb.LeafGenerationPlanGeneration{
			{GenerationID: 101, BytesTotal: genBytesToCopy + genBytesDead, BytesLive: genBytesToCopy, BytesDead: genBytesDead, BytesToCopy: genBytesToCopy, CodecUpgradeEligible: true},
			{GenerationID: 102, BytesTotal: genBytesToCopy + genBytesDead, BytesLive: genBytesToCopy, BytesDead: genBytesDead, BytesToCopy: genBytesToCopy, CodecUpgradeEligible: true},
		},
	}

	// Slice 1: quiet 132 MiB / 6-gen codec upgrade selects both 50 MiB gens and times out.
	backend.packFn = func(ctx context.Context, opts backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		sel, err := backenddb.SelectLeafGenerationPackCandidatesWithContext(ctx, plan, backenddb.LeafGenerationPackSelectOptions{
			MaxGenerations:             opts.MaxGenerations,
			MaxBytesToCopy:             opts.MaxBytesToCopy,
			MinReclaimPerByteCopiedPPM: opts.MinReclaimPerByteCopiedPPM,
		})
		if err != nil {
			return backenddb.LeafGenerationPackRunOnceStats{Plan: plan, SkipReason: fmt.Sprintf("selection:%v", err)}, nil
		}
		if len(sel.GenerationIDs) == 2 {
			return backenddb.LeafGenerationPackRunOnceStats{Plan: plan, Selection: sel}, context.DeadlineExceeded
		}
		return backenddb.LeafGenerationPackRunOnceStats{Plan: plan, Selection: sel, Ran: true}, nil
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("slice 1 (two-gen timeout): attempted=%v err=%v", attempted, err)
	}
	if !backend.lastOpts.RepackCodecUpgradeToZSTD || backend.lastOpts.MaxBytesToCopy != 132<<20 || backend.lastOpts.MaxGenerations != 6 {
		t.Fatalf("slice 1 opts=(upgrade=%v,gens=%d,copy=%d) want (true,6,%d)",
			backend.lastOpts.RepackCodecUpgradeToZSTD, backend.lastOpts.MaxGenerations, backend.lastOpts.MaxBytesToCopy, 132<<20)
	}
	if len(backend.last.Selection.GenerationIDs) != 2 {
		t.Fatalf("slice 1 selected %d gens want 2", len(backend.last.Selection.GenerationIDs))
	}

	// Slice 2: shrunk 32 MiB budget fits neither 50 MiB gen -> oversize skip restores
	// byte capacity (timeoutShift -> 0) while pinning maxGenerations=1.
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("slice 2 (oversize skip): attempted=%v err=%v", attempted, err)
	}
	if backend.last.Ran {
		t.Fatal("slice 2 at 32 MiB unexpectedly packed 50 MiB candidate")
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 0 || !singleGen {
		t.Fatalf("after slice 2 backoff=(shift=%d,singleGen=%v) want (0,true)", shift, singleGen)
	}

	// Slice 3: receives full 132 MiB codec-upgrade headroom BUT maxGenerations=1,
	// so only a single 50 MiB generation is selected, succeeds, and clears backoff.
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("slice 3 (single-gen recovery): attempted=%v err=%v", attempted, err)
	}
	if !backend.lastOpts.RepackCodecUpgradeToZSTD || backend.lastOpts.MaxBytesToCopy != 132<<20 || backend.lastOpts.MaxGenerations != 1 {
		t.Fatalf("slice 3 opts=(upgrade=%v,gens=%d,copy=%d) want (true,1,%d)",
			backend.lastOpts.RepackCodecUpgradeToZSTD, backend.lastOpts.MaxGenerations, backend.lastOpts.MaxBytesToCopy, 132<<20)
	}
	if !backend.last.Ran || len(backend.last.Selection.GenerationIDs) != 1 {
		t.Fatalf("slice 3 expected single-gen success, got ran=%v ids=%v skip=%q",
			backend.last.Ran, backend.last.Selection.GenerationIDs, backend.last.SkipReason)
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 0 || singleGen {
		t.Fatalf("after slice 3 success backoff=(shift=%d,singleGen=%v) want (0,false)", shift, singleGen)
	}
}

func TestPrivateCOWLeafPackPreservesCodecUpgradeBackoffAcrossReadActiveNoCandidates(t *testing.T) {
	cache, backend := newCOWLeafPackBackoffFixture(t)
	t.Setenv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis, "500")
	t.Setenv(envVlogCodecUpgradeReadQuietMillis, "500")
	cache.valueLogCompressionMode = uint8(vlogCompressionBlock)
	cache.valueLogBlockCodec = valuelog.BlockCodecZSTD
	cache.valueLogGenerationLeafTarget = 128 << 20
	quietAt := time.Now().Add(-5 * time.Second).UnixNano()
	cache.lastForegroundWriteUnixNano.Store(quietAt)
	cache.lastForegroundReadUnixNano.Store(quietAt)

	// Slice 1 & 2: two quiet codec-upgrade timeouts -> timeoutShift=2 (1 gen, 16 MiB).
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
	}
	for i := 0; i < 2; i++ {
		cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
		if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
			t.Fatalf("quiet timeout slice %d: attempted=%v err=%v", i+1, attempted, err)
		}
		if !backend.lastOpts.RepackCodecUpgradeToZSTD {
			t.Fatalf("expected quiet timeout slice %d to enable RepackCodecUpgradeToZSTD", i+1)
		}
	}
	// Step down once via oversize skip so both timeoutShift=1 AND singleGenCap=true are active.
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{SkipReason: "selection:leaf generation pack selection: no candidate generations fit max-bytes-to-copy=16777216"}, nil
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("oversize step-down slice: attempted=%v err=%v", attempted, err)
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 1 || !singleGen {
		t.Fatalf("after step-down backoff=(shift=%d,singleGen=%v) want (1,true)", shift, singleGen)
	}

	// Slice 2: intervening foreground read disables codec upgrade (allowCodecUpgrade=false);
	// fully-live codec-upgrade-only generations yield plan_admission:no_candidates.
	// Debt remains high, so timeoutShift and singleGenCap MUST be preserved.
	cache.lastForegroundReadUnixNano.Store(time.Now().UnixNano())
	backend.packFn = func(_ context.Context, opts backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		if opts.RepackCodecUpgradeToZSTD {
			return backenddb.LeafGenerationPackRunOnceStats{Ran: true}, nil
		}
		return backenddb.LeafGenerationPackRunOnceStats{SkipReason: "plan_admission:no_candidates"}, nil
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("read-active no_candidates slice: attempted=%v err=%v", attempted, err)
	}
	if backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected RepackCodecUpgradeToZSTD=false during active foreground read")
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 1 || !singleGen {
		t.Fatalf("read-active no_candidates cleared backoff: (shift=%d,singleGen=%v) want (1,true)", shift, singleGen)
	}

	// Same property holds for plan_admission:too_few_generations when !allowCodecUpgrade.
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{SkipReason: "plan_admission:too_few_generations"}, nil
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("read-active too_few_generations slice: attempted=%v err=%v", attempted, err)
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 1 || !singleGen {
		t.Fatalf("read-active too_few_generations cleared backoff: (shift=%d,singleGen=%v) want (1,true)", shift, singleGen)
	}

	// Slice 3: reads go quiet again; retry must STILL use the reduced limits (1 gen, 32 MiB).
	cache.lastForegroundReadUnixNano.Store(time.Now().Add(-5 * time.Second).UnixNano())
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{SkipReason: "plan_admission:no_candidates"}, nil
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("quiet retry slice: attempted=%v err=%v", attempted, err)
	}
	if !backend.lastOpts.RepackCodecUpgradeToZSTD || backend.lastOpts.MaxGenerations != 1 || backend.lastOpts.MaxBytesToCopy != 32<<20 {
		t.Fatalf("quiet retry opts=(upgrade=%v,gens=%d,copy=%d) want (true,1,%d)",
			backend.lastOpts.RepackCodecUpgradeToZSTD, backend.lastOpts.MaxGenerations, backend.lastOpts.MaxBytesToCopy, 32<<20)
	}
	// Now that allowCodecUpgrade=true genuinely saw no_candidates, backoff clears.
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 0 || singleGen {
		t.Fatalf("quiet no_candidates did not clear backoff: (shift=%d,singleGen=%v) want (0,false)", shift, singleGen)
	}
}

func TestPrivateCOWLeafPackPreservesDrainPendingAcrossReadActiveCodecUpgradeSkip(t *testing.T) {
	cache, backend := newCOWLeafPackBackoffFixture(t)
	t.Setenv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis, "500")
	t.Setenv(envVlogCodecUpgradeReadQuietMillis, "500")
	cache.valueLogCompressionMode = uint8(vlogCompressionBlock)
	cache.valueLogBlockCodec = valuelog.BlockCodecZSTD
	cache.valueLogGenerationLeafTarget = 128 << 20
	// Both numeric debt thresholds unmet (< 6 gens and < 64 MiB); e.g. two 25 MiB
	// codec-only generations where leafPackDrainPending is the sole debt signal.
	backend.debtGenerations = 2
	backend.debtBytes = 50 << 20
	cache.vlogCodecUpgrade.leafPackDrainPending.Store(true)
	quietAt := time.Now().Add(-5 * time.Second).UnixNano()
	cache.lastForegroundWriteUnixNano.Store(quietAt)
	cache.lastForegroundReadUnixNano.Store(quietAt)

	// Slice 1: quiet codec-upgrade slice times out -> timeoutShift=1 (3 gens, 32 MiB).
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("quiet timeout slice: attempted=%v err=%v", attempted, err)
	}
	if !backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected quiet timeout slice to enable RepackCodecUpgradeToZSTD")
	}
	if !cache.vlogCodecUpgrade.leafPackDrainPending.Load() {
		t.Fatal("timeout cleared leafPackDrainPending")
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 1 || singleGen {
		t.Fatalf("after timeout backoff=(shift=%d,singleGen=%v) want (1,false)", shift, singleGen)
	}

	// Slice 2: intervening read-active pass disables codec upgrades and yields
	// plan_admission:no_candidates; both leafPackDrainPending and backoff MUST stay set.
	cache.lastForegroundReadUnixNano.Store(time.Now().UnixNano())
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{SkipReason: "plan_admission:no_candidates"}, nil
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("read-active no_candidates slice: attempted=%v err=%v", attempted, err)
	}
	if backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected RepackCodecUpgradeToZSTD=false during active foreground read")
	}
	if !cache.vlogCodecUpgrade.leafPackDrainPending.Load() {
		t.Fatal("read-active no_candidates cleared leafPackDrainPending")
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 1 || singleGen {
		t.Fatalf("read-active no_candidates cleared backoff: (shift=%d,singleGen=%v) want (1,false)", shift, singleGen)
	}

	// Same property holds for plan_admission:too_few_generations.
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{SkipReason: "plan_admission:too_few_generations"}, nil
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("read-active too_few_generations slice: attempted=%v err=%v", attempted, err)
	}
	if !cache.vlogCodecUpgrade.leafPackDrainPending.Load() {
		t.Fatal("read-active too_few_generations cleared leafPackDrainPending")
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 1 || singleGen {
		t.Fatalf("read-active too_few_generations cleared backoff: (shift=%d,singleGen=%v) want (1,false)", shift, singleGen)
	}

	// Slice 3: reads go quiet again; retry must STILL receive reduced limits (3 gens, 32 MiB)
	// and clear both drainPending and backoff once allowCodecUpgrade=true genuinely sees no_candidates.
	cache.lastForegroundReadUnixNano.Store(time.Now().Add(-5 * time.Second).UnixNano())
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{SkipReason: "plan_admission:no_candidates"}, nil
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("quiet retry slice: attempted=%v err=%v", attempted, err)
	}
	if !backend.lastOpts.RepackCodecUpgradeToZSTD || backend.lastOpts.MaxGenerations != 3 || backend.lastOpts.MaxBytesToCopy != 32<<20 {
		t.Fatalf("quiet retry opts=(upgrade=%v,gens=%d,copy=%d) want (true,3,%d)",
			backend.lastOpts.RepackCodecUpgradeToZSTD, backend.lastOpts.MaxGenerations, backend.lastOpts.MaxBytesToCopy, 32<<20)
	}
	if cache.vlogCodecUpgrade.leafPackDrainPending.Load() {
		t.Fatal("quiet no_candidates did not clear leafPackDrainPending")
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 0 || singleGen {
		t.Fatalf("quiet no_candidates did not clear backoff: (shift=%d,singleGen=%v) want (0,false)", shift, singleGen)
	}
}

func TestPrivateCOWLeafPackFloorTimeoutBacksOffToSlowCadence(t *testing.T) {
	cache, backend := newCOWLeafPackBackoffFixture(t)
	// Fallback GC succeeds and even reports deleted generations while planning
	// keeps timing out past the minimum batch size.
	backend.gcDeleted = 2
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-10 * time.Second).UnixNano())
		return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
	}

	// Timeouts 1..3 shrink 64 -> 32 -> 16 -> 8 MiB while staying on the fast 3s debt cadence.
	for i := 1; i <= privateCOWLeafPackMaxTimeoutShift; i++ {
		cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
		if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
			t.Fatalf("shrink timeout %d: attempted=%v err=%v", i, attempted, err)
		}
		if interval, _, _ := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackDebtInterval {
			t.Fatalf("shrink timeout %d backed off early: interval=%v want %v", i, interval, privateCOWLeafPackDebtInterval)
		}
	}

	// Timeout 4 occurs already at the floor (1 gen, 8 MiB): even with successful
	// fallback GC deleting generations, cadence must fall back to 30s and measure
	// the retry delay from completion.
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("floor timeout: attempted=%v err=%v", attempted, err)
	}
	if !cache.vlogGenerationLeafPackLastAttemptErrored.Load() {
		t.Fatal("repeated floor timeout did not mark LastAttemptErrored")
	}
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval || maxGens != 1 || maxCopy != 8<<20 {
		t.Fatalf("floor timeout policy=(%v,%d,%d) want (%v,1,%d)",
			interval, maxGens, maxCopy, privateCOWLeafPackInterval, 8<<20)
	}
	if age := time.Since(time.Unix(0, cache.vlogGenerationPrivateCOWPackLastAttemptNS.Load())); age >= privateCOWLeafPackDebtInterval {
		t.Fatalf("floor timeout did not refresh lastAttempt to completion time: age=%v", age)
	}

	// A subsequent successful slice clears error backoff and restores 3s / full debt limits.
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{Ran: true}, nil
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("recovery slice: attempted=%v err=%v", attempted, err)
	}
	if cache.vlogGenerationLeafPackLastAttemptErrored.Load() {
		t.Fatal("recovery slice left LastAttemptErrored=true")
	}
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackDebtInterval || maxGens != privateCOWLeafPackDebtGenerationsBatch || maxCopy != privateCOWLeafPackDebtCopyBytes {
		t.Fatalf("post-recovery policy=(%v,%d,%d) want (%v,%d,%d)",
			interval, maxGens, maxCopy,
			privateCOWLeafPackDebtInterval, privateCOWLeafPackDebtGenerationsBatch, privateCOWLeafPackDebtCopyBytes)
	}
}

func TestPrivateCOWLeafPackCheckpointTimeoutsDoNotExhaustPeriodicBackoff(t *testing.T) {
	cache, backend := newCOWLeafPackBackoffFixture(t)
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
	}

	// Clean/idle checkpoint runs up to privateCOWCheckpointLeafPackMaxPasses
	// with the fixed 256 MiB checkpoint copy budget. All passes hitting
	// DeadlineExceeded must NOT touch the periodic timeoutShift / singleGenCap.
	cache.flushMu.Lock()
	err := cache.maybeRunPrivateCOWLeafPackAtCheckpointLocked(context.Background(), false)
	cache.flushMu.Unlock()
	if err != nil {
		t.Fatalf("checkpoint leaf pack: %v", err)
	}
	if backend.calls != privateCOWCheckpointLeafPackMaxPasses {
		t.Fatalf("checkpoint calls=%d want %d", backend.calls, privateCOWCheckpointLeafPackMaxPasses)
	}
	if backend.lastOpts.MaxBytesToCopy != privateCOWCheckpointLeafPackCopyBytes {
		t.Fatalf("checkpoint MaxBytesToCopy=%d want %d", backend.lastOpts.MaxBytesToCopy, privateCOWCheckpointLeafPackCopyBytes)
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 0 || singleGen {
		t.Fatalf("checkpoint timeouts mutated periodic backoff: (shift=%d,singleGen=%v) want (0,false)", shift, singleGen)
	}
	if !cache.vlogGenerationLeafPackLastAttemptErrored.Load() {
		t.Fatal("checkpoint DeadlineExceeded should preserve LastAttemptErrored=true")
	}
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval || maxGens != privateCOWLeafPackDebtGenerationsBatch || maxCopy != privateCOWLeafPackDebtCopyBytes {
		t.Fatalf("post-checkpoint policy=(%v,%d,%d) want (%v,%d,%d)",
			interval, maxGens, maxCopy,
			privateCOWLeafPackInterval, privateCOWLeafPackDebtGenerationsBatch, privateCOWLeafPackDebtCopyBytes)
	}

	// Next periodic slice still receives the full (6, 64 MiB) debt budget and
	// begins progressive shrinking from timeoutShift=0 -> 1 on a periodic timeout.
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("periodic slice after checkpoint timeouts: attempted=%v err=%v", attempted, err)
	}
	if backend.lastOpts.MaxGenerations != privateCOWLeafPackDebtGenerationsBatch || backend.lastOpts.MaxBytesToCopy != privateCOWLeafPackDebtCopyBytes {
		t.Fatalf("periodic slice opts=(%d,%d) want (%d,%d)",
			backend.lastOpts.MaxGenerations, backend.lastOpts.MaxBytesToCopy,
			privateCOWLeafPackDebtGenerationsBatch, privateCOWLeafPackDebtCopyBytes)
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 1 || singleGen {
		t.Fatalf("periodic timeout backoff=(shift=%d,singleGen=%v) want (1,false)", shift, singleGen)
	}
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackDebtInterval || maxGens != 3 || maxCopy != 32<<20 {
		t.Fatalf("post-periodic-timeout policy=(%v,%d,%d) want (%v,3,%d)",
			interval, maxGens, maxCopy, privateCOWLeafPackDebtInterval, 32<<20)
	}
}

func TestPrivateCOWLeafPackClearsDrainPendingWhenNoSealedGenerationsRemain(t *testing.T) {
	cache, backend := newCOWLeafPackBackoffFixture(t)
	t.Setenv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis, "500")
	t.Setenv(envVlogCodecUpgradeReadQuietMillis, "500")
	cache.valueLogCompressionMode = uint8(vlogCompressionBlock)
	cache.valueLogBlockCodec = valuelog.BlockCodecZSTD
	cache.valueLogGenerationLeafTarget = 128 << 20
	backend.debtGenerations = 2
	backend.debtBytes = 50 << 20
	cache.vlogCodecUpgrade.leafPackDrainPending.Store(true)
	quietAt := time.Now().Add(-5 * time.Second).UnixNano()
	cache.lastForegroundWriteUnixNano.Store(quietAt)
	cache.lastForegroundReadUnixNano.Store(quietAt)

	// Slice 1: quiet codec-upgrade slice times out while fallback GC removes
	// all remaining sealed generations (debt drops to 0 gens / 0 bytes).
	backend.gcDeleted = 2
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		backend.debtGenerations = 0
		backend.debtBytes = 0
		return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("quiet timeout slice: attempted=%v err=%v", attempted, err)
	}
	if !cache.vlogCodecUpgrade.leafPackDrainPending.Load() {
		t.Fatal("expected leafPackDrainPending=true immediately after timeout")
	}
	if shift, _ := cache.privateCOWLeafPackBackoff(); shift != 1 {
		t.Fatalf("after timeout shift=%d want 1", shift)
	}

	// Slice 2: foreground read keeps allowCodecUpgrade=false while 0 sealed
	// generations remain and planner returns plan_admission:no_candidates.
	// Both leafPackDrainPending and timeout backoff MUST clear so the scheduler
	// stops spinning at the 3s debt cadence with nothing to process.
	cache.lastForegroundReadUnixNano.Store(time.Now().UnixNano())
	backend.gcDeleted = 0
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{SkipReason: "plan_admission:no_candidates"}, nil
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("read-active empty no_candidates slice: attempted=%v err=%v", attempted, err)
	}
	if backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected RepackCodecUpgradeToZSTD=false during active foreground read")
	}
	if cache.vlogCodecUpgrade.leafPackDrainPending.Load() {
		t.Fatal("expected leafPackDrainPending=false when 0 sealed generations remain")
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 0 || singleGen {
		t.Fatalf("expected backoff cleared when 0 sealed generations remain, got (shift=%d,singleGen=%v)", shift, singleGen)
	}
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval || maxGens != privateCOWLeafPackGenerations || maxCopy != privateCOWLeafPackCopyBytes {
		t.Fatalf("post-clear policy=(%v,%d,%d) want (%v,%d,%d)",
			interval, maxGens, maxCopy,
			privateCOWLeafPackInterval, privateCOWLeafPackGenerations, privateCOWLeafPackCopyBytes)
	}
}

func TestPrivateCOWLeafPackPreservesDrainPendingAcrossCheckpointNoCandidates(t *testing.T) {
	cache, backend := newCOWLeafPackBackoffFixture(t)
	t.Setenv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis, "500")
	t.Setenv(envVlogCodecUpgradeReadQuietMillis, "500")
	cache.valueLogCompressionMode = uint8(vlogCompressionBlock)
	cache.valueLogBlockCodec = valuelog.BlockCodecZSTD
	cache.valueLogGenerationLeafTarget = 128 << 20
	// Two 25 MiB codec-only generations: below both numeric debt thresholds
	// (< 6 gens and < 64 MiB), so leafPackDrainPending is the sole debt signal,
	// while still meeting checkpoint debt thresholds (>= 2 gens and >= 32 MiB).
	backend.debtGenerations = 2
	backend.debtBytes = 50 << 20
	cache.vlogCodecUpgrade.leafPackDrainPending.Store(true)
	quietAt := time.Now().Add(-5 * time.Second).UnixNano()
	cache.lastForegroundWriteUnixNano.Store(quietAt)
	cache.lastForegroundReadUnixNano.Store(quietAt)

	// Slice 1: periodic quiet codec-upgrade slice times out -> timeoutShift=1 (3 gens, 32 MiB).
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("periodic timeout slice: attempted=%v err=%v", attempted, err)
	}
	if !backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected periodic timeout slice to enable RepackCodecUpgradeToZSTD")
	}
	if !cache.vlogCodecUpgrade.leafPackDrainPending.Load() {
		t.Fatal("timeout cleared leafPackDrainPending")
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 1 || singleGen {
		t.Fatalf("after timeout backoff=(shift=%d,singleGen=%v) want (1,false)", shift, singleGen)
	}

	// Clean checkpoint runs with allowCodecUpgrade=false and adaptiveDebtBackoff=false
	// and returns plan_admission:no_candidates. Both leafPackDrainPending and
	// periodic timeout backoff MUST remain intact.
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{SkipReason: "plan_admission:no_candidates"}, nil
	}
	callsBeforeCheckpoint := backend.calls
	cache.flushMu.Lock()
	err := cache.maybeRunPrivateCOWLeafPackAtCheckpointLocked(context.Background(), false)
	cache.flushMu.Unlock()
	if err != nil {
		t.Fatalf("clean checkpoint leaf pack: %v", err)
	}
	if backend.calls != callsBeforeCheckpoint+1 {
		t.Fatalf("expected checkpoint to invoke pack once: calls=%d want %d", backend.calls, callsBeforeCheckpoint+1)
	}
	if backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected checkpoint to pass RepackCodecUpgradeToZSTD=false")
	}
	if !cache.vlogCodecUpgrade.leafPackDrainPending.Load() {
		t.Fatal("clean checkpoint no_candidates cleared leafPackDrainPending")
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 1 || singleGen {
		t.Fatalf("clean checkpoint no_candidates cleared backoff: (shift=%d,singleGen=%v) want (1,false)", shift, singleGen)
	}
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackDebtInterval || maxGens != 3 || maxCopy != 32<<20 {
		t.Fatalf("post-checkpoint policy=(%v,%d,%d) want (%v,3,%d)",
			interval, maxGens, maxCopy, privateCOWLeafPackDebtInterval, 32<<20)
	}

	// Next periodic quiet retry still receives reduced limits (3 gens, 32 MiB)
	// and clears both drainPending and backoff once allowCodecUpgrade=true sees no_candidates.
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("periodic quiet retry slice: attempted=%v err=%v", attempted, err)
	}
	if !backend.lastOpts.RepackCodecUpgradeToZSTD || backend.lastOpts.MaxGenerations != 3 || backend.lastOpts.MaxBytesToCopy != 32<<20 {
		t.Fatalf("periodic retry opts=(upgrade=%v,gens=%d,copy=%d) want (true,3,%d)",
			backend.lastOpts.RepackCodecUpgradeToZSTD, backend.lastOpts.MaxGenerations, backend.lastOpts.MaxBytesToCopy, 32<<20)
	}
	if cache.vlogCodecUpgrade.leafPackDrainPending.Load() {
		t.Fatal("quiet no_candidates did not clear leafPackDrainPending")
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 0 || singleGen {
		t.Fatalf("quiet no_candidates did not clear backoff: (shift=%d,singleGen=%v) want (0,false)", shift, singleGen)
	}
}

func TestPrivateCOWLeafPackSingleGenRetryTimeoutBacksOffWithoutOscillating(t *testing.T) {
	cache, backend := newCOWLeafPackBackoffFixture(t)
	const (
		candidateBytesToCopy = int64(33 << 20)
		candidateBytesDead   = int64(16 << 20)
		candidateID          = uint64(88)
	)
	plan := backenddb.LeafGenerationPlan{
		Admission: "eligible",
		Candidates: []backenddb.LeafGenerationPlanGeneration{
			{
				GenerationID: candidateID,
				BytesTotal:   candidateBytesToCopy + candidateBytesDead,
				BytesLive:    candidateBytesToCopy,
				BytesDead:    candidateBytesDead,
				BytesToCopy:  candidateBytesToCopy,
			},
		},
	}
	backend.packFn = func(ctx context.Context, opts backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		stats := backenddb.LeafGenerationPackRunOnceStats{Plan: plan}
		sel, err := backenddb.SelectLeafGenerationPackCandidatesWithContext(ctx, plan, backenddb.LeafGenerationPackSelectOptions{
			MaxGenerations:             opts.MaxGenerations,
			MaxBytesToCopy:             opts.MaxBytesToCopy,
			MinReclaimPerByteCopiedPPM: opts.MinReclaimPerByteCopiedPPM,
		})
		if err != nil {
			stats.SkipReason = fmt.Sprintf("selection:%v", err)
			return stats, nil
		}
		stats.Selection = sel
		cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-10 * time.Second).UnixNano())
		return stats, context.DeadlineExceeded
	}

	// Slice 1: 64 MiB selects the 33 MiB candidate and times out -> shift=1 (3, 32 MiB), 3s.
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("slice 1 timeout: attempted=%v err=%v", attempted, err)
	}
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackDebtInterval || maxGens != 3 || maxCopy != 32<<20 {
		t.Fatalf("after slice 1 policy=(%v,%d,%d) want (%v,3,%d)", interval, maxGens, maxCopy, privateCOWLeafPackDebtInterval, 32<<20)
	}

	// Slice 2: 32 MiB cannot fit 33 MiB -> oversize skip restores 64 MiB + singleGenCap=true, 30s.
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("slice 2 oversize skip: attempted=%v err=%v", attempted, err)
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 0 || !singleGen {
		t.Fatalf("after slice 2 backoff=(shift=%d,singleGen=%v) want (0,true)", shift, singleGen)
	}

	// Slice 3: enlarged single-gen retry (1, 64 MiB) ALSO times out. Must NOT
	// shrink back to 32 MiB / oscillate into another oversize skip; must apply
	// slow 30s completion-anchored cadence while keeping (1, 64 MiB).
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("slice 3 single-gen timeout: attempted=%v err=%v", attempted, err)
	}
	if backend.lastOpts.MaxGenerations != 1 || backend.lastOpts.MaxBytesToCopy != privateCOWLeafPackDebtCopyBytes {
		t.Fatalf("slice 3 opts=(%d,%d) want (1,%d)", backend.lastOpts.MaxGenerations, backend.lastOpts.MaxBytesToCopy, privateCOWLeafPackDebtCopyBytes)
	}
	if !cache.vlogGenerationLeafPackLastAttemptErrored.Load() {
		t.Fatal("single-gen retry timeout did not mark LastAttemptErrored")
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 0 || !singleGen {
		t.Fatalf("single-gen retry timeout oscillated backoff=(shift=%d,singleGen=%v) want (0,true)", shift, singleGen)
	}
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval || maxGens != 1 || maxCopy != privateCOWLeafPackDebtCopyBytes {
		t.Fatalf("after slice 3 policy=(%v,%d,%d) want (%v,1,%d)",
			interval, maxGens, maxCopy, privateCOWLeafPackInterval, privateCOWLeafPackDebtCopyBytes)
	}
	if age := time.Since(time.Unix(0, cache.vlogGenerationPrivateCOWPackLastAttemptNS.Load())); age >= privateCOWLeafPackDebtInterval {
		t.Fatalf("slice 3 did not refresh lastAttempt to completion time: age=%v", age)
	}
}

func TestPrivateCOWLeafPackBacksOffRepeatedReadActiveNoCandidatesThenResumesQuiet(t *testing.T) {
	cache, backend := newCOWLeafPackBackoffFixture(t)
	t.Setenv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis, "500")
	t.Setenv(envVlogCodecUpgradeReadQuietMillis, "500")
	cache.valueLogCompressionMode = uint8(vlogCompressionBlock)
	cache.valueLogBlockCodec = valuelog.BlockCodecZSTD
	cache.valueLogGenerationLeafTarget = 128 << 20
	// Below both numeric debt thresholds (< 6 gens and < 64 MiB).
	backend.debtGenerations = 2
	backend.debtBytes = 50 << 20
	cache.vlogCodecUpgrade.leafPackDrainPending.Store(true)
	quietAt := time.Now().Add(-5 * time.Second).UnixNano()
	cache.lastForegroundWriteUnixNano.Store(quietAt)
	cache.lastForegroundReadUnixNano.Store(quietAt)

	// Slice 1: quiet codec-upgrade timeout -> shift=1 (3 gens, 32 MiB).
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("quiet timeout slice: attempted=%v err=%v", attempted, err)
	}

	// Multiple consecutive read-active no_candidates passes must preserve
	// leafPackDrainPending and backoff while backing off cadence to 30s.
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{SkipReason: "plan_admission:no_candidates"}, nil
	}
	for i := 1; i <= 3; i++ {
		cache.lastForegroundReadUnixNano.Store(time.Now().UnixNano())
		cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
		if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
			t.Fatalf("read-active pass %d: attempted=%v err=%v", i, attempted, err)
		}
		if !cache.vlogCodecUpgrade.leafPackDrainPending.Load() {
			t.Fatalf("read-active pass %d cleared leafPackDrainPending", i)
		}
		if !cache.privateCOWLeafPackCodecUpgradeDeferred() {
			t.Fatalf("read-active pass %d did not set codecUpgradeDeferred", i)
		}
		if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval || maxGens != 3 || maxCopy != 32<<20 {
			t.Fatalf("read-active pass %d policy=(%v,%d,%d) want (%v,3,%d)",
				i, interval, maxGens, maxCopy, privateCOWLeafPackInterval, 32<<20)
		}
	}

	// Once reads become quiet again, policy immediately resumes the 3s debt
	// cadence while retaining the reduced (3, 32 MiB) limits.
	cache.lastForegroundReadUnixNano.Store(time.Now().Add(-5 * time.Second).UnixNano())
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackDebtInterval || maxGens != 3 || maxCopy != 32<<20 {
		t.Fatalf("after reads quiet policy=(%v,%d,%d) want (%v,3,%d)",
			interval, maxGens, maxCopy, privateCOWLeafPackDebtInterval, 32<<20)
	}
	if cache.privateCOWLeafPackCodecUpgradeDeferred() {
		t.Fatal("expected codecUpgradeDeferred cleared once reads are quiet")
	}
}

func TestPrivateCOWLeafPackDebtTimeoutClearsCodecUpgradeDeferral(t *testing.T) {
	cache, backend := newCOWLeafPackBackoffFixture(t)
	t.Setenv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis, "500")
	t.Setenv(envVlogCodecUpgradeReadQuietMillis, "500")
	cache.valueLogCompressionMode = uint8(vlogCompressionBlock)
	cache.valueLogBlockCodec = valuelog.BlockCodecZSTD
	cache.valueLogGenerationLeafTarget = 128 << 20
	backend.debtGenerations = 2
	backend.debtBytes = 50 << 20
	cache.vlogCodecUpgrade.leafPackDrainPending.Store(true)
	cache.lastForegroundWriteUnixNano.Store(time.Now().Add(-5 * time.Second).UnixNano())
	cache.lastForegroundReadUnixNano.Store(time.Now().UnixNano())

	// Slice 1: read-active ZSTD no_candidates pass sets codecUpgradeDeferred=true -> 30s.
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{SkipReason: "plan_admission:no_candidates"}, nil
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("read-active no_candidates slice: attempted=%v err=%v", attempted, err)
	}
	if !cache.privateCOWLeafPackCodecUpgradeDeferred() {
		t.Fatal("expected codecUpgradeDeferred=true after read-active no_candidates")
	}
	if interval, _, _ := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval {
		t.Fatalf("read-active deferred interval=%v want %v", interval, privateCOWLeafPackInterval)
	}

	// Slice 2: ordinary reclaimable debt arrives while reads remain active; a
	// non-codec debt-mode pack times out -> must clear codecUpgradeDeferred and
	// schedule fast 3s retry with reduced limits (3 gens, 32 MiB).
	backend.debtGenerations = privateCOWLeafPackDebtGenerations
	backend.debtBytes = privateCOWLeafPackDebtBytes
	cache.lastForegroundReadUnixNano.Store(time.Now().UnixNano())
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("non-codec debt timeout slice: attempted=%v err=%v", attempted, err)
	}
	if backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected RepackCodecUpgradeToZSTD=false while reads remain active")
	}
	if cache.privateCOWLeafPackCodecUpgradeDeferred() {
		t.Fatal("non-codec debt timeout left codecUpgradeDeferred=true")
	}
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackDebtInterval || maxGens != 3 || maxCopy != 32<<20 {
		t.Fatalf("after non-codec debt timeout policy=(%v,%d,%d) want (%v,3,%d)",
			interval, maxGens, maxCopy, privateCOWLeafPackDebtInterval, 32<<20)
	}
}

func TestPrivateCOWLeafPackNewDebtInvalidatesCodecUpgradeDeferralAt3s(t *testing.T) {
	cases := []struct {
		name     string
		newGens  int
		newBytes int64
	}{
		{name: "below_watermark_new_sealed_gen", newGens: 3, newBytes: 58 << 20},
		{name: "above_debt_watermark", newGens: privateCOWLeafPackDebtGenerations, newBytes: privateCOWLeafPackDebtBytes},
		{name: "emergency_debt_threshold", newGens: privateCOWLeafPackDebtGenerations, newBytes: privateCOWLeafPackEmergencyDebtBytes},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cache, backend := newCOWLeafPackBackoffFixture(t)
			t.Setenv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis, "500")
			t.Setenv(envVlogCodecUpgradeReadQuietMillis, "500")
			cache.valueLogCompressionMode = uint8(vlogCompressionBlock)
			cache.valueLogBlockCodec = valuelog.BlockCodecZSTD
			cache.valueLogGenerationLeafTarget = 128 << 20
			backend.debtGenerations = 2
			backend.debtBytes = 50 << 20
			cache.vlogCodecUpgrade.leafPackDrainPending.Store(true)
			cache.lastForegroundWriteUnixNano.Store(time.Now().Add(-5 * time.Second).UnixNano())
			cache.lastForegroundReadUnixNano.Store(time.Now().UnixNano())

			// Read-active no_candidates pass records deferral against (2, 50 MiB) -> 30s.
			backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
				return backenddb.LeafGenerationPackRunOnceStats{SkipReason: "plan_admission:no_candidates"}, nil
			}
			cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
			if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
				t.Fatalf("read-active no_candidates slice: attempted=%v err=%v", attempted, err)
			}
			if !cache.privateCOWLeafPackCodecUpgradeDeferred() {
				t.Fatal("expected codecUpgradeDeferred=true")
			}

			// Retain lastAttempt strictly between 3s and 30s ago (do NOT zero it!).
			cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-5 * time.Second).UnixNano())
			// Unchanged debt while reads stay active remains deferred at 30s.
			callsBefore := backend.calls
			if attempted, err := cache.runPrivateCOWLeafPackSlice(); attempted || err != nil || backend.calls != callsBefore {
				t.Fatalf("unchanged deferred debt ran early: attempted=%v err=%v calls=%d want %d", attempted, err, backend.calls, callsBefore)
			}

			// New sealed debt arrives while reads remain active; deferral MUST
			// invalidate immediately so runPrivateCOWLeafPackSlice admits at 3s.
			backend.debtGenerations = tc.newGens
			backend.debtBytes = tc.newBytes
			cache.lastForegroundReadUnixNano.Store(time.Now().UnixNano())
			attempted, err := cache.runPrivateCOWLeafPackSlice()
			if !attempted || err != nil {
				t.Fatalf("new debt after 5s with reads active was not admitted: attempted=%v err=%v", attempted, err)
			}
			if backend.calls != callsBefore+1 {
				t.Fatalf("expected backend call for new debt: calls=%d want %d", backend.calls, callsBefore+1)
			}
			if backend.lastOpts.RepackCodecUpgradeToZSTD {
				t.Fatal("expected RepackCodecUpgradeToZSTD=false while reads remain active")
			}
			wantDeferred := tc.newGens < privateCOWLeafPackDebtGenerations && tc.newBytes < privateCOWLeafPackDebtBytes
			if got := cache.privateCOWLeafPackCodecUpgradeDeferred(); got != wantDeferred {
				t.Fatalf("codecUpgradeDeferred=%v want %v after new-debt no_candidates pass", got, wantDeferred)
			}
			if !wantDeferred {
				if interval, _, _ := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackDebtInterval {
					t.Fatalf("above-watermark debt interval=%v want %v", interval, privateCOWLeafPackDebtInterval)
				}
			}
		})
	}
}

func TestPrivateCOWLeafPackPreservesCodecDrainAcrossReclaimThresholdSkip(t *testing.T) {
	cache, backend := newCOWLeafPackBackoffFixture(t)
	t.Setenv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis, "500")
	t.Setenv(envVlogCodecUpgradeReadQuietMillis, "500")
	cache.valueLogCompressionMode = uint8(vlogCompressionBlock)
	cache.valueLogBlockCodec = valuelog.BlockCodecZSTD
	cache.valueLogGenerationLeafTarget = 128 << 20
	// Below both numeric debt thresholds (< 6 gens and < 64 MiB): e.g. two
	// 25 MiB codec-only generations plus one small low-reclaim ordinary gen.
	backend.debtGenerations = 3
	backend.debtBytes = 52 << 20
	cache.vlogCodecUpgrade.leafPackDrainPending.Store(true)
	quietAt := time.Now().Add(-5 * time.Second).UnixNano()
	cache.lastForegroundWriteUnixNano.Store(quietAt)
	cache.lastForegroundReadUnixNano.Store(quietAt)

	lowReclaimPlan := backenddb.LeafGenerationPlan{
		Admission: "eligible",
		Candidates: []backenddb.LeafGenerationPlanGeneration{
			// Only 100 KiB dead vs 2 MiB to copy -> 50,000 PPM < 250,000 PPM threshold.
			{GenerationID: 301, BytesTotal: (2 << 20) + (100 << 10), BytesLive: 2 << 20, BytesDead: 100 << 10, BytesToCopy: 2 << 20},
		},
	}

	// Slice 1: quiet codec-upgrade slice times out -> timeoutShift=1 (3 gens, 32 MiB).
	backend.packFn = func(_ context.Context, _ backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		return backenddb.LeafGenerationPackRunOnceStats{}, context.DeadlineExceeded
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("quiet timeout slice: attempted=%v err=%v", attempted, err)
	}
	if shift, _ := cache.privateCOWLeafPackBackoff(); shift != 1 {
		t.Fatalf("after timeout shift=%d want 1", shift)
	}

	// Slice 2: read-active pass hides codec-only gens; real selector rejects the
	// small ordinary gen on min-reclaim-per-byte-copied-ppm. Both
	// leafPackDrainPending and timeoutShift MUST be preserved, with deferral set.
	cache.lastForegroundReadUnixNano.Store(time.Now().UnixNano())
	backend.packFn = func(ctx context.Context, opts backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
		if opts.RepackCodecUpgradeToZSTD {
			return backenddb.LeafGenerationPackRunOnceStats{Ran: true}, nil
		}
		sel, err := backenddb.SelectLeafGenerationPackCandidatesWithContext(ctx, lowReclaimPlan, backenddb.LeafGenerationPackSelectOptions{
			MaxGenerations:             opts.MaxGenerations,
			MaxBytesToCopy:             opts.MaxBytesToCopy,
			MinReclaimPerByteCopiedPPM: opts.MinReclaimPerByteCopiedPPM,
		})
		if err != nil {
			return backenddb.LeafGenerationPackRunOnceStats{Plan: lowReclaimPlan, SkipReason: fmt.Sprintf("selection:%v", err)}, nil
		}
		return backenddb.LeafGenerationPackRunOnceStats{Plan: lowReclaimPlan, Selection: sel, Ran: true}, nil
	}
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(0)
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("read-active reclaim-threshold skip slice: attempted=%v err=%v", attempted, err)
	}
	if backend.lastOpts.RepackCodecUpgradeToZSTD {
		t.Fatal("expected RepackCodecUpgradeToZSTD=false during active foreground read")
	}
	if backend.last.Ran {
		t.Fatal("expected low-reclaim ordinary candidate to be rejected")
	}
	if !strings.HasPrefix(backend.last.SkipReason, "selection:") {
		t.Fatalf("expected selection skip reason, got %q", backend.last.SkipReason)
	}
	if !cache.vlogCodecUpgrade.leafPackDrainPending.Load() {
		t.Fatal("reclaim-threshold selection skip cleared leafPackDrainPending")
	}
	if shift, singleGen := cache.privateCOWLeafPackBackoff(); shift != 1 || singleGen {
		t.Fatalf("reclaim-threshold selection skip cleared backoff: (shift=%d,singleGen=%v) want (1,false)", shift, singleGen)
	}
	if !cache.privateCOWLeafPackCodecUpgradeDeferred() {
		t.Fatal("expected codecUpgradeDeferred=true while reads keep codec upgrades disabled")
	}

	// Slice 3: retain lastAttempt at 5s ago (between 3s and 30s — do NOT zero!).
	// While reads stay active and debt is unchanged, policy stays at 30s.
	cache.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().Add(-5 * time.Second).UnixNano())
	if interval, _, _ := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackInterval {
		t.Fatalf("still-deferred read-active interval=%v want %v", interval, privateCOWLeafPackInterval)
	}
	// Reads become quiet again; retry must resume the 3s debt cadence (even on
	// repeated policy() calls), be admitted at 5s, retain the reduced 32 MiB
	// budget (3 gens, 32 MiB), and pack one 25 MiB codec-only generation.
	cache.lastForegroundReadUnixNano.Store(time.Now().Add(-5 * time.Second).UnixNano())
	if interval, maxGens, maxCopy := cache.privateCOWLeafPackPolicy(); interval != privateCOWLeafPackDebtInterval || maxGens != 3 || maxCopy != 32<<20 {
		t.Fatalf("quiet retry policy=(%v,%d,%d) want (%v,3,%d)",
			interval, maxGens, maxCopy, privateCOWLeafPackDebtInterval, 32<<20)
	}
	if attempted, err := cache.runPrivateCOWLeafPackSlice(); !attempted || err != nil {
		t.Fatalf("quiet retry slice at 5s: attempted=%v err=%v", attempted, err)
	}
	if !backend.lastOpts.RepackCodecUpgradeToZSTD || backend.lastOpts.MaxGenerations != 3 || backend.lastOpts.MaxBytesToCopy != 32<<20 {
		t.Fatalf("quiet retry opts=(upgrade=%v,gens=%d,copy=%d) want (true,3,%d)",
			backend.lastOpts.RepackCodecUpgradeToZSTD, backend.lastOpts.MaxGenerations, backend.lastOpts.MaxBytesToCopy, 32<<20)
	}
	if !backend.last.Ran {
		t.Fatalf("expected quiet retry to pack cleanly, skip=%q", backend.last.SkipReason)
	}
}
