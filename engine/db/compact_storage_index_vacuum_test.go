package db

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
)

func TestCompactStorageIndexVacuumPlanReportsDebtWithoutMutation(t *testing.T) {
	dir := t.TempDir()
	d, fixture := openVacuumM0Fixture(t, vacuumM0Options(dir))
	defer func() { _ = d.Close() }()

	before := compactStorageNamespaceFingerprint(t, dir)
	plan, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{Mode: CompactStorageFull})
	if err != nil {
		t.Fatalf("CompactStoragePlan: %v", err)
	}
	after := compactStorageNamespaceFingerprint(t, dir)
	if !reflect.DeepEqual(after, before) {
		t.Fatalf("CompactStoragePlan mutated namespace\nbefore=%v\nafter=%v", before, after)
	}
	assertNoCompactStorageVacuumArtifacts(t, dir)

	phase := compactStorageIndexVacuumPhase(t, plan)
	wantStatus := CompactStoragePhaseStatusPlanned
	if runtime.GOOS == "windows" {
		wantStatus = CompactStoragePhaseStatusUnsupported
	}
	if !phase.Required || phase.Status != wantStatus {
		t.Fatalf("plan index vacuum phase=%+v, want required/%s without attempt", phase, wantStatus)
	}
	debt := plan.RemainingDebt
	if !debt.IndexVacuumRequired || debt.IndexVacuumFreelistReclaimablePages == 0 || debt.IndexVacuumTotalPages == 0 {
		t.Fatalf("plan hid M0 index debt: debt=%+v fixture=%+v", debt, fixture)
	}
	if debt.IndexVacuumReason == "" {
		t.Fatalf("plan did not explain index debt: %+v", debt)
	}
}

func TestCompactStorageIndexVacuumNoDebtSkipsReplacementAndCheckpoint(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = d.Close() }()
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("settle fixture: %v", err)
	}

	indexBefore := compactStorageFileFingerprint(t, vacuumM0IndexPath(dir))
	vacuumEntered := false
	d.compactStorageVacuumIndexOnlineHook = func(context.Context, bool) error {
		vacuumEntered = true
		return nil
	}
	t.Cleanup(func() { d.compactStorageVacuumIndexOnlineHook = nil })

	stats, err := d.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull})
	if err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}
	if vacuumEntered {
		t.Fatal("zero-debt CompactStorage invoked production index replacement")
	}
	if compactStoragePhaseSeen(stats.Phases, "checkpoint-after-index-vacuum") {
		t.Fatalf("zero-debt CompactStorage added index-vacuum checkpoint: %+v", stats.Phases)
	}
	if indexAfter := compactStorageFileFingerprint(t, vacuumM0IndexPath(dir)); indexAfter != indexBefore {
		t.Fatalf("zero-debt CompactStorage changed index.db: before=%s after=%s", indexBefore, indexAfter)
	}
	phase := compactStorageIndexVacuumPhase(t, stats)
	if phase.Required || phase.Status != CompactStoragePhaseStatusNotRequired {
		t.Fatalf("zero-debt index vacuum phase=%+v, want not-required", phase)
	}
	if stats.RemainingDebt.IndexVacuumRequired {
		t.Fatalf("zero-debt final audit invented index debt: %+v", stats.RemainingDebt)
	}
	if !stats.PolicyFullyCompacted || !stats.FullyCompacted || stats.ByteMinimized {
		t.Fatalf("zero-debt Full completion flags: fully=%t policy=%t byte=%t", stats.FullyCompacted, stats.PolicyFullyCompacted, stats.ByteMinimized)
	}
}

func TestCompactStorageIndexVacuumHighDebtUsesProductionAndReportsFinalAudit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online index replacement is unsupported on Windows")
	}
	for _, mode := range []CompactStorageMode{CompactStorageFull, CompactStorageExhaustive} {
		t.Run(string(mode), func(t *testing.T) {
			dir := t.TempDir()
			opts := vacuumM0Options(dir)
			d, fixture := openVacuumM0Fixture(t, opts)
			plan, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{Mode: mode})
			if err != nil {
				_ = d.Close()
				t.Fatalf("CompactStoragePlan(%s): %v", mode, err)
			}
			if !plan.RemainingDebt.IndexVacuumRequired || plan.RemainingDebt.IndexVacuumFreelistReclaimablePages == 0 {
				_ = d.Close()
				t.Fatalf("M0 plan missing index debt: %+v", plan.RemainingDebt)
			}

			var beforeValueLogBytes, beforeLeafLogBytes int64
			d.compactStorageBeforePhase = func(name string) {
				if name != "index-vacuum" {
					return
				}
				beforeValueLogBytes = vacuumM0DirBytes(t, vacuumM0StoragePath(dir, "value_vlog"))
				beforeLeafLogBytes = vacuumM0DirBytes(t, vacuumM0StoragePath(dir, "leaf_vlog"))
			}
			d.compactStorageAfterPhase = func(name string) {
				if name != "index-vacuum" {
					return
				}
				if got := vacuumM0DirBytes(t, vacuumM0StoragePath(dir, "value_vlog")); got != beforeValueLogBytes {
					t.Fatalf("index-only phase changed persistent value-log bytes: before=%d after=%d", beforeValueLogBytes, got)
				}
				if got := vacuumM0DirBytes(t, vacuumM0StoragePath(dir, "leaf_vlog")); got != beforeLeafLogBytes {
					t.Fatalf("index-only phase changed persistent leaf-log bytes: before=%d after=%d", beforeLeafLogBytes, got)
				}
			}
			t.Cleanup(func() {
				d.compactStorageBeforePhase = nil
				d.compactStorageAfterPhase = nil
			})

			stats, err := d.CompactStorage(context.Background(), CompactStorageOptions{Mode: mode})
			if err != nil {
				_ = d.Close()
				t.Fatalf("CompactStorage(%s): %v", mode, err)
			}
			afterIndexBytes := vacuumM0FileBytes(t, vacuumM0IndexPath(dir))
			if afterIndexBytes*100 > fixture.IndexBytes*60 {
				_ = d.Close()
				t.Fatalf("CompactStorage(%s) index shrink before=%d after=%d want >=40%%", mode, fixture.IndexBytes, afterIndexBytes)
			}
			if got := vacuumM0Digest(t, d); got != fixture.LogicalDigest {
				_ = d.Close()
				t.Fatalf("CompactStorage(%s) digest=%s want %s", mode, got, fixture.LogicalDigest)
			}

			phase := compactStorageIndexVacuumPhase(t, stats)
			if !phase.Required || phase.Status != CompactStoragePhaseStatusSucceeded {
				_ = d.Close()
				t.Fatalf("successful index vacuum phase=%+v", phase)
			}
			if stats.IndexVacuum.TotalDuration <= 0 || stats.IndexVacuum.PrecloneTraversalPages == 0 {
				_ = d.Close()
				t.Fatalf("successful index vacuum omitted production timing/work stats: %+v", stats.IndexVacuum)
			}
			if stats.RemainingDebt.IndexVacuumRequired || stats.RemainingDebt.IndexVacuumFreelistReclaimablePages != 0 {
				_ = d.Close()
				t.Fatalf("successful final audit is not truthful: %+v", stats.RemainingDebt)
			}
			if !stats.PolicyFullyCompacted || !stats.FullyCompacted {
				_ = d.Close()
				t.Fatalf("successful %s policy completion false: %+v", mode, stats)
			}
			if got, want := stats.ByteMinimized, mode == CompactStorageExhaustive; got != want {
				_ = d.Close()
				t.Fatalf("CompactStorage(%s) ByteMinimized=%t want %t", mode, got, want)
			}

			if err := d.Close(); err != nil {
				t.Fatalf("close after CompactStorage(%s): %v", mode, err)
			}
			reopened, err := Open(opts)
			if err != nil {
				t.Fatalf("reopen after CompactStorage(%s): %v", mode, err)
			}
			defer func() { _ = reopened.Close() }()
			if got := vacuumM0Digest(t, reopened); got != fixture.LogicalDigest {
				t.Fatalf("reopen after CompactStorage(%s) digest=%s want %s", mode, got, fixture.LogicalDigest)
			}
		})
	}
}

func TestCompactStorageIndexVacuumTransientFailureIsDeferred(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online index replacement is unsupported on Windows")
	}
	dir := t.TempDir()
	d, fixture := openVacuumM0Fixture(t, vacuumM0Options(dir))
	defer func() { _ = d.Close() }()
	d.compactStorageVacuumIndexOnlineHook = func(context.Context, bool) error { return ErrVacuumConcurrentMutation }
	t.Cleanup(func() { d.compactStorageVacuumIndexOnlineHook = nil })

	stats, err := d.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageExhaustive})
	if err != nil {
		t.Fatalf("transient index vacuum should be reported as deferred, got error: %v", err)
	}
	phase := compactStorageIndexVacuumPhase(t, stats)
	if !phase.Required || phase.Status != CompactStoragePhaseStatusDeferred {
		t.Fatalf("transient index vacuum phase=%+v, want deferred", phase)
	}
	if !strings.Contains(phase.Reason, ErrVacuumConcurrentMutation.Error()) {
		t.Fatalf("transient reason=%q want typed cause %q", phase.Reason, ErrVacuumConcurrentMutation)
	}
	assertCompactStorageIndexDebtIncomplete(t, stats, fixture)
}

func TestCompactStorageIndexVacuumPermanentFailureIsReported(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online index replacement is unsupported on Windows")
	}
	for _, wantErr := range []error{
		errors.New("injected permanent index vacuum failure"),
		ErrVacuumRecoverableRootSetRequired,
	} {
		t.Run(wantErr.Error(), func(t *testing.T) {
			dir := t.TempDir()
			d, fixture := openVacuumM0Fixture(t, vacuumM0Options(dir))
			defer func() { _ = d.Close() }()
			d.compactStorageVacuumIndexOnlineHook = func(context.Context, bool) error { return wantErr }

			stats, err := d.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull})
			if !errors.Is(err, wantErr) {
				t.Fatalf("CompactStorage error=%v want permanent cause %v", err, wantErr)
			}
			phase := compactStorageIndexVacuumPhase(t, stats)
			if !phase.Required || phase.Status != CompactStoragePhaseStatusFailed {
				t.Fatalf("permanent index vacuum phase=%+v", phase)
			}
			if !strings.Contains(phase.Reason, wantErr.Error()) {
				t.Fatalf("permanent reason=%q want %q", phase.Reason, wantErr)
			}
			assertCompactStorageIndexDebtIncomplete(t, stats, fixture)
		})
	}
}

func TestCompactStorageIndexVacuumUnsupportedIsReported(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("unsupported-platform contract runs on Windows")
	}
	dir := t.TempDir()
	d, fixture := openVacuumM0Fixture(t, vacuumM0Options(dir))
	defer func() { _ = d.Close() }()

	stats, err := d.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageExhaustive})
	if err != nil {
		t.Fatalf("unsupported index vacuum should be a reported disposition: %v", err)
	}
	phase := compactStorageIndexVacuumPhase(t, stats)
	if !phase.Required || phase.Status != CompactStoragePhaseStatusUnsupported {
		t.Fatalf("unsupported index vacuum phase=%+v", phase)
	}
	if !strings.Contains(phase.Reason, ErrVacuumUnsupported.Error()) {
		t.Fatalf("unsupported reason=%q want %q", phase.Reason, ErrVacuumUnsupported)
	}
	assertCompactStorageIndexDebtIncomplete(t, stats, fixture)
}

func TestCompactStorageIndexVacuumDebtIncludesRetiringLeafGeneration(t *testing.T) {
	debt := CompactStorageDebt{}
	compactStorageApplyLeafGenerationIndexDebt(&debt, LeafGenerationGCStats{GenerationsRetiring: 1})
	if !debt.IndexVacuumRequired || debt.IndexVacuumReason != "leaf_generation" {
		t.Fatalf("debt=%+v want required leaf-generation vacuum", debt)
	}
}

func compactStorageIndexVacuumPhase(t *testing.T, stats CompactStorageStats) CompactStoragePhaseStats {
	t.Helper()
	for _, phase := range stats.Phases {
		if phase.Name == "index-vacuum" {
			return phase
		}
	}
	t.Fatalf("CompactStorage report missing index-vacuum phase: %+v", stats.Phases)
	return CompactStoragePhaseStats{}
}

func assertCompactStorageIndexDebtIncomplete(t *testing.T, stats CompactStorageStats, fixture vacuumM0Fixture) {
	t.Helper()
	if stats.FullyCompacted || stats.PolicyFullyCompacted || stats.ByteMinimized {
		t.Fatalf("incomplete index vacuum overstated completion: fully=%t policy=%t byte=%t", stats.FullyCompacted, stats.PolicyFullyCompacted, stats.ByteMinimized)
	}
	if !stats.RemainingDebt.IndexVacuumRequired || stats.RemainingDebt.IndexVacuumFreelistReclaimablePages == 0 {
		t.Fatalf("final audit hid remaining index debt: debt=%+v fixture=%+v", stats.RemainingDebt, fixture)
	}
}

func assertNoCompactStorageVacuumArtifacts(t *testing.T, root string) {
	t.Helper()
	indexDir := filepath.Dir(vacuumM0IndexPath(root))
	for _, name := range []string{indexNewFileName, indexBakFileName, indexReadyFileName} {
		path := filepath.Join(indexDir, name)
		if _, err := os.Stat(path); err == nil {
			t.Fatalf("plan created index vacuum artifact %s", path)
		} else if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("stat index vacuum artifact %s: %v", path, err)
		}
	}
}

func compactStorageNamespaceFingerprint(t *testing.T, root string) map[string]string {
	t.Helper()
	out := make(map[string]string)
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if filepath.ToSlash(rel) == "LOCK" {
			return nil
		}
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		h := sha256.New()
		_, copyErr := io.Copy(h, file)
		closeErr := file.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeErr != nil {
			return closeErr
		}
		out[filepath.ToSlash(rel)] = hex.EncodeToString(h.Sum(nil))
		return nil
	})
	if err != nil {
		t.Fatalf("fingerprint %s: %v", root, err)
	}
	return out
}

func compactStorageFileFingerprint(t *testing.T, path string) string {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer file.Close()
	h := sha256.New()
	if _, err := io.Copy(h, file); err != nil {
		t.Fatalf("hash %s: %v", path, err)
	}
	info, err := file.Stat()
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return fmt.Sprintf("%d:%s", info.Size(), hex.EncodeToString(h.Sum(nil)))
}

func TestRetryCompactStorageDurableRootCandidateStale(t *testing.T) {
	staleErr := wrapFinalizeCommitError(fmt.Errorf("%w: base=422819 current=422820", errDurableRootCandidateStale), true)

	t.Run("transient stale converges", func(t *testing.T) {
		var attempts int
		err := retryCompactStorageDurableRootCandidateStale(context.Background(), func() error {
			attempts++
			if attempts < 3 {
				return staleErr
			}
			return nil
		})
		if err != nil {
			t.Fatalf("expected convergence, got %v", err)
		}
		if attempts != 3 {
			t.Fatalf("attempts=%d want 3", attempts)
		}
	})

	t.Run("non-stale fails closed immediately", func(t *testing.T) {
		wantErr := errors.New("permanent checkpoint error")
		var attempts int
		err := retryCompactStorageDurableRootCandidateStale(context.Background(), func() error {
			attempts++
			return wantErr
		})
		if !errors.Is(err, wantErr) {
			t.Fatalf("err=%v want %v", err, wantErr)
		}
		if attempts != 1 {
			t.Fatalf("attempts=%d want 1", attempts)
		}
	})

	t.Run("accepted stale fails closed immediately", func(t *testing.T) {
		acceptedErr := wrapAcceptedFinalizeCommitError(fmt.Errorf("%w: base=1 current=2", errDurableRootCandidateStale))
		var attempts int
		err := retryCompactStorageDurableRootCandidateStale(context.Background(), func() error {
			attempts++
			return acceptedErr
		})
		if !errors.Is(err, errDurableRootCandidateStale) || !CommitPublicationAccepted(err) {
			t.Fatalf("err=%v want accepted errDurableRootCandidateStale", err)
		}
		if attempts != 1 {
			t.Fatalf("attempts=%d want 1", attempts)
		}
	})

	t.Run("exhausts bounded attempts", func(t *testing.T) {
		var attempts int
		err := retryCompactStorageDurableRootCandidateStale(context.Background(), func() error {
			attempts++
			return staleErr
		})
		if !errors.Is(err, errDurableRootCandidateStale) {
			t.Fatalf("err=%v want errDurableRootCandidateStale", err)
		}
		if attempts != compactStoragePostVacuumCheckpointMaxAttempts {
			t.Fatalf("attempts=%d want %d", attempts, compactStoragePostVacuumCheckpointMaxAttempts)
		}
	})

	t.Run("respects context cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var attempts int
		err := retryCompactStorageDurableRootCandidateStale(ctx, func() error {
			attempts++
			cancel()
			return staleErr
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err=%v want context.Canceled", err)
		}
		if attempts != 1 {
			t.Fatalf("attempts=%d want 1", attempts)
		}
	})

	t.Run("joined stale errors converge", func(t *testing.T) {
		var attempts int
		err := retryCompactStorageDurableRootCandidateStale(context.Background(), func() error {
			attempts++
			if attempts == 1 {
				return errors.Join(staleErr, staleErr)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("expected convergence on joined stale errors, got %v", err)
		}
		if attempts != 2 {
			t.Fatalf("attempts=%d want 2", attempts)
		}
	})

	t.Run("mixed stale and non-stale fails closed immediately", func(t *testing.T) {
		wantErr := errors.New("unrelated barrier failure")
		var attempts int
		err := retryCompactStorageDurableRootCandidateStale(context.Background(), func() error {
			attempts++
			return errors.Join(staleErr, wantErr)
		})
		if !errors.Is(err, errDurableRootCandidateStale) || !errors.Is(err, wantErr) {
			t.Fatalf("err=%v want joined stale and %v", err, wantErr)
		}
		if attempts != 1 {
			t.Fatalf("attempts=%d want 1", attempts)
		}
	})

	t.Run("mixed stale and accepted stale fails closed immediately", func(t *testing.T) {
		acceptedErr := wrapAcceptedFinalizeCommitError(fmt.Errorf("%w: base=1 current=2", errDurableRootCandidateStale))
		var attempts int
		err := retryCompactStorageDurableRootCandidateStale(context.Background(), func() error {
			attempts++
			return errors.Join(staleErr, acceptedErr)
		})
		if !errors.Is(err, errDurableRootCandidateStale) || !CommitPublicationAccepted(err) {
			t.Fatalf("err=%v want accepted joined stale error", err)
		}
		if attempts != 1 {
			t.Fatalf("attempts=%d want 1", attempts)
		}
	})
}

func TestCompactStoragePostVacuumCheckpointRetriesStaleBase(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online index replacement is unsupported on Windows")
	}
	staleErr := wrapFinalizeCommitError(fmt.Errorf("%w: base=422819 current=422820", errDurableRootCandidateStale), true)
	acceptedStaleErr := wrapAcceptedFinalizeCommitError(fmt.Errorf("%w: base=422819 current=422820", errDurableRootCandidateStale))
	nonStaleErr := errors.New("injected non-stale checkpoint error")

	cases := []struct {
		name      string
		injectErr error
		failOnce  bool
		wantErr   error
		wantCalls int32
		wantAcc   bool
	}{
		{
			name:      "transient stale retries and succeeds",
			injectErr: staleErr,
			failOnce:  true,
			wantCalls: 2,
		},
		{
			name:      "accepted stale fails closed",
			injectErr: acceptedStaleErr,
			wantErr:   errDurableRootCandidateStale,
			wantCalls: 1,
			wantAcc:   true,
		},
		{
			name:      "non-stale fails closed",
			injectErr: nonStaleErr,
			wantErr:   nonStaleErr,
			wantCalls: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			d, _ := openVacuumM0Fixture(t, vacuumM0Options(dir))
			defer func() { _ = d.Close() }()

			d.compactStorageVacuumIndexOnlineHook = func(context.Context, bool) error { return nil }
			t.Cleanup(func() { d.compactStorageVacuumIndexOnlineHook = nil })

			var armed atomic.Bool
			var calls atomic.Int32
			d.compactStorageBeforePhase = func(name string) {
				armed.Store(name == "checkpoint-after-index-vacuum")
			}
			t.Cleanup(func() { d.compactStorageBeforePhase = nil })

			unregister := d.RegisterCommandWALRawPublishBarrier(func() error {
				if !armed.Load() {
					return nil
				}
				n := calls.Add(1)
				if tc.failOnce && n > 1 {
					return nil
				}
				return tc.injectErr
			})
			defer unregister()

			stats, err := d.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageExhaustive})
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("CompactStorage: %v", err)
				}
			} else {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("CompactStorage err=%v want %v", err, tc.wantErr)
				}
				if gotAcc := CommitPublicationAccepted(err); gotAcc != tc.wantAcc {
					t.Fatalf("CommitPublicationAccepted(err)=%v want %v (err=%v)", gotAcc, tc.wantAcc, err)
				}
			}
			if got := calls.Load(); got != tc.wantCalls {
				t.Fatalf("checkpoint-after-index-vacuum barrier calls=%d want %d", got, tc.wantCalls)
			}
			foundPhase := false
			for _, phase := range stats.Phases {
				if phase.Name == "checkpoint-after-index-vacuum" {
					foundPhase = true
				}
			}
			if !foundPhase {
				t.Fatalf("missing checkpoint-after-index-vacuum phase in %+v", stats.Phases)
			}
			if tc.wantErr != nil && !strings.Contains(err.Error(), "checkpoint-after-index-vacuum:") {
				t.Fatalf("expected checkpoint-after-index-vacuum phase prefix in err=%v", err)
			}
		})
	}

	t.Run("mixed stale and non-stale command-WAL barriers fail closed without retry", func(t *testing.T) {
		dir := t.TempDir()
		d, _ := openVacuumM0Fixture(t, vacuumM0Options(dir))
		defer func() { _ = d.Close() }()

		d.compactStorageVacuumIndexOnlineHook = func(context.Context, bool) error { return nil }
		t.Cleanup(func() { d.compactStorageVacuumIndexOnlineHook = nil })

		var armed atomic.Bool
		var calls1, calls2 atomic.Int32
		prevCommandWAL := d.commandWAL
		d.compactStorageBeforePhase = func(name string) {
			isTarget := name == "checkpoint-after-index-vacuum"
			armed.Store(isTarget)
			if isTarget {
				d.commandWAL = true
			}
		}
		t.Cleanup(func() {
			d.compactStorageBeforePhase = nil
			d.commandWAL = prevCommandWAL
		})

		unregister1 := d.RegisterCommandWALRawPublishBarrier(func() error {
			if !armed.Load() {
				return nil
			}
			if calls1.Add(1) == 1 {
				return staleErr
			}
			return nil
		})
		defer unregister1()
		unregister2 := d.RegisterCommandWALRawPublishBarrier(func() error {
			if !armed.Load() {
				return nil
			}
			if calls2.Add(1) == 1 {
				return nonStaleErr
			}
			return nil
		})
		defer unregister2()

		stats, err := d.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageExhaustive})
		d.commandWAL = prevCommandWAL
		if !errors.Is(err, errDurableRootCandidateStale) || !errors.Is(err, nonStaleErr) {
			t.Fatalf("CompactStorage err=%v want joined stale and %v", err, nonStaleErr)
		}
		if !strings.Contains(err.Error(), "checkpoint-after-index-vacuum:") {
			t.Fatalf("expected checkpoint-after-index-vacuum phase prefix in err=%v", err)
		}
		if got1, got2 := calls1.Load(), calls2.Load(); got1 != 1 || got2 != 1 {
			t.Fatalf("barrier calls=(%d,%d) want (1,1)", got1, got2)
		}
		foundPhase := false
		for _, phase := range stats.Phases {
			if phase.Name == "checkpoint-after-index-vacuum" {
				foundPhase = true
			}
		}
		if !foundPhase {
			t.Fatalf("missing checkpoint-after-index-vacuum phase in %+v", stats.Phases)
		}
	})
}
