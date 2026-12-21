package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type versionedRegisteredLeafPageLog struct {
	*registeredLeafPageLog
	mu            sync.RWMutex
	rootIDs       []uint64
	systemRootIDs []uint64
	version       uint64
}

func (l *versionedRegisteredLeafPageLog) ProtectedLeafGenerationRootIDPairSnapshot() ([]uint64, []uint64, uint64) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return append([]uint64(nil), l.rootIDs...), append([]uint64(nil), l.systemRootIDs...), l.version
}

func (l *versionedRegisteredLeafPageLog) advanceVersion() {
	l.mu.Lock()
	l.version++
	l.mu.Unlock()
}

func TestVacuumIndexOnlineConvergesUnderDeterministicCutoverChurn(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	dir := t.TempDir()
	opts := vacuumSnapshotTestOptions(dir)
	opts.IndexOuterLeavesInValueLog = true
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	leafLog := &registeredLeafPageLog{db: db, dir: dir}
	if err := leafLog.ensureWriter(); err != nil {
		_ = db.Close()
		t.Fatalf("ensure leaf writer: %v", err)
	}
	db.SetLeafPageLog(leafLog)

	rootID, err := publishVacuumSnapshotCollectionVersion(db, 0, 0, 256)
	if err != nil {
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("publish initial collection: %v", err)
	}

	var hookErr error
	var version int
	db.vacuumBeforeCutoverHook = func(_ int) {
		if hookErr != nil {
			return
		}
		version++
		rootID, hookErr = publishVacuumSnapshotCollectionVersion(db, rootID, version, 0)
	}

	stats, err := db.VacuumIndexOnlineWithStats(context.Background())
	if err != nil {
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}
	if hookErr != nil {
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("cutover mutation: %v", hookErr)
	}
	if !stats.WorkCompleted {
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("expected WorkCompleted=true, stats=%+v", stats)
	}
	if stats.DeferredCutovers != vacuumCutoverMaxDefers {
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("deferred cutovers=%d want %d", stats.DeferredCutovers, vacuumCutoverMaxDefers)
	}
	if stats.FencedFinalCutovers != 1 {
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("fenced final cutovers=%d want 1", stats.FencedFinalCutovers)
	}
	if stats.ConcurrentMutationAborts != 0 {
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("concurrent mutation aborts=%d want 0", stats.ConcurrentMutationAborts)
	}
	verifyVacuumSnapshotCollectionVersion(t, db, 0, version)
	closeVacuumTestLeafPageLog(t, db, leafLog)
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	verifyVacuumSnapshotCollectionVersion(t, reopened, 0, version)
}

func TestVacuumIndexOnlineFencedFinalCutoverAbortsWhenDirtyRootExceedsPageBudget(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	dir := t.TempDir()
	opts := vacuumSnapshotTestOptions(dir)
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	// Publish a multi-page collection root (256 inline entries > 2 pager pages).
	rootID, err := publishVacuumSnapshotCollectionVersion(db, 0, 0, 256)
	if err != nil {
		_ = db.Close()
		t.Fatalf("publish initial collection: %v", err)
	}

	var hookErr error
	var version int
	// Tiny fenced page budget so a large changed root with zero user-tree tail
	// mutations aborts instead of stalling foreground writers under writeMu.
	db.vacuumFencedCutoverMaxPagesOverride = 2
	db.vacuumBeforeCutoverHook = func(_ int) {
		if hookErr != nil {
			return
		}
		version++
		rootID, hookErr = publishVacuumSnapshotCollectionVersion(db, rootID, version, 0)
	}

	stats, err := db.VacuumIndexOnlineWithStats(context.Background())
	if !errors.Is(err, ErrVacuumConcurrentMutation) {
		_ = db.Close()
		t.Fatalf("VacuumIndexOnlineWithStats err=%v want %v", err, ErrVacuumConcurrentMutation)
	}
	if hookErr != nil {
		_ = db.Close()
		t.Fatalf("cutover mutation: %v", hookErr)
	}
	if stats.DeferredCutovers != vacuumCutoverMaxDefers {
		_ = db.Close()
		t.Fatalf("deferred cutovers=%d want %d", stats.DeferredCutovers, vacuumCutoverMaxDefers)
	}
	if stats.ConcurrentMutationAborts != 1 {
		_ = db.Close()
		t.Fatalf("concurrent mutation aborts=%d want 1", stats.ConcurrentMutationAborts)
	}
	for _, name := range []string{indexNewFileName, indexReadyFileName} {
		if _, statErr := os.Stat(filepath.Join(dir, name)); !errors.Is(statErr, os.ErrNotExist) {
			_ = db.Close()
			t.Fatalf("artifact %s remains after budget abort: %v", name, statErr)
		}
	}
	verifyVacuumSnapshotCollectionVersion(t, db, 0, version)
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	verifyVacuumSnapshotCollectionVersion(t, reopened, 0, version)
}

func TestVacuumIndexOnlineConvergesAndShrinksUnderSteadyCollectionWrites(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	dir := t.TempDir()
	opts := vacuumSnapshotTestOptions(dir)
	opts.IndexOuterLeavesInValueLog = true
	opts.DisableBackgroundPrune = true
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	leafLog := &registeredLeafPageLog{db: db, dir: dir}
	if err := leafLog.ensureWriter(); err != nil {
		_ = db.Close()
		t.Fatalf("ensure leaf writer: %v", err)
	}
	db.SetLeafPageLog(leafLog)

	// Create substantial dead freelist space in index.db by churning collection
	// versions so VacuumIndexOnline has real work to do and must shrink index.db.
	var rootID uint64
	version := 0
	rootID, err = publishVacuumSnapshotCollectionVersion(db, 0, version, 1024)
	if err != nil {
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("publish initial collection: %v", err)
	}
	for i := 1; i <= 24; i++ {
		version = i
		rootID, err = publishVacuumSnapshotCollectionVersion(db, rootID, version, 0)
		if err != nil {
			closeVacuumTestLeafPageLog(t, db, leafLog)
			_ = db.Close()
			t.Fatalf("publish churn %d: %v", i, err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("checkpoint before vacuum: %v", err)
	}
	indexPath := filepath.Join(dir, indexFileName)
	beforeInfo, err := os.Stat(indexPath)
	if err != nil {
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("stat index.db before: %v", err)
	}

	var check OrderedRootGroupPreflight
	readCurrentPrimaryRoot := func() (uint64, error) {
		snap := db.AcquireSnapshot()
		if snap == nil {
			return 0, ErrClosed
		}
		defer func() { _ = snap.Close() }()
		check = vacuumGenerationCheck(db, snap.idx)
		encoded, err := snap.GetAtRoot(snap.state.SystemRootPageID, []byte(vacuumSnapshotPrimaryKey))
		if err != nil {
			return 0, err
		}
		rootIDs, err := decodeCollectionRootDescriptorRootIDs([]byte(vacuumSnapshotPrimaryKey), encoded, false)
		if err != nil || len(rootIDs) != 1 {
			return 0, fmt.Errorf("decode primary descriptor roots=%v err=%v", rootIDs, err)
		}
		return rootIDs[0], nil
	}

	// Run a continuous collection-root writer committing every ~5ms throughout
	// VacuumIndexOnline and CompactStorage.
	stopCh := make(chan struct{})
	writerErrCh := make(chan error, 1)
	var latestVersion atomic.Int64
	latestVersion.Store(int64(version))
	var commitsDuringMaintenance atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		curVer := version
		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				curVer++
				var pubErr error
				for retry := 0; retry < 3; retry++ {
					curRoot, readErr := readCurrentPrimaryRoot()
					if readErr != nil {
						pubErr = readErr
						break
					}
					_, pubErr = publishVacuumVersionChecked(db, curRoot, curVer, 0, check)
					if pubErr == nil {
						break
					}
					// An index-generation swap between readCurrentPrimaryRoot
					// and publish invalidates the sampled BaseRoot; re-sample
					// from the new generation's catalog and retry.
				}
				if pubErr != nil {
					writerErrCh <- pubErr
					return
				}
				latestVersion.Store(int64(curVer))
				commitsDuringMaintenance.Add(1)
			}
		}
	}()

	stopWriter := func() {
		select {
		case <-stopCh:
		default:
			close(stopCh)
		}
		wg.Wait()
	}

	// Let the continuous writer land a couple commits before vacuum starts.
	deadline := time.Now().Add(5 * time.Second)
	for commitsDuringMaintenance.Load() < 2 {
		if time.Now().After(deadline) {
			stopWriter()
			closeVacuumTestLeafPageLog(t, db, leafLog)
			_ = db.Close()
			t.Fatalf("continuous writer did not advance")
		}
		time.Sleep(5 * time.Millisecond)
	}

	vacStats, vacErr := db.VacuumIndexOnlineWithStats(context.Background())
	if vacErr != nil {
		stopWriter()
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("VacuumIndexOnlineWithStats failed under steady collection writes: %v", vacErr)
	}
	if !vacStats.WorkCompleted {
		stopWriter()
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("expected VacuumIndexOnline WorkCompleted=true, stats=%+v", vacStats)
	}

	afterInfo, err := os.Stat(indexPath)
	if err != nil {
		stopWriter()
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("stat index.db after: %v", err)
	}
	if afterInfo.Size() >= beforeInfo.Size() {
		stopWriter()
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("expected index.db to shrink under steady collection writes: before=%d after=%d stats=%+v", beforeInfo.Size(), afterInfo.Size(), vacStats)
	}

	// Also verify CompactStorage with AllowStaleAuditSnapshot=true succeeds
	// cleanly under the same continuous collection writer (skipping leaf-pack
	// because registeredLeafPageLog is a minimal test fixture without a
	// sequence reserver).
	if _, err := db.CompactStorage(context.Background(), CompactStorageOptions{
		Mode:                            CompactStorageFull,
		AllowStaleAuditSnapshot:         true,
		LeafPackMinExpectedReclaimBytes: 1 << 40,
	}); err != nil {
		stopWriter()
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("CompactStorage failed under steady collection writes: %v", err)
	}

	stopWriter()
	select {
	case wErr := <-writerErrCh:
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("continuous collection writer failed: %v", wErr)
	default:
	}

	finalVersion := int(latestVersion.Load())
	if commitsDuringMaintenance.Load() < 3 {
		closeVacuumTestLeafPageLog(t, db, leafLog)
		_ = db.Close()
		t.Fatalf("expected concurrent collection commits during maintenance, got %d", commitsDuringMaintenance.Load())
	}
	verifyVacuumSnapshotCollectionVersion(t, db, 0, finalVersion)
	verifySteadyVacuumRows(t, db, finalVersion)
	closeVacuumTestLeafPageLog(t, db, leafLog)
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	verifyVacuumSnapshotCollectionVersion(t, reopened, 0, finalVersion)
	verifySteadyVacuumRows(t, reopened, finalVersion)
}

func TestCompactStorageAuditAllowStaleNoSpuriousStaleOnProtectedBasisDrift(t *testing.T) {
	db, err := Open(Options{Dir: t.TempDir(), DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)
	writeCompactStorageAuditInvalidation(t, db, "drift-allow-stale-seed")
	db.valueLogRefTracker.invalidate()
	beforeTracker := snapshotCandidateTracker(db)

	provider := &compactStorageAuditVersionedLeafLog{
		rootIDs: []uint64{db.State().RootPageID},
		version: 1,
	}
	db.SetLeafPageLog(provider)

	// Advance the versioned protected-root provider on EVERY acquire attempt so
	// protectedBefore != protectedAfter on all 4 attempts.
	var drifts atomic.Int64
	db.compactStorageAuditProtectedBasisHook = func(stage string, _ int) {
		if stage == "acquire-after-first-protected-basis" {
			provider.advanceVersion()
			drifts.Add(1)
		}
	}
	defer func() { db.compactStorageAuditProtectedBasisHook = nil }()

	// 1. Strict mode (AllowStaleAuditSnapshot=false) still fails with ErrCompactStorageAuditStale.
	if _, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{}); !errors.Is(err, ErrCompactStorageAuditStale) {
		t.Fatalf("strict CompactStoragePlan err=%v want ErrCompactStorageAuditStale", err)
	}

	// 2. AllowStaleAuditSnapshot=true succeeds without ErrCompactStorageAuditStale
	//    and must not poison valueLogRefTracker.
	drifts.Store(0)
	plan, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{
		Mode:                    CompactStorageFull,
		AllowStaleAuditSnapshot: true,
	})
	if err != nil {
		t.Fatalf("AllowStaleAuditSnapshot CompactStoragePlan failed: %v", err)
	}
	if drifts.Load() < 4 {
		t.Fatalf("expected drift on all 4 attempts, got %d", drifts.Load())
	}
	if len(plan.Before) == 0 {
		t.Fatalf("expected non-empty plan usage: %+v", plan)
	}
	if got := snapshotCandidateTracker(db); !reflect.DeepEqual(got, beforeTracker) {
		t.Fatalf("drifted allow-stale audit mutated tracker: before=%+v after=%+v", beforeTracker, got)
	}

	// 3. populateCompactStorageAudit with fencedIDsOut != nil and
	//    AllowStaleAuditSnapshot=true must also succeed without
	//    ErrCompactStorageAuditStale and leave fencedIDs empty when not revalidated.
	session := &compactStorageAuditSession{}
	defer session.close()
	var stats CompactStorageStats
	fencedIDs := []uint32{999}
	opts := normalizeCompactStorageOptions(CompactStorageOptions{
		Mode:                                    CompactStorageFull,
		AllowStaleAuditSnapshot:                 true,
		UnsafeValueLogReclaimFencedUnreferenced: true,
	})
	if _, err := db.populateCompactStorageAudit(context.Background(), opts, &stats, true, &fencedIDs, nil, session); err != nil {
		t.Fatalf("populateCompactStorageAudit with AllowStaleAuditSnapshot failed: %v", err)
	}
	if len(fencedIDs) != 0 {
		t.Fatalf("expected empty fencedIDs when audit was not revalidated, got %v", fencedIDs)
	}
	if got := snapshotCandidateTracker(db); !reflect.DeepEqual(got, beforeTracker) {
		t.Fatalf("drifted settle audit mutated tracker: before=%+v after=%+v", beforeTracker, got)
	}
}

func TestCompactStorageAllowStaleConcurrentLeafPageLogDriftNoStaleError(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		IndexOuterLeavesInValueLog: true,
		DisableBackgroundPrune:     true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)

	baseLog := &registeredLeafPageLog{db: db, dir: dir}
	if err := baseLog.ensureWriter(); err != nil {
		t.Fatalf("ensure leaf writer: %v", err)
	}
	provider := &versionedRegisteredLeafPageLog{
		registeredLeafPageLog: baseLog,
		rootIDs:               []uint64{db.State().RootPageID},
		version:               1,
	}
	db.SetLeafPageLog(provider)
	defer closeVacuumTestLeafPageLog(t, db, baseLog)

	stopCh := make(chan struct{})
	writerErrCh := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopCh:
				return
			default:
				provider.advanceVersion()
				time.Sleep(time.Millisecond)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stopCh:
				return
			default:
				if err := db.Set([]byte(fmt.Sprintf("k/%06d", i%128)), []byte(fmt.Sprintf("v/%06d", i))); err != nil {
					writerErrCh <- err
					return
				}
				time.Sleep(3 * time.Millisecond)
			}
		}
	}()

	for i := 0; i < 6; i++ {
		if _, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{
			Mode:                    CompactStorageFull,
			AllowStaleAuditSnapshot: true,
		}); err != nil {
			close(stopCh)
			wg.Wait()
			t.Fatalf("iteration %d CompactStoragePlan failed: %v", i, err)
		}
	}

	close(stopCh)
	wg.Wait()
	select {
	case wErr := <-writerErrCh:
		t.Fatalf("concurrent writer failed: %v", wErr)
	default:
	}
}

func TestCompactStorageAuditAllowStaleDriftExcludesNewRootAfterSnapshot(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		IndexOuterLeavesInValueLog: true,
		DisableBackgroundPrune:     true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)

	baseLog := &registeredLeafPageLog{db: db, dir: dir}
	if err := baseLog.ensureWriter(); err != nil {
		t.Fatalf("ensure leaf writer: %v", err)
	}
	provider := &versionedRegisteredLeafPageLog{
		registeredLeafPageLog: baseLog,
		version:               1,
	}
	db.SetLeafPageLog(provider)
	defer closeVacuumTestLeafPageLog(t, db, baseLog)

	if err := db.Set([]byte("seed/a"), []byte("val-a")); err != nil {
		t.Fatalf("Set seed: %v", err)
	}
	initialRoot := db.State().RootPageID
	provider.mu.Lock()
	provider.rootIDs = []uint64{initialRoot}
	provider.mu.Unlock()

	// On every acquire-after-state hook, advance the provider to a brand new
	// root ID that did not exist in protectedBefore (simulating a concurrent
	// writer publishing a new root and leaf file after AcquireSnapshot).
	var nextSyntheticRoot uint64 = 1 << 40
	db.compactStorageAuditProtectedBasisHook = func(stage string, _ int) {
		if stage == "acquire-after-state" {
			provider.mu.Lock()
			nextSyntheticRoot++
			provider.rootIDs = []uint64{initialRoot, nextSyntheticRoot}
			provider.version++
			provider.mu.Unlock()
		}
	}
	defer func() { db.compactStorageAuditProtectedBasisHook = nil }()

	// If the drifted fallback attempted to walk nextSyntheticRoot (which is not
	// in protectedBefore), maintenanceReachabilityScan would fail with a hard
	// pager out-of-bounds error. Intersecting protectedBefore & protectedAfter
	// excludes nextSyntheticRoot while keeping initialRoot, so the allow-stale
	// audit succeeds cleanly.
	plan, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{
		Mode:                    CompactStorageFull,
		AllowStaleAuditSnapshot: true,
	})
	if err != nil {
		t.Fatalf("AllowStaleAuditSnapshot CompactStoragePlan failed: %v", err)
	}
	if len(plan.Before) == 0 {
		t.Fatalf("expected non-empty plan usage: %+v", plan)
	}
}

// The latest update and insert can both survive a delta applied to the
// wrong page. Check surviving seed rows and all earlier inserts as well.
func verifySteadyVacuumRows(t *testing.T, db *DB, v int) {
	t.Helper()
	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("missing snapshot")
	}
	defer snap.Close()
	key := []byte(vacuumSnapshotPrimaryKey)
	raw, err := snap.GetAtRoot(snap.state.SystemRootPageID, key)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := decodeCollectionRootDescriptorRootIDs(key, raw, false)
	if err != nil || len(ids) != 1 {
		t.Fatalf("primary roots=%v err=%v", ids, err)
	}
	check := func(k string, want []byte) {
		t.Helper()
		got, err := snap.GetEntryAtRoot(ids[0], []byte(k))
		if err != nil || !bytes.Equal(got.Value, want) {
			t.Fatalf("version=%d key=%s value=%q want=%q err=%v", v, k, got.Value, want, err)
		}
	}
	for i := 2; i < 1024; i++ {
		check(fmt.Sprintf("doc/%06d", i), bytes.Repeat([]byte{byte(i), byte(i >> 8)}, 64))
	}
	for i := 1; i < v; i++ {
		check(fmt.Sprintf("doc/inserted-%06d", i), []byte(fmt.Sprintf("inserted-%d", i)))
	}
}

func TestVacuumWriterRejectsPreviousGeneration(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	db, err := Open(vacuumSnapshotTestOptions(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer closeNoErr(t, db)
	root, err := publishVacuumSnapshotCollectionVersion(db, 0, 0, 1024)
	if err != nil {
		t.Fatal(err)
	}
	root, err = publishVacuumSnapshotCollectionVersion(db, root, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	check := vacuumGenerationCheck(db, db.idx.Load())
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	stats, err := db.VacuumIndexOnlineWithStats(context.Background())
	if err != nil || !stats.WorkCompleted {
		t.Fatalf("vacuum=%+v err=%v", stats, err)
	}
	if _, err := publishVacuumVersionChecked(db, root, 2, 0, check); !errors.Is(err, errVacuumGenerationChanged) {
		t.Fatalf("stale publish err=%v", err)
	}
	verifyVacuumSnapshotCollectionVersion(t, db, 0, 1)
	verifySteadyVacuumRows(t, db, 1)
}
