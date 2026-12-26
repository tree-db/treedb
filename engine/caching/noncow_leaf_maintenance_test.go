package caching

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/rootpublication"
)

type nonCOWLeafMaintStubBackend struct {
	*backenddb.DB
	mu            sync.Mutex
	packCalls     int
	gcCalls       int
	debtCalls     int
	countCalls    int
	hasCandCalls  int
	debtGens      int
	debtBytes     int64
	maintActive   bool
	pruneErr      error
	pruneCalls    int
	hasSegCand    bool
	hasRevCand    bool
	packResp      backenddb.LeafGenerationPackRunOnceStats
	packErr       error
	gcResp        backenddb.LeafGenerationGCStats
	gcErr         error
	onGC          func()
	lastPackOpts  backenddb.LeafGenerationPackFromPlanOptions
	lastGCDead    time.Duration
	lastHasGCDead bool
	packCalledSeq atomic.Int32
}

func (b *nonCOWLeafMaintStubBackend) LeafGenerationSealedDebt() (int, int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.debtCalls++
	return b.debtGens, b.debtBytes
}

func (b *nonCOWLeafMaintStubBackend) LeafGenerationSealedCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.countCalls++
	return b.debtGens
}

func (b *nonCOWLeafMaintStubBackend) MaintenanceActive() bool {
	b.mu.Lock()
	active := b.maintActive
	b.mu.Unlock()
	if active {
		return true
	}
	if b.DB != nil {
		return b.DB.MaintenanceActive()
	}
	return false
}

func (b *nonCOWLeafMaintStubBackend) TryLeafGenerationGC(ctx context.Context, opts backenddb.LeafGenerationGCOptions) (backenddb.LeafGenerationGCStats, error) {
	return b.LeafGenerationGC(ctx, opts)
}

func (b *nonCOWLeafMaintStubBackend) TryLeafGenerationPackRunOnce(ctx context.Context, opts backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
	return b.LeafGenerationPackRunOnce(ctx, opts)
}

func (b *nonCOWLeafMaintStubBackend) TryPruneDeletedLeafGenerations() (int, int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pruneCalls++
	return 0, 0, b.pruneErr
}

func (b *nonCOWLeafMaintStubBackend) LeafGenerationHasGCCandidates() (bool, bool, uint64, uint64, uint64, uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.hasCandCalls++
	return b.hasSegCand, b.hasRevCand, 1, 1, 1, 0
}

func (b *nonCOWLeafMaintStubBackend) LeafGenerationPackRunOnce(_ context.Context, opts backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.packCalls++
	b.packCalledSeq.Add(1)
	b.lastPackOpts = opts
	return b.packResp, b.packErr
}

func (b *nonCOWLeafMaintStubBackend) LeafGenerationGC(ctx context.Context, _ backenddb.LeafGenerationGCOptions) (backenddb.LeafGenerationGCStats, error) {
	b.mu.Lock()
	b.gcCalls++
	if dl, ok := ctx.Deadline(); ok {
		b.lastGCDead = time.Until(dl)
		b.lastHasGCDead = true
	} else {
		b.lastHasGCDead = false
	}
	onGC := b.onGC
	resp, err := b.gcResp, b.gcErr
	b.mu.Unlock()
	if onGC != nil {
		onGC()
	}
	return resp, err
}

func openNonCOWLeafMaintTestDB(t *testing.T, disableWAL bool) (*DB, *nonCOWLeafMaintStubBackend) {
	t.Helper()
	t.Setenv(envDisableVlogGenerationLoop, "1")
	t.Setenv(envDisableVlogGenerationCheckpointKick, "1")
	dir := t.TempDir()
	dur := backenddb.DurabilityDurable
	if disableWAL {
		dur = backenddb.DurabilityWALOffRelaxed
	}
	base, err := backenddb.Open(backenddb.Options{
		Dir:                        dir,
		Durability:                 dur,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("backend open: %v", err)
	}
	stub := &nonCOWLeafMaintStubBackend{
		DB:         base,
		hasSegCand: true,
		debtGens:   nonCOWLeafPackDebtGenerations,
		debtBytes:  nonCOWLeafPackDebtBytes,
		packResp: backenddb.LeafGenerationPackRunOnceStats{
			Ran: true,
			Selection: backenddb.LeafGenerationPackSelection{
				GenerationIDs:        []uint64{1, 2},
				ExpectedReclaimBytes: 16 << 20,
			},
			Pack: backenddb.LeafGenerationPackStats{BytesCopied: 4 << 20},
		},
		gcResp: backenddb.LeafGenerationGCStats{
			GenerationsEligible: 2,
			GenerationsDeleted:  2,
			FilesDeleted:        2,
			BytesDeleted:        16 << 20,
		},
	}
	db, err := Open(dir, stub, Options{
		AllowUnsafe:                true,
		DisableWAL:                 disableWAL,
		MemtableMode:               "btree",
		JournalLanes:               1,
		IndexOuterLeavesInValueLog: true,
		ValueLogGenerationPolicy:   uint8(backenddb.ValueLogGenerationHotWarmCold),
	})
	if err != nil {
		_ = base.Close()
		t.Fatalf("caching open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, stub
}

func TestNonCOWLeafMaintenance_DefaultOnForWALOnAndArmsScheduler(t *testing.T) {
	db, stub := openNonCOWLeafMaintTestDB(t, false)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	if err := os.Unsetenv(envDisableVlogGenerationGC); err != nil {
		t.Fatal(err)
	}
	if !db.nonCOWLeafMaintenanceEnabled() || !db.nonCOWLeafPackEnabled() || !db.nonCOWLeafGCEnabled() {
		t.Fatalf("expected non-COW leaf maintenance/pack/gc enabled by default on WAL-on non-COW store")
	}
	db.startVlogGenerationLoop()
	if got := db.vlogGenerationSchedulerState.Load(); got == vlogGenerationSchedulerDisabled {
		t.Fatalf("expected startVlogGenerationLoop to arm scheduler for non-COW store, got disabled")
	}

	forceVlogMaintenanceIdle(db)
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); !ran {
		t.Fatalf("expected periodic non-COW pack+GC tick to run")
	}
	stub.mu.Lock()
	packCalls, gcCalls := stub.packCalls, stub.gcCalls
	maxGens, maxBytes := stub.lastPackOpts.MaxGenerations, stub.lastPackOpts.MaxBytesToCopy
	stub.mu.Unlock()
	if packCalls != 1 || gcCalls != 1 {
		t.Fatalf("packCalls=%d gcCalls=%d, want 1/1", packCalls, gcCalls)
	}
	if maxGens != nonCOWLeafPackDebtGenerationsBatch || maxBytes != nonCOWLeafPackDebtCopyBytes {
		t.Fatalf("unexpected debt pack budget: maxGens=%d maxBytes=%d", maxGens, maxBytes)
	}
}

func TestNonCOWLeafMaintenance_RespectsVacuumPriorityAndEmergencyOverride(t *testing.T) {
	db, stub := openNonCOWLeafMaintTestDB(t, false)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	priority := true
	db.SetIndexVacuumPriorityCheck(func() bool { return priority })

	// Below emergency threshold: packing yields to index_vacuum_priority, while
	// whole-generation GC can still reclaim dead generations.
	stub.mu.Lock()
	stub.debtGens = nonCOWLeafPackDebtGenerations
	stub.debtBytes = 10 << 20
	stub.hasSegCand = false
	stub.mu.Unlock()
	forceVlogMaintenanceIdle(db)
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); ran {
		t.Fatalf("expected non-emergency pack+clean-GC tick to yield under index_vacuum_priority")
	}
	stub.mu.Lock()
	if stub.packCalls != 0 {
		stub.mu.Unlock()
		t.Fatalf("pack ran while yielding to index_vacuum_priority: calls=%d", stub.packCalls)
	}
	debtBefore := stub.debtCalls
	stub.mu.Unlock()

	// Negative emergency probe must be rate-limited within the 3s debt interval.
	_ = db.maybeRunPeriodicVlogGenerationMaintenance(false)
	stub.mu.Lock()
	debtAfter := stub.debtCalls
	stub.mu.Unlock()
	if debtAfter != debtBefore {
		t.Fatalf("negative emergency debt probe was not rate-limited: before=%d after=%d", debtBefore, debtAfter)
	}

	// Emergency sealed-generation count (>= 64) overrides index_vacuum_priority.
	stub.mu.Lock()
	stub.debtGens = nonCOWLeafPackEmergencyDebtGenerations
	stub.debtBytes = 0
	stub.mu.Unlock()
	st := db.ensureNonCOWLeafMaintenanceState()
	st.lastEmergencyNegProbeNS.Store(0)
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); !ran {
		t.Fatalf("expected emergency sealed-gen debt to override index_vacuum_priority")
	}
	stub.mu.Lock()
	packCalls, gcCalls := stub.packCalls, stub.gcCalls
	stub.mu.Unlock()
	if packCalls != 1 || gcCalls != 1 {
		t.Fatalf("after emergency override packCalls=%d gcCalls=%d, want 1/1", packCalls, gcCalls)
	}
}

func TestNonCOWLeafMaintenance_RespectsEnvOptOutsAndStillRunsGCWhenPackDisabled(t *testing.T) {
	db, stub := openNonCOWLeafMaintTestDB(t, false)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	t.Setenv(envEnableLeafGenerationPackMaintenance, "0")
	if err := os.Unsetenv(envDisableVlogGenerationGC); err != nil {
		t.Fatal(err)
	}
	if db.nonCOWLeafPackEnabled() {
		t.Fatalf("TREEDB_ENABLE_LEAF_GENERATION_PACK_MAINTENANCE=0 must disable non-COW packing")
	}
	if !db.nonCOWLeafGCEnabled() {
		t.Fatalf("expected GC to remain enabled when only packing is disabled")
	}
	forceVlogMaintenanceIdle(db)
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); !ran {
		t.Fatalf("expected GC-only non-COW tick to run when packing is disabled")
	}
	stub.mu.Lock()
	packCalls, gcCalls := stub.packCalls, stub.gcCalls
	stub.mu.Unlock()
	if packCalls != 0 || gcCalls != 1 {
		t.Fatalf("packCalls=%d gcCalls=%d, want 0/1", packCalls, gcCalls)
	}

	// Disabling loop disables both pack and GC.
	t.Setenv(envDisableVlogGenerationLoop, "1")
	if db.nonCOWLeafMaintenanceEnabled() {
		t.Fatalf("TREEDB_DISABLE_VLOG_GENERATION_LOOP=1 must disable non-COW leaf maintenance")
	}
}

func TestNonCOWLeafMaintenance_NoCandidatesAndErrorBackoffUseStateNotSkipText(t *testing.T) {
	db, stub := openNonCOWLeafMaintTestDB(t, false)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	stub.mu.Lock()
	stub.packResp = backenddb.LeafGenerationPackRunOnceStats{
		Ran:        false,
		SkipReason: "plan_admission:no_candidates",
	}
	stub.gcResp = backenddb.LeafGenerationGCStats{}
	stub.mu.Unlock()

	forceVlogMaintenanceIdle(db)
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); !ran {
		t.Fatalf("expected initial no-candidate attempt to execute")
	}
	// Overwrite diagnostic skip reason to prove retry policy ignores telemetry text.
	db.observeVlogGenerationLeafPackAdmissionSkip("foreground_iterators")
	st := db.ensureNonCOWLeafMaintenanceState()
	st.lastPackAttemptNS.Store(time.Now().Add(-(nonCOWLeafPackDebtInterval + time.Second)).UnixNano())
	db.noteWrite()
	if ok, _ := db.shouldRunPeriodicNonCOWLeafPack(time.Now(), st); ok {
		t.Fatalf("expected 30s no-candidate backoff to hold across admission skip text overwrite")
	}
	st.lastPackAttemptNS.Store(time.Now().Add(-(nonCOWLeafPackInterval + time.Second)).UnixNano())
	if ok, reason := db.shouldRunPeriodicNonCOWLeafPack(time.Now(), st); ok || reason != "write_burst" {
		t.Fatalf("expected active write_burst gate after noteWrite: ok=%v reason=%q", ok, reason)
	}
	forceVlogMaintenanceIdle(db)
	if ok, _ := db.shouldRunPeriodicNonCOWLeafPack(time.Now(), st); !ok {
		t.Fatalf("expected no-candidate backoff to clear after 30s once idle")
	}
}

func TestNonCOWLeafMaintenance_HealthyMultiGiBDBNotPermanentEmergency(t *testing.T) {
	db, stub := openNonCOWLeafMaintTestDB(t, false)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	// Simulate live host185 traces-db healthy post-#1011 state: 50 files / 7.66 GiB
	// live sealed bytes, 0 reclaimable plan bytes.
	stub.mu.Lock()
	stub.debtGens = 50
	stub.debtBytes = 7843 << 20
	stub.hasSegCand = false
	stub.mu.Unlock()
	db.vlogGenerationLeafPackLastPlanReclaimBytes.Store(0)
	db.SetIndexVacuumPriorityCheck(func() bool { return true })

	st := db.ensureNonCOWLeafMaintenanceState()
	now := time.Now()
	if db.nonCOWLeafEmergencyDebtActive(now, st, false) {
		t.Fatalf("healthy 50-file / 7.66 GiB DB must not be treated as emergency debt")
	}
	if got := db.nonCOWLeafGCTimeoutDuration(st, 50, true); got != nonCOWLeafGCTimeout {
		t.Fatalf("healthy 50-file / 7.66 GiB DB GC timeout=%v want %v", got, nonCOWLeafGCTimeout)
	}
	forceVlogMaintenanceIdle(db)
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); ran {
		t.Fatalf("expected healthy 50-file / 7.66 GiB DB to yield under index_vacuum_priority")
	}
	// Running GC on a healthy 50-file / 7.66 GiB DB must use the normal 15s timeout, not 60s.
	stub.mu.Lock()
	stub.hasSegCand = true
	stub.mu.Unlock()
	db.SetIndexVacuumPriorityCheck(func() bool { return false })
	if ran := db.maybeRunPeriodicNonCOWLeafGC(now, st); !ran {
		t.Fatalf("expected GC to run when idle with candidates")
	}
	stub.mu.Lock()
	gcDeadline, hasDeadline := stub.lastGCDead, stub.lastHasGCDead
	stub.mu.Unlock()
	if !hasDeadline || gcDeadline > nonCOWLeafGCTimeout+time.Second {
		t.Fatalf("healthy 50-file / 7.66 GiB DB GC deadline=%v (has=%v), want <= %v", gcDeadline, hasDeadline, nonCOWLeafGCTimeout)
	}

	// Real emergency via >= 64 sealed gens OR >= 256 MiB actionable reclaim bytes still activates 60s timeout.
	if got := db.nonCOWLeafGCTimeoutDuration(st, nonCOWLeafPackEmergencyDebtGenerations, true); got != nonCOWLeafGCEmergencyTimeout {
		t.Fatalf("64+ sealed-gen DB GC timeout=%v want %v", got, nonCOWLeafGCEmergencyTimeout)
	}
	// Raw rejected plan telemetry above 256 MiB must NOT trigger emergency debt or 60s GC budget.
	db.vlogGenerationLeafPackLastPlanReclaimBytes.Store(nonCOWLeafPackEmergencyDebtBytes)
	st.actionableReclaimBytes.Store(0)
	if db.nonCOWLeafEmergencyDebtActive(now, st, false) {
		t.Fatalf("rejected raw plan telemetry must not activate emergency debt")
	}
	if got := db.nonCOWLeafGCTimeoutDuration(st, 50, true); got != nonCOWLeafGCTimeout {
		t.Fatalf("rejected raw plan telemetry GC timeout=%v want %v", got, nonCOWLeafGCTimeout)
	}
	// A rejected pack plan clears actionableReclaimBytes even when Plan.ExpectedReclaimBytes >= 256 MiB.
	st.actionableReclaimBytes.Store(nonCOWLeafPackEmergencyDebtBytes)
	if !db.nonCOWLeafEmergencyDebtActive(now, st, false) {
		t.Fatalf("expected >= 256 MiB actionable reclaim bytes to activate emergency debt")
	}
	if got := db.nonCOWLeafGCTimeoutDuration(st, 50, true); got != nonCOWLeafGCEmergencyTimeout {
		t.Fatalf("actionable-bytes emergency GC timeout=%v want %v", got, nonCOWLeafGCEmergencyTimeout)
	}
	stub.mu.Lock()
	stub.packResp = backenddb.LeafGenerationPackRunOnceStats{
		Ran:        false,
		SkipReason: "selection:no_candidate_fits_budget",
		Plan:       backenddb.LeafGenerationPlan{ExpectedReclaimBytes: 512 << 20},
	}
	stub.mu.Unlock()
	st.packBackoffUntilNS.Store(0)
	st.lastPackAttemptNS.Store(0)
	st.gcBackoffUntilNS.Store(0)
	st.gcSoftCooldownUntilNS.Store(0)
	st.lastGCAttemptNS.Store(0)
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); !ran {
		t.Fatalf("expected rejected plan pack pass to execute")
	}
	if st.actionableReclaimBytes.Load() != 0 {
		t.Fatalf("expected rejected pack plan to clear actionableReclaimBytes, got %d", st.actionableReclaimBytes.Load())
	}
	// A successful pack subtracts selected reclaim bytes from the plan estimate.
	stub.mu.Lock()
	stub.packResp = backenddb.LeafGenerationPackRunOnceStats{
		Ran:       true,
		Plan:      backenddb.LeafGenerationPlan{ExpectedReclaimBytes: 400 << 20},
		Selection: backenddb.LeafGenerationPackSelection{ExpectedReclaimBytes: 200 << 20},
	}
	stub.mu.Unlock()
	st.packBackoffUntilNS.Store(0)
	st.lastPackAttemptNS.Store(0)
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); !ran {
		t.Fatalf("expected successful pack pass to execute")
	}
	if got, want := st.actionableReclaimBytes.Load(), int64(200<<20); got != want {
		t.Fatalf("remaining actionableReclaimBytes=%d want %d", got, want)
	}
}

func TestNonCOWLeafMaintenance_TimeoutExponentialBackoffAndNoRetryStorm(t *testing.T) {
	db, stub := openNonCOWLeafMaintTestDB(t, false)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	var errMu sync.Mutex
	var notified []error
	db.notifyError = func(err error) {
		errMu.Lock()
		notified = append(notified, err)
		errMu.Unlock()
	}
	stub.mu.Lock()
	stub.debtGens = 50
	stub.debtBytes = 7843 << 20
	stub.packErr = context.DeadlineExceeded
	stub.gcErr = context.DeadlineExceeded
	stub.mu.Unlock()

	forceVlogMaintenanceIdle(db)
	st := db.ensureNonCOWLeafMaintenanceState()

	// Verify exact backoff schedule: 30s -> 60s -> 2m -> 4m -> 5m cap.
	wantBackoffs := []time.Duration{
		30 * time.Second,
		60 * time.Second,
		2 * time.Minute,
		4 * time.Minute,
		5 * time.Minute,
		5 * time.Minute,
	}
	for i, want := range wantBackoffs {
		if got := nonCOWLeafBackoffDuration(uint64(i + 1)); got != want {
			t.Fatalf("backoff(%d)=%v want %v", i+1, got, want)
		}
	}

	// First pack+GC timeout: both pack and GC back off 30s from completion (no immediate retry!).
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); !ran {
		t.Fatalf("expected initial pack+GC attempt to run")
	}
	stub.mu.Lock()
	if stub.packCalls != 1 || stub.gcCalls != 1 {
		stub.mu.Unlock()
		t.Fatalf("after first timeout packCalls=%d gcCalls=%d want 1/1", stub.packCalls, stub.gcCalls)
	}
	stub.mu.Unlock()
	if st.packTimeoutStreak.Load() != 1 || st.gcTimeoutStreak.Load() != 1 {
		t.Fatalf("streaks pack=%d gc=%d want 1/1", st.packTimeoutStreak.Load(), st.gcTimeoutStreak.Load())
	}
	if st.lastPackErrored.Load() {
		t.Fatalf("timeout must not mark lastPackErrored=true")
	}

	// Even 5s later (the live host185 retry-storm interval!), neither pack nor GC may run.
	if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(time.Now().Add(5*time.Second), false); ran {
		t.Fatalf("expected pack and GC to yield during 30s timeout backoff (no 5s retry storm)")
	}
	if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(time.Now().Add(5*time.Second), true); ran {
		t.Fatalf("expected standalone GC tick to yield during 30s timeout backoff")
	}
	stub.mu.Lock()
	if stub.packCalls != 1 || stub.gcCalls != 1 {
		stub.mu.Unlock()
		t.Fatalf("retry storm occurred during backoff: packCalls=%d gcCalls=%d want 1/1", stub.packCalls, stub.gcCalls)
	}
	stub.mu.Unlock()

	// Expire both backoffs -> second timeout escalates both streaks to 2 (60s backoff).
	st.packBackoffUntilNS.Store(time.Now().Add(-time.Second).UnixNano())
	st.lastPackAttemptNS.Store(time.Now().Add(-(nonCOWLeafPackInterval + time.Second)).UnixNano())
	st.gcBackoffUntilNS.Store(time.Now().Add(-time.Second).UnixNano())
	st.lastGCAttemptNS.Store(time.Now().Add(-(nonCOWLeafGCMinInterval + time.Second)).UnixNano())
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); !ran {
		t.Fatalf("expected second attempt after backoff expiry to run")
	}
	if st.packTimeoutStreak.Load() != 2 || st.gcTimeoutStreak.Load() != 2 {
		t.Fatalf("after second timeout streaks pack=%d gc=%d want 2/2", st.packTimeoutStreak.Load(), st.gcTimeoutStreak.Load())
	}
	if rem := time.Until(time.Unix(0, st.gcBackoffUntilNS.Load())); rem < 55*time.Second {
		t.Fatalf("expected ~60s GC backoff on streak=2, got remaining=%v", rem)
	}
	if rem := time.Until(time.Unix(0, st.packBackoffUntilNS.Load())); rem < 55*time.Second {
		t.Fatalf("expected ~60s pack backoff on streak=2, got remaining=%v", rem)
	}

	// Rate-limited notifyError: at most 1 GC timeout log within 1 minute.
	time.Sleep(25 * time.Millisecond)
	errMu.Lock()
	gotNotified := len(notified)
	errMu.Unlock()
	if gotNotified > 1 {
		t.Fatalf("expected rate-limited timeout notifyError (<=1 per minute), got %d", gotNotified)
	}

	// When pack times out while GC ran recently, redundant follow-up GC is skipped.
	st.packBackoffUntilNS.Store(time.Now().Add(-time.Second).UnixNano())
	st.lastPackAttemptNS.Store(time.Now().Add(-(nonCOWLeafPackInterval + time.Second)).UnixNano())
	st.gcBackoffUntilNS.Store(0)
	st.lastGCAttemptNS.Store(time.Now().Add(-5 * time.Second).UnixNano())
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); !ran {
		t.Fatalf("expected pack attempt with recent GC to run")
	}
	stub.mu.Lock()
	if stub.packCalls != 3 || stub.gcCalls != 2 {
		stub.mu.Unlock()
		t.Fatalf("expected redundant follow-up GC skipped after pack timeout: packCalls=%d gcCalls=%d want 3/2", stub.packCalls, stub.gcCalls)
	}
	stub.mu.Unlock()

	// Successful pack + GC resets both streaks and backoff timestamps.
	stub.mu.Lock()
	stub.packErr = nil
	stub.gcErr = nil
	stub.mu.Unlock()
	st.packBackoffUntilNS.Store(0)
	st.lastPackAttemptNS.Store(0)
	st.gcBackoffUntilNS.Store(0)
	st.lastGCAttemptNS.Store(0)
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); !ran {
		t.Fatalf("expected recovery pass to run")
	}
	if st.packTimeoutStreak.Load() != 0 || st.gcTimeoutStreak.Load() != 0 || st.packBackoffUntilNS.Load() != 0 || st.gcBackoffUntilNS.Load() != 0 {
		t.Fatalf("expected successful pass to reset streaks/backoffs: pack=%d/%d gc=%d/%d",
			st.packTimeoutStreak.Load(), st.packBackoffUntilNS.Load(),
			st.gcTimeoutStreak.Load(), st.gcBackoffUntilNS.Load())
	}
}

func TestNonCOWLeafMaintenance_YieldsDuringBackoffWithoutBlockingValueLogMaintenance(t *testing.T) {
	// disableJournal=true allows verifying that when non-COW leaf maintenance is
	// in backoff, maybeRunPeriodicVlogGenerationMaintenance yields immediately
	// without holding vlogGenerationMaintenanceActive so value-log maintenance proceeds.
	db, stub := openNonCOWLeafMaintTestDB(t, true)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	stub.mu.Lock()
	stub.packErr = context.DeadlineExceeded
	stub.gcErr = context.DeadlineExceeded
	stub.mu.Unlock()

	forceVlogMaintenanceIdle(db)
	st := db.ensureNonCOWLeafMaintenanceState()
	now := time.Now()
	st.packBackoffUntilNS.Store(now.Add(2 * time.Minute).UnixNano())
	st.gcBackoffUntilNS.Store(now.Add(2 * time.Minute).UnixNano())

	if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(now, false); ran {
		t.Fatalf("expected non-COW leaf maintenance to yield immediately during backoff")
	}
	if db.vlogGenerationMaintenanceActive.Load() {
		t.Fatalf("vlogGenerationMaintenanceActive must remain free during non-COW backoff")
	}
	if db.maintenanceActive.Load() {
		t.Fatalf("maintenanceActive must remain free during non-COW backoff")
	}
	stub.mu.Lock()
	if stub.packCalls != 0 || stub.gcCalls != 0 {
		stub.mu.Unlock()
		t.Fatalf("backed-off non-COW maintenance invoked backend: pack=%d gc=%d", stub.packCalls, stub.gcCalls)
	}
	stub.mu.Unlock()

	// Ensure value-log maintenance slot is immediately acquirable.
	if !db.vlogGenerationMaintenanceActive.CompareAndSwap(false, true) {
		t.Fatalf("value-log maintenance starved: could not acquire vlogGenerationMaintenanceActive")
	}
	db.vlogGenerationMaintenanceActive.Store(false)

	// Top-level WAL-off scheduler fallback must remain value-log-only during
	// non-COW leaf backoff even when legacy pack env var is explicitly enabled.
	t.Setenv(envEnableLeafGenerationPackMaintenance, "1")
	db.vlogGenerationLastGCUnixNano.Store(0)
	db.vlogGenerationLastGCNoopUnixNano.Store(0)
	db.maybeRunPeriodicVlogGenerationMaintenance(true)
	db.maybeRunPeriodicVlogGenerationMaintenance(false)
	stub.mu.Lock()
	packCalls, gcCalls := stub.packCalls, stub.gcCalls
	stub.mu.Unlock()
	if packCalls != 0 || gcCalls != 0 {
		t.Fatalf("WAL-off fallback bypassed non-COW leaf backoff: packCalls=%d gcCalls=%d want 0/0", packCalls, gcCalls)
	}
}

type nonCOWRefreshErrStubBackend struct {
	*nonCOWLeafMaintStubBackend
	refreshErr error
}

func (b *nonCOWRefreshErrStubBackend) RefreshValueLogSet() error {
	return b.refreshErr
}

func TestNonCOWLeafMaintenance_WrapperFailurePreservesPackCooldownAndTelemetry(t *testing.T) {
	db, baseStub := openNonCOWLeafMaintTestDB(t, false)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	refreshErr := errors.New("refresh boom")
	stub := &nonCOWRefreshErrStubBackend{
		nonCOWLeafMaintStubBackend: baseStub,
		refreshErr:                 refreshErr,
	}
	db.backend = stub
	forceVlogMaintenanceIdle(db)
	st := db.ensureNonCOWLeafMaintenanceState()

	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); !ran {
		t.Fatalf("expected pack attempt hitting wrapper refresh error to execute")
	}
	if !st.lastPackErrored.Load() {
		t.Fatalf("expected wrapper failure to set lastPackErrored=true")
	}
	if got := db.vlogGenerationLeafPackErrors.Load(); got != 1 {
		t.Fatalf("vlogGenerationLeafPackErrors=%d want 1", got)
	}
	if !st.packBackoffActive(time.Now().Add(5 * time.Second)) {
		t.Fatalf("expected wrapper failure to record completion-based pack cooldown")
	}
	if st.packTimeoutStreak.Load() != 1 {
		t.Fatalf("packTimeoutStreak=%d want 1", st.packTimeoutStreak.Load())
	}
	baseStub.mu.Lock()
	if baseStub.packCalls != 0 {
		baseStub.mu.Unlock()
		t.Fatalf("expected pre-callback refresh error not to invoke pack, got %d", baseStub.packCalls)
	}
	baseStub.mu.Unlock()

	// A hard non-timeout follow-up GC error (wrapped by backendMaintenanceError)
	// must NOT be misclassified as a pack error or increment pack error telemetry.
	stub.refreshErr = nil
	baseStub.mu.Lock()
	baseStub.packErr = nil
	baseStub.gcErr = errors.New("gc boom")
	baseStub.mu.Unlock()
	st.packBackoffUntilNS.Store(0)
	st.lastPackAttemptNS.Store(0)
	st.gcBackoffUntilNS.Store(0)
	st.gcSoftCooldownUntilNS.Store(0)
	st.lastGCAttemptNS.Store(0)
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); !ran {
		t.Fatalf("expected pack+GC pass with hard GC error to run")
	}
	if st.lastPackErrored.Load() {
		t.Fatalf("follow-up GC error must not set lastPackErrored=true")
	}
	if got := db.vlogGenerationLeafPackErrors.Load(); got != 1 {
		t.Fatalf("follow-up GC error must not increment vlogGenerationLeafPackErrors: got %d want 1", got)
	}
	if st.gcTimeoutStreak.Load() != 1 || !st.gcBackoffActive(time.Now().Add(5*time.Second)) {
		t.Fatalf("expected GC error to record GC backoff: streak=%d", st.gcTimeoutStreak.Load())
	}

	// Standalone GC pre-callback RefreshValueLogSet failure must also record GC backoff.
	stub.refreshErr = refreshErr
	st.gcTimeoutStreak.Store(0)
	st.gcBackoffUntilNS.Store(0)
	st.gcSoftCooldownUntilNS.Store(0)
	st.lastGCAttemptNS.Store(0)
	if ran := db.maybeRunPeriodicNonCOWLeafGC(time.Now(), st); !ran {
		t.Fatalf("expected standalone GC hitting wrapper refresh error to execute")
	}
	if st.gcTimeoutStreak.Load() != 1 || !st.gcBackoffActive(time.Now().Add(5*time.Second)) {
		t.Fatalf("expected GC wrapper refresh failure to record GC backoff: streak=%d", st.gcTimeoutStreak.Load())
	}
	// Stale-root wrapper refresh failure must apply soft cooldown without escalating streak.
	stub.refreshErr = backenddb.ErrRecoverableRootSetStale
	st.gcTimeoutStreak.Store(0)
	st.gcBackoffUntilNS.Store(0)
	st.gcSoftCooldownUntilNS.Store(0)
	st.lastGCAttemptNS.Store(0)
	if ran := db.maybeRunPeriodicNonCOWLeafGC(time.Now(), st); !ran {
		t.Fatalf("expected standalone GC hitting stale refresh error to execute")
	}
	if st.gcTimeoutStreak.Load() != 0 || st.gcBackoffUntilNS.Load() != 0 || !st.gcCooldownActive(time.Now().Add(5*time.Second)) {
		t.Fatalf("expected soft cooldown for stale GC refresh failure: streak=%d backoff=%d soft=%d",
			st.gcTimeoutStreak.Load(), st.gcBackoffUntilNS.Load(), st.gcSoftCooldownUntilNS.Load())
	}
}

func TestNonCOWLeafMaintenance_RecoverableRootSetStaleIsSoft(t *testing.T) {
	db, stub := openNonCOWLeafMaintTestDB(t, false)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	var notified atomic.Int32
	db.notifyError = func(error) {
		notified.Add(1)
	}
	wrappedStale := fmt.Errorf("backend maintenance callback: %w", backenddb.ErrRecoverableRootSetStale)
	stub.mu.Lock()
	stub.packErr = wrappedStale
	stub.gcErr = wrappedStale
	stub.mu.Unlock()

	forceVlogMaintenanceIdle(db)
	st := db.ensureNonCOWLeafMaintenanceState()

	// Pack hits ErrRecoverableRootSetStale -> soft cooldown, no GC chained onto churning roots, no notifyError.
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); !ran {
		t.Fatalf("expected pack attempt returning ErrRecoverableRootSetStale to execute")
	}
	time.Sleep(25 * time.Millisecond)
	if got := notified.Load(); got != 0 {
		t.Fatalf("expected ErrRecoverableRootSetStale pack to suppress notifyError, got %d", got)
	}
	if st.packTimeoutStreak.Load() != 0 || st.lastPackErrored.Load() {
		t.Fatalf("expected soft pack stale outcome: streak=%d errored=%v", st.packTimeoutStreak.Load(), st.lastPackErrored.Load())
	}
	if !st.packBackoffActive(time.Now().Add(5 * time.Second)) {
		t.Fatalf("expected soft 30s pack cooldown after ErrRecoverableRootSetStale")
	}
	stub.mu.Lock()
	if stub.gcCalls != 0 {
		stub.mu.Unlock()
		t.Fatalf("expected follow-up GC skipped after stale pack root set, got gcCalls=%d", stub.gcCalls)
	}
	stub.mu.Unlock()

	// Standalone GC hits ErrRecoverableRootSetStale -> soft cooldown, no streak escalation, no notifyError.
	if ran := db.maybeRunPeriodicNonCOWLeafGC(time.Now(), st); !ran {
		t.Fatalf("expected standalone GC attempt returning ErrRecoverableRootSetStale to execute")
	}
	time.Sleep(25 * time.Millisecond)
	if got := notified.Load(); got != 0 {
		t.Fatalf("expected ErrRecoverableRootSetStale GC to suppress notifyError, got %d", got)
	}
	if st.gcTimeoutStreak.Load() != 0 || st.gcBackoffUntilNS.Load() != 0 {
		t.Fatalf("expected soft GC stale outcome without timeout streak escalation: streak=%d backoff=%d",
			st.gcTimeoutStreak.Load(), st.gcBackoffUntilNS.Load())
	}
	if st.gcSoftCooldownUntilNS.Load() == 0 {
		t.Fatalf("expected gcSoftCooldownUntilNS set after stale GC outcome")
	}
	if st.lastGCAttemptNS.Load() == 0 {
		t.Fatalf("expected lastGCAttemptNS stamped after stale GC completion")
	}
	if db.maybeRunPeriodicNonCOWLeafGC(time.Now().Add(5*time.Second), st) {
		t.Fatalf("expected 30s GC cooldown after ErrRecoverableRootSetStale")
	}
	// A subsequent successful/no-op pack in debt mode must also honor the soft
	// stale GC cooldown instead of repeating the stale GC scan after 3s.
	stub.mu.Lock()
	stub.packErr = nil
	stub.packResp = backenddb.LeafGenerationPackRunOnceStats{Ran: false, SkipReason: "plan_admission:no_candidates"}
	stub.mu.Unlock()
	st.packBackoffUntilNS.Store(0)
	st.lastPackAttemptNS.Store(0)
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); !ran {
		t.Fatalf("expected no-op pack pass to run while GC is in soft stale cooldown")
	}
	stub.mu.Lock()
	if stub.gcCalls != 1 {
		stub.mu.Unlock()
		t.Fatalf("pack follow-up GC bypassed soft stale cooldown: gcCalls=%d want 1", stub.gcCalls)
	}
	stub.mu.Unlock()
	if !errors.Is(wrappedStale, backenddb.ErrRecoverableRootSetStale) {
		t.Fatalf("sanity check failed")
	}

	// A stale-root error joined with a hard failure must NOT be suppressed.
	mixedErr := errors.Join(wrappedStale, errors.New("disk I/O failure"))
	stub.mu.Lock()
	stub.packErr = mixedErr
	stub.gcErr = mixedErr
	stub.mu.Unlock()
	st.gcTimeoutStreak.Store(0)
	st.gcBackoffUntilNS.Store(0)
	st.gcSoftCooldownUntilNS.Store(0)
	st.lastGCAttemptNS.Store(0)
	if ran := db.maybeRunPeriodicNonCOWLeafGC(time.Now(), st); !ran {
		t.Fatalf("expected GC returning mixed stale+hard error to execute")
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for notified.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := notified.Load(); got != 1 {
		t.Fatalf("expected mixed stale+hard error to notifyError once, got %d", got)
	}
	if st.gcTimeoutStreak.Load() != 1 || !st.gcBackoffActive(time.Now().Add(5*time.Second)) {
		t.Fatalf("expected mixed stale+hard error to record hard GC backoff: streak=%d", st.gcTimeoutStreak.Load())
	}
}

func TestNonCOWLeafMaintenance_PackTimeoutShiftResetsOnGCFailureAndSplitsReconcileErr(t *testing.T) {
	db, stub := openNonCOWLeafMaintTestDB(t, false)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	forceVlogMaintenanceIdle(db)
	st := db.ensureNonCOWLeafMaintenanceState()

	// Case 1: pack + reconcile succeed, follow-up GC fails -> pack timeoutShift,
	// streak, and backoff reset while GC records its own backoff.
	gcErr := errors.New("gc boom")
	stub.mu.Lock()
	stub.packErr = nil
	stub.packResp = backenddb.LeafGenerationPackRunOnceStats{Ran: true}
	stub.gcErr = gcErr
	stub.onGC = nil
	stub.mu.Unlock()
	st.timeoutShift.Store(2)
	st.packTimeoutStreak.Store(2)
	st.packBackoffUntilNS.Store(0)
	st.lastPackAttemptNS.Store(0)
	st.gcTimeoutStreak.Store(0)
	st.gcBackoffUntilNS.Store(0)
	st.lastGCAttemptNS.Store(0)

	attempted, err := db.runNonCOWLeafPackSliceLocked(time.Now(), st)
	if !attempted || !errors.Is(err, gcErr) {
		t.Fatalf("case 1 attempted=%v err=%v want true/gcErr", attempted, err)
	}
	if st.timeoutShift.Load() != 0 || st.packTimeoutStreak.Load() != 0 || st.packBackoffUntilNS.Load() != 0 {
		t.Fatalf("expected pack timeoutShift/streak/backoff reset on pack+reconcile success despite GC failure: shift=%d streak=%d backoff=%d",
			st.timeoutShift.Load(), st.packTimeoutStreak.Load(), st.packBackoffUntilNS.Load())
	}
	if st.lastPackErrored.Load() {
		t.Fatal("follow-up GC error must not mark lastPackErrored=true")
	}
	if st.gcTimeoutStreak.Load() != 1 || !st.gcBackoffActive(time.Now().Add(5*time.Second)) {
		t.Fatalf("expected follow-up GC error recorded independently: streak=%d", st.gcTimeoutStreak.Load())
	}

	// Case 2: simultaneous follow-up GC error + reconcile error -> both errors
	// preserved and each subsystem records its own failure once (no double-count,
	// pack timeoutShift NOT reset).
	reconcileErr := errors.New("reconcile boom")
	stub.mu.Lock()
	stub.packErr = nil
	stub.packResp = backenddb.LeafGenerationPackRunOnceStats{Ran: true}
	stub.gcErr = gcErr
	stub.onGC = func() {
		db.recordRetiredVlogReconcileError(reconcileErr)
	}
	stub.mu.Unlock()
	st.timeoutShift.Store(2)
	st.packTimeoutStreak.Store(0)
	st.packBackoffUntilNS.Store(0)
	st.lastPackAttemptNS.Store(0)
	st.gcTimeoutStreak.Store(0)
	st.gcBackoffUntilNS.Store(0)
	st.lastGCAttemptNS.Store(0)

	attempted, err = db.runNonCOWLeafPackSliceLocked(time.Now(), st)
	if !attempted || !errors.Is(err, gcErr) || !errors.Is(err, reconcileErr) {
		t.Fatalf("case 2 attempted=%v err=%v want both gcErr and reconcileErr", attempted, err)
	}
	if st.timeoutShift.Load() != 2 {
		t.Fatalf("expected timeoutShift preserved on reconcile failure, got %d", st.timeoutShift.Load())
	}
	if !st.lastPackErrored.Load() || st.packTimeoutStreak.Load() != 1 || !st.packBackoffActive(time.Now().Add(5*time.Second)) {
		t.Fatalf("expected reconcile failure to record pack error once: errored=%v streak=%d",
			st.lastPackErrored.Load(), st.packTimeoutStreak.Load())
	}
	if st.gcTimeoutStreak.Load() != 1 || !st.gcBackoffActive(time.Now().Add(5*time.Second)) {
		t.Fatalf("expected GC failure recorded once without double-count from reconcileErr: streak=%d", st.gcTimeoutStreak.Load())
	}
}

func TestNonCOWLeafMaintenance_EmergencyDebtUsesSealedCount(t *testing.T) {
	db, stub := openNonCOWLeafMaintTestDB(t, false)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	st := db.ensureNonCOWLeafMaintenanceState()
	st.actionableReclaimBytes.Store(0)
	st.lastEmergencyNegProbeNS.Store(0)
	stub.mu.Lock()
	stub.debtGens = nonCOWLeafPackEmergencyDebtGenerations
	stub.countCalls = 0
	stub.debtCalls = 0
	stub.mu.Unlock()

	if !db.nonCOWLeafEmergencyDebtActive(time.Now(), st, false) {
		t.Fatal("expected emergency debt active from LeafGenerationSealedCount")
	}
	stub.mu.Lock()
	countCalls, debtCalls := stub.countCalls, stub.debtCalls
	stub.mu.Unlock()
	if countCalls != 1 || debtCalls != 0 {
		t.Fatalf("countCalls=%d debtCalls=%d want 1/0", countCalls, debtCalls)
	}
}

func TestNonCOWLeafMaintenance_BroadcastsDeferredVectorBuildWaiterOnRelease(t *testing.T) {
	runCase := func(t *testing.T, runGC bool) {
		t.Helper()
		db, stub := openNonCOWLeafMaintTestDB(t, false)
		t.Setenv(envDisableVlogGenerationLoop, "0")
		if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
			t.Fatal(err)
		}
		forceVlogMaintenanceIdle(db)
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		hook := func() {
			once.Do(func() { close(entered) })
			<-release
		}
		stub.mu.Lock()
		stub.onGC = hook
		if runGC {
			stub.packErr = nil
			stub.packResp = backenddb.LeafGenerationPackRunOnceStats{SkipReason: "plan_admission:no_candidates"}
		}
		stub.mu.Unlock()

		doneMaint := make(chan struct{})
		go func() {
			defer close(doneMaint)
			db.maybeRunPeriodicNonCOWLeafMaintenance(time.Now(), runGC)
		}()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("maintenance callback did not start")
		}

		beginDone := make(chan bool, 1)
		go func() {
			beginDone <- db.BeginDeferredVectorBuildMaintenance()
		}()
		// Give BeginDeferredVectorBuildMaintenance time to park on checkpointCond.
		time.Sleep(30 * time.Millisecond)
		close(release)

		select {
		case ok := <-beginDone:
			if !ok {
				t.Fatal("BeginDeferredVectorBuildMaintenance returned false")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("BeginDeferredVectorBuildMaintenance hung waiting for scheduler release broadcast")
		}
		<-doneMaint
		db.EndDeferredVectorBuildMaintenance(false)
	}
	t.Run("pack_path", func(t *testing.T) { runCase(t, false) })
	t.Run("gc_path", func(t *testing.T) { runCase(t, true) })
}

func TestNonCOWLeafMaintenance_LegacyPackExcludedOnPeriodicTick(t *testing.T) {
	db, stub := openNonCOWLeafMaintTestDB(t, true)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	t.Setenv(envEnableLeafGenerationPackMaintenance, "1")
	forceVlogMaintenanceIdle(db)

	attempted, ran, err := db.maybeRunLeafGenerationPackMaintenance(false, true, leafGenerationPackMaintenanceAdmission{allowed: true}, vlogGenerationMaintenanceOptions{periodic: true})
	if err != nil || attempted || ran {
		t.Fatalf("legacy packer bypassed non-COW guard on periodic tick: attempted=%v ran=%v err=%v", attempted, ran, err)
	}
	stub.mu.Lock()
	calls := stub.packCalls
	stub.mu.Unlock()
	if calls != 0 {
		t.Fatalf("legacy packer invoked backend on eligible non-COW store: packCalls=%d", calls)
	}
}

func TestNonCOWLeafMaintenance_SteadyPhaseArmingAllowsNonGCRewriteOnly(t *testing.T) {
	db, stub := openNonCOWLeafMaintTestDB(t, false)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	forceVlogMaintenanceIdle(db)
	st := db.ensureNonCOWLeafMaintenanceState()
	// Make non-COW leaf maintenance yield so we test the fallthrough gate cleanly.
	now := time.Now()
	st.packBackoffUntilNS.Store(now.Add(2 * time.Minute).UnixNano())
	st.gcBackoffUntilNS.Store(now.Add(2 * time.Minute).UnixNano())

	if db.vlogGenerationWALOnSteadyArmed.Load() {
		t.Fatal("expected vlogGenerationWALOnSteadyArmed=false on default leaf-only arming")
	}
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); ran {
		t.Fatal("expected WAL-on non-COW store not to fall through before explicit steady arming")
	}

	// Simulate an explicit transition back to steady phase (from Restore -> Steady).
	db.SetMaintenancePhase(MaintenancePhaseRestore)
	db.SetMaintenancePhase(MaintenancePhaseSteady)
	if !db.vlogGenerationWALOnSteadyArmed.Load() {
		t.Fatal("expected explicit steady transition to set vlogGenerationWALOnSteadyArmed=true")
	}
	// Non-GC tick may now proceed to ordinary value-log maintenance, while runGC=true stays blocked.
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(true); ran {
		t.Fatal("expected WAL-on periodic GC tick to remain blocked after explicit steady arming")
	}
	if ran := db.maybeRunPeriodicVlogGenerationMaintenance(false); !ran {
		t.Fatal("expected non-GC tick to fall through to ordinary rewrite maintenance after explicit steady arming")
	}
	stub.mu.Lock()
	packCalls, gcCalls := stub.packCalls, stub.gcCalls
	stub.mu.Unlock()
	if packCalls != 0 || gcCalls != 0 {
		t.Fatalf("fallthrough bypassed non-COW leaf backoff: packCalls=%d gcCalls=%d", packCalls, gcCalls)
	}
}

func TestNonCOWLeafMaintenance_CopyBudgetRecoversAfterSelectionSkip(t *testing.T) {
	db, stub := openNonCOWLeafMaintTestDB(t, false)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	forceVlogMaintenanceIdle(db)
	st := db.ensureNonCOWLeafMaintenanceState()

	// Debt-mode timeout shrinks timeoutShift and records timeoutShiftUpdatedNS.
	st.timeoutShift.Store(nonCOWLeafPackMaxTimeoutShift - 1)
	stub.mu.Lock()
	stub.packErr = context.DeadlineExceeded
	stub.gcErr = nil
	stub.mu.Unlock()
	if attempted, _ := db.runNonCOWLeafPackSliceLocked(time.Now(), st); !attempted {
		t.Fatal("expected timeout slice to run")
	}
	if got := st.timeoutShift.Load(); got != nonCOWLeafPackMaxTimeoutShift {
		t.Fatalf("timeoutShift=%d want %d after timeout", got, nonCOWLeafPackMaxTimeoutShift)
	}
	if st.timeoutShiftUpdatedNS.Load() == 0 {
		t.Fatal("expected timeoutShiftUpdatedNS stamped on timeout shrink")
	}

	// Selection skip within cooldown keeps the reduced cap.
	stub.mu.Lock()
	stub.packErr = nil
	stub.packResp = backenddb.LeafGenerationPackRunOnceStats{Ran: false, SkipReason: "selection:no candidate fits max bytes"}
	stub.mu.Unlock()
	st.packBackoffUntilNS.Store(0)
	st.lastPackAttemptNS.Store(0)
	st.gcSoftCooldownUntilNS.Store(time.Now().Add(time.Minute).UnixNano())
	if attempted, _ := db.runNonCOWLeafPackSliceLocked(time.Now(), st); !attempted {
		t.Fatal("expected selection-skip slice to run")
	}
	if got := st.timeoutShift.Load(); got != nonCOWLeafPackMaxTimeoutShift {
		t.Fatalf("expected timeoutShift unchanged during recovery cooldown, got %d", got)
	}

	// After recovery cooldown expires, selection skip steps timeoutShift down and enables fast retry.
	st.timeoutShiftUpdatedNS.Store(time.Now().Add(-(nonCOWLeafBackoffMax + time.Second)).UnixNano())
	st.lastPackAttemptNS.Store(0)
	if attempted, _ := db.runNonCOWLeafPackSliceLocked(time.Now(), st); !attempted {
		t.Fatal("expected post-cooldown selection-skip slice to run")
	}
	if got := st.timeoutShift.Load(); got != nonCOWLeafPackMaxTimeoutShift-1 {
		t.Fatalf("expected timeoutShift stepped down to %d after cooldown, got %d", nonCOWLeafPackMaxTimeoutShift-1, got)
	}
	if !st.lastPackFastRetry.Load() {
		t.Fatal("expected lastPackFastRetry=true to probe recovered budget promptly")
	}

	// A fresh timeout shrinks timeoutShift right back up.
	stub.mu.Lock()
	stub.packErr = context.DeadlineExceeded
	stub.mu.Unlock()
	st.lastPackAttemptNS.Store(0)
	if attempted, _ := db.runNonCOWLeafPackSliceLocked(time.Now(), st); !attempted {
		t.Fatal("expected fresh-timeout slice to run")
	}
	if got := st.timeoutShift.Load(); got != nonCOWLeafPackMaxTimeoutShift {
		t.Fatalf("expected timeoutShift shrunk back to %d on fresh timeout, got %d", nonCOWLeafPackMaxTimeoutShift, got)
	}
}

func TestNonCOWLeafMaintenance_ProcessGateBoundsConcurrency(t *testing.T) {
	db, stub := openNonCOWLeafMaintTestDB(t, false)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	forceVlogMaintenanceIdle(db)
	st := db.ensureNonCOWLeafMaintenanceState()

	// Hold the process-wide gate simulating another repository's active pass.
	if !tryAcquireNonCOWLeafMaintenanceGate() {
		t.Fatal("expected process gate initially available")
	}
	gateHeld := true
	defer func() {
		if gateHeld {
			releaseNonCOWLeafMaintenanceGate()
		}
	}()

	now := time.Now()
	if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(now, false); ran {
		t.Fatal("expected pack path to yield when process gate is busy")
	}
	if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(now, true); ran {
		t.Fatal("expected GC path to yield when process gate is busy")
	}
	if db.vlogGenerationMaintenanceActive.Load() {
		t.Fatal("vlogGenerationMaintenanceActive must be released when yielding to process gate")
	}
	if st.lastPackAttemptNS.Load() != 0 || st.lastGCAttemptNS.Load() != 0 {
		t.Fatalf("gate skip must not stamp attempt cooldowns: pack=%d gc=%d", st.lastPackAttemptNS.Load(), st.lastGCAttemptNS.Load())
	}
	stub.mu.Lock()
	packCalls, gcCalls := stub.packCalls, stub.gcCalls
	stub.mu.Unlock()
	if packCalls != 0 || gcCalls != 0 {
		t.Fatalf("backend invoked while process gate was busy: pack=%d gc=%d", packCalls, gcCalls)
	}

	// Once released, the very next tick proceeds immediately (no starvation/cooldown).
	releaseNonCOWLeafMaintenanceGate()
	gateHeld = false
	if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(now, false); !ran {
		t.Fatal("expected pack+GC pass to proceed immediately after process gate release")
	}
	stub.mu.Lock()
	packCalls, gcCalls = stub.packCalls, stub.gcCalls
	stub.mu.Unlock()
	if packCalls != 1 || gcCalls != 1 {
		t.Fatalf("after gate release pack=%d gc=%d want 1/1", packCalls, gcCalls)
	}
}

type leafGCStaleRootCandidateBackend struct {
	*leafGCPeriodicBackend
}

func (b *leafGCStaleRootCandidateBackend) LeafGenerationHasGCCandidates() (bool, bool, uint64, uint64, uint64, uint64) {
	return true, false, 1, 2, 3, 0
}

func TestVlogGenerationGCMaintenance_SuppressesStaleRecoverableRoot(t *testing.T) {
	staleErr := errors.Join(backenddb.ErrRecoverableRootSetStale, rootpublication.ErrInvalidCandidate)
	db, baseBackend := openLeafGCPeriodicTestDB(t, backenddb.LeafGenerationGCStats{}, staleErr)
	backend := &leafGCStaleRootCandidateBackend{leafGCPeriodicBackend: baseBackend}
	db.backend = backend
	var notified atomic.Int32
	db.notifyError = func(error) {
		notified.Add(1)
	}
	db.vlogGenerationLeafGCLastCleanValid.Store(true)

	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		automatic:      true,
		skipCheckpoint: true,
	})
	if _, calls := backend.recordedLeafGC(); calls != 1 {
		t.Fatalf("leaf GC calls=%d want 1", calls)
	}
	if got := notified.Load(); got != 0 {
		t.Fatalf("expected stale recoverable-root error suppressed on standard cached store, got notifyError=%d", got)
	}
	if got := db.vlogGenerationSchedulerState.Load(); got != vlogGenerationSchedulerIdle {
		t.Fatalf("scheduler state=%d want idle (%d)", got, vlogGenerationSchedulerIdle)
	}
	if db.vlogGenerationLeafGCLastCleanValid.Load() {
		t.Fatal("expected clean-scan memo invalidated after stale recoverable-root error")
	}

	// Mixed stale + hard failure must still be surfaced.
	mixedErr := errors.Join(staleErr, errors.New("disk I/O failure"))
	backend.mu.Lock()
	backend.leafGCErr = mixedErr
	backend.mu.Unlock()
	db.vlogGenerationLastGCUnixNano.Store(0)
	db.vlogGenerationLastGCNoopUnixNano.Store(0)
	forceVlogMaintenanceIdle(db)
	var lastErr atomic.Value
	db.notifyError = func(err error) {
		notified.Add(1)
		lastErr.Store(err)
	}

	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		automatic:      true,
		skipCheckpoint: true,
	})
	if got := notified.Load(); got != 1 {
		t.Fatalf("expected mixed stale+hard error to notifyError once, got %d", got)
	}
	if err, _ := lastErr.Load().(error); err == nil || !errors.Is(err, backenddb.ErrRecoverableRootSetStale) {
		t.Fatalf("expected notified mixed error wrapping ErrRecoverableRootSetStale, got %v", err)
	}
	if got := db.vlogGenerationSchedulerState.Load(); got != vlogGenerationSchedulerError {
		t.Fatalf("scheduler state=%d want error (%d)", got, vlogGenerationSchedulerError)
	}
}

func TestNonCOWLeafGC_SkipsCleanlyWhileBackendMaintenanceLockHeld(t *testing.T) {
	db, stub := openNonCOWLeafMaintTestDB(t, false)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	forceVlogMaintenanceIdle(db)
	st := db.ensureNonCOWLeafMaintenanceState()

	var notified atomic.Int32
	db.notifyError = func(error) {
		notified.Add(1)
	}

	assertSkippedCleanly := func(label string, now time.Time) {
		t.Helper()
		start := time.Now()
		if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(now, true); ran {
			t.Fatalf("%s: expected GC tick to skip while backend maintenance active", label)
		}
		if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(now, false); ran {
			t.Fatalf("%s: expected pack tick to skip while backend maintenance active", label)
		}
		if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
			t.Fatalf("%s: expected immediate skip without waiting on maintenance lock, took %s", label, elapsed)
		}
		if db.vlogGenerationMaintenanceActive.Load() {
			t.Fatalf("%s: vlogGenerationMaintenanceActive must remain false on busy skip", label)
		}
		if st.gcTimeoutStreak.Load() != 0 || st.packTimeoutStreak.Load() != 0 {
			t.Fatalf("%s: unexpected timeout streak escalation: gc=%d pack=%d", label, st.gcTimeoutStreak.Load(), st.packTimeoutStreak.Load())
		}
		if st.lastGCAttemptNS.Load() != 0 || st.lastPackAttemptNS.Load() != 0 {
			t.Fatalf("%s: busy skip must not stamp attempt cooldowns: gc=%d pack=%d", label, st.lastGCAttemptNS.Load(), st.lastPackAttemptNS.Load())
		}
		if notified.Load() != 0 {
			t.Fatalf("%s: busy skip must not notifyError, got %d", label, notified.Load())
		}
		stub.mu.Lock()
		gcCalls, packCalls := stub.gcCalls, stub.packCalls
		stub.mu.Unlock()
		if gcCalls != 0 || packCalls != 0 {
			t.Fatalf("%s: backend invoked while busy: gc=%d pack=%d", label, gcCalls, packCalls)
		}
	}

	now := time.Now()

	// Case 1: backend reports MaintenanceActive()==true (e.g. CompactStorage / VacuumIndexOnline holding maintenanceMu).
	stub.mu.Lock()
	stub.maintActive = true
	stub.mu.Unlock()
	assertSkippedCleanly("backend.MaintenanceActive", now)
	stub.mu.Lock()
	stub.maintActive = false
	stub.mu.Unlock()

	// Case 2: kv.DB.runCachedBackendMaintenance marked non-COW backend maintenance active.
	endMaint := db.BeginNonCOWBackendMaintenance()
	assertSkippedCleanly("BeginNonCOWBackendMaintenance", now)
	endMaint()
	endMaint() // idempotent release

	// Once released, the very next GC tick proceeds immediately and reclaims.
	if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(now, true); !ran {
		t.Fatal("expected GC tick to run immediately after backend maintenance release")
	}
	stub.mu.Lock()
	gcCalls := stub.gcCalls
	stub.mu.Unlock()
	if gcCalls != 1 {
		t.Fatalf("after release gcCalls=%d want 1", gcCalls)
	}
	if st.gcTimeoutStreak.Load() != 0 || notified.Load() != 0 {
		t.Fatalf("unexpected error/streak after clean GC run: streak=%d notified=%d", st.gcTimeoutStreak.Load(), notified.Load())
	}

	// Case 3: late ErrMaintenanceBusy from TryLeafGenerationGC / TryLeafGenerationPackRunOnce
	// must bypass reconciliation, cooldown stamping, attempt counters, and backoff.
	st.lastGCAttemptNS.Store(0)
	st.lastPackAttemptNS.Store(0)
	prevGCRuns := db.vlogGenerationLeafGCRuns.Load()
	prevGCErrors := db.vlogGenerationLeafGCErrors.Load()
	prevPackAttempts := db.vlogGenerationLeafPackAttempts.Load()
	prevPackAdmitted := db.vlogGenerationLeafPackAdmitted.Load()
	stub.mu.Lock()
	stub.gcErr = backenddb.ErrMaintenanceBusy
	stub.packErr = backenddb.ErrMaintenanceBusy
	stub.mu.Unlock()
	if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(now, true); ran {
		t.Fatal("expected GC tick returning ErrMaintenanceBusy to return false")
	}
	if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(now, false); ran {
		t.Fatal("expected pack tick returning ErrMaintenanceBusy to return false")
	}
	if st.gcTimeoutStreak.Load() != 0 || st.packTimeoutStreak.Load() != 0 || notified.Load() != 0 {
		t.Fatalf("ErrMaintenanceBusy escalated state: gcStreak=%d packStreak=%d notified=%d",
			st.gcTimeoutStreak.Load(), st.packTimeoutStreak.Load(), notified.Load())
	}
	if st.lastGCAttemptNS.Load() != 0 || st.lastPackAttemptNS.Load() != 0 {
		t.Fatalf("ErrMaintenanceBusy stamped cooldowns: gc=%d pack=%d", st.lastGCAttemptNS.Load(), st.lastPackAttemptNS.Load())
	}
	if db.vlogGenerationLeafGCRuns.Load() != prevGCRuns || db.vlogGenerationLeafGCErrors.Load() != prevGCErrors {
		t.Fatalf("ErrMaintenanceBusy mutated GC run/error counters")
	}
	if db.vlogGenerationLeafPackAttempts.Load() != prevPackAttempts || db.vlogGenerationLeafPackAdmitted.Load() != prevPackAdmitted {
		t.Fatalf("ErrMaintenanceBusy inflated pack attempt/admission counters")
	}

	// Case 4: TryPruneDeletedLeafGenerations returning ErrMaintenanceBusy must be ignored cleanly.
	stub.mu.Lock()
	stub.gcErr = nil
	stub.packErr = nil
	stub.pruneErr = backenddb.ErrMaintenanceBusy
	stub.pruneCalls = 0
	stub.mu.Unlock()
	if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(now, true); !ran {
		t.Fatal("expected GC pass with busy non-blocking prune to complete cleanly")
	}
	stub.mu.Lock()
	pruneCalls := stub.pruneCalls
	stub.mu.Unlock()
	if pruneCalls != 1 {
		t.Fatalf("expected TryPruneDeletedLeafGenerations called once, got %d", pruneCalls)
	}
	if st.gcTimeoutStreak.Load() != 0 || notified.Load() != 0 {
		t.Fatalf("busy prune escalated state: streak=%d notified=%d", st.gcTimeoutStreak.Load(), notified.Load())
	}
}

func TestNonCOWLeafMaintenance_PartialSliceContinuesWithoutBackoff(t *testing.T) {
	db, stub := openNonCOWLeafMaintTestDB(t, false)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envDisableVlogGenerationGC); err != nil {
		t.Fatal(err)
	}
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	var notified atomic.Int32
	db.notifyError = func(error) { notified.Add(1) }
	st := db.ensureNonCOWLeafMaintenanceState()
	now := time.Now()
	forceVlogMaintenanceIdle(db)

	// Case 1: ErrLeafGenerationScanIncomplete with PartialProgress=true must
	// clear timeout streak/backoff/errors and allow prompt follow-up without
	// waiting nonCOWLeafGCMinInterval (30s).
	stub.mu.Lock()
	stub.gcResp = backenddb.LeafGenerationGCStats{PartialProgress: true}
	stub.gcErr = fmt.Errorf("slice yielded: %w", backenddb.ErrLeafGenerationScanIncomplete)
	stub.gcCalls = 0
	stub.mu.Unlock()
	prevGCErrors := db.vlogGenerationLeafGCErrors.Load()
	if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(now, true); !ran {
		t.Fatal("expected partial GC slice to run")
	}
	if st.gcTimeoutStreak.Load() != 0 || st.gcBackoffUntilNS.Load() != 0 || st.gcSoftCooldownUntilNS.Load() != 0 {
		t.Fatalf("partial slice escalated backoff: streak=%d backoff=%d soft=%d",
			st.gcTimeoutStreak.Load(), st.gcBackoffUntilNS.Load(), st.gcSoftCooldownUntilNS.Load())
	}
	if !st.gcResumePending.Load() {
		t.Fatal("expected gcResumePending=true after partial forward progress")
	}
	if notified.Load() != 0 || db.vlogGenerationLeafGCErrors.Load() != prevGCErrors {
		t.Fatalf("partial slice incremented error counters: notified=%d gcErrors=%d->%d",
			notified.Load(), prevGCErrors, db.vlogGenerationLeafGCErrors.Load())
	}

	// Same timestamp `now`: follow-up slice must NOT be blocked by the 30s min interval.
	stub.mu.Lock()
	stub.gcResp = backenddb.LeafGenerationGCStats{GenerationsDeleted: 1, FilesDeleted: 1}
	stub.gcErr = nil
	stub.mu.Unlock()
	if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(now, true); !ran {
		t.Fatal("expected prompt follow-up GC slice to bypass 30s min interval")
	}
	stub.mu.Lock()
	calls := stub.gcCalls
	stub.mu.Unlock()
	if calls != 2 {
		t.Fatalf("gcCalls=%d want 2 after prompt follow-up", calls)
	}
	if st.gcResumePending.Load() {
		t.Fatal("expected gcResumePending cleared after completed GC slice")
	}
	// Now that the scan completed, the normal 30s min interval applies again.
	if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(now, true); ran {
		t.Fatal("expected completed GC slice to restore 30s min interval")
	}

	// Case 2: ErrLeafGenerationScanIncomplete with PartialProgress=false must
	// escalate backoff so a stuck budget cannot spin hot.
	stub.mu.Lock()
	stub.gcResp = backenddb.LeafGenerationGCStats{PartialProgress: false}
	stub.gcErr = backenddb.ErrLeafGenerationScanIncomplete
	stub.mu.Unlock()
	later := now.Add(nonCOWLeafGCMinInterval + time.Second)
	if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(later, true); !ran {
		t.Fatal("expected stuck incomplete GC slice attempt to run")
	}
	if st.gcTimeoutStreak.Load() == 0 || st.gcBackoffUntilNS.Load() == 0 || st.gcResumePending.Load() {
		t.Fatalf("expected backoff on zero-progress incomplete GC: streak=%d backoff=%d pending=%v",
			st.gcTimeoutStreak.Load(), st.gcBackoffUntilNS.Load(), st.gcResumePending.Load())
	}

	// Case 3a: Pack returning ErrLeafGenerationScanIncomplete with PartialProgress=true
	// must NOT escalate packTimeoutStreak or packBackoffUntilNS.
	st.gcTimeoutStreak.Store(0)
	st.gcBackoffUntilNS.Store(0)
	st.lastGCAttemptNS.Store(later.UnixNano())
	stub.mu.Lock()
	stub.gcErr = nil
	stub.gcResp = backenddb.LeafGenerationGCStats{}
	stub.packResp = backenddb.LeafGenerationPackRunOnceStats{PartialProgress: true}
	stub.packErr = fmt.Errorf("plan slice yielded: %w", backenddb.ErrLeafGenerationScanIncomplete)
	stub.mu.Unlock()
	if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(later, false); !ran {
		t.Fatal("expected partial pack slice to run")
	}
	if st.packTimeoutStreak.Load() != 0 || st.packBackoffUntilNS.Load() != 0 {
		t.Fatalf("partial incomplete pack escalated backoff: streak=%d backoff=%d",
			st.packTimeoutStreak.Load(), st.packBackoffUntilNS.Load())
	}
	if !st.lastPackFastRetry.Load() || st.lastPackErrored.Load() {
		t.Fatalf("expected partial incomplete pack to mark fastRetry=true errored=false, got fastRetry=%v errored=%v",
			st.lastPackFastRetry.Load(), st.lastPackErrored.Load())
	}

	// Case 3b: Pack returning ErrLeafGenerationScanIncomplete with PartialProgress=false
	// MUST escalate pack backoff so a stuck budget cannot retry every 3s forever.
	evenLater := later.Add(nonCOWLeafPackInterval + time.Second)
	stub.mu.Lock()
	stub.packResp = backenddb.LeafGenerationPackRunOnceStats{PartialProgress: false}
	stub.packErr = backenddb.ErrLeafGenerationScanIncomplete
	stub.mu.Unlock()
	if ran := db.maybeRunPeriodicNonCOWLeafMaintenance(evenLater, false); !ran {
		t.Fatal("expected zero-progress incomplete pack slice attempt to run")
	}
	if st.packTimeoutStreak.Load() == 0 || st.packBackoffUntilNS.Load() == 0 {
		t.Fatalf("expected backoff on zero-progress incomplete pack: streak=%d backoff=%d",
			st.packTimeoutStreak.Load(), st.packBackoffUntilNS.Load())
	}
	if st.lastPackFastRetry.Load() {
		t.Fatal("zero-progress incomplete pack must not set lastPackFastRetry=true")
	}
}

func TestNonCOWLeafMaintenance_ByteGuardRejectedCountsAsSkipWithSoftCooldownAndGCFallthrough(t *testing.T) {
	db, stub := openNonCOWLeafMaintTestDB(t, false)
	t.Setenv(envDisableVlogGenerationLoop, "0")
	if err := os.Unsetenv(envEnableLeafGenerationPackMaintenance); err != nil {
		t.Fatal(err)
	}
	forceVlogMaintenanceIdle(db)
	st := db.ensureNonCOWLeafMaintenanceState()
	st.actionableReclaimBytes.Store(64 << 20)

	stub.mu.Lock()
	stub.packErr = nil
	stub.packResp = backenddb.LeafGenerationPackRunOnceStats{
		Ran: true,
		Plan: backenddb.LeafGenerationPlan{
			Admission:            "eligible",
			ExpectedReclaimBytes: 32 << 20,
		},
		Selection: backenddb.LeafGenerationPackSelection{
			GenerationIDs:        []uint64{2},
			ExpectedReclaimBytes: 16 << 20,
		},
		Pack: backenddb.LeafGenerationPackStats{
			ByteGuardRejected: true,
		},
	}
	stub.gcErr = nil
	stub.gcResp = backenddb.LeafGenerationGCStats{
		GenerationsEligible: 1,
		GenerationsDeleted:  1,
		FilesDeleted:        1,
		BytesDeleted:        4096,
	}
	stub.mu.Unlock()

	runsBefore := db.vlogGenerationLeafPackRuns.Load()
	skipsBefore := db.vlogGenerationLeafPackSkips.Load()
	now := time.Now()
	attempted, sliceErr := db.runNonCOWLeafPackSliceLocked(now, st)
	if !attempted || sliceErr != nil {
		t.Fatalf("expected attempted=true err=nil on ByteGuardRejected, got attempted=%v err=%v", attempted, sliceErr)
	}
	if got := db.vlogGenerationLeafPackRuns.Load(); got != runsBefore {
		t.Fatalf("vlogGenerationLeafPackRuns incremented on ByteGuardRejected: got %d want %d", got, runsBefore)
	}
	if got := db.vlogGenerationLeafPackSkips.Load(); got != skipsBefore+1 {
		t.Fatalf("vlogGenerationLeafPackSkips=%d want %d", got, skipsBefore+1)
	}
	if got := atomicValueString(&db.vlogGenerationLeafPackLastSkipReason); got != "byte_guard_rejected" {
		t.Fatalf("lastSkipReason=%q want %q", got, "byte_guard_rejected")
	}
	if got := st.actionableReclaimBytes.Load(); got != 0 {
		t.Fatalf("actionableReclaimBytes=%d want 0 after ByteGuardRejected", got)
	}
	if got := st.packBackoffUntilNS.Load(); got <= now.UnixNano() {
		t.Fatalf("expected soft pack backoff armed (> %d), got %d", now.UnixNano(), got)
	}
	stub.mu.Lock()
	gcCalls := stub.gcCalls
	stub.mu.Unlock()
	if gcCalls != 1 {
		t.Fatalf("expected follow-up LeafGenerationGC fallthrough after ByteGuardRejected, gcCalls=%d", gcCalls)
	}
}
