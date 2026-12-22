package caching

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
)

type nonCOWLeafMaintStubBackend struct {
	*backenddb.DB
	mu            sync.Mutex
	packCalls     int
	gcCalls       int
	debtCalls     int
	hasCandCalls  int
	debtGens      int
	debtBytes     int64
	hasSegCand    bool
	hasRevCand    bool
	packResp      backenddb.LeafGenerationPackRunOnceStats
	packErr       error
	gcResp        backenddb.LeafGenerationGCStats
	gcErr         error
	lastPackOpts  backenddb.LeafGenerationPackFromPlanOptions
	packCalledSeq atomic.Int32
}

func (b *nonCOWLeafMaintStubBackend) LeafGenerationSealedDebt() (int, int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.debtCalls++
	return b.debtGens, b.debtBytes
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

func (b *nonCOWLeafMaintStubBackend) LeafGenerationGC(_ context.Context, _ backenddb.LeafGenerationGCOptions) (backenddb.LeafGenerationGCStats, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.gcCalls++
	return b.gcResp, b.gcErr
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
