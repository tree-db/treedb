package kv

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

func settleGoroutineCount(targetMax int, maxWait time.Duration) int {
	deadline := time.Now().Add(maxWait)
	best := runtime.NumGoroutine()
	for {
		runtime.GC()
		runtime.Gosched()
		n := runtime.NumGoroutine()
		if n < best {
			best = n
		}
		if targetMax > 0 && n <= targetMax {
			return n
		}
		if time.Now().After(deadline) {
			return n
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func dumpAllGoroutineStacks() string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return string(buf[:n])
		}
		buf = make([]byte, len(buf)*2)
	}
}

// countOwnedHashSortedIndexerGoroutines counts active HashSortedIndexer worker
// goroutines belonging to owned or ref-counted shared indexers, excluding the
// intentional process-lifetime fallback sharedHashSortedIndexer() whose stack
// runs through (*HashSortedIndexer).sharedLoop (see engine/caching/leak_test.go).
func countOwnedHashSortedIndexerGoroutines(stacks string) int {
	count := 0
	for _, block := range strings.Split(stacks, "\n\n") {
		if strings.Contains(block, "(*HashSortedIndexer).loop") && !strings.Contains(block, "(*HashSortedIndexer).sharedLoop") {
			count++
		}
	}
	return count
}

func parseUint64Stat(t *testing.T, stats map[string]string, key string) uint64 {
	t.Helper()
	raw := stats[key]
	if raw == "" {
		return 0
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("parse stat %q=%q: %v", key, raw, err)
	}
	return v
}

func TestMultiDBFleetOpen_BoundedGoroutinesAndZeroIdleTickers(t *testing.T) {
	const fleetSize = 40

	// Settle baseline goroutines before opening the 40-DB fleet.
	_ = settleGoroutineCount(0, 100*time.Millisecond)
	baseline := runtime.NumGoroutine()

	type fleetHandle struct {
		dir     string
		cleanup func() error
		stats   func() map[string]string
		backend interface {
			Stats() map[string]string
			Set(key, value []byte) error
			Get(key []byte) ([]byte, error)
			VacuumIndexOnline(ctx context.Context) error
		}
	}

	rootDir := t.TempDir()
	fleet := make([]fleetHandle, 0, fleetSize)
	closeAll := func() {
		for i := len(fleet) - 1; i >= 0; i-- {
			if fleet[i].cleanup != nil {
				if err := fleet[i].cleanup(); err != nil {
					t.Errorf("close fleet db %d: %v", i, err)
				}
				fleet[i].cleanup = nil
			}
		}
	}
	defer closeAll()

	for i := 0; i < fleetSize; i++ {
		dir := filepath.Join(rootDir, fmt.Sprintf("db-%02d", i))
		backend, cleanup, statsFn, err := OpenBackendWithCachedLeafLogStats(Options{
			Dir:                              dir,
			ChunkSize:                        256 << 10,
			KeepRecent:                       1,
			PruneInterval:                    25 * time.Millisecond,
			BackgroundCheckpointInterval:     40 * time.Millisecond,
			BackgroundCheckpointIdleDuration: 40 * time.Millisecond,
			// Use a long storage compaction interval so initial staggered post-open
			// maintenance audits do not fire inside the 150ms idle observation window.
			BackgroundStorageCompactionInterval: 10 * time.Minute,
		})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLogStats(%d): %v", i, err)
		}
		fleet = append(fleet, fleetHandle{
			dir:     dir,
			cleanup: cleanup,
			stats:   statsFn,
			backend: backend,
		})
	}

	afterOpen := runtime.NumGoroutine()
	openDelta := afterOpen - baseline
	stacksAtOpen := dumpAllGoroutineStacks()
	t.Logf("40-DB fleet goroutines: baseline=%d after_open=%d delta=%d (ownedHashSortedIndexer=%d ApplyWorkerPool=%d growLoop=%d prune=%d ghost=%d autoCkpt=%d memSampler=%d)",
		baseline,
		afterOpen,
		openDelta,
		countOwnedHashSortedIndexerGoroutines(stacksAtOpen),
		strings.Count(stacksAtOpen, "(*ApplyWorkerPool).worker"),
		strings.Count(stacksAtOpen, "(*Pager).growLoop"),
		strings.Count(stacksAtOpen, "(*pruneWorker).Start"),
		strings.Count(stacksAtOpen, "(*indexGhostManager).loop"),
		strings.Count(stacksAtOpen, "autoCheckpointLoop"),
		strings.Count(stacksAtOpen, "startProcessMemorySampler"),
	)

	if openDelta >= 120 {
		t.Fatalf("40-DB OpenBackendWithCachedLeafLog goroutine delta=%d (baseline=%d after_open=%d), want < 120\nstacks:\n%s",
			openDelta, baseline, afterOpen, stacksAtOpen)
	}
	if got := countOwnedHashSortedIndexerGoroutines(stacksAtOpen); got != 0 {
		t.Fatalf("expected 0 owned HashSortedIndexer goroutines for BackendOnly fleet, got %d", got)
	}
	if got := strings.Count(stacksAtOpen, "startProcessMemorySampler"); got != 0 {
		t.Fatalf("expected 0 per-DB startProcessMemorySampler goroutines, got %d", got)
	}
	if got := strings.Count(stacksAtOpen, "(*Pager).growLoop"); got != 0 {
		t.Fatalf("expected 0 eager pager.growLoop goroutines before pre-grow demand, got %d", got)
	}

	// Capture initial counters across all 40 idle DBs and verify 0 idle spins
	// over several PruneInterval (25ms) and AutoCheckpoint (40ms) windows.
	initialPruneRuns := make([]uint64, fleetSize)
	initialAutoCkpt := make([]uint64, fleetSize)
	for i := range fleet {
		bStats := fleet[i].backend.Stats()
		cStats := fleet[i].stats()
		initialPruneRuns[i] = parseUint64Stat(t, bStats, "treedb.prune.runs")
		initialAutoCkpt[i] = parseUint64Stat(t, cStats, "treedb.cache.auto_checkpoint.count")
	}

	time.Sleep(160 * time.Millisecond)

	var idlePruneSpins, idleAutoCkptSpins uint64
	for i := range fleet {
		bStats := fleet[i].backend.Stats()
		cStats := fleet[i].stats()
		idlePruneSpins += parseUint64Stat(t, bStats, "treedb.prune.runs") - initialPruneRuns[i]
		idleAutoCkptSpins += parseUint64Stat(t, cStats, "treedb.cache.auto_checkpoint.count") - initialAutoCkpt[i]
	}
	if idlePruneSpins != 0 {
		t.Fatalf("expected 0 idle pruneWorker runs across 40 clean DBs, got %d", idlePruneSpins)
	}
	if idleAutoCkptSpins != 0 {
		t.Fatalf("expected 0 idle auto-checkpoint runs across 40 clean DBs, got %d", idleAutoCkptSpins)
	}
	// Verify global poolPressureSampler still populates process memory stats on subscribed DBs.
	if cStats := fleet[0].stats(); parseUint64Stat(t, cStats, "treedb.process.memory.peak_heap_inuse_bytes") == 0 {
		t.Fatalf("expected shared poolPressureSampler subscriber to populate treedb.process.memory.peak_heap_inuse_bytes, stats=%q", cStats["treedb.process.memory.peak_heap_inuse_bytes"])
	}

	// Verify writes + page retirement + online index vacuum wake immediately on a fleet DB.
	target := fleet[0].backend
	payloadA := bytes.Repeat([]byte("a"), 256)
	payloadB := bytes.Repeat([]byte("b"), 256)
	for k := 0; k < 128; k++ {
		key := []byte(fmt.Sprintf("fleet-key-%04d", k))
		if err := target.Set(key, payloadA); err != nil {
			t.Fatalf("target.Set initial %d: %v", k, err)
		}
	}
	for round := 0; round < 3; round++ {
		for k := 0; k < 128; k++ {
			key := []byte(fmt.Sprintf("fleet-key-%04d", k))
			if err := target.Set(key, payloadB); err != nil {
				t.Fatalf("target.Set overwrite round=%d key=%d: %v", round, k, err)
			}
		}
	}
	gotVal, err := target.Get([]byte("fleet-key-0042"))
	if err != nil || !bytes.Equal(gotVal, payloadB) {
		t.Fatalf("target.Get after overwrites=%q err=%v", gotVal, err)
	}

	if runtime.GOOS != "windows" {
		vacCtx, vacCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer vacCancel()
		if err := target.VacuumIndexOnline(vacCtx); err != nil {
			t.Fatalf("VacuumIndexOnline: %v", err)
		}
		gotVal, err = target.Get([]byte("fleet-key-0042"))
		if err != nil || !bytes.Equal(gotVal, payloadB) {
			t.Fatalf("target.Get after VacuumIndexOnline=%q err=%v", gotVal, err)
		}
	}

	// Verify auto-checkpoint wakes immediately when a cached DB transitions from 0 WAL bytes to dirty.
	ckptDB, err := Open(Options{
		Dir:                                 filepath.Join(rootDir, "cached-autockpt"),
		ChunkSize:                           256 << 10,
		FlushThreshold:                      16 << 20,
		BackgroundCheckpointInterval:        40 * time.Millisecond,
		BackgroundCheckpointIdleDuration:    40 * time.Millisecond,
		BackgroundStorageCompactionInterval: -1,
		BackgroundIndexVacuumInterval:       -1,
	})
	if err != nil {
		t.Fatalf("Open cached-autockpt: %v", err)
	}
	ckptClosed := false
	defer func() {
		if !ckptClosed {
			_ = ckptDB.Close()
		}
	}()

	time.Sleep(120 * time.Millisecond)
	if got := parseUint64Stat(t, ckptDB.Stats(), "treedb.cache.auto_checkpoint.count"); got != 0 {
		t.Fatalf("expected 0 auto-checkpoints before writes, got %d", got)
	}
	// Write > 1 MiB into cached WAL so idle/interval auto-checkpoint wakes and trims WAL.
	bigVal := bytes.Repeat([]byte("w"), 32<<10)
	for i := 0; i < 48; i++ {
		if err := ckptDB.Set([]byte(fmt.Sprintf("ckpt-k-%03d", i)), bigVal); err != nil {
			t.Fatalf("ckptDB.Set(%d): %v", i, err)
		}
	}
	ckptDeadline := time.Now().Add(5 * time.Second)
	var ckptCount uint64
	for time.Now().Before(ckptDeadline) {
		ckptCount = parseUint64Stat(t, ckptDB.Stats(), "treedb.cache.auto_checkpoint.count")
		if ckptCount >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if ckptCount == 0 {
		t.Fatalf("timed out waiting for autoCheckpointLoop to wake on dirty WAL")
	}
	ckptClosed = true
	if err := ckptDB.Close(); err != nil {
		t.Fatalf("ckptDB.Close: %v", err)
	}

	// Close all 40 fleet DBs and verify goroutines return to baseline (all shared
	// ref-counted worker pools and samplers tear down at refcount 0).
	closeAll()
	afterClose := settleGoroutineCount(baseline+2, 3*time.Second)
	t.Logf("40-DB fleet after close: baseline=%d after_close=%d delta=%d", baseline, afterClose, afterClose-baseline)
	if afterClose > baseline+4 {
		t.Fatalf("goroutines did not return to baseline after closing all 40 DBs: baseline=%d after_close=%d\nstacks:\n%s",
			baseline, afterClose, dumpAllGoroutineStacks())
	}
}

func TestMultiDBFleetOpen_SharedHashSortedAndApplyPoolsTearDownOnRefcountZero(t *testing.T) {
	const dbCount = 12

	_ = settleGoroutineCount(0, 100*time.Millisecond)
	baseline := runtime.NumGoroutine()

	rootDir := t.TempDir()
	dbs := make([]*DB, 0, dbCount)
	closeAll := func() {
		for i := len(dbs) - 1; i >= 0; i-- {
			if dbs[i] != nil {
				if err := dbs[i].Close(); err != nil {
					t.Errorf("close hash_sorted db %d: %v", i, err)
				}
				dbs[i] = nil
			}
		}
	}
	defer closeAll()

	for i := 0; i < dbCount; i++ {
		d, err := Open(Options{
			Dir:                                 filepath.Join(rootDir, fmt.Sprintf("hs-%02d", i)),
			MemtableMode:                        "hash_sorted",
			MemtableShards:                      4,
			FlushThreshold:                      1 << 20,
			BackgroundStorageCompactionInterval: -1,
			BackgroundIndexVacuumInterval:       -1,
			BackgroundCheckpointInterval:        -1,
			BackgroundCheckpointIdleDuration:    -1,
		})
		if err != nil {
			t.Fatalf("Open hash_sorted(%d): %v", i, err)
		}
		dbs = append(dbs, d)
	}

	// Exercise writes and Checkpoint across several DBs to trigger shared indexer + parallel apply pool.
	val := bytes.Repeat([]byte("h"), 128)
	for i := 0; i < 3; i++ {
		b := dbs[i].NewBatch()
		for k := 0; k < 256; k++ {
			if err := b.Set([]byte(fmt.Sprintf("hs-key-%02d-%04d", i, k)), val); err != nil {
				t.Fatalf("b.Set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("b.Write: %v", err)
		}
		_ = b.Close()
		if err := dbs[i].Checkpoint(); err != nil {
			t.Fatalf("Checkpoint(%d): %v", i, err)
		}
	}

	stacksOpen := dumpAllGoroutineStacks()
	indexerGoroutines := countOwnedHashSortedIndexerGoroutines(stacksOpen)
	applyGoroutines := strings.Count(stacksOpen, "(*ApplyWorkerPool).worker")
	t.Logf("12 hash_sorted DBs active: ownedHashSortedIndexer.loop=%d ApplyWorkerPool.worker=%d", indexerGoroutines, applyGoroutines)
	if indexerGoroutines == 0 || indexerGoroutines > 8 {
		t.Fatalf("expected shared HashSortedIndexer workers in [1,8] across 12 DBs, got %d", indexerGoroutines)
	}
	if applyGoroutines > runtime.GOMAXPROCS(0) {
		t.Fatalf("expected shared ApplyWorkerPool workers <= GOMAXPROCS(%d), got %d", runtime.GOMAXPROCS(0), applyGoroutines)
	}

	closeAll()
	afterClose := settleGoroutineCount(baseline+2, 3*time.Second)
	stacksClosed := dumpAllGoroutineStacks()
	if got := countOwnedHashSortedIndexerGoroutines(stacksClosed); got != 0 {
		t.Fatalf("expected 0 owned HashSortedIndexer.loop goroutines after refcount=0 teardown, got %d", got)
	}
	if got := strings.Count(stacksClosed, "(*ApplyWorkerPool).worker"); got != 0 {
		t.Fatalf("expected 0 ApplyWorkerPool.worker goroutines after refcount=0 teardown, got %d", got)
	}
	if afterClose > baseline+4 {
		t.Fatalf("goroutines did not return to baseline after closing 12 hash_sorted DBs: baseline=%d after_close=%d", baseline, afterClose)
	}
}
