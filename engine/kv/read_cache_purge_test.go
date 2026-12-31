package kv_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	treedb "treedb.dev"
	"treedb.dev/engine/caching"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/valuelog"
)

const (
	purgeStatOuterLeafBackingBytes      = "treedb.process.read_path.outer_leaf.cache.backing_bytes"
	purgeStatVlogGroupedRetainedBytes   = "treedb.vlog.grouped_frame_cache.retained_bytes"
	purgeStatCachedGroupedRetainedBytes = "treedb.cache.vlog_grouped_frame_cache.retained_bytes"
)

func purgeTestOptions(dir string) treedb.Options {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
	opts.IndexOuterLeavesInValueLog = true
	opts.LeafPageReadCacheEntries = 256
	opts.FlushThreshold = 64 << 20
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.ValueLog.PointerThreshold = 256
	opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
	opts.ValueLog.BlockCodec = treedb.ValueLogBlockSnappy
	opts.ValueLog.GroupedFrameCacheEntries = 64
	opts.ValueLog.GroupedFrameCacheMaxBytes = 16 << 20
	return opts
}

func purgeTestKey(i int) []byte {
	return []byte(fmt.Sprintf("purge/key/%06d", i))
}

func purgeTestValue(i int) []byte {
	prefix := fmt.Sprintf("val-%06d:", i)
	body := bytes.Repeat([]byte("compressible-grouped-frame-payload-"), 64) // >2 KiB
	out := make([]byte, len(prefix)+len(body))
	copy(out, prefix)
	copy(out[len(prefix):], body)
	return out
}

func purgeReadCacheMustStatUint64(t *testing.T, stats map[string]string, key string) uint64 {
	t.Helper()
	raw, ok := stats[key]
	if !ok {
		t.Fatalf("missing stat key %q", key)
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("parse stat %q=%q: %v", key, raw, err)
	}
	return v
}

func TestPurgeReadCaches_ReclaimsLeafAndGroupedFrameBytes(t *testing.T) {
	// Nil receiver checks across public types.
	var nilKV *treedb.DB
	if nilKV.HasRetainedReadCaches() {
		t.Fatal("nil *treedb.DB reported retained read caches")
	}
	nilKV.PurgeReadCaches()

	var nilBackend *backenddb.DB
	if nilBackend.HasRetainedReadCaches() {
		t.Fatal("nil *db.DB reported retained read caches")
	}
	nilBackend.PurgeReadCaches()
	nilBackend.SetReadCacheHooks(nil, nil)

	var nilCaching *caching.DB
	if nilCaching.HasRetainedReadCaches() {
		t.Fatal("nil *caching.DB reported retained read caches")
	}
	nilCaching.PurgeReadCaches()

	var nilVlogMgr *valuelog.Manager
	if nilVlogMgr.HasRetainedReadCaches() {
		t.Fatal("nil *valuelog.Manager reported retained read caches")
	}
	nilVlogMgr.ClearGroupedFrameCache()

	dir := t.TempDir()
	opts := purgeTestOptions(dir)
	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = d.Close()
		}
	}()

	const checkpointedKeys = 240
	const memtableKeys = 32
	const totalKeys = checkpointedKeys + memtableKeys

	// Write checkpointed keys so outer leaves live in leaf_vlog and values in value_vlog.
	b := d.NewBatch()
	for i := 0; i < checkpointedKeys; i++ {
		if err := b.Set(purgeTestKey(i), purgeTestValue(i)); err != nil {
			_ = b.Close()
			t.Fatalf("Batch.Set(%d): %v", i, err)
		}
	}
	if err := b.Write(); err != nil {
		_ = b.Close()
		t.Fatalf("Batch.Write(checkpointed): %v", err)
	}
	_ = b.Close()

	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Write uncheckpointed keys so their ValuePtrs reside in the live memtable
	// and read through cached.valueLogReader.
	b2 := d.NewBatch()
	for i := checkpointedKeys; i < totalKeys; i++ {
		if err := b2.Set(purgeTestKey(i), purgeTestValue(i)); err != nil {
			_ = b2.Close()
			t.Fatalf("Batch.Set(%d): %v", i, err)
		}
	}
	if err := b2.Write(); err != nil {
		_ = b2.Close()
		t.Fatalf("Batch.Write(memtable): %v", err)
	}
	_ = b2.Close()

	// Warm caches with two read passes so 2-hit read-miss probation admits outer leaves.
	warmAll := func() {
		t.Helper()
		for pass := 0; pass < 2; pass++ {
			for i := 0; i < totalKeys; i++ {
				got, err := d.Get(purgeTestKey(i))
				if err != nil {
					t.Fatalf("Get(%d) pass %d: %v", i, pass, err)
				}
				if want := purgeTestValue(i); !bytes.Equal(got, want) {
					t.Fatalf("Get(%d) pass %d value mismatch (got len=%d want len=%d)", i, pass, len(got), len(want))
				}
			}
		}
	}
	warmAll()

	if !d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == true after warming reads")
	}
	before := d.Stats()
	for _, key := range []string{
		purgeStatOuterLeafBackingBytes,
		purgeStatVlogGroupedRetainedBytes,
		purgeStatCachedGroupedRetainedBytes,
	} {
		if v := purgeReadCacheMustStatUint64(t, before, key); v == 0 {
			t.Fatalf("expected %s > 0 after warming reads, got 0", key)
		}
	}

	// Purge and verify all three stat keys drop to "0".
	d.PurgeReadCaches()
	if d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == false immediately after PurgeReadCaches()")
	}
	after := d.Stats()
	for _, key := range []string{
		purgeStatOuterLeafBackingBytes,
		purgeStatVlogGroupedRetainedBytes,
		purgeStatCachedGroupedRetainedBytes,
	} {
		if got := after[key]; got != "0" {
			t.Fatalf("expected %s == \"0\" after PurgeReadCaches(), got %q", key, got)
		}
	}

	// Second PurgeReadCaches() must be an idempotent O(1) 0-alloc no-op.
	if allocs := testing.AllocsPerRun(50, func() {
		if d.HasRetainedReadCaches() {
			t.Fatal("expected HasRetainedReadCaches() == false when empty")
		}
		d.PurgeReadCaches()
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/op on empty *treedb.DB HasRetainedReadCaches/PurgeReadCaches, got %v", allocs)
	}

	// Verify cached-only valueLogReader retention is also detected and purged via SetReadCacheHooks:
	// reading only memtable-resident keys leaves backend outer-leaf cache at 0 while warming cached.valueLogReader.
	for i := checkpointedKeys; i < totalKeys; i++ {
		got, err := d.Get(purgeTestKey(i))
		if err != nil {
			t.Fatalf("Get(memtable %d): %v", i, err)
		}
		if !bytes.Equal(got, purgeTestValue(i)) {
			t.Fatalf("Get(memtable %d) value mismatch", i)
		}
	}
	if !d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == true when cached valueLogReader holds grouped frames")
	}
	cachedOnlyStats := d.Stats()
	if got := cachedOnlyStats[purgeStatOuterLeafBackingBytes]; got != "0" {
		t.Fatalf("expected %s == \"0\" on memtable-only reads, got %q", purgeStatOuterLeafBackingBytes, got)
	}
	if v := purgeReadCacheMustStatUint64(t, cachedOnlyStats, purgeStatCachedGroupedRetainedBytes); v == 0 {
		t.Fatalf("expected %s > 0 on memtable-only reads, got 0", purgeStatCachedGroupedRetainedBytes)
	}
	d.PurgeReadCaches()
	if d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == false after purging cached-only grouped frames")
	}
	if got := d.Stats()[purgeStatCachedGroupedRetainedBytes]; got != "0" {
		t.Fatalf("expected %s == \"0\" after purging cached-only grouped frames, got %q", purgeStatCachedGroupedRetainedBytes, got)
	}

	// Re-warm all keys and assert exact data parity + cache repopulation.
	warmAll()
	if !d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == true after re-warming reads")
	}
	rewarmed := d.Stats()
	for _, key := range []string{
		purgeStatOuterLeafBackingBytes,
		purgeStatVlogGroupedRetainedBytes,
		purgeStatCachedGroupedRetainedBytes,
	} {
		if v := purgeReadCacheMustStatUint64(t, rewarmed, key); v == 0 {
			t.Fatalf("expected %s > 0 after re-warming reads, got 0", key)
		}
	}

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true
	if d.HasRetainedReadCaches() {
		t.Fatal("closed *treedb.DB reported HasRetainedReadCaches() == true")
	}
	d.PurgeReadCaches()

	// Reopen ReadOnly and verify ReadOnly DBs report and purge retained read caches
	// while preserving full durability across close/reopen.
	roOpts := purgeTestOptions(dir)
	roOpts.ReadOnly = true
	roDB, err := treedb.Open(roOpts)
	if err != nil {
		t.Fatalf("treedb.Open(ReadOnly): %v", err)
	}
	roClosed := false
	defer func() {
		if !roClosed {
			_ = roDB.Close()
		}
	}()

	warmRO := func() {
		t.Helper()
		for pass := 0; pass < 2; pass++ {
			for i := 0; i < totalKeys; i++ {
				got, err := roDB.Get(purgeTestKey(i))
				if err != nil {
					t.Fatalf("ReadOnly Get(%d) pass %d: %v", i, pass, err)
				}
				if want := purgeTestValue(i); !bytes.Equal(got, want) {
					t.Fatalf("ReadOnly Get(%d) pass %d value mismatch", i, pass)
				}
			}
		}
	}
	warmRO()

	if !roDB.HasRetainedReadCaches() {
		t.Fatal("expected ReadOnly DB HasRetainedReadCaches() == true after reads")
	}
	roBefore := roDB.Stats()
	for _, key := range []string{
		purgeStatOuterLeafBackingBytes,
		purgeStatVlogGroupedRetainedBytes,
	} {
		if v := purgeReadCacheMustStatUint64(t, roBefore, key); v == 0 {
			t.Fatalf("ReadOnly expected %s > 0 after reads, got 0", key)
		}
	}

	roDB.PurgeReadCaches()
	if roDB.HasRetainedReadCaches() {
		t.Fatal("expected ReadOnly DB HasRetainedReadCaches() == false after PurgeReadCaches()")
	}
	roAfter := roDB.Stats()
	for _, key := range []string{
		purgeStatOuterLeafBackingBytes,
		purgeStatVlogGroupedRetainedBytes,
	} {
		if got := roAfter[key]; got != "0" {
			t.Fatalf("ReadOnly expected %s == \"0\" after PurgeReadCaches(), got %q", key, got)
		}
	}
	roDB.PurgeReadCaches()
	if roDB.HasRetainedReadCaches() {
		t.Fatal("expected ReadOnly DB HasRetainedReadCaches() == false after idempotent PurgeReadCaches()")
	}

	warmRO()
	if !roDB.HasRetainedReadCaches() {
		t.Fatal("expected ReadOnly DB HasRetainedReadCaches() == true after re-warming reads")
	}
	if err := roDB.Close(); err != nil {
		t.Fatalf("ReadOnly Close: %v", err)
	}
	roClosed = true
	if roDB.HasRetainedReadCaches() {
		t.Fatal("closed ReadOnly DB reported HasRetainedReadCaches() == true")
	}
	roDB.PurgeReadCaches()
}

func TestPurgeReadCaches_OpenBackendWithCachedLeafLog(t *testing.T) {
	dir := t.TempDir()
	opts := purgeTestOptions(dir)
	const numKeys = 240

	// Seed checkpointed outer-leaf and value-log grouped frames via treedb.Open,
	// then reopen via OpenBackendWithCachedLeafLogStats so both backend and
	// attached cached-layer read caches are exercised directly through *db.DB.
	seedDB, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("seed treedb.Open: %v", err)
	}
	b := seedDB.NewBatch()
	for i := 0; i < numKeys; i++ {
		if err := b.Set(purgeTestKey(i), purgeTestValue(i)); err != nil {
			_ = b.Close()
			_ = seedDB.Close()
			t.Fatalf("Batch.Set(%d): %v", i, err)
		}
	}
	if err := b.Write(); err != nil {
		_ = b.Close()
		_ = seedDB.Close()
		t.Fatalf("Batch.Write: %v", err)
	}
	_ = b.Close()
	if err := seedDB.Checkpoint(); err != nil {
		_ = seedDB.Close()
		t.Fatalf("seedDB.Checkpoint: %v", err)
	}
	if err := seedDB.Close(); err != nil {
		t.Fatalf("seedDB.Close: %v", err)
	}

	backend, cleanup, statsFn, err := treedb.OpenBackendWithCachedLeafLogStats(purgeTestOptions(dir))
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLogStats: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = cleanup()
		}
	}()

	warmBackend := func() {
		t.Helper()
		for pass := 0; pass < 2; pass++ {
			for i := 0; i < numKeys; i++ {
				got, err := backend.Get(purgeTestKey(i))
				if err != nil {
					t.Fatalf("backend.Get(%d) pass %d: %v", i, pass, err)
				}
				if !bytes.Equal(got, purgeTestValue(i)) {
					t.Fatalf("backend.Get(%d) pass %d value mismatch", i, pass)
				}
			}
		}
	}
	warmBackend()

	if !backend.HasRetainedReadCaches() {
		t.Fatal("expected backend.HasRetainedReadCaches() == true after warming reads")
	}
	before := statsFn()
	for _, key := range []string{
		purgeStatOuterLeafBackingBytes,
		purgeStatVlogGroupedRetainedBytes,
		purgeStatCachedGroupedRetainedBytes,
	} {
		if v := purgeReadCacheMustStatUint64(t, before, key); v == 0 {
			t.Fatalf("expected %s > 0 on OpenBackendWithCachedLeafLogStats, got 0", key)
		}
	}

	backend.PurgeReadCaches()
	if backend.HasRetainedReadCaches() {
		t.Fatal("expected backend.HasRetainedReadCaches() == false after PurgeReadCaches()")
	}
	after := statsFn()
	for _, key := range []string{
		purgeStatOuterLeafBackingBytes,
		purgeStatVlogGroupedRetainedBytes,
		purgeStatCachedGroupedRetainedBytes,
	} {
		if got := after[key]; got != "0" {
			t.Fatalf("expected %s == \"0\" after backend.PurgeReadCaches(), got %q", key, got)
		}
	}

	if allocs := testing.AllocsPerRun(50, func() {
		if backend.HasRetainedReadCaches() {
			t.Fatal("expected backend.HasRetainedReadCaches() == false when empty")
		}
		backend.PurgeReadCaches()
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/op on empty *db.DB HasRetainedReadCaches/PurgeReadCaches, got %v", allocs)
	}

	warmBackend()
	if !backend.HasRetainedReadCaches() {
		t.Fatal("expected backend.HasRetainedReadCaches() == true after re-warming")
	}
	if err := cleanup(); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	closed = true
	if backend.HasRetainedReadCaches() {
		t.Fatal("closed backend reported HasRetainedReadCaches() == true")
	}
	backend.PurgeReadCaches()

	// Reopen to confirm close/reopen durability.
	reopened, reopenCleanup, err := treedb.OpenBackendWithCachedLeafLog(purgeTestOptions(dir))
	if err != nil {
		t.Fatalf("reopen OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = reopenCleanup() }()
	for i := 0; i < numKeys; i++ {
		got, err := reopened.Get(purgeTestKey(i))
		if err != nil {
			t.Fatalf("reopened.Get(%d): %v", i, err)
		}
		if !bytes.Equal(got, purgeTestValue(i)) {
			t.Fatalf("reopened.Get(%d) value mismatch", i)
		}
	}
}

func TestPurgeReadCaches_EncryptedUnreadAndPurge(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{0x42}, 32)
	kr, err := treedb.NewSingleKeyRing(1, key)
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	opts := purgeTestOptions(dir)
	opts.EncryptionKeyRing = kr

	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open(encrypted): %v", err)
	}
	for i := 0; i < 64; i++ {
		if err := d.Set(purgeTestKey(i), purgeTestValue(i)); err != nil {
			_ = d.Close()
			t.Fatalf("Set(%d): %v", i, err)
		}
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close(encrypted): %v", err)
	}

	roOpts := purgeTestOptions(dir)
	roOpts.EncryptionKeyRing = kr
	roOpts.ReadOnly = true
	roDB, err := treedb.Open(roOpts)
	if err != nil {
		t.Fatalf("treedb.Open(encrypted ReadOnly): %v", err)
	}
	defer func() { _ = roDB.Close() }()

	// Make sure SetCipher's cacheStart=-1 sentinel does not cause false-positive
	// retained cache reports after PurgeReadCaches().
	roDB.PurgeReadCaches()
	if roDB.HasRetainedReadCaches() {
		t.Fatal("encrypted DB reported HasRetainedReadCaches() == true after PurgeReadCaches()")
	}
	for pass := 0; pass < 2; pass++ {
		for i := 0; i < 64; i++ {
			got, err := roDB.Get(purgeTestKey(i))
			if err != nil {
				t.Fatalf("encrypted ReadOnly Get(%d): %v", i, err)
			}
			if !bytes.Equal(got, purgeTestValue(i)) {
				t.Fatalf("encrypted ReadOnly Get(%d) mismatch", i)
			}
		}
	}
	if !roDB.HasRetainedReadCaches() {
		t.Fatal("encrypted ReadOnly DB expected HasRetainedReadCaches() == true after reads")
	}
	roDB.PurgeReadCaches()
	if roDB.HasRetainedReadCaches() {
		t.Fatal("encrypted ReadOnly DB expected HasRetainedReadCaches() == false after PurgeReadCaches()")
	}
}

func TestPurgeReadCaches_NotifyErrorDuringCloseDoesNotDeadlock(t *testing.T) {
	dir, err := os.MkdirTemp("", "treedb-purge-close-notify-*")
	if err != nil {
		t.Fatal(err)
	}
	var (
		database     *treedb.DB
		pressure     *memtable.COWExternalLease
		closeErr     error
		closeStarted bool
	)
	entered := make(chan struct{}, 1)
	completed := make(chan bool, 1)
	release := make(chan struct{})
	finished := make(chan struct{})
	var releaseOnce sync.Once
	releaseCallback := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(func() {
		releaseCallback()
		if pressure != nil {
			pressure.Close()
		}
		if closeStarted {
			select {
			case <-finished:
			case <-time.After(30 * time.Second):
				t.Errorf("Close did not finish during cleanup; preserving %s", dir)
				return
			}
		}
		_ = os.RemoveAll(dir)
	})

	opts := purgeTestOptions(dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.NotifyError = func(err error) {
		if database == nil || !strings.Contains(err.Error(), "final command WAL checkpoint during close") {
			return
		}
		entered <- struct{}{}
		hasRetained := database.HasRetainedReadCaches()
		database.PurgeReadCaches()
		completed <- hasRetained
		<-release
	}

	database, err = treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := database.Set(purgeTestKey(0), purgeTestValue(0)); err != nil {
		t.Fatalf("Set: %v", err)
	}
	capture, err := database.CaptureNativeSemanticState()
	if err != nil {
		t.Fatalf("CaptureNativeSemanticState: %v", err)
	}
	maintenance := capture.NativeMaintenanceAllocator().(*memtable.COWBudget)
	if err := capture.Close(); err != nil {
		t.Fatalf("capture.Close: %v", err)
	}
	stats, limits := maintenance.Stats(), maintenance.Limits()
	overhead := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
	available := min(
		limits.MaxInFlightBytes-stats.ReservedBytes,
		limits.MaxTotalBytes-stats.TotalBytes,
		limits.MaxRetiredBytes-stats.HistoryBytes-stats.ReservedBytes-stats.DeferredBytes,
	)
	if available <= overhead {
		t.Fatal("maintenance fixture has no admission headroom")
	}
	pressure, err = maintenance.AcquireExternal(available - overhead)
	if err != nil {
		t.Fatalf("AcquireExternal: %v", err)
	}

	closeStarted = true
	go func() {
		closeErr = database.Close()
		close(finished)
	}()

	select {
	case <-entered:
	case <-finished:
		t.Fatalf("Close returned without NotifyError callback: %v", closeErr)
	case <-time.After(30 * time.Second):
		t.Fatal("Close did not reach NotifyError callback within 30s")
	}

	select {
	case hasRetained := <-completed:
		if hasRetained {
			t.Fatal("HasRetainedReadCaches() returned true during exclusive Close")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("HasRetainedReadCaches/PurgeReadCaches deadlocked inside NotifyError during Close")
	}

	releaseCallback()
	select {
	case <-finished:
		if !errors.Is(closeErr, memtable.ErrCOWCapacity) {
			t.Fatalf("unexpected Close error: %v", closeErr)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Close teardown timed out after NotifyError callback returned")
	}
	pressure.Close()
}

func TestPurgeReadCaches_ConcurrentReadsWritesIteratorsAndClose(t *testing.T) {
	dir := t.TempDir()
	opts := purgeTestOptions(dir)
	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = d.Close()
		}
	}()

	const baseKeys = 160
	b := d.NewBatch()
	for i := 0; i < baseKeys; i++ {
		if err := b.Set(purgeTestKey(i), purgeTestValue(i)); err != nil {
			_ = b.Close()
			t.Fatalf("Batch.Set(%d): %v", i, err)
		}
	}
	if err := b.Write(); err != nil {
		_ = b.Close()
		t.Fatalf("Batch.Write: %v", err)
	}
	_ = b.Close()
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	var stop atomic.Bool
	errCh := make(chan error, 16)
	reportErr := func(err error) {
		if err == nil || errors.Is(err, treedb.ErrClosed) {
			return
		}
		select {
		case errCh <- err:
		default:
		}
	}

	var wg sync.WaitGroup
	// Concurrent point Get workers.
	for w := 0; w < 3; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for step := 0; !stop.Load(); step++ {
				idx := (step*7 + w*31) % baseKeys
				got, err := d.Get(purgeTestKey(idx))
				if err != nil {
					reportErr(err)
					return
				}
				if want := purgeTestValue(idx); !bytes.Equal(got, want) {
					reportErr(fmt.Errorf("concurrent Get(%d) mismatch", idx))
					return
				}
			}
		}()
	}

	// Concurrent Iterator scan workers (holding zero-copy leaf view leases).
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				it, err := d.Iterator(purgeTestKey(0), purgeTestKey(baseKeys))
				if err != nil {
					reportErr(err)
					return
				}
				count := 0
				for ; it.Valid(); it.Next() {
					val := it.Value()
					if len(val) == 0 {
						_ = it.Close()
						reportErr(fmt.Errorf("empty value during concurrent iterator scan"))
						return
					}
					count++
				}
				iterErr := it.Error()
				closeErr := it.Close()
				if iterErr != nil {
					reportErr(iterErr)
					return
				}
				if closeErr != nil {
					reportErr(closeErr)
					return
				}
				if count != baseKeys {
					reportErr(fmt.Errorf("iterator count=%d, want %d", count, baseKeys))
					return
				}
			}
		}()
	}

	// Concurrent Set writer on disjoint dynamic keys.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; !stop.Load(); i++ {
			k := purgeTestKey(baseKeys + (i % 64))
			if err := d.Set(k, purgeTestValue(baseKeys+(i%64))); err != nil {
				reportErr(err)
				return
			}
		}
	}()

	// Concurrent PurgeReadCaches / HasRetainedReadCaches hammerer that keeps
	// running across Close().
	var purgerWG sync.WaitGroup
	var stopPurger atomic.Bool
	purgerWG.Add(1)
	go func() {
		defer purgerWG.Done()
		for !stopPurger.Load() {
			_ = d.HasRetainedReadCaches()
			d.PurgeReadCaches()
		}
	}()

	time.Sleep(120 * time.Millisecond)
	stop.Store(true)
	wg.Wait()

	select {
	case err := <-errCh:
		stopPurger.Store(true)
		purgerWG.Wait()
		t.Fatalf("concurrent worker failed: %v", err)
	default:
	}

	// Close while purger goroutine continues hammering HasRetainedReadCaches / PurgeReadCaches.
	if err := d.Close(); err != nil {
		stopPurger.Store(true)
		purgerWG.Wait()
		t.Fatalf("Close under concurrent purge: %v", err)
	}
	closed = true
	stopPurger.Store(true)
	purgerWG.Wait()

	if d.HasRetainedReadCaches() {
		t.Fatal("HasRetainedReadCaches() == true after Close()")
	}
	d.PurgeReadCaches()
}

func TestPurgeReadCaches_ValueLogOffsetZeroPrefixAndDecodeScratch(t *testing.T) {
	dir := t.TempDir()

	// Segment 1: uncompressed grouped frame at offset 0 (first frame in segment,
	// cacheStart == 0, groupedFrameCache disabled) to exercise the offset-0
	// cacheMu prefix-cache check.
	fileID1, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(1): %v", err)
	}
	path1 := filepath.Join(dir, "value-l0-000001.log")
	w1, err := valuelog.NewWriter(path1, fileID1)
	if err != nil {
		t.Fatalf("NewWriter(1): %v", err)
	}
	w1.SetBlockCompression(valuelog.BlockCodecSnappy, false)
	uncompPtrs, _, err := w1.AppendFrameWithStats(0, nil, []valuelog.Record{
		{RID: 1, Value: bytes.Repeat([]byte("a"), 256)},
		{RID: 2, Value: bytes.Repeat([]byte("b"), 256)},
	})
	if err != nil {
		_ = w1.Close()
		t.Fatalf("AppendFrameWithStats(uncompressed): %v", err)
	}
	if err := w1.Close(); err != nil {
		t.Fatalf("w1.Close: %v", err)
	}
	if gotStart := int64(uncompPtrs[0].Offset - 4); gotStart != 0 {
		t.Fatalf("expected first frame at start offset 0, got %d", gotStart)
	}

	// Segment 2: compressed grouped frame with groupedFrameCacheEntries=0 so
	// decoding populates per-file decodeScratch without groupedFrameCache.
	fileID2, err := valuelog.EncodeFileID(0, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(2): %v", err)
	}
	path2 := filepath.Join(dir, "value-l0-000002.log")
	w2, err := valuelog.NewWriter(path2, fileID2)
	if err != nil {
		t.Fatalf("NewWriter(2): %v", err)
	}
	w2.SetBlockCompression(valuelog.BlockCodecSnappy, true)
	compPtrs, compStats, err := w2.AppendFrameWithStats(0, nil, []valuelog.Record{
		{RID: 10, Value: bytes.Repeat([]byte("decode-scratch-compressible-"), 32)},
		{RID: 11, Value: bytes.Repeat([]byte("decode-scratch-compressible-"), 32)},
	})
	if err != nil {
		_ = w2.Close()
		t.Fatalf("AppendFrameWithStats(compressed): %v", err)
	}
	if !compStats.Kept {
		_ = w2.Close()
		t.Fatalf("expected compressed frame to be kept, got %+v", compStats)
	}
	if err := w2.Close(); err != nil {
		t.Fatalf("w2.Close: %v", err)
	}

	mgr, err := valuelog.NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()
	mgr.SetDisableReadChecksum(true)
	mgr.SetGroupedFrameCacheEntries(0)
	if err := mgr.RegisterSegment(path1, fileID1); err != nil {
		t.Fatalf("RegisterSegment(1): %v", err)
	}
	if err := mgr.RegisterSegment(path2, fileID2); err != nil {
		t.Fatalf("RegisterSegment(2): %v", err)
	}

	if mgr.HasRetainedReadCaches() {
		t.Fatal("fresh valuelog.Manager reported HasRetainedReadCaches() == true before reads")
	}

	// Read offset-0 uncompressed grouped frame via ReadAppend (disableReadChecksum=true).
	if _, err := mgr.ReadAppend(uncompPtrs[0], nil); err != nil {
		t.Fatalf("ReadAppend(offset-0 uncompressed): %v", err)
	}
	if !mgr.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == true for offset-0 prefix cache")
	}
	mgr.ClearGroupedFrameCache()
	if mgr.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == false after clearing offset-0 prefix cache")
	}

	// Read compressed grouped frame with groupedFrameCacheEntries=0 to populate per-file decodeScratch.
	if _, err := mgr.ReadAppend(compPtrs[0], nil); err != nil {
		t.Fatalf("ReadAppend(compressed): %v", err)
	}
	if !mgr.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == true when decodeScratch is retained")
	}
	mgr.ClearGroupedFrameCache()
	if mgr.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == false after clearing decodeScratch")
	}

	// Empty ClearGroupedFrameCache must allocate 0 objects.
	if allocs := testing.AllocsPerRun(50, func() {
		if mgr.HasRetainedReadCaches() {
			t.Fatal("unexpected retained caches")
		}
		mgr.ClearGroupedFrameCache()
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs on empty valuelog ClearGroupedFrameCache/HasRetainedReadCaches, got %v", allocs)
	}

	// Verify dirty-file bookkeeping drops back to O(1) empty when a dirty segment
	// is removed without an explicit ClearGroupedFrameCache call.
	if _, err := mgr.ReadAppend(compPtrs[0], nil); err != nil {
		t.Fatalf("ReadAppend(compressed re-warm): %v", err)
	}
	if !mgr.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == true after re-warming segment 2")
	}
	if err := mgr.RemoveSegment(fileID2); err != nil {
		t.Fatalf("RemoveSegment(2): %v", err)
	}
	if mgr.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == false after removing only dirty segment")
	}
}

func TestPurgeReadCaches_BackendReadCacheHooksLifecycle(t *testing.T) {
	dir := t.TempDir()
	b, err := backenddb.Open(backenddb.Options{
		Dir:                      dir,
		Durability:               backenddb.DurabilityWALOffRelaxed,
		LeafPageReadCacheEntries: 64,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = b.Close()
		}
	}()

	if b.HasRetainedReadCaches() {
		t.Fatal("fresh standalone backend reported HasRetainedReadCaches() == true")
	}

	hookRetained := true
	purgeCalls := 0
	b.SetReadCacheHooks(
		func() {
			purgeCalls++
			hookRetained = false
		},
		func() bool {
			return hookRetained
		},
	)
	if !b.HasRetainedReadCaches() {
		t.Fatal("expected backend.HasRetainedReadCaches() == true via registered hook")
	}
	b.PurgeReadCaches()
	if purgeCalls != 1 || b.HasRetainedReadCaches() {
		t.Fatalf("after backend.PurgeReadCaches(): purgeCalls=%d hasRetained=%v", purgeCalls, b.HasRetainedReadCaches())
	}

	// Clearing hooks prevents invocation.
	hookRetained = true
	b.SetReadCacheHooks(nil, nil)
	if b.HasRetainedReadCaches() {
		t.Fatal("expected backend.HasRetainedReadCaches() == false after clearing hooks")
	}

	// Re-registering before Close verifies Close() clears hooks and never invokes them after closing.
	b.SetReadCacheHooks(
		func() { purgeCalls++ },
		func() bool { return true },
	)
	if err := b.Close(); err != nil {
		t.Fatalf("backend.Close: %v", err)
	}
	closed = true
	if b.HasRetainedReadCaches() {
		t.Fatal("closed backend reported HasRetainedReadCaches() == true")
	}
	b.PurgeReadCaches()
	// Close() clears hooks and never invokes them after closing.
	if purgeCalls != 1 {
		t.Fatalf("closed backend invoked purge hook: purgeCalls=%d, want 1", purgeCalls)
	}
}

func TestPurgeReadCaches_PublicDBAndCachingNonBlockingUnderContendedValueLog(t *testing.T) {
	dir := t.TempDir()
	opts := purgeTestOptions(dir)
	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	for i := 0; i < 96; i++ {
		if err := d.Set(purgeTestKey(i), purgeTestValue(i)); err != nil {
			t.Fatalf("Set(%d): %v", i, err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	// Add uncheckpointed keys so both backend and cached value-log readers populate caches.
	for i := 96; i < 128; i++ {
		if err := d.Set(purgeTestKey(i), purgeTestValue(i)); err != nil {
			t.Fatalf("Set(memtable %d): %v", i, err)
		}
	}
	for pass := 0; pass < 2; pass++ {
		for i := 0; i < 128; i++ {
			if _, err := d.Get(purgeTestKey(i)); err != nil {
				t.Fatalf("Get(%d): %v", i, err)
			}
		}
	}
	if !d.HasRetainedReadCaches() {
		t.Fatal("expected retained read caches before concurrent Get/Purge hammer")
	}

	// Hammer concurrent point Gets (which acquire value-log file cacheMu/scratchMu
	// and cached valueLogReaderMu) alongside rapid non-blocking HasRetainedReadCaches
	// and PurgeReadCaches calls, verifying every probe/purge completes promptly.
	var stop atomic.Bool
	var readers sync.WaitGroup
	for w := 0; w < 4; w++ {
		w := w
		readers.Add(1)
		go func() {
			defer readers.Done()
			for step := 0; !stop.Load(); step++ {
				k := purgeTestKey((step*13 + w*29) % 128)
				got, err := d.Get(k)
				if err != nil {
					t.Errorf("concurrent Get: %v", err)
					return
				}
				if len(got) == 0 {
					t.Errorf("empty value on concurrent Get")
					return
				}
			}
		}()
	}

	for iter := 0; iter < 40; iter++ {
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = d.HasRetainedReadCaches()
			d.PurgeReadCaches()
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			stop.Store(true)
			readers.Wait()
			t.Fatalf("HasRetainedReadCaches/PurgeReadCaches stalled on iteration %d", iter)
		}
	}
	stop.Store(true)
	readers.Wait()

	// Once readers stop, a final uncontended PurgeReadCaches reclaims all caches.
	d.PurgeReadCaches()
	if d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == false after readers stopped and final PurgeReadCaches() ran")
	}
}

func BenchmarkPurgeReadCaches_Empty(b *testing.B) {
	dir := b.TempDir()
	opts := purgeTestOptions(dir)
	d, err := treedb.Open(opts)
	if err != nil {
		b.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	for i := 0; i < 64; i++ {
		if err := d.Set(purgeTestKey(i), purgeTestValue(i)); err != nil {
			b.Fatalf("Set(%d): %v", i, err)
		}
	}
	if err := d.Checkpoint(); err != nil {
		b.Fatalf("Checkpoint: %v", err)
	}
	d.PurgeReadCaches()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if d.HasRetainedReadCaches() {
			b.Fatal("expected empty caches")
		}
		d.PurgeReadCaches()
	}
}

type purgeCapturingLeafLogBackend struct {
	*backenddb.DB
	mu      sync.Mutex
	leafLog backenddb.LeafPageLog
}

func (c *purgeCapturingLeafLogBackend) SetLeafPageLog(log backenddb.LeafPageLog) {
	c.mu.Lock()
	c.leafLog = log
	c.mu.Unlock()
	c.DB.SetLeafPageLog(log)
}

func (c *purgeCapturingLeafLogBackend) capturedLeafLog() backenddb.LeafPageLog {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leafLog
}

func TestPurgeReadCaches_ReclaimsIdleValueLeafAndSystemWriterBuffers(t *testing.T) {
	t.Run("ValueLogBlockZSTDAndEncryptedSystemWriter", func(t *testing.T) {
		dir := t.TempDir()
		key := bytes.Repeat([]byte{0x5a}, 32)
		kr, err := treedb.NewSingleKeyRing(1, key)
		if err != nil {
			t.Fatalf("NewSingleKeyRing: %v", err)
		}
		opts := purgeTestOptions(dir)
		opts.EncryptionKeyRing = kr
		opts.ValueLog.BlockCodec = treedb.ValueLogBlockZSTD
		opts.ValueLog.AllowOuterLeafZSTD = true

		d, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		if d.HasRetainedReadCaches() {
			t.Fatal("fresh encrypted DB reported HasRetainedReadCaches() == true before writes")
		}

		// Write compressible value-log records WITHOUT performing any Get reads, so
		// grouped-frame and outer-leaf read caches stay completely empty while
		// caching.DB's value-log writer retains blockScratch, cipherScratch, and
		// blockCodecScratch.zstdSmallEnc.
		b := d.NewBatch()
		for i := 0; i < 32; i++ {
			if err := b.Set(purgeTestKey(i), purgeTestValue(i)); err != nil {
				_ = b.Close()
				t.Fatalf("Batch.Set(%d): %v", i, err)
			}
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("Batch.Write: %v", err)
		}
		_ = b.Close()

		purgeAndAwaitCleared := func(msg string) {
			t.Helper()
			// ProfileCommandWALRelaxed drains its async fast-WAL queue in the
			// background; under -race or slow scheduling it may briefly contend
			// with PurgeReadCaches' non-blocking TryLock right after writes.
			deadline := time.Now().Add(2 * time.Second)
			for {
				d.PurgeReadCaches()
				if !d.HasRetainedReadCaches() {
					return
				}
				if time.Now().After(deadline) {
					t.Fatal(msg)
				}
				time.Sleep(5 * time.Millisecond)
			}
		}

		if !d.HasRetainedReadCaches() {
			t.Fatal("expected HasRetainedReadCaches() == true when idle value-log writer retains scratch/ZSTD encoder")
		}
		purgeAndAwaitCleared("expected HasRetainedReadCaches() == false after purging idle value-log writer buffers")

		// Checkpoint populates outer-leaf writers (ZSTD block codec); purge again
		// without warming read caches.
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		if !d.HasRetainedReadCaches() {
			t.Fatal("expected HasRetainedReadCaches() == true after Checkpoint populated leaf-log writer buffers")
		}
		purgeAndAwaitCleared("expected HasRetainedReadCaches() == false after purging leaf-log writer buffers")

		// Post-purge writes and reads must lazily re-acquire buffers/encoders and
		// round-trip cleanly.
		for i := 32; i < 40; i++ {
			if err := d.Set(purgeTestKey(i), purgeTestValue(i)); err != nil {
				t.Fatalf("post-purge Set(%d): %v", i, err)
			}
		}
		for i := 0; i < 40; i++ {
			got, err := d.Get(purgeTestKey(i))
			if err != nil {
				t.Fatalf("Get(%d): %v", i, err)
			}
			if !bytes.Equal(got, purgeTestValue(i)) {
				t.Fatalf("Get(%d) mismatch after writer buffer purge", i)
			}
		}
		purgeAndAwaitCleared("expected HasRetainedReadCaches() == false after final PurgeReadCaches()")
	})

	t.Run("SparseMultiLaneLeafLogAndBackendSystemVLogWriter", func(t *testing.T) {
		dir := t.TempDir()
		key := bytes.Repeat([]byte{0x71}, 32)
		kr, err := treedb.NewSingleKeyRing(1, key)
		if err != nil {
			t.Fatalf("NewSingleKeyRing: %v", err)
		}
		backend, err := backenddb.Open(backenddb.Options{
			Dir:                        dir,
			Durability:                 backenddb.DurabilityWALOffRelaxed,
			IndexOuterLeavesInValueLog: true,
			LeafPageReadCacheEntries:   -1,
			EncryptionKeyRing:          kr,
			ValueLog: backenddb.ValueLogOptions{
				Compression: backenddb.ValueLogCompressionBlock,
				BlockCodec:  backenddb.ValueLogBlockZSTD,
			},
		})
		if err != nil {
			t.Fatalf("backenddb.Open: %v", err)
		}
		closed := false
		var cached *caching.DB
		defer func() {
			if !closed {
				if cached != nil {
					_ = cached.Close()
				}
				_ = backend.Close()
			}
		}()

		captured := &purgeCapturingLeafLogBackend{DB: backend}
		cached, err = caching.Open(dir, captured, caching.Options{
			IndexOuterLeavesInValueLog: true,
			FlushApplyConcurrency:      4,
			EncryptionKeyRing:          kr,
			RelaxedSync:                true,
			AllowUnsafe:                true,
			ValueLogCompression:        uint8(treedb.ValueLogCompressionBlock),
			ValueLogBlockCodec:         uint8(treedb.ValueLogBlockZSTD),
			ValueLogAllowOuterLeafZSTD: true,
		})
		if err != nil {
			t.Fatalf("caching.Open: %v", err)
		}
		backend.SetReadCacheHooks(cached.PurgeReadCaches, cached.HasRetainedReadCaches)

		backend.PurgeReadCaches()
		if backend.HasRetainedReadCaches() {
			t.Fatal("expected clean initial HasRetainedReadCaches() == false")
		}

		// Exercise sparse multi-lane leafLogAppendLanesView by materializing worker
		// lane 3 directly (leaving slots 1 and 2 nil!).
		laneProvider, ok := captured.capturedLeafLog().(backenddb.LeafPageLogLaneProvider)
		if !ok {
			t.Fatalf("captured leaf log %T does not implement LeafPageLogLaneProvider", captured.capturedLeafLog())
		}
		lane3, ok := laneProvider.LeafPageLogLane(3)
		if !ok || lane3 == nil {
			t.Fatal("LeafPageLogLane(3) unavailable")
		}
		leafPage := bytes.Repeat([]byte("compressible-outer-leaf-page-4k-"), 128) // 4096 B
		if _, err := lane3.AppendLeafPage(leafPage); err != nil {
			t.Fatalf("lane3.AppendLeafPage: %v", err)
		}
		if err := lane3.Flush(); err != nil {
			t.Fatalf("lane3.Flush: %v", err)
		}
		if !cached.HasRetainedReadCaches() || !backend.HasRetainedReadCaches() {
			t.Fatal("expected sparse leaf-log worker lane 3 to report retained idle writer buffers")
		}
		backend.PurgeReadCaches()
		if cached.HasRetainedReadCaches() || backend.HasRetainedReadCaches() {
			t.Fatal("expected PurgeReadCaches() to clear sparse leaf-log worker lane 3 idle writer buffers")
		}

		// Exercise db.systemVLogWriter under non-blocking db.systemVLogMu.TryLock():
		// AppendRawSystemValueLog flushes immediately, leaving cipherScratch on the
		// encrypted systemVLogWriter without populating any read cache.
		sysPayload := bytes.Repeat([]byte("system-dict-payload-"), 64)
		sysPtr, err := backend.AppendRawSystemValueLog(0, sysPayload)
		if err != nil {
			t.Fatalf("AppendRawSystemValueLog: %v", err)
		}
		if cached.HasRetainedReadCaches() {
			t.Fatal("expected cached layer HasRetainedReadCaches() == false after backend-only AppendRawSystemValueLog")
		}
		if !backend.HasRetainedReadCaches() {
			t.Fatal("expected backend.HasRetainedReadCaches() == true when systemVLogWriter retains cipherScratch")
		}
		backend.PurgeReadCaches()
		if backend.HasRetainedReadCaches() {
			t.Fatal("expected backend.HasRetainedReadCaches() == false after purging systemVLogWriter idle buffers")
		}

		// Empty steady-state check + purge across sparse nil leaf-log slots and open
		// systemVLogWriter must allocate 0 objects.
		if allocs := testing.AllocsPerRun(50, func() {
			if backend.HasRetainedReadCaches() {
				t.Fatal("unexpected retained caches")
			}
			backend.PurgeReadCaches()
		}); allocs != 0 {
			t.Fatalf("expected 0 allocs/op on idle backend+caching HasRetainedReadCaches/PurgeReadCaches, got %v", allocs)
		}

		// Verify systemVLogWriter record remains readable and subsequent appends work.
		gotSys, err := cached.ReadValueLogRecord(sysPtr)
		if err != nil {
			t.Fatalf("ReadValueLogRecord(sysPtr): %v", err)
		}
		if !bytes.Equal(gotSys, sysPayload) {
			t.Fatal("system value-log record mismatch after PurgeReadCaches")
		}
		backend.PurgeReadCaches()
		if backend.HasRetainedReadCaches() {
			t.Fatal("expected backend.HasRetainedReadCaches() == false after purging read-back grouped cache")
		}

		closed = true
		if err := cached.Close(); err != nil {
			t.Fatalf("cached.Close: %v", err)
		}
		if err := backend.Close(); err != nil {
			t.Fatalf("backend.Close: %v", err)
		}
	})
}

func TestPurgeReadCaches_ReclaimsCachedLaneWALIdleBuffers(t *testing.T) {
	dir := t.TempDir()
	openCached := func() (*backenddb.DB, *caching.DB) {
		t.Helper()
		backend, err := backenddb.Open(backenddb.Options{
			Dir:                      dir,
			Durability:               backenddb.DurabilityWALOffRelaxed,
			LeafPageReadCacheEntries: -1,
		})
		if err != nil {
			t.Fatalf("backenddb.Open: %v", err)
		}
		cached, err := caching.Open(dir, backend, caching.Options{
			DisableWAL:     false,
			RelaxedSync:    true,
			AllowUnsafe:    true,
			FlushThreshold: 64 << 20,
		})
		if err != nil {
			_ = backend.Close()
			t.Fatalf("caching.Open: %v", err)
		}
		backend.SetReadCacheHooks(cached.PurgeReadCaches, cached.HasRetainedReadCaches)
		return backend, cached
	}

	backend, cached := openCached()
	closed := false
	defer func() {
		if !closed {
			_ = cached.Close()
			_ = backend.Close()
		}
	}()

	// Write small inline values (well under value-log pointer threshold) so only
	// l.wal retains idle stream buffers/scratch.
	smallVal := bytes.Repeat([]byte("w18-e2-cached-wal-inline-"), 4) // 100 B
	b := cached.NewBatch()
	for i := 0; i < 64; i++ {
		if err := b.Set([]byte(fmt.Sprintf("wal-purge/%06d", i)), smallVal); err != nil {
			_ = b.Close()
			t.Fatalf("Batch.Set(%d): %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatalf("Batch.WriteSync: %v", err)
	}
	_ = b.Close()

	if !cached.HasRetainedReadCaches() || !backend.HasRetainedReadCaches() {
		t.Fatal("expected cached lane WAL to report retained idle buffers after WriteSync")
	}

	backend.PurgeReadCaches()
	if cached.HasRetainedReadCaches() || backend.HasRetainedReadCaches() {
		t.Fatal("expected PurgeReadCaches() to reclaim cached lane WAL idle buffers")
	}

	// Steady-state empty probe/purge must allocate 0 objects.
	if allocs := testing.AllocsPerRun(50, func() {
		if backend.HasRetainedReadCaches() {
			t.Fatal("unexpected retained caches")
		}
		backend.PurgeReadCaches()
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/op on idle cached lane WAL HasRetainedReadCaches/PurgeReadCaches, got %v", allocs)
	}

	// Post-purge write + checkpoint + close + reopen parity.
	for i := 64; i < 80; i++ {
		if err := cached.SetSync([]byte(fmt.Sprintf("wal-purge/%06d", i)), smallVal); err != nil {
			t.Fatalf("post-purge SetSync(%d): %v", i, err)
		}
	}
	if err := cached.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := cached.Close(); err != nil {
		t.Fatalf("cached.Close: %v", err)
	}
	if err := backend.Close(); err != nil {
		t.Fatalf("backend.Close: %v", err)
	}
	closed = true

	reBackend, reCached := openCached()
	defer func() {
		_ = reCached.Close()
		_ = reBackend.Close()
	}()
	for i := 0; i < 80; i++ {
		k := []byte(fmt.Sprintf("wal-purge/%06d", i))
		got, err := reCached.Get(k)
		if err != nil {
			t.Fatalf("reopen Get(%q): %v", k, err)
		}
		if !bytes.Equal(got, smallVal) {
			t.Fatalf("reopen Get(%q) mismatch", k)
		}
	}
}
