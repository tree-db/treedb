package sql

import (
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func openSerialSeqTestManager(t testing.TB) (*collections.CollectionManager, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open native owner: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	return mgr, func() {
		_ = mgr.Close()
		_ = owner.Close()
	}
}

func TestSerialSeq_ConcurrentIndependentTablesNoGlobalBlock(t *testing.T) {
	mgr, cleanup := openSerialSeqTestManager(t)
	defer cleanup()

	ctx := context.Background()
	for _, tbl := range []string{"seq_indep_a", "seq_indep_b"} {
		col := collections.CollectionMeta{
			Name: tbl,
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}
		if _, _, err := mgr.CreateCollectionWithStatus(col); err != nil {
			t.Fatalf("create %s: %v", tbl, err)
		}
	}
	colA, err := mgr.OpenCollection("seq_indep_a")
	if err != nil {
		t.Fatal(err)
	}
	colB, err := mgr.OpenCollection("seq_indep_b")
	if err != nil {
		t.Fatal(err)
	}

	origPersist := persistSerialValueFn
	defer func() { persistSerialValueFn = origPersist }()

	entered := make(chan string, 2)
	release := make(chan struct{})
	var bothEntered atomic.Int32
	persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
		if table == "seq_indep_a" || table == "seq_indep_b" {
			entered <- table
			if bothEntered.Add(1) == 2 {
				close(release)
			}
			select {
			case <-release:
			case <-time.After(3 * time.Second):
				return fmt.Errorf("deadlock/serialization detected: table %s blocked waiting for peer in persistSerialValueFn", table)
			}
		}
		return origPersist(m, table, colName, val)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		id, err := nextSerialValue(ctx, mgr, colA, "seq_indep_a", "id")
		if err != nil {
			errCh <- fmt.Errorf("table A: %w", err)
			return
		}
		if id != 1 {
			errCh <- fmt.Errorf("table A id = %d, want 1", id)
		}
	}()
	go func() {
		defer wg.Done()
		id, err := nextSerialValue(ctx, mgr, colB, "seq_indep_b", "id")
		if err != nil {
			errCh <- fmt.Errorf("table B: %w", err)
			return
		}
		if id != 1 {
			errCh <- fmt.Errorf("table B id = %d, want 1", id)
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if len(entered) != 2 {
		t.Fatalf("entered = %d, want 2", len(entered))
	}
}

func TestSerialSeq_BlockReserveAndReopenMonotonicity(t *testing.T) {
	mgr, cleanup := openSerialSeqTestManager(t)
	defer cleanup()

	db := OpenDB(mgr)
	defer db.Close()

	const tbl = "seq_block_reserve"
	if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id BIGSERIAL PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	origPersist := persistSerialValueFn
	defer func() { persistSerialValueFn = origPersist }()

	var persistCalls atomic.Int64
	persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
		if table == tbl && colName == "id" {
			persistCalls.Add(1)
		}
		return origPersist(m, table, colName, val)
	}

	const n = 500
	var prev int64
	for i := 1; i <= n; i++ {
		var id int64
		if err := db.QueryRow(`INSERT INTO `+tbl+` (name) VALUES ($1) RETURNING id`, fmt.Sprintf("r-%d", i)).Scan(&id); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
		if id <= prev {
			t.Fatalf("non-monotonic id at insert %d: got %d after %d", i, id, prev)
		}
		prev = id
	}

	wantPersists := (int64(n) + serialReserveBlockSize - 1) / serialReserveBlockSize
	if got := persistCalls.Load(); got != wantPersists {
		t.Fatalf("persist calls for %d BIGSERIAL inserts = %d, want %d (blockSize=%d)", n, got, wantPersists, serialReserveBlockSize)
	}

	persistedVal, hasPersisted, err := loadPersistedSerialValue(mgr, tbl, "id")
	if err != nil {
		t.Fatalf("loadPersistedSerialValue: %v", err)
	}
	if !hasPersisted || persistedVal < prev {
		t.Fatalf("persisted high-water = (%d, %v), want >= %d", persistedVal, hasPersisted, prev)
	}

	// Simulate crash/reopen (no flush-on-close hook): evict in-memory entry.
	evictSerialSeqEntry(serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"})

	var afterReopen int64
	if err := db.QueryRow(`INSERT INTO ` + tbl + ` (name) VALUES ('after-reopen') RETURNING id`).Scan(&afterReopen); err != nil {
		t.Fatalf("insert after reopen: %v", err)
	}
	if afterReopen <= persistedVal {
		t.Fatalf("id after reopen = %d, want > persisted high-water %d", afterReopen, persistedVal)
	}
	if afterReopen != persistedVal+1 {
		t.Fatalf("id after reopen = %d, want %d", afterReopen, persistedVal+1)
	}
}

func TestSerialSeq_MaxInt64BoundaryClamp(t *testing.T) {
	mgr, cleanup := openSerialSeqTestManager(t)
	defer cleanup()

	ctx := context.Background()
	const tbl = "seq_max_clamp"
	if _, _, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{
		Name: tbl,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection(tbl)
	if err != nil {
		t.Fatal(err)
	}

	const start = int64(math.MaxInt64 - 5)
	if err := savePersistedSerialValue(mgr, tbl, "id", start); err != nil {
		t.Fatalf("seed persisted value: %v", err)
	}

	origPersist := persistSerialValueFn
	defer func() { persistSerialValueFn = origPersist }()

	var persistCalls atomic.Int64
	var lastPersisted atomic.Int64
	persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
		if table == tbl && colName == "id" {
			persistCalls.Add(1)
			lastPersisted.Store(val)
		}
		return origPersist(m, table, colName, val)
	}

	for want := start + 1; ; want++ {
		got, err := nextSerialValue(ctx, mgr, col, tbl, "id")
		if err != nil {
			t.Fatalf("nextSerialValue want %d: %v", want, err)
		}
		if got != want {
			t.Fatalf("nextSerialValue = %d, want %d", got, want)
		}
		if want == math.MaxInt64 {
			break
		}
	}

	if got := persistCalls.Load(); got != 1 {
		t.Fatalf("persist calls near MaxInt64 = %d, want 1", got)
	}
	if got := lastPersisted.Load(); got != math.MaxInt64 {
		t.Fatalf("last persisted high-water = %d, want %d", got, int64(math.MaxInt64))
	}

	if got, err := nextSerialValue(ctx, mgr, col, tbl, "id"); err == nil {
		t.Fatalf("expected overflow error past math.MaxInt64, got %d", got)
	}
}

func TestSerialSeq_ObserveAdvancesPastPersistedHighWater(t *testing.T) {
	mgr, cleanup := openSerialSeqTestManager(t)
	defer cleanup()

	ctx := context.Background()
	const tbl = "seq_observe_hw"
	if _, _, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{
		Name: tbl,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection(tbl)
	if err != nil {
		t.Fatal(err)
	}

	origPersist := persistSerialValueFn
	defer func() { persistSerialValueFn = origPersist }()

	var persistCalls atomic.Int64
	persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
		if table == tbl && colName == "id" {
			persistCalls.Add(1)
		}
		return origPersist(m, table, colName, val)
	}

	// Reserves [1..serialReserveBlockSize] with 1 persist call.
	id, err := nextSerialValue(ctx, mgr, col, tbl, "id")
	if err != nil || id != 1 {
		t.Fatalf("first nextSerialValue = (%d, %v), want (1, nil)", id, err)
	}
	if got := persistCalls.Load(); got != 1 {
		t.Fatalf("persistCalls after first alloc = %d, want 1", got)
	}

	// Observing inside the reserved block advances cur without disk I/O.
	if err := observeSerialValue(ctx, mgr, col, tbl, "id", 10); err != nil {
		t.Fatalf("observeSerialValue(10): %v", err)
	}
	if got := persistCalls.Load(); got != 1 {
		t.Fatalf("persistCalls after observe(10) = %d, want 1", got)
	}
	id, err = nextSerialValue(ctx, mgr, col, tbl, "id")
	if err != nil || id != 11 {
		t.Fatalf("nextSerialValue after observe(10) = (%d, %v), want (11, nil)", id, err)
	}

	// Observing past persistedHighWater (serialReserveBlockSize) MUST persist immediately.
	pastHW := serialReserveBlockSize + 36
	if err := observeSerialValue(ctx, mgr, col, tbl, "id", pastHW); err != nil {
		t.Fatalf("observeSerialValue(%d): %v", pastHW, err)
	}
	if got := persistCalls.Load(); got != 2 {
		t.Fatalf("persistCalls after observe(%d) = %d, want 2", pastHW, got)
	}
	persistedVal, hasPersisted, err := loadPersistedSerialValue(mgr, tbl, "id")
	if err != nil || !hasPersisted || persistedVal != pastHW {
		t.Fatalf("persisted after observe(%d) = (%d, %v, %v), want (%d, true, nil)", pastHW, persistedVal, hasPersisted, err, pastHW)
	}

	// Evict in-memory cache and confirm reopen allocates strictly > pastHW.
	evictSerialSeqEntry(serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"})
	id, err = nextSerialValue(ctx, mgr, col, tbl, "id")
	if err != nil || id != pastHW+1 {
		t.Fatalf("nextSerialValue after reopen = (%d, %v), want (%d, nil)", id, err, pastHW+1)
	}
}

func TestSerialSeq_DropTableEvictsInMemoryEntry(t *testing.T) {
	mgr, cleanup := openSerialSeqTestManager(t)
	defer cleanup()

	db := OpenDB(mgr)
	defer db.Close()

	const tbl = "seq_drop_evict"
	if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id BIGSERIAL PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	var id int64
	if err := db.QueryRow(`INSERT INTO ` + tbl + ` (name) VALUES ('a') RETURNING id`).Scan(&id); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if id != 1 {
		t.Fatalf("first id = %d, want 1", id)
	}

	key := serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"}
	serialSeqMu.Lock()
	_, presentBefore := serialSeqMap[key]
	serialSeqMu.Unlock()
	if !presentBefore {
		t.Fatalf("expected serialSeqMap entry for %s.id before DROP TABLE", tbl)
	}

	if _, err := db.Exec(`DROP TABLE ` + tbl); err != nil {
		t.Fatalf("DROP TABLE: %v", err)
	}

	serialSeqMu.Lock()
	_, presentAfter := serialSeqMap[key]
	serialSeqMu.Unlock()
	if presentAfter {
		t.Fatalf("expected serialSeqMap entry for %s.id to be evicted by DROP TABLE", tbl)
	}

	if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id BIGSERIAL PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("recreate TABLE: %v", err)
	}
	var recreatedID int64
	if err := db.QueryRow(`INSERT INTO ` + tbl + ` (name) VALUES ('fresh') RETURNING id`).Scan(&recreatedID); err != nil {
		t.Fatalf("INSERT after recreate: %v", err)
	}
	if recreatedID != 1 {
		t.Fatalf("first id after DROP+CREATE = %d, want 1", recreatedID)
	}
}

func TestSerialSeq_ConcurrentSameTableMonotonic(t *testing.T) {
	mgr, cleanup := openSerialSeqTestManager(t)
	defer cleanup()

	ctx := context.Background()
	const tbl = "seq_conc_same"
	if _, _, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{
		Name: tbl,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection(tbl)
	if err != nil {
		t.Fatal(err)
	}

	origPersist := persistSerialValueFn
	defer func() { persistSerialValueFn = origPersist }()

	var persistCalls atomic.Int64
	persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
		if table == tbl && colName == "id" {
			persistCalls.Add(1)
		}
		return origPersist(m, table, colName, val)
	}

	const workers = 8
	const perWorker = 600
	const total = workers * perWorker

	seen := make([]atomic.Bool, total+1)
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				id, err := nextSerialValue(ctx, mgr, col, tbl, "id")
				if err != nil {
					errCh <- err
					return
				}
				if id < 1 || id > total {
					errCh <- fmt.Errorf("id out of range: %d (want 1..%d)", id, total)
					return
				}
				if !seen[id].CompareAndSwap(false, true) {
					errCh <- fmt.Errorf("duplicate id allocated: %d", id)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	for id := 1; id <= total; id++ {
		if !seen[id].Load() {
			t.Fatalf("missing id %d", id)
		}
	}
	wantPersists := (int64(total) + serialReserveBlockSize - 1) / serialReserveBlockSize
	if got := persistCalls.Load(); got != wantPersists {
		t.Fatalf("persistCalls = %d, want %d", got, wantPersists)
	}
}

func TestSerialSeq_ResetSerializesWithReplacementEntryAllocation(t *testing.T) {
	mgr, cleanup := openSerialSeqTestManager(t)
	defer cleanup()

	ctx := context.Background()
	const tbl = "seq_reset_barrier"
	if _, _, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{
		Name: tbl,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection(tbl)
	if err != nil {
		t.Fatal(err)
	}

	// Seed an initial reservation so backing sequence doc exists.
	id, err := nextSerialValue(ctx, mgr, col, tbl, "id")
	if err != nil || id != 1 {
		t.Fatalf("initial nextSerialValue = (%d, %v), want (1, nil)", id, err)
	}

	origDeleteDocs := deletePersistedTableSerialDocsFn
	defer func() { deletePersistedTableSerialDocsFn = origDeleteDocs }()

	inDelete := make(chan struct{})
	releaseDelete := make(chan struct{})
	deletePersistedTableSerialDocsFn = func(m *collections.CollectionManager, table string) {
		if table == tbl {
			close(inDelete)
			<-releaseDelete
		}
		origDeleteDocs(m, table)
	}

	resetDone := make(chan struct{})
	go func() {
		defer close(resetDone)
		resetTableSerialSequences(mgr, tbl)
	}()

	<-inDelete

	allocDone := make(chan int64, 1)
	allocErr := make(chan error, 1)
	go func() {
		next, err := nextSerialValue(ctx, mgr, col, tbl, "id")
		if err != nil {
			allocErr <- err
			return
		}
		allocDone <- next
	}()

	// While doc deletion is still in progress, the replacement allocator MUST stay blocked.
	select {
	case next := <-allocDone:
		t.Fatalf("replacement allocator returned %d before reset deleted sequence docs", next)
	case err := <-allocErr:
		t.Fatalf("replacement allocator failed early: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(releaseDelete)
	<-resetDone

	select {
	case err := <-allocErr:
		t.Fatalf("replacement allocator failed: %v", err)
	case next := <-allocDone:
		if next != 1 {
			t.Fatalf("next id after reset = %d, want 1", next)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("replacement allocator timed out after reset completed")
	}

	// The replacement entry's backing sequence doc MUST exist on disk and match the reserved block.
	persistedVal, hasPersisted, err := loadPersistedSerialValue(mgr, tbl, "id")
	if err != nil {
		t.Fatalf("loadPersistedSerialValue: %v", err)
	}
	if !hasPersisted || persistedVal != serialReserveBlockSize {
		t.Fatalf("persisted high-water after reset+alloc = (%d, %v), want (%d, true)", persistedVal, hasPersisted, serialReserveBlockSize)
	}
}

func BenchmarkSerialInsertDurable(b *testing.B) {
	mgr, cleanup := openSerialSeqTestManager(b)
	defer cleanup()

	db := OpenDB(mgr)
	defer db.Close()

	const tbl = "bench_serial_durable"
	if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id BIGSERIAL PRIMARY KEY, name TEXT)`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}

	origPersist := persistSerialValueFn
	defer func() { persistSerialValueFn = origPersist }()

	var persistCalls atomic.Int64
	persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
		if table == tbl && colName == "id" {
			persistCalls.Add(1)
		}
		return origPersist(m, table, colName, val)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := db.Exec(`INSERT INTO ` + tbl + ` (name) VALUES ('payload')`); err != nil {
			b.Fatalf("insert %d: %v", i, err)
		}
	}
	b.StopTimer()
	if b.N > 0 {
		b.ReportMetric(float64(persistCalls.Load())/float64(b.N), "seq_persists/op")
	}
}

func TestSerialSeq_BatchReserveAndPrefetchRunway(t *testing.T) {
	t.Run("range_crossing_prefetch_trigger_50pct", func(t *testing.T) {
		mgr, cleanup := openSerialSeqTestManager(t)
		defer cleanup()

		ctx := context.Background()
		const tbl = "seq_batch_trigger_50"
		if _, _, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{
			Name:    tbl,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("create collection: %v", err)
		}
		col, err := mgr.OpenCollection(tbl)
		if err != nil {
			t.Fatal(err)
		}
		key := serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"}
		origPersist := persistSerialValueFn
		defer func() {
			evictSerialSeqEntry(key)
			persistSerialValueFn = origPersist
		}()

		var persistCalls atomic.Int64
		prefetchEntered := make(chan int64, 1)
		persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
			if table == tbl && colName == "id" {
				call := persistCalls.Add(1)
				err := origPersist(m, table, colName, val)
				if call == 2 {
					prefetchEntered <- val
				}
				return err
			}
			return origPersist(m, table, colName, val)
		}

		// Allocate just below the 50% trigger, then jump across it with a batch.
		trigger := serialReserveBlockSize - serialReserveBlockSize/2
		if start, err := nextSerialValues(ctx, mgr, col, tbl, "id", int(trigger-5)); err != nil || start != 1 {
			t.Fatalf("initial batch = (%d, %v), want (1, nil)", start, err)
		}
		if start, err := nextSerialValues(ctx, mgr, col, tbl, "id", 16); err != nil || start != trigger-4 {
			t.Fatalf("crossing batch = (%d, %v), want (%d, nil)", start, err, trigger-4)
		}
		select {
		case val := <-prefetchEntered:
			if val != 2*serialReserveBlockSize {
				t.Fatalf("prefetch target = %d, want %d", val, 2*serialReserveBlockSize)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("batch crossing 50%% trigger (%d) did not launch async prefetch", trigger)
		}
	})

	t.Run("count_exceeds_block_size_single_persist", func(t *testing.T) {
		mgr, cleanup := openSerialSeqTestManager(t)
		defer cleanup()

		ctx := context.Background()
		const tbl = "seq_batch_large"
		if _, _, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{
			Name:    tbl,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("create collection: %v", err)
		}
		col, err := mgr.OpenCollection(tbl)
		if err != nil {
			t.Fatal(err)
		}
		key := serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"}
		origPersist := persistSerialValueFn
		defer func() {
			evictSerialSeqEntry(key)
			persistSerialValueFn = origPersist
		}()

		type persistEvent struct {
			val int64
			err error
		}
		var valsMu sync.Mutex
		var persistedVals []int64
		prefetchEntered := make(chan int64, 1)
		releasePrefetch := make(chan struct{})
		prefetchDone := make(chan persistEvent, 1)
		persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
			if table == tbl && colName == "id" {
				valsMu.Lock()
				persistedVals = append(persistedVals, val)
				call := len(persistedVals)
				valsMu.Unlock()
				if call == 2 {
					prefetchEntered <- val
					<-releasePrefetch
				}
				err := origPersist(m, table, colName, val)
				if call == 2 {
					prefetchDone <- persistEvent{val: val, err: err}
				}
				return err
			}
			return origPersist(m, table, colName, val)
		}

		wantCount := int(serialReserveBlockSize) + 1234
		type allocResult struct {
			start int64
			err   error
		}
		allocDone := make(chan allocResult, 1)
		go func() {
			start, err := nextSerialValues(ctx, mgr, col, tbl, "id", wantCount)
			allocDone <- allocResult{start: start, err: err}
		}()
		// Large batch (> blockSize) must reserve the full batch in a single
		// synchronous persist (vals[0] == wantCount) and return WITHOUT blocking
		// on the gated async runway prefetch write (call 2).
		select {
		case res := <-allocDone:
			if res.err != nil || res.start != 1 {
				close(releasePrefetch)
				t.Fatalf("nextSerialValues(%d) = (%d, %v), want (1, nil)", wantCount, res.start, res.err)
			}
		case <-time.After(3 * time.Second):
			close(releasePrefetch)
			t.Fatalf("nextSerialValues(%d) blocked on gated async runway prefetch write", wantCount)
		}
		select {
		case target := <-prefetchEntered:
			if target != int64(wantCount)+serialReserveBlockSize {
				close(releasePrefetch)
				t.Fatalf("async prefetch target = %d, want %d", target, int64(wantCount)+serialReserveBlockSize)
			}
		case <-time.After(3 * time.Second):
			close(releasePrefetch)
			t.Fatalf("large batch did not launch async runway prefetch")
		}
		close(releasePrefetch)
		select {
		case ev := <-prefetchDone:
			if ev.err != nil {
				t.Fatalf("async prefetch persist failed: %v", ev.err)
			}
			if ev.val != int64(wantCount)+serialReserveBlockSize {
				t.Fatalf("async prefetch high-water = %d, want %d", ev.val, int64(wantCount)+serialReserveBlockSize)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("large batch did not complete async runway prefetch")
		}
		valsMu.Lock()
		gotVals := append([]int64(nil), persistedVals...)
		valsMu.Unlock()
		if len(gotVals) != 2 || gotVals[0] != int64(wantCount) || gotVals[1] != int64(wantCount)+serialReserveBlockSize {
			t.Fatalf("persistedVals = %v, want [%d %d]", gotVals, wantCount, int64(wantCount)+serialReserveBlockSize)
		}
		next, err := nextSerialValues(ctx, mgr, col, tbl, "id", 2)
		if err != nil || next != int64(wantCount)+1 {
			t.Fatalf("follow-up nextSerialValues = (%d, %v), want (%d, nil)", next, err, int64(wantCount)+1)
		}
	})

	t.Run("overflow_and_zero_count_guards", func(t *testing.T) {
		mgr, cleanup := openSerialSeqTestManager(t)
		defer cleanup()

		ctx := context.Background()
		const tbl = "seq_batch_overflow"
		if _, _, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{
			Name:    tbl,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("create collection: %v", err)
		}
		col, err := mgr.OpenCollection(tbl)
		if err != nil {
			t.Fatal(err)
		}
		key := serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"}
		defer evictSerialSeqEntry(key)

		if start, err := nextSerialValues(ctx, mgr, col, tbl, "id", 0); err != nil || start != 0 {
			t.Fatalf("count=0 got (%d, %v), want (0, nil)", start, err)
		}
		if err := observeSerialValue(ctx, mgr, col, tbl, "id", math.MaxInt64-1); err != nil {
			t.Fatalf("observe MaxInt64-1: %v", err)
		}
		if _, err := nextSerialValues(ctx, mgr, col, tbl, "id", 2); err == nil {
			t.Fatalf("expected overflow error for count=2 at MaxInt64-1")
		}
		if start, err := nextSerialValues(ctx, mgr, col, tbl, "id", 1); err != nil || start != math.MaxInt64 {
			t.Fatalf("count=1 at MaxInt64-1 got (%d, %v), want (%d, nil)", start, err, int64(math.MaxInt64))
		}
	})

	t.Run("mixed_explicit_and_default_insert_ordering", func(t *testing.T) {
		mgr, cleanup := openSerialSeqTestManager(t)
		defer cleanup()

		db := OpenDB(mgr)
		defer func() { _ = db.Close() }()

		const tbl = "seq_batch_mixed_insert"
		if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id BIGSERIAL PRIMARY KEY, name TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ` + tbl + ` (id, name) VALUES (10, 'explicit'), (DEFAULT, 'auto_after')`); err != nil {
			t.Fatalf("mixed INSERT: %v", err)
		}
		var autoID int64
		if err := db.QueryRow(`SELECT id FROM ` + tbl + ` WHERE name = 'auto_after'`).Scan(&autoID); err != nil {
			t.Fatalf("query auto_after: %v", err)
		}
		if autoID < 11 {
			t.Fatalf("auto_after id = %d, want >= 11", autoID)
		}

		// Pure multi-row DEFAULT insert uses batch reservation cleanly and stays monotonic.
		if _, err := db.Exec(`INSERT INTO ` + tbl + ` (name) VALUES ('b1'), ('b2'), ('b3')`); err != nil {
			t.Fatalf("batched INSERT: %v", err)
		}
		rows, err := db.Query(`SELECT id FROM ` + tbl + ` WHERE name IN ('b1','b2','b3') ORDER BY id`)
		if err != nil {
			t.Fatalf("query batched: %v", err)
		}
		defer rows.Close()
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			ids = append(ids, id)
		}
		if len(ids) != 3 || ids[0] <= autoID || ids[1] != ids[0]+1 || ids[2] != ids[1]+1 {
			t.Fatalf("batched ids = %v (autoID=%d), want contiguous > %d", ids, autoID, autoID)
		}
	})

	t.Run("smallserial_doc_table_reopen_usable", func(t *testing.T) {
		dir := t.TempDir()
		openMgr := func() (*collections.CollectionManager, func()) {
			opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
			opts.MemtableMode = "cow_btree"
			opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			owner, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("open native owner: %v", err)
			}
			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				_ = owner.Close()
				t.Fatalf("NativeSemanticBackend: %v", err)
			}
			mgr := collections.NewCollectionManager(backend)
			return mgr, func() { _ = owner.Close() }
		}

		const tbl = "seq_smallserial_doc_reopen"
		mgr1, close1 := openMgr()
		db1 := OpenDB(mgr1)
		if _, err := db1.Exec(`CREATE TABLE ` + tbl + ` (id SMALLSERIAL PRIMARY KEY, name TEXT) ENGINE=document`); err != nil {
			_ = db1.Close()
			close1()
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db1.Exec(`INSERT INTO ` + tbl + ` (name) VALUES ('first')`); err != nil {
			_ = db1.Close()
			close1()
			t.Fatalf("first INSERT: %v", err)
		}
		_ = db1.Close()
		close1()

		mgr2, close2 := openMgr()
		defer close2()
		db2 := OpenDB(mgr2)
		defer func() { _ = db2.Close() }()
		if _, err := db2.Exec(`INSERT INTO ` + tbl + ` (name) VALUES ('after_reopen')`); err != nil {
			t.Fatalf("second INSERT after reopen failed (SMALLSERIAL exhausted?): %v", err)
		}
		var id int64
		if err := db2.QueryRow(`SELECT id FROM ` + tbl + ` WHERE name = 'after_reopen'`).Scan(&id); err != nil {
			t.Fatalf("query after_reopen: %v", err)
		}
		if id < 2 || id > math.MaxInt16 {
			t.Fatalf("after_reopen SMALLSERIAL id = %d, want in [2, %d]", id, math.MaxInt16)
		}
	})

	t.Run("cold_slow_path_batch_triggers_prefetch", func(t *testing.T) {
		mgr, cleanup := openSerialSeqTestManager(t)
		defer cleanup()

		ctx := context.Background()
		const tbl = "seq_cold_batch_prefetch"
		if _, _, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{
			Name:    tbl,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("create collection: %v", err)
		}
		col, err := mgr.OpenCollection(tbl)
		if err != nil {
			t.Fatal(err)
		}
		key := serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"}
		origPersist := persistSerialValueFn
		defer func() {
			evictSerialSeqEntry(key)
			persistSerialValueFn = origPersist
		}()

		var persistCalls atomic.Int64
		prefetchTarget := make(chan int64, 1)
		persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
			if table == tbl && colName == "id" {
				call := persistCalls.Add(1)
				err := origPersist(m, table, colName, val)
				if call == 2 {
					prefetchTarget <- val
				}
				return err
			}
			return origPersist(m, table, colName, val)
		}

		// Cold batch of 40,000 (> 32,768 midpoint of 65,536 block) must schedule async prefetch.
		if start, err := nextSerialValues(ctx, mgr, col, tbl, "id", 40000); err != nil || start != 1 {
			t.Fatalf("cold batch = (%d, %v), want (1, nil)", start, err)
		}
		select {
		case val := <-prefetchTarget:
			if val != 2*serialReserveBlockSize {
				t.Fatalf("prefetch target = %d, want %d", val, 2*serialReserveBlockSize)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("cold slow-path batch crossing midpoint did not schedule async prefetch")
		}
	})
}
