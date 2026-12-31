package sql

import (
	"context"
	"database/sql/driver"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"treedb.dev/collections"
)

// ============================================================================
// Task 1: Double-buffered async serial high-water prefetch tests
// ============================================================================

func TestW11_3_SerialAsyncPrefetchHidesPersistLatencyAndPreemptionSafe(t *testing.T) {
	t.Run("async_prefetch_hides_persist_latency", func(t *testing.T) {
		mgr, cleanup := openSerialSeqTestManager(t)
		defer cleanup()

		ctx := context.Background()
		const tbl = "w11_3_seq_prefetch_latency"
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
			t.Fatalf("OpenCollection: %v", err)
		}
		key := serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"}

		origPersist := persistSerialValueFn
		defer func() { persistSerialValueFn = origPersist }()
		defer evictSerialSeqEntry(key)

		var persistCalls atomic.Int64
		prefetchEntered := make(chan struct{})
		releasePrefetch := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releasePrefetch) }) }
		defer release()

		persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
			if table == tbl && colName == "id" {
				callNum := persistCalls.Add(1)
				if callNum == 2 {
					close(prefetchEntered)
					<-releasePrefetch
				}
			}
			return origPersist(m, table, colName, val)
		}

		// Phase 1 (deterministic overlap check): allocate 1..triggerVal on
		// a single goroutine, wait until the background prefetch goroutine is
		// blocked inside persistSerialValueFn(2*serialReserveBlockSize), and
		// verify subsequent nextSerialValue calls immediately allocate from the
		// remaining lock-free runway while the 2nd persist is still blocked.
		const total = int(serialReserveBlockSize + serialReserveBlockSize/4)
		seen := make([]atomic.Bool, total+1)
		triggerVal := serialReserveBlockSize - serialReserveBlockSize/2
		for i := int64(1); i <= triggerVal; i++ {
			id, err := nextSerialValue(ctx, mgr, col, tbl, "id")
			if err != nil || id != i {
				t.Fatalf("alloc %d = (%d, %v), want (%d, nil)", i, id, err, i)
			}
			seen[id].Store(true)
		}

		select {
		case <-prefetchEntered:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for async prefetch at %d", triggerVal)
		}

		const overlapProbeCount = 8
		for i := int64(1); i <= overlapProbeCount; i++ {
			wantID := triggerVal + i
			gotCh := make(chan int64, 1)
			errCh := make(chan error, 1)
			go func() {
				id, err := nextSerialValue(ctx, mgr, col, tbl, "id")
				if err != nil {
					errCh <- err
					return
				}
				gotCh <- id
			}()
			select {
			case err := <-errCh:
				t.Fatalf("overlap nextSerialValue #%d failed: %v", i, err)
			case id := <-gotCh:
				if id != wantID {
					t.Fatalf("overlap nextSerialValue #%d = %d, want %d", i, id, wantID)
				}
				seen[id].Store(true)
			case <-time.After(1 * time.Second):
				t.Fatalf("nextSerialValue #%d blocked while async prefetch held persistSerialValueFn", i)
			}
		}

		// Release the 2nd persist and concurrently allocate the rest of 1..6000
		// across 16 workers to verify zero duplicates and exact persist count.
		release()

		const workers = 16
		alreadyAllocated := triggerVal + overlapProbeCount
		remaining := int64(total) - alreadyAllocated

		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		var nextTask atomic.Int64

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					idx := nextTask.Add(1)
					if idx > remaining {
						return
					}
					id, err := nextSerialValue(ctx, mgr, col, tbl, "id")
					if err != nil {
						errCh <- err
						return
					}
					if id < 1 || id > int64(total) {
						errCh <- fmt.Errorf("id out of range: %d (want 1..%d)", id, total)
						return
					}
					if !seen[id].CompareAndSwap(false, true) {
						errCh <- fmt.Errorf("duplicate serial id: %d", id)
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
				t.Fatalf("missing serial id %d", id)
			}
		}

		wantPersists := (int64(total) + serialReserveBlockSize - 1) / serialReserveBlockSize
		if got := persistCalls.Load(); got != wantPersists {
			t.Fatalf("persistCalls = %d, want %d", got, wantPersists)
		}

		// Crash/reopen monotonicity check after eviction drain.
		evictSerialSeqEntry(key)
		afterReopen, err := nextSerialValue(ctx, mgr, col, tbl, "id")
		if err != nil {
			t.Fatalf("nextSerialValue after reopen: %v", err)
		}
		wantAfterReopen := 2*serialReserveBlockSize + 1
		if afterReopen != wantAfterReopen {
			t.Fatalf("afterReopen = %d, want %d", afterReopen, wantAfterReopen)
		}
	})

	t.Run("preemption_stale_hw_guard_and_reset_drain", func(t *testing.T) {
		mgr, cleanup := openSerialSeqTestManager(t)
		defer cleanup()

		ctx := context.Background()
		const tbl = "w11_3_seq_preempt_drain"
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
			t.Fatalf("OpenCollection: %v", err)
		}
		key := serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"}

		origPersist := persistSerialValueFn
		defer func() { persistSerialValueFn = origPersist }()
		origDelete := deletePersistedTableSerialDocsFn
		defer func() { deletePersistedTableSerialDocsFn = origDelete }()
		defer resetTableSerialSequences(mgr, tbl)

		var persistCalls atomic.Int64
		prefetchEntered := make(chan struct{})
		releasePrefetch := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releasePrefetch) }) }
		var resetDone chan struct{}
		// LIFO cleanup order: unblock prefetch -> join started reset goroutine ->
		// final resetTableSerialSequences -> restore hooks -> close mgr.
		defer func() {
			release()
			if resetDone != nil {
				<-resetDone
			}
		}()
		var prefetchFinished atomic.Bool
		var deleteSawUnfinishedPrefetch atomic.Bool

		persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
			if table == tbl && colName == "id" {
				callNum := persistCalls.Add(1)
				if callNum == 2 {
					close(prefetchEntered)
					<-releasePrefetch
					err := origPersist(m, table, colName, val)
					prefetchFinished.Store(true)
					return err
				}
			}
			return origPersist(m, table, colName, val)
		}
		deletePersistedTableSerialDocsFn = func(m *collections.CollectionManager, table string) {
			if table == tbl && !prefetchFinished.Load() {
				deleteSawUnfinishedPrefetch.Store(true)
			}
			origDelete(m, table)
		}

		// Allocate 1..triggerVal to trigger async prefetch for 2*serialReserveBlockSize.
		triggerVal := serialReserveBlockSize - serialReserveBlockSize/2
		for i := int64(1); i <= triggerVal; i++ {
			got, err := nextSerialValue(ctx, mgr, col, tbl, "id")
			if err != nil || got != i {
				t.Fatalf("alloc %d = (%d, %v)", i, got, err)
			}
		}

		// Wait until the async prefetch goroutine is actively blocked inside persistSerialValueFn.
		select {
		case <-prefetchEntered:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for async prefetch at %d", triggerVal)
		}

		// Start resetTableSerialSequences while prefetch is in-flight: reset MUST wait
		// for prefetchWG.Wait() BEFORE calling deletePersistedTableSerialDocsFn!
		resetDone = make(chan struct{})
		go func() {
			defer close(resetDone)
			resetTableSerialSequences(mgr, tbl)
		}()

		select {
		case <-resetDone:
			t.Fatalf("resetTableSerialSequences returned while async prefetch was still in-flight")
		case <-time.After(40 * time.Millisecond):
		}

		// Release prefetch -> reset must drain it, delete persisted docs, and finish cleanly.
		release()
		select {
		case <-resetDone:
		case <-time.After(3 * time.Second):
			t.Fatalf("resetTableSerialSequences timed out waiting for prefetch drain")
		}
		if deleteSawUnfinishedPrefetch.Load() {
			t.Fatalf("deletePersistedTableSerialDocsFn ran before async prefetch finished")
		}
		if serialTableResetActive.Load() != 0 {
			t.Fatalf("serialTableResetActive = %d, want 0", serialTableResetActive.Load())
		}

		// Persisted doc must be gone after reset, and fresh allocation must restart at 1.
		if _, hasPersisted, err := loadPersistedSerialValue(mgr, tbl, "id"); err != nil || hasPersisted {
			t.Fatalf("persisted serial doc survived reset: hasPersisted=%v err=%v", hasPersisted, err)
		}

		// Restore normal counting persist hook and verify stale-hw preemption guard.
		persistCalls.Store(0)
		persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
			if table == tbl && colName == "id" {
				persistCalls.Add(1)
			}
			return origPersist(m, table, colName, val)
		}

		fresh, err := nextSerialValue(ctx, mgr, col, tbl, "id")
		if err != nil || fresh != 1 {
			t.Fatalf("fresh serial after reset = (%d, %v), want (1, nil)", fresh, err)
		}
		if got := persistCalls.Load(); got != 1 {
			t.Fatalf("persistCalls after fresh alloc = %d, want 1", got)
		}

		// Simulate a preempted goroutine invoking startPrefetch/runPrefetch with a stale hw.
		serialSeqMu.RLock()
		e := serialSeqMap[key]
		serialSeqMu.RUnlock()
		if e == nil {
			t.Fatalf("expected active entry for %s", tbl)
		}
		staleHW := serialReserveBlockSize - 1
		if e.prefetchActive.CompareAndSwap(false, true) {
			e.startPrefetch(mgr, tbl, "id", staleHW)
		}
		e.prefetchWG.Wait()
		if e.prefetchActive.Load() {
			t.Fatalf("prefetchActive remained true after stale-hw startPrefetch exit")
		}
		e.runPrefetch(mgr, tbl, "id", staleHW, persistSerialValueFn)
		if got := persistCalls.Load(); got != 1 {
			t.Fatalf("stale-hw guard failed: persistCalls = %d, want 1", got)
		}
	})
}

func TestW11_3_SerialAsyncPrefetchSerializesWithMergeAndCopyReconcile(t *testing.T) {
	t.Run("merge_staged_serial_values_no_disk_regression", func(t *testing.T) {
		mgr, cleanup := openSerialSeqTestManager(t)
		defer cleanup()

		ctx := context.Background()
		const tbl = "w11_3_seq_merge_race"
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
			t.Fatalf("OpenCollection: %v", err)
		}
		key := serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"}

		origPersist := persistSerialValueFn
		defer func() { persistSerialValueFn = origPersist }()
		defer evictSerialSeqEntry(key)

		prefetchEntered := make(chan struct{})
		releasePrefetch := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releasePrefetch) }) }
		var mergeWG sync.WaitGroup
		defer func() {
			release()
			mergeWG.Wait()
		}()
		var persistCalls atomic.Int64
		var persistOrderMu sync.Mutex
		var persistedVals []int64

		persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
			if table == tbl && colName == "id" {
				callNum := persistCalls.Add(1)
				if callNum == 2 {
					close(prefetchEntered)
					<-releasePrefetch
				}
				err := origPersist(m, table, colName, val)
				persistOrderMu.Lock()
				persistedVals = append(persistedVals, val)
				persistOrderMu.Unlock()
				return err
			}
			return origPersist(m, table, colName, val)
		}

		// Trigger async prefetch (block -> 2*block) at block/2.
		triggerVal := serialReserveBlockSize - serialReserveBlockSize/2
		for i := int64(1); i <= triggerVal; i++ {
			if got, err := nextSerialValue(ctx, mgr, col, tbl, "id"); err != nil || got != i {
				t.Fatalf("alloc %d = (%d, %v)", i, got, err)
			}
		}
		select {
		case <-prefetchEntered:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for async prefetch")
		}

		// Launch mergeStagedSerialValues(mergeHigh) while async prefetch is in-flight.
		// Strict prefetchMu serialization MUST block merge until prefetch completes so
		// prefetch can NEVER overwrite mergeHigh on disk.
		mergeHigh := 3 * serialReserveBlockSize
		mergeDone := make(chan error, 1)
		mergeWG.Add(1)
		go func() {
			defer mergeWG.Done()
			mergeDone <- mergeStagedSerialValues(mgr, tbl, map[string]int64{"id": mergeHigh})
		}()

		select {
		case err := <-mergeDone:
			t.Fatalf("mergeStagedSerialValues completed while async prefetch held prefetchMu (err=%v)", err)
		case <-time.After(40 * time.Millisecond):
		}

		release()
		select {
		case err := <-mergeDone:
			if err != nil {
				t.Fatalf("mergeStagedSerialValues: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("mergeStagedSerialValues timed out")
		}

		// Also merge a smaller value (5000 < mergeHigh) and verify disk stays mergeHigh.
		if err := mergeStagedSerialValues(mgr, tbl, map[string]int64{"id": 5000}); err != nil {
			t.Fatalf("mergeStagedSerialValues(5000): %v", err)
		}

		persistedOnDisk, hasPersisted, err := loadPersistedSerialValue(mgr, tbl, "id")
		if err != nil || !hasPersisted {
			t.Fatalf("loadPersistedSerialValue = (%d, %v, %v)", persistedOnDisk, hasPersisted, err)
		}
		if persistedOnDisk != mergeHigh {
			t.Fatalf("disk high-water = %d, want %d (must not regress)", persistedOnDisk, mergeHigh)
		}
		persistOrderMu.Lock()
		gotOrder := append([]int64(nil), persistedVals...)
		persistOrderMu.Unlock()
		if len(gotOrder) != 3 || gotOrder[0] != serialReserveBlockSize || gotOrder[1] != 2*serialReserveBlockSize || gotOrder[2] != mergeHigh {
			t.Fatalf("persist order = %v, want [%d %d %d]", gotOrder, serialReserveBlockSize, 2*serialReserveBlockSize, mergeHigh)
		}

		// Next serial value must advance strictly above mergeHigh.
		next, err := nextSerialValue(ctx, mgr, col, tbl, "id")
		if err != nil || next != mergeHigh+1 {
			t.Fatalf("nextSerialValue after merge = (%d, %v), want (%d, nil)", next, err, mergeHigh+1)
		}
	})

	t.Run("copy_reconcile_serial_highwater_no_disk_regression", func(t *testing.T) {
		mgr, cleanup := openSerialSeqTestManager(t)
		defer cleanup()

		db := OpenDB(mgr)
		defer func() { _ = db.Close() }()

		ctx := context.Background()
		const tbl = "w11_3_seq_copy_reconcile"
		if _, err := db.ExecContext(ctx, `CREATE TABLE `+tbl+` (id BIGSERIAL PRIMARY KEY, name TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		col, err := mgr.OpenCollection(tbl)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		schema := col.Meta().Options.RowSchema
		if schema == nil {
			t.Fatalf("expected RowSchema on %s", tbl)
		}
		key := serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"}

		origPersist := persistSerialValueFn
		defer func() { persistSerialValueFn = origPersist }()
		defer evictSerialSeqEntry(key)

		prefetchEntered := make(chan struct{})
		releasePrefetch := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releasePrefetch) }) }
		var reconcileDone chan struct{}
		defer func() {
			release()
			if reconcileDone != nil {
				<-reconcileDone
			}
		}()
		var persistCalls atomic.Int64

		persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
			if table == tbl && colName == "id" {
				callNum := persistCalls.Add(1)
				if callNum == 2 {
					close(prefetchEntered)
					<-releasePrefetch
				}
			}
			return origPersist(m, table, colName, val)
		}

		// Trigger async prefetch (block -> 2*block) at block/2.
		triggerVal := serialReserveBlockSize - serialReserveBlockSize/2
		for i := int64(1); i <= triggerVal; i++ {
			if got, err := nextSerialValue(ctx, mgr, col, tbl, "id"); err != nil || got != i {
				t.Fatalf("alloc %d = (%d, %v)", i, got, err)
			}
		}
		select {
		case <-prefetchEntered:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for async prefetch")
		}

		// Ingest a row with explicit id=copyID via COPY FROM's IngestFiles path (bypassing
		// nextSerialValue), then reconcile concurrently with in-flight async prefetch.
		copyID := 3 * serialReserveBlockSize
		ndjsonPath := filepath.Join(t.TempDir(), "row_copy.ndjson")
		if err := os.WriteFile(ndjsonPath, []byte(fmt.Sprintf(`{"id":%d,"name":"copied"}`+"\n", copyID)), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if _, err := col.IngestFiles(ctx, []string{ndjsonPath}, collections.IngestFilesOptions{
			Format:  collections.IngestFilesFormatNDJSON,
			Workers: 1,
		}); err != nil {
			t.Fatalf("IngestFiles row_%d: %v", copyID, err)
		}

		reconcileDone = make(chan struct{})
		go func() {
			defer close(reconcileDone)
			reconcileCopySerialHighwater(ctx, mgr, col, tbl, schema)
		}()

		select {
		case <-reconcileDone:
			t.Fatalf("reconcileCopySerialHighwater returned while async prefetch held prefetchMu")
		case <-time.After(40 * time.Millisecond):
		}

		release()
		select {
		case <-reconcileDone:
		case <-time.After(3 * time.Second):
			t.Fatalf("reconcileCopySerialHighwater timed out")
		}

		persistedOnDisk, hasPersisted, err := loadPersistedSerialValue(mgr, tbl, "id")
		if err != nil || !hasPersisted {
			t.Fatalf("loadPersistedSerialValue = (%d, %v, %v)", persistedOnDisk, hasPersisted, err)
		}
		if persistedOnDisk < copyID {
			t.Fatalf("disk high-water = %d, want >= %d", persistedOnDisk, copyID)
		}

		serialSeqMu.RLock()
		e := serialSeqMap[key]
		serialSeqMu.RUnlock()
		e.mu.Lock()
		memHW := e.persistedHighWater
		memCur := e.cur
		e.mu.Unlock()
		if persistedOnDisk < memHW {
			t.Fatalf("disk high-water %d regressed below memory high-water %d", persistedOnDisk, memHW)
		}
		if memCur < copyID {
			t.Fatalf("memory cur = %d, want >= %d", memCur, copyID)
		}

		next, err := nextSerialValue(ctx, mgr, col, tbl, "id")
		if err != nil || next != copyID+1 {
			t.Fatalf("nextSerialValue after copy reconcile = (%d, %v), want (%d, nil)", next, err, copyID+1)
		}
	})
}

// ============================================================================
// Task 2: Authoritative zero-alloc readViewRecord tests
// ============================================================================

func TestW11_3_ReadViewRecordZeroAllocsAndDirectMgrVisibility(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openSerialSeqTestManager(t)
	defer cleanup()

	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w11_3_view_base (id BIGINT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	// 1. Zero allocs when no views exist (both non-tx and active-tx paths).
	if rec, err := readViewRecord(ctx, mgr, "w11_3_view_base"); err != nil || rec != nil {
		t.Fatalf("non-tx readViewRecord(no views) = (%q, %v), want (nil, nil)", rec, err)
	}
	nonTxAllocs := testing.AllocsPerRun(200, func() {
		rec, err := readViewRecord(ctx, mgr, "w11_3_view_base")
		if err != nil || rec != nil {
			t.Fatalf("non-tx readViewRecord failed: rec=%q err=%v", rec, err)
		}
	})
	if nonTxAllocs != 0 {
		t.Fatalf("non-tx readViewRecord(no views) allocs/op = %.1f, want 0", nonTxAllocs)
	}

	c1 := &sqlConn{connector: NewConnector(mgr)}
	drvTx1, err := c1.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		t.Fatalf("c1.BeginTx: %v", err)
	}
	tx1Ctx := &catalogContext{Context: ctx, conn: c1}
	if viewTx(tx1Ctx, mgr) == nil {
		_ = drvTx1.Rollback()
		t.Fatalf("expected non-nil viewTx for active transaction")
	}
	if rec, err := readViewRecord(tx1Ctx, mgr, "w11_3_view_base"); err != nil || rec != nil {
		_ = drvTx1.Rollback()
		t.Fatalf("tx readViewRecord(no views) = (%q, %v), want (nil, nil)", rec, err)
	}
	txAllocs := testing.AllocsPerRun(200, func() {
		rec, err := readViewRecord(tx1Ctx, mgr, "w11_3_view_base")
		if err != nil || rec != nil {
			t.Fatalf("tx readViewRecord failed: rec=%q err=%v", rec, err)
		}
	})
	if txAllocs != 0 {
		_ = drvTx1.Rollback()
		t.Fatalf("tx readViewRecord(no views) allocs/op = %.1f, want 0", txAllocs)
	}

	// 2. Uncommitted CREATE VIEW is immediately visible in the same tx, hidden
	// from other connections, and disappears immediately on ROLLBACK.
	createStmt, err := Parse(`CREATE VIEW w11_3_uncommitted_v AS SELECT id, name FROM w11_3_view_base`)
	if err != nil {
		_ = drvTx1.Rollback()
		t.Fatalf("Parse CREATE VIEW: %v", err)
	}
	if _, err := c1.writeViewInTx(tx1Ctx, createStmt.(*CreateViewStmt), nil); err != nil {
		_ = drvTx1.Rollback()
		t.Fatalf("writeViewInTx: %v", err)
	}
	rec, err := readViewRecord(tx1Ctx, mgr, "w11_3_uncommitted_v")
	if err != nil || len(rec) == 0 {
		_ = drvTx1.Rollback()
		t.Fatalf("uncommitted view not visible in own tx: rec=%q err=%v", rec, err)
	}
	// Separate connection without tx must NOT see the uncommitted view.
	if otherRec, err := readViewRecord(ctx, mgr, "w11_3_uncommitted_v"); err != nil || len(otherRec) != 0 {
		_ = drvTx1.Rollback()
		t.Fatalf("uncommitted view leaked to non-tx reader: rec=%q err=%v", otherRec, err)
	}

	if err := drvTx1.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	// After ROLLBACK, reservedViewsCollection does not exist again -> nil + 0 allocs.
	drvTxAfterRB, err := c1.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx after rollback: %v", err)
	}
	if rec, err := readViewRecord(tx1Ctx, mgr, "w11_3_uncommitted_v"); err != nil || rec != nil {
		_ = drvTxAfterRB.Rollback()
		t.Fatalf("rolled back view still visible: rec=%q err=%v", rec, err)
	}
	afterRBAllocs := testing.AllocsPerRun(200, func() {
		rec, err := readViewRecord(tx1Ctx, mgr, "w11_3_uncommitted_v")
		if err != nil || rec != nil {
			t.Fatalf("readViewRecord after rollback failed: rec=%q err=%v", rec, err)
		}
	})
	_ = drvTxAfterRB.Rollback()
	if afterRBAllocs != 0 {
		t.Fatalf("tx readViewRecord after rollback allocs/op = %.1f, want 0", afterRBAllocs)
	}

	// 2b. SAVEPOINT + CREATE VIEW + ROLLBACK TO SAVEPOINT: uncommitted view must
	// become visible inside the savepoint and disappear with 0 allocs on rollback.
	drvTxSP, err := c1.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx savepoint: %v", err)
	}
	if _, err := c1.ExecContext(ctx, `SAVEPOINT sp_view`, nil); err != nil {
		_ = drvTxSP.Rollback()
		t.Fatalf("SAVEPOINT sp_view: %v", err)
	}
	spViewStmt, err := Parse(`CREATE VIEW w11_3_sp_v AS SELECT id FROM w11_3_view_base`)
	if err != nil {
		_ = drvTxSP.Rollback()
		t.Fatalf("Parse savepoint CREATE VIEW: %v", err)
	}
	if _, err := c1.writeViewInTx(tx1Ctx, spViewStmt.(*CreateViewStmt), nil); err != nil {
		_ = drvTxSP.Rollback()
		t.Fatalf("writeViewInTx in savepoint: %v", err)
	}
	if spRec, err := readViewRecord(tx1Ctx, mgr, "w11_3_sp_v"); err != nil || len(spRec) == 0 {
		_ = drvTxSP.Rollback()
		t.Fatalf("savepoint view not visible before rollback: rec=%q err=%v", spRec, err)
	}
	if _, err := c1.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp_view`, nil); err != nil {
		_ = drvTxSP.Rollback()
		t.Fatalf("ROLLBACK TO SAVEPOINT sp_view: %v", err)
	}
	if spRec, err := readViewRecord(tx1Ctx, mgr, "w11_3_sp_v"); err != nil || spRec != nil {
		_ = drvTxSP.Rollback()
		t.Fatalf("savepoint view still visible after ROLLBACK TO SAVEPOINT: rec=%q err=%v", spRec, err)
	}
	afterSPRBAllocs := testing.AllocsPerRun(200, func() {
		rec, err := readViewRecord(tx1Ctx, mgr, "w11_3_sp_v")
		if err != nil || rec != nil {
			t.Fatalf("readViewRecord after savepoint rollback failed: rec=%q err=%v", rec, err)
		}
	})
	_ = drvTxSP.Rollback()
	if afterSPRBAllocs != 0 {
		t.Fatalf("tx readViewRecord after savepoint rollback allocs/op = %.1f, want 0", afterSPRBAllocs)
	}

	// 3. Direct mgr.CreateCollectionWithStatus(reservedViewsCollection) MUST be
	// immediately visible to readViewRecord (both tx and non-tx, short & >64-byte names).
	if _, _, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{
		Name: reservedViewsCollection,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("direct CreateCollectionWithStatus(%s): %v", reservedViewsCollection, err)
	}
	viewsCol, err := mgr.OpenCollection(reservedViewsCollection)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", reservedViewsCollection, err)
	}
	shortName := "direct_view_short"
	longName := "direct_view_long_" + strings.Repeat("x", 80)
	shortDoc := []byte(`{"name":"direct_view_short","sql":"SELECT 1"}`)
	longDoc := []byte(`{"name":"` + longName + `","sql":"SELECT 2"}`)
	if _, err := viewsCol.InsertBatch([][]byte{[]byte(shortName), []byte(longName)}, [][]byte{shortDoc, longDoc}); err != nil {
		t.Fatalf("InsertBatch direct views: %v", err)
	}

	drvTxDirect, err := c1.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx direct: %v", err)
	}
	defer func() { _ = drvTxDirect.Rollback() }()

	for _, tc := range []struct {
		name string
		want string
	}{
		{shortName, string(shortDoc)},
		{longName, string(longDoc)},
	} {
		gotTx, err := readViewRecord(tx1Ctx, mgr, tc.name)
		if err != nil || string(gotTx) != tc.want {
			t.Fatalf("tx readViewRecord(%q) = (%q, %v), want (%q, nil)", tc.name, gotTx, err, tc.want)
		}
		gotNonTx, err := readViewRecord(ctx, mgr, tc.name)
		if err != nil || string(gotNonTx) != tc.want {
			t.Fatalf("non-tx readViewRecord(%q) = (%q, %v), want (%q, nil)", tc.name, gotNonTx, err, tc.want)
		}
	}
}

// ============================================================================
// Task 3: Sharded read-mostly ParseCache tests
// ============================================================================

func TestW11_3_ParseCacheShardedConcurrentGetZeroAllocs(t *testing.T) {
	// Verify exact total capacity preservation across small, mid, default, and large sizes.
	for _, wantCap := range []int{1, 4, 16, 128, 255, 256, 300, 512, 1024} {
		c := NewParseCache(wantCap)
		var totalCap int
		for i := range c.shards {
			totalCap += int(c.shards[i].cap)
		}
		if totalCap != wantCap {
			t.Fatalf("NewParseCache(%d) totalCap = %d (shards=%d), want exact %d", wantCap, totalCap, len(c.shards), wantCap)
		}
		if wantCap >= parseCacheShards*parseCacheMinShardCap && len(c.shards) != parseCacheShards {
			t.Fatalf("NewParseCache(%d) shards = %d, want %d", wantCap, len(c.shards), parseCacheShards)
		}
	}

	// Verify 5 distinct keys hashing to the SAME shard in NewParseCache(256)
	// (32 shards x 8 slots = 256 exact) all remain resident with zero thrashing.
	defaultCache := NewParseCache(DefaultParseCacheCap)
	if len(defaultCache.shards) != DefaultParseCacheCap/parseCacheMinShardCap {
		t.Fatalf("NewParseCache(%d) shards = %d, want %d", DefaultParseCacheCap, len(defaultCache.shards), DefaultParseCacheCap/parseCacheMinShardCap)
	}
	var sameShardKeys []string
	var sameShardStmts []Stmt
	for k := 0; len(sameShardKeys) < 5; k++ {
		q := fmt.Sprintf("SELECT id FROM collide_%04d WHERE id = $1", k)
		if int(hashSQLString(q)&defaultCache.shardMask) != 0 {
			continue
		}
		stmt, err := defaultCache.Parse(q)
		if err != nil {
			t.Fatalf("defaultCache.Parse(%q): %v", q, err)
		}
		sameShardKeys = append(sameShardKeys, q)
		sameShardStmts = append(sameShardStmts, stmt)
	}
	for i, q := range sameShardKeys {
		got, ok := defaultCache.Get(q)
		if !ok || got != sameShardStmts[i] {
			t.Fatalf("same-shard key %d (%q) evicted prematurely from NewParseCache(256): ok=%v", i, q, ok)
		}
	}

	// Use 512 capacity (64 shards x 8 slots) to exercise full 64-shard distribution.
	cache := NewParseCache(512)
	if len(cache.shards) != parseCacheShards {
		t.Fatalf("NewParseCache(512) shards = %d, want %d", len(cache.shards), parseCacheShards)
	}

	// Build 64 distinct queries covering all 64 shards (1 query per shard) so every
	// shard is exercised under concurrent traffic without birthday-paradox eviction.
	const numQueries = 64
	queries := make([]string, numQueries)
	wantStmts := make([]Stmt, numQueries)
	filled := make([]bool, parseCacheShards)
	remainingShards := parseCacheShards
	for k := 0; remainingShards > 0; k++ {
		q := fmt.Sprintf("SELECT id, val FROM tbl_%04d WHERE id = $1", k)
		shardIdx := int(hashSQLString(q) & cache.shardMask)
		if filled[shardIdx] {
			continue
		}
		filled[shardIdx] = true
		stmt, err := cache.Parse(q)
		if err != nil {
			t.Fatalf("Parse query %q: %v", q, err)
		}
		queries[shardIdx] = q
		wantStmts[shardIdx] = stmt
		remainingShards--
	}

	// Verify 0 allocs/op on Get hit.
	allocs := testing.AllocsPerRun(500, func() {
		s, ok := cache.Get(queries[17])
		if !ok || s != wantStmts[17] {
			t.Fatalf("Get hit mismatch: ok=%v", ok)
		}
	})
	if allocs != 0 {
		t.Fatalf("ParseCache.Get allocs/op = %.1f, want 0", allocs)
	}

	// Verify 64-goroutine concurrent Get executes with zero races and exact hits.
	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				qi := (gid + i) % numQueries
				s, ok := cache.Get(queries[qi])
				if !ok || s != wantStmts[qi] {
					errCh <- fmt.Errorf("goroutine %d iter %d query %d: ok=%v stmtMatch=%v", gid, i, qi, ok, s == wantStmts[qi])
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Verify Put clones sqlStr so mutating the caller's underlying []byte backing an
	// unsafe.String key after Put cannot corrupt or alias the cached key.
	const origSQL = "SELECT id FROM cloned_key_tbl WHERE id = 1"
	buf := []byte(origSQL)
	sCloned, err := ParseUncached(origSQL)
	if err != nil {
		t.Fatalf("ParseUncached: %v", err)
	}
	aliasedKey := unsafe.String(&buf[0], len(buf))
	cache.Put(aliasedKey, sCloned)
	for i := range buf {
		buf[i] = 'Z'
	}
	gotCloned, ok := cache.Get(origSQL)
	if !ok || gotCloned != sCloned {
		t.Fatalf("cloned key lookup failed after caller buffer mutation: ok=%v", ok)
	}
	if _, leaked := cache.Get(string(buf)); leaked {
		t.Fatalf("mutated caller buffer erroneously matched cached entry")
	}

	// Verify clock second-chance eviction preserves recently accessed entry in a small cache.
	small := NewParseCache(4)
	for i := 0; i < 4; i++ {
		q := fmt.Sprintf("SELECT %d FROM clock_t", i)
		if _, err := small.Parse(q); err != nil {
			t.Fatalf("small.Parse(%d): %v", i, err)
		}
	}
	// Mark entry 0 as hot (referenced=true).
	if _, ok := small.Get("SELECT 0 FROM clock_t"); !ok {
		t.Fatalf("expected entry 0 in small cache")
	}
	// Inserting entry 4 should give entry 0 a second chance and evict entry 1 instead!
	if _, err := small.Parse("SELECT 4 FROM clock_t"); err != nil {
		t.Fatalf("small.Parse(4): %v", err)
	}
	if _, ok := small.Get("SELECT 0 FROM clock_t"); !ok {
		t.Fatalf("expected hot entry 0 to survive second-chance clock eviction")
	}
	if _, ok := small.Get("SELECT 1 FROM clock_t"); ok {
		t.Fatalf("expected cold entry 1 to be evicted by clock hand")
	}

	// Verify concurrent Get + Put + Clear under -race.
	raceCache := NewParseCache(64)
	var rwg sync.WaitGroup
	for g := 0; g < 32; g++ {
		rwg.Add(1)
		go func(gid int) {
			defer rwg.Done()
			for i := 0; i < 500; i++ {
				q := queries[(gid*7+i)%numQueries]
				switch i % 20 {
				case 0:
					if gid == 0 {
						raceCache.Clear()
					}
				case 1, 2:
					raceCache.Put(q, wantStmts[(gid*7+i)%numQueries])
				default:
					if s, ok := raceCache.Get(q); ok && s != wantStmts[(gid*7+i)%numQueries] {
						t.Errorf("mismatched stmt for %q", q)
						return
					}
				}
			}
		}(g)
	}
	rwg.Wait()

	raceCache.Clear()
	for _, q := range queries {
		if _, ok := raceCache.Get(q); ok {
			t.Fatalf("entry %q survived Clear()", q)
		}
	}
}

// ============================================================================
// A/B Benchmarks (compile identically on origin/main and W11-3 branch)
// ============================================================================

func BenchmarkW11_3_NextSerialValueParallel64(b *testing.B) {
	b.Run("PacedWith2msPersist", func(b *testing.B) {
		mgr, cleanup := openSerialSeqTestManager(b)
		defer cleanup()

		ctx := context.Background()
		const tbl = "bench_w11_3_serial_paced"
		if _, _, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{
			Name: tbl,
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			b.Fatalf("create collection: %v", err)
		}
		col, err := mgr.OpenCollection(tbl)
		if err != nil {
			b.Fatalf("OpenCollection: %v", err)
		}
		origPersist := persistSerialValueFn
		defer func() { persistSerialValueFn = origPersist }()
		defer evictSerialSeqEntry(serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"})
		persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
			if table == tbl && colName == "id" {
				// Realistic ~2ms durable fdatasync cost observed in P4 pprof.
				time.Sleep(2 * time.Millisecond)
			}
			return origPersist(m, table, colName, val)
		}

		// Prime initial block so timing reflects steady-state refill overlap.
		if _, err := nextSerialValue(ctx, mgr, col, tbl, "id"); err != nil {
			b.Fatalf("prime: %v", err)
		}

		p := runtime.GOMAXPROCS(0)
		mult := (64 + p - 1) / p
		if mult < 1 {
			mult = 1
		}
		var totalCallNs atomic.Int64
		var maxCallNs atomic.Int64
		b.SetParallelism(mult)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				// Simulate non-serial per-tx work (~250us per worker across 64
				// workers => ~256k ops/s, so 1024-ID prefetch runway is ~4ms > 2ms).
				time.Sleep(250 * time.Microsecond)
				t0 := time.Now()
				if _, err := nextSerialValue(ctx, mgr, col, tbl, "id"); err != nil {
					b.Errorf("nextSerialValue: %v", err)
					return
				}
				d := time.Since(t0).Nanoseconds()
				totalCallNs.Add(d)
				for {
					cur := maxCallNs.Load()
					if d <= cur || maxCallNs.CompareAndSwap(cur, d) {
						break
					}
				}
			}
		})
		b.StopTimer()
		if b.N > 0 {
			b.ReportMetric(float64(totalCallNs.Load())/float64(b.N), "call_ns/op")
			b.ReportMetric(float64(maxCallNs.Load())/1e3, "max_call_us")
		}
	})

	b.Run("DurableInsert64", func(b *testing.B) {
		mgr, cleanup := openSerialSeqTestManager(b)
		defer cleanup()

		db := OpenDB(mgr)
		defer func() { _ = db.Close() }()
		db.SetMaxOpenConns(64)
		db.SetMaxIdleConns(64)

		const tbl = "bench_w11_3_serial_insert"
		if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id BIGSERIAL PRIMARY KEY, name TEXT)`); err != nil {
			b.Fatalf("CREATE TABLE: %v", err)
		}
		defer resetTableSerialSequences(mgr, tbl)

		// Prime initial serial block.
		if _, err := db.Exec(`INSERT INTO ` + tbl + ` (name) VALUES ('init')`); err != nil {
			b.Fatalf("prime INSERT: %v", err)
		}

		p := runtime.GOMAXPROCS(0)
		mult := (64 + p - 1) / p
		if mult < 1 {
			mult = 1
		}
		b.SetParallelism(mult)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := db.Exec(`INSERT INTO ` + tbl + ` (name) VALUES ('payload')`); err != nil {
					b.Errorf("INSERT: %v", err)
					return
				}
			}
		})
	})
}

func BenchmarkW11_3_ParseCacheGetParallel64(b *testing.B) {
	cache := NewParseCache(512)
	const numQueries = 64
	queries := make([]string, numQueries)
	for i := 0; i < numQueries; i++ {
		queries[i] = fmt.Sprintf(
			"SELECT id, balance, status FROM accounts_%02d WHERE id = $1 AND status = $2",
			i,
		)
		if _, err := cache.Parse(queries[i]); err != nil {
			b.Fatalf("Parse query %d: %v", i, err)
		}
	}

	p := runtime.GOMAXPROCS(0)
	mult := (64 + p - 1) / p
	if mult < 1 {
		mult = 1
	}
	b.SetParallelism(mult)
	b.ReportAllocs()
	b.ResetTimer()
	var workerSeq atomic.Uint64
	b.RunParallel(func(pb *testing.PB) {
		idx := int(workerSeq.Add(1))
		for pb.Next() {
			q := queries[idx&(numQueries-1)]
			idx++
			if _, ok := cache.Get(q); !ok {
				b.Errorf("cache miss for %q", q)
				return
			}
		}
	})
}

func BenchmarkW11_3_ReadViewRecordNoViews(b *testing.B) {
	ctx := context.Background()
	mgr, cleanup := openSerialSeqTestManager(b)
	defer cleanup()

	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()
	if _, err := db.ExecContext(ctx, `CREATE TABLE bench_w11_3_accounts (id BIGINT PRIMARY KEY, balance BIGINT)`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}

	c := &sqlConn{connector: NewConnector(mgr)}
	drvTx, err := c.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		b.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = drvTx.Rollback() }()
	viewCtx := &catalogContext{Context: ctx, conn: c}

	// Sanity check before timing.
	if rec, err := readViewRecord(viewCtx, mgr, "bench_w11_3_accounts"); err != nil || rec != nil {
		b.Fatalf("readViewRecord warmup = (%q, %v), want (nil, nil)", rec, err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := readViewRecord(viewCtx, mgr, "bench_w11_3_accounts"); err != nil {
			b.Fatalf("readViewRecord: %v", err)
		}
	}
}
