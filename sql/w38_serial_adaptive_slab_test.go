package sql

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestW38_6_SerialMaxBlockSizeForMaxVal(t *testing.T) {
	if got := serialMaxBlockSizeForMaxVal(math.MaxInt16); got != serialReserveSmallBlockSize {
		t.Fatalf("int16 max block=%d want %d", got, serialReserveSmallBlockSize)
	}
	if got := serialMaxBlockSizeForMaxVal(math.MaxInt32); got != serialReserveMaxInt4Block {
		t.Fatalf("int32 max block=%d want %d", got, serialReserveMaxInt4Block)
	}
	if got := serialMaxBlockSizeForMaxVal(math.MaxInt64); got != serialReserveMaxBlockSize {
		t.Fatalf("int64 max block=%d want %d", got, serialReserveMaxBlockSize)
	}
}

func TestW38_6_SerialAdaptiveDoublingAndPersistFailure(t *testing.T) {
	ctx := context.Background()
	db, mgr, cleanup := openTestSQLDB(t)
	defer cleanup()

	origPersist := persistSerialValueFn
	defer func() { persistSerialValueFn = origPersist }()

	var (
		failNext atomic.Bool
		errBoom  = errors.New("injected persist failure")
	)
	persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
		if failNext.Load() {
			return errBoom
		}
		return origPersist(m, table, colName, val)
	}

	mustCreate := func(tbl, colType string) *collections.Collection {
		t.Helper()
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (id %s PRIMARY KEY, v INT)`, tbl, colType)); err != nil {
			t.Fatalf("create %s: %v", tbl, err)
		}
		col, err := mgr.OpenCollection(tbl)
		if err != nil {
			t.Fatalf("get collection %s: %v", tbl, err)
		}
		return col
	}
	getEntry := func(tbl string) *serialSeqEntry {
		t.Helper()
		v, ok := serialSeqFastMap.Load(serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"})
		if !ok {
			t.Fatalf("missing serial entry for %s", tbl)
		}
		return v.(*serialSeqEntry)
	}
	disablePrefetch := func(e *serialSeqEntry) {
		t.Helper()
		e.prefetchWG.Wait()
		e.prefetchActive.Store(true)
		t.Cleanup(func() { e.prefetchActive.Store(false) })
	}
	readEntryState := func(e *serialSeqEntry) (hw, cur, blk int64) {
		e.mu.Lock()
		hw, cur, blk = e.persistedHighWater, e.cur, e.blockSize
		e.mu.Unlock()
		return hw, cur, blk
	}

	// BIGSERIAL: stays at 65536 until persistedHighWater >= 2*65536, does not
	// ratchet on persist error, then doubles up to 1<<20.
	bigCol := mustCreate("w38_big", "BIGSERIAL")
	if _, err := nextSerialValue(ctx, mgr, bigCol, "w38_big", "id"); err != nil {
		t.Fatalf("big first: %v", err)
	}
	e := getEntry("w38_big")
	disablePrefetch(e)
	if hw, _, blk := readEntryState(e); hw != serialReserveBlockSize || blk != serialReserveBlockSize || e.blockSizeAtomic.Load() != serialReserveBlockSize {
		t.Fatalf("after first alloc: hw=%d block=%d atomic=%d", hw, blk, e.blockSizeAtomic.Load())
	}

	// Second refill (hw=65536 < 2*65536) must NOT double yet (1 + 65536 = 65537).
	if _, err := nextSerialValues(ctx, mgr, bigCol, "w38_big", "id", int(serialReserveBlockSize)); err != nil {
		t.Fatalf("big second refill: %v", err)
	}
	if hw, _, blk := readEntryState(e); blk != serialReserveBlockSize || e.blockSizeAtomic.Load() != serialReserveBlockSize {
		t.Fatalf("expected no doubling before 2*blockSize, got hw=%d block=%d atomic=%d", hw, blk, e.blockSizeAtomic.Load())
	} else if hw != 1+serialReserveBlockSize {
		t.Fatalf("expected hw=%d, got %d", 1+serialReserveBlockSize, hw)
	}
	// Third refill (hw=65537 < 2*65536) still must NOT double yet; moves hw to 131073 (>= 2*65536).
	if _, err := nextSerialValues(ctx, mgr, bigCol, "w38_big", "id", int(serialReserveBlockSize)); err != nil {
		t.Fatalf("big third refill: %v", err)
	}
	if hw, _, blk := readEntryState(e); blk != serialReserveBlockSize || e.blockSizeAtomic.Load() != serialReserveBlockSize {
		t.Fatalf("expected no doubling at hw=65537, got hw=%d block=%d atomic=%d", hw, blk, e.blockSizeAtomic.Load())
	} else if hw < 2*serialReserveBlockSize {
		t.Fatalf("expected hw >= %d, got %d", 2*serialReserveBlockSize, hw)
	}

	// Now hw >= 2*65536; fail persist: blockSize and blockSizeAtomic MUST NOT ratchet.
	failNext.Store(true)
	if _, err := nextSerialValues(ctx, mgr, bigCol, "w38_big", "id", int(serialReserveBlockSize)); !errors.Is(err, errBoom) {
		t.Fatalf("expected injected persist error, got %v", err)
	}
	if _, _, blk := readEntryState(e); blk != serialReserveBlockSize || e.blockSizeAtomic.Load() != serialReserveBlockSize {
		t.Fatalf("persist failure ratcheted blockSize: block=%d atomic=%d", blk, e.blockSizeAtomic.Load())
	}

	// Succeed subsequent refills via nextSerialValue and nextSerialValues and verify doubling to 1<<20 cap.
	failNext.Store(false)
	wantBlocks := []int64{131072, 262144, 524288, 1048576, 1048576}
	for i, want := range wantBlocks {
		// Force synchronous refill past current hw.
		hw, cur, _ := readEntryState(e)
		jump := hw - cur + 1
		if jump < 1 {
			jump = 1
		}
		if i == 0 {
			// Advance right up to hw, then allocate 1 via nextSerialValue.
			if rem := hw - cur; rem > 0 {
				if _, err := nextSerialValues(ctx, mgr, bigCol, "w38_big", "id", int(rem)); err != nil {
					t.Fatalf("advance i=%d: %v", i, err)
				}
			}
			if _, err := nextSerialValue(ctx, mgr, bigCol, "w38_big", "id"); err != nil {
				t.Fatalf("nextSerialValue refill i=%d: %v", i, err)
			}
		} else {
			if _, err := nextSerialValues(ctx, mgr, bigCol, "w38_big", "id", int(jump)); err != nil {
				t.Fatalf("nextSerialValues refill i=%d: %v", i, err)
			}
		}
		if _, _, blk := readEntryState(e); blk != want || e.blockSizeAtomic.Load() != want {
			t.Fatalf("step %d: block=%d atomic=%d want %d", i, blk, e.blockSizeAtomic.Load(), want)
		}
	}

	// SERIAL (int32) must cap at serialReserveMaxInt4Block (262144).
	int4Col := mustCreate("w38_int4", "SERIAL")
	if _, err := nextSerialValue(ctx, mgr, int4Col, "w38_int4", "id"); err != nil {
		t.Fatalf("int4 first: %v", err)
	}
	e4 := getEntry("w38_int4")
	disablePrefetch(e4)
	for i := 0; i < 6; i++ {
		hw, cur, _ := readEntryState(e4)
		jump := hw - cur + 1
		if _, err := nextSerialValues(ctx, mgr, int4Col, "w38_int4", "id", int(jump)); err != nil {
			t.Fatalf("int4 refill %d: %v", i, err)
		}
	}
	if _, _, blk := readEntryState(e4); blk != serialReserveMaxInt4Block || e4.blockSizeAtomic.Load() != serialReserveMaxInt4Block {
		t.Fatalf("int4 block=%d atomic=%d want %d", blk, e4.blockSizeAtomic.Load(), serialReserveMaxInt4Block)
	}

	// SMALLSERIAL (int16) must stay at serialReserveSmallBlockSize (4096).
	int2Col := mustCreate("w38_int2", "SMALLSERIAL")
	if _, err := nextSerialValue(ctx, mgr, int2Col, "w38_int2", "id"); err != nil {
		t.Fatalf("int2 first: %v", err)
	}
	e2 := getEntry("w38_int2")
	disablePrefetch(e2)
	for i := 0; i < 4; i++ {
		hw, cur, _ := readEntryState(e2)
		jump := hw - cur + 1
		if _, err := nextSerialValues(ctx, mgr, int2Col, "w38_int2", "id", int(jump)); err != nil {
			t.Fatalf("int2 refill %d: %v", i, err)
		}
	}
	if _, _, blk := readEntryState(e2); blk != serialReserveSmallBlockSize {
		t.Fatalf("int2 block=%d want %d", blk, serialReserveSmallBlockSize)
	}
}

func TestW38_6_SerialAdaptiveDoublingConcurrentRace(t *testing.T) {
	ctx := context.Background()
	db, mgr, cleanup := openTestSQLDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w38_race (id BIGSERIAL PRIMARY KEY, v INT)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("w38_race")
	if err != nil {
		t.Fatalf("col: %v", err)
	}

	const goroutines = 4
	const iters = 200
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		seen = make(map[int64]struct{}, goroutines*iters*4)
	)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				if (gid+i)%2 == 0 {
					v, err := nextSerialValue(ctx, mgr, col, "w38_race", "id")
					if err != nil {
						t.Errorf("nextSerialValue: %v", err)
						return
					}
					mu.Lock()
					if _, dup := seen[v]; dup {
						t.Errorf("duplicate serial id %d", v)
					}
					seen[v] = struct{}{}
					mu.Unlock()
				} else {
					const batch = 2500
					first, err := nextSerialValues(ctx, mgr, col, "w38_race", "id", batch)
					if err != nil {
						t.Errorf("nextSerialValues: %v", err)
						return
					}
					mu.Lock()
					if _, dup := seen[first]; dup {
						t.Errorf("duplicate batch start id %d", first)
					}
					seen[first] = struct{}{}
					mu.Unlock()
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestW38_6_BoundedParallelPKLoadSlabAndRetry(t *testing.T) {
	ctx := context.Background()
	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w38_pk (id INT PRIMARY KEY, payload TEXT) ENGINE = document`); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := conn.mgr.OpenCollection("w38_pk")
	if err != nil {
		t.Fatalf("col: %v", err)
	}
	bigPayload := strings.Repeat("Z", 16<<10)
	liveIDs := []int64{10, 300, 700, 1020}
	for _, id := range liveIDs {
		if _, err := db.ExecContext(ctx, `INSERT INTO w38_pk (id, payload) VALUES ($1, $2)`, id, bigPayload); err != nil {
			t.Fatalf("seed id=%d: %v", id, err)
		}
	}

	rawTx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = rawTx.Abort() }()

	// Force parallel execution even when GOMAXPROCS=1 is passed by test runners.
	if runtime.GOMAXPROCS(0) < 2 {
		prev := runtime.GOMAXPROCS(2)
		t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
	}

	// Build 1024 sorted candidate IDs with only 4 surviving rows carrying 16 KiB payloads.
	const numCandidates = 1024
	ids := make([][]byte, numCandidates)
	for i := 0; i < numCandidates; i++ {
		ids[i] = encodeOrderedUint64Hex(uint64(i) ^ (uint64(1) << 63))
	}
	valSize := int64(unsafe.Sizeof(query.Value{}))
	// Exact loader layout for w38_pk (id, payload) plus synthetic _id and _doc slots.
	schemaColNames := collectionDeclaredColumnNames(col.Meta())
	hasID, hasDoc := false, false
	for _, cn := range schemaColNames {
		if cn == "_id" {
			hasID = true
		} else if cn == "_doc" {
			hasDoc = true
		}
	}
	nCols := int64(len(schemaColNames))
	if !hasID {
		nCols++
	}
	if !hasDoc {
		nCols++
	}
	if nCols != 4 {
		t.Fatalf("expected 4-slot layout (_id, id, payload, _doc), got nCols=%d (schema=%v)", nCols, schemaColNames)
	}
	candidateSlabBytes := int64(numCandidates) * nCols * valSize
	rowHeaderBytes := int64(numCandidates) * 24
	liveBytes := int64(len(liveIDs)) * (int64(len(bigPayload)) + 512)

	// 1. Tight budget where rounded pooled slab class + row headers fit, but
	// candidateSlab + liveBytes > limit and liveBytes <= limit:
	// MUST hit ErrMemoryLimitExceeded on attempt 1 with a pooled slab handle
	// and succeed cleanly on retry-without-slab.
	retryLimit := candidateSlabBytes + rowHeaderBytes + (liveBytes / 2)
	if retryLimit <= liveBytes {
		retryLimit = liveBytes + 8192
	}
	if retryLimit >= candidateSlabBytes+liveBytes {
		t.Fatalf("bad test budget geometry: slab=%d headers=%d live=%d limit=%d", candidateSlabBytes, rowHeaderBytes, liveBytes, retryLimit)
	}
	var (
		retryHookCalls atomic.Int64
		retryHadPooled atomic.Bool
	)
	prevHook := testParallelPKLoadSlabRetryHook
	testParallelPKLoadSlabRetryHook = func(hadPooledSlab bool) {
		retryHookCalls.Add(1)
		if hadPooledSlab {
			retryHadPooled.Store(true)
		}
	}
	t.Cleanup(func() { testParallelPKLoadSlabRetryHook = prevHook })

	batchesBefore := sortedBatchParallelBatches.Load()
	budget := &memBudget{limit: retryLimit}
	tbl, err := loadCollectionRowsByIDsWithOptions(withMultiDMLOmitDoc(ctx), col, rawTx, nil, "w38_pk", "w38_pk", ids, budget, false)
	if err != nil {
		t.Fatalf("expected retry-without-slab to succeed, got %v", err)
	}
	if got := sortedBatchParallelBatches.Load() - batchesBefore; got != 1 {
		t.Fatalf("expected parallel execution (1 parallel batch), got delta=%d", got)
	}
	if got := retryHookCalls.Load(); got != 1 || !retryHadPooled.Load() {
		t.Fatalf("expected 1 retry-without-slab with pooled slab handle, got calls=%d hadPooled=%v", got, retryHadPooled.Load())
	}
	if len(tbl.rows) != len(liveIDs) {
		t.Fatalf("retry rows=%d want %d", len(tbl.rows), len(liveIDs))
	}
	if budget.used <= 0 || budget.used > budget.limit {
		t.Fatalf("budget.used=%d out of (0, %d]", budget.used, budget.limit)
	}
	tbl.releaseOwnedSlab()
	tbl.releaseOwnedIDChunks()

	// 2. Generous budget where candidateSlab + liveBytes fits: succeeds using pooled sharedRowSlab.
	retryHookCalls.Store(0)
	batchesBefore = sortedBatchParallelBatches.Load()
	okBudget := &memBudget{limit: candidateSlabBytes + rowHeaderBytes + liveBytes*2 + 64<<10}
	tbl2, err := loadCollectionRowsByIDsWithOptions(withMultiDMLOmitDoc(ctx), col, rawTx, nil, "w38_pk", "w38_pk", ids, okBudget, false)
	if err != nil {
		t.Fatalf("bounded slab path failed: %v", err)
	}
	if got := sortedBatchParallelBatches.Load() - batchesBefore; got != 1 {
		t.Fatalf("expected parallel execution on generous budget (1 parallel batch), got delta=%d", got)
	}
	if got := retryHookCalls.Load(); got != 0 {
		t.Fatalf("expected 0 retries on generous budget, got %d", got)
	}
	if len(tbl2.rows) != len(liveIDs) {
		t.Fatalf("bounded slab rows=%d want %d", len(tbl2.rows), len(liveIDs))
	}
	if okBudget.used <= 0 || okBudget.used > okBudget.limit {
		t.Fatalf("okBudget.used=%d out of (0, %d]", okBudget.used, okBudget.limit)
	}
	tbl2.releaseOwnedSlab()
	tbl2.releaseOwnedIDChunks()
}
