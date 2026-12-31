package sql

import (
	"context"
	"errors"
	"fmt"
	"math"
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

	// BIGSERIAL: stays at 65536 until persistedHighWater >= 2*65536, does not
	// ratchet on persist error, then doubles up to 1<<20.
	bigCol := mustCreate("w38_big", "BIGSERIAL")
	if _, err := nextSerialValue(ctx, mgr, bigCol, "w38_big", "id"); err != nil {
		t.Fatalf("big first: %v", err)
	}
	e := getEntry("w38_big")
	if e.persistedHighWater != serialReserveBlockSize || e.blockSize != serialReserveBlockSize || e.blockSizeAtomic.Load() != serialReserveBlockSize {
		t.Fatalf("after first alloc: hw=%d block=%d atomic=%d", e.persistedHighWater, e.blockSize, e.blockSizeAtomic.Load())
	}

	// Second refill (hw=65536 < 2*65536) must NOT double yet (1 + 65536 = 65537).
	if _, err := nextSerialValues(ctx, mgr, bigCol, "w38_big", "id", int(serialReserveBlockSize)); err != nil {
		t.Fatalf("big second refill: %v", err)
	}
	if e.blockSize != serialReserveBlockSize || e.blockSizeAtomic.Load() != serialReserveBlockSize {
		t.Fatalf("expected no doubling before 2*blockSize, got block=%d atomic=%d", e.blockSize, e.blockSizeAtomic.Load())
	}
	if e.persistedHighWater != 1+serialReserveBlockSize {
		t.Fatalf("expected hw=%d, got %d", 1+serialReserveBlockSize, e.persistedHighWater)
	}
	// Third refill (hw=65537 < 2*65536) still must NOT double yet; moves hw to 131073 (>= 2*65536).
	if _, err := nextSerialValues(ctx, mgr, bigCol, "w38_big", "id", int(serialReserveBlockSize)); err != nil {
		t.Fatalf("big third refill: %v", err)
	}
	if e.blockSize != serialReserveBlockSize || e.blockSizeAtomic.Load() != serialReserveBlockSize {
		t.Fatalf("expected no doubling at hw=65537, got block=%d atomic=%d", e.blockSize, e.blockSizeAtomic.Load())
	}
	if e.persistedHighWater < 2*serialReserveBlockSize {
		t.Fatalf("expected hw >= %d, got %d", 2*serialReserveBlockSize, e.persistedHighWater)
	}

	// Now hw >= 2*65536; fail persist: blockSize and blockSizeAtomic MUST NOT ratchet.
	failNext.Store(true)
	if _, err := nextSerialValues(ctx, mgr, bigCol, "w38_big", "id", int(serialReserveBlockSize)); !errors.Is(err, errBoom) {
		t.Fatalf("expected injected persist error, got %v", err)
	}
	if e.blockSize != serialReserveBlockSize || e.blockSizeAtomic.Load() != serialReserveBlockSize {
		t.Fatalf("persist failure ratcheted blockSize: block=%d atomic=%d", e.blockSize, e.blockSizeAtomic.Load())
	}

	// Succeed subsequent refills via nextSerialValue and nextSerialValues and verify doubling to 1<<20 cap.
	failNext.Store(false)
	wantBlocks := []int64{131072, 262144, 524288, 1048576, 1048576}
	for i, want := range wantBlocks {
		// Force synchronous refill past current hw.
		jump := e.persistedHighWater - e.cur + 1
		if jump < 1 {
			jump = 1
		}
		if i == 0 {
			// Advance right up to hw, then allocate 1 via nextSerialValue.
			if rem := e.persistedHighWater - e.cur; rem > 0 {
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
		if e.blockSize != want || e.blockSizeAtomic.Load() != want {
			t.Fatalf("step %d: block=%d atomic=%d want %d", i, e.blockSize, e.blockSizeAtomic.Load(), want)
		}
	}

	// SERIAL (int32) must cap at serialReserveMaxInt4Block (262144).
	int4Col := mustCreate("w38_int4", "SERIAL")
	if _, err := nextSerialValue(ctx, mgr, int4Col, "w38_int4", "id"); err != nil {
		t.Fatalf("int4 first: %v", err)
	}
	e4 := getEntry("w38_int4")
	for i := 0; i < 6; i++ {
		jump := e4.persistedHighWater - e4.cur + 1
		if _, err := nextSerialValues(ctx, mgr, int4Col, "w38_int4", "id", int(jump)); err != nil {
			t.Fatalf("int4 refill %d: %v", i, err)
		}
	}
	if e4.blockSize != serialReserveMaxInt4Block || e4.blockSizeAtomic.Load() != serialReserveMaxInt4Block {
		t.Fatalf("int4 block=%d atomic=%d want %d", e4.blockSize, e4.blockSizeAtomic.Load(), serialReserveMaxInt4Block)
	}

	// SMALLSERIAL (int16) must stay at serialReserveSmallBlockSize (4096).
	int2Col := mustCreate("w38_int2", "SMALLSERIAL")
	if _, err := nextSerialValue(ctx, mgr, int2Col, "w38_int2", "id"); err != nil {
		t.Fatalf("int2 first: %v", err)
	}
	e2 := getEntry("w38_int2")
	for i := 0; i < 4; i++ {
		jump := e2.persistedHighWater - e2.cur + 1
		if _, err := nextSerialValues(ctx, mgr, int2Col, "w38_int2", "id", int(jump)); err != nil {
			t.Fatalf("int2 refill %d: %v", i, err)
		}
	}
	if e2.blockSize != serialReserveSmallBlockSize {
		t.Fatalf("int2 block=%d want %d", e2.blockSize, serialReserveSmallBlockSize)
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

	// Build 1024 sorted candidate IDs with only 4 surviving rows carrying 16 KiB payloads.
	const numCandidates = 1024
	ids := make([][]byte, numCandidates)
	for i := 0; i < numCandidates; i++ {
		ids[i] = encodeOrderedUint64Hex(uint64(i) ^ (uint64(1) << 63))
	}
	valSize := int64(unsafe.Sizeof(query.Value{}))
	effSchema := col.Meta().Options.RowSchema
	if effSchema == nil && col.Meta().Options.DocumentConstraints != nil {
		effSchema = docConstraintsEffectiveRowSchema(col.Meta().Options.DocumentConstraints)
	}
	nCols := int64(2) // fallback: _id, _doc
	if effSchema != nil {
		nCols = int64(len(effSchema.Columns) + 1)
	}
	candidateSlabBytes := int64(numCandidates) * nCols * valSize
	liveBytes := int64(len(liveIDs)) * (int64(len(bigPayload)) + 512)

	// 1. Tight budget where candidateSlab + liveBytes > limit, but liveBytes <= limit:
	// MUST trigger ErrMemoryLimitExceeded with sharedRowSlab and succeed cleanly on retry-without-slab.
	retryLimit := candidateSlabBytes + (liveBytes / 2)
	if retryLimit <= liveBytes {
		retryLimit = liveBytes + 8192
	}
	if retryLimit >= candidateSlabBytes+liveBytes {
		t.Fatalf("bad test budget geometry: slab=%d live=%d limit=%d", candidateSlabBytes, liveBytes, retryLimit)
	}
	budget := &memBudget{limit: retryLimit}
	tbl, err := loadCollectionRowsByIDsWithOptions(withMultiDMLOmitDoc(ctx), col, rawTx, nil, "w38_pk", "w38_pk", ids, budget, false)
	if err != nil {
		t.Fatalf("expected retry-without-slab to succeed, got %v", err)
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
	okBudget := &memBudget{limit: candidateSlabBytes + liveBytes*2 + 64<<10}
	tbl2, err := loadCollectionRowsByIDsWithOptions(withMultiDMLOmitDoc(ctx), col, rawTx, nil, "w38_pk", "w38_pk", ids, okBudget, false)
	if err != nil {
		t.Fatalf("bounded slab path failed: %v", err)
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
