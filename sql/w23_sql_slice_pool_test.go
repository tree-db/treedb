package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func w23_4_openTestDB(tb testing.TB) (*Connector, *stdsql.DB) {
	tb.Helper()
	dc, err := (&treedbDriver{}).OpenConnector(tb.TempDir())
	if err != nil {
		tb.Fatalf("OpenConnector: %v", err)
	}
	conn := dc.(*Connector)
	db := stdsql.OpenDB(conn)
	tb.Cleanup(func() {
		_ = db.Close()
		_ = conn.Close()
	})
	return conn, db
}

func w23_4_buildValuesSQL(count int, offset int) string {
	var sb strings.Builder
	sb.WriteString("VALUES ")
	for i := 0; i < count; i++ {
		if i > 0 {
			sb.WriteString(", ")
		}
		fmt.Fprintf(&sb, "(%d, 'row_%d')", offset+i, offset+i)
	}
	return sb.String()
}

func w23_4_buildMultiInsertSQL(table string, startID, count int) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "INSERT INTO %s (id, val, tag) VALUES ", table)
	for i := 0; i < count; i++ {
		if i > 0 {
			sb.WriteString(", ")
		}
		id := startID + i
		fmt.Fprintf(&sb, "(%d, %d, 't_%d')", id, id*10, id)
	}
	return sb.String()
}

func w23_4_buildSelectForUpdateInSQL(table string, startID, count int) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "SELECT id, val FROM %s WHERE id IN (", table)
	for i := 0; i < count; i++ {
		if i > 0 {
			sb.WriteString(", ")
		}
		fmt.Fprintf(&sb, "%d", startID+i)
	}
	sb.WriteString(") FOR UPDATE")
	return sb.String()
}

func TestW23_4_RowLockBatchEntriesPool_ScrubAndCap(t *testing.T) {
	// Zero/negative capacity returns nil, nil.
	if ptr, s := acquireRowLockBatchEntries(0); ptr != nil || s != nil {
		t.Fatalf("acquireRowLockBatchEntries(0) = (%v, %v), want (nil, nil)", ptr, s)
	}

	// Over-cap request must not be pooled.
	overPtr, overS := acquireRowLockBatchEntries(rowLockBatchEntriesPoolMaxCap + 1)
	if overPtr != nil || cap(overS) != rowLockBatchEntriesPoolMaxCap+1 || len(overS) != 0 {
		t.Fatalf("over-cap acquire = (ptr=%v, len=%d, cap=%d), want (nil, 0, %d)", overPtr, len(overS), cap(overS), rowLockBatchEntriesPoolMaxCap+1)
	}
	overS = append(overS, collections.RowLockBatchEntry{ID: []byte("over"), Acquired: true})
	releaseRowLockBatchEntries(overPtr, overS)
	if overS[:cap(overS)][0].ID != nil {
		t.Fatalf("over-cap release did not scrub entry")
	}

	// Normal pooled acquire + full-capacity scrubbing even when caller passes len==0 slice header.
	ptr, dst := acquireRowLockBatchEntries(100)
	if ptr == nil || cap(dst) < 100 || cap(dst) > rowLockBatchEntriesPoolMaxCap || len(dst) != 0 {
		t.Fatalf("acquireRowLockBatchEntries(100) = (ptr=%v, len=%d, cap=%d)", ptr, len(dst), cap(dst))
	}
	written := append(dst, collections.RowLockBatchEntry{
		ID:       []byte("k1"),
		PrevMode: collections.RowLockModeShare,
		HadLock:  true,
		Acquired: true,
	}, collections.RowLockBatchEntry{
		ID:       []byte("k2"),
		PrevMode: collections.RowLockModeUpdate,
		HadLock:  true,
		Acquired: true,
	})
	// Simulate defer receiving nil entries (e.g. LockKeysForReadCommittedRefreshBatch errored
	// after writing into dst's backing array): release MUST still scrub (*ptr)[:cap(*ptr)].
	releaseRowLockBatchEntries(ptr, nil)
	backing := (*ptr)[:cap(*ptr)]
	for i := range backing {
		if backing[i].ID != nil || backing[i].Acquired || backing[i].HadLock {
			t.Fatalf("slot %d not scrubbed after nil-slice release: %+v", i, backing[i])
		}
	}
	if len(*ptr) != 0 {
		t.Fatalf("len(*ptr) = %d after release, want 0", len(*ptr))
	}
	_ = written

	// Release when s grew beyond rowLockBatchEntriesPoolMaxCap scrubs both s and *ptr.
	ptr2, dst2 := acquireRowLockBatchEntries(64)
	if ptr2 == nil {
		t.Fatalf("expected pooled ptr2")
	}
	_ = append(dst2, collections.RowLockBatchEntry{ID: []byte("old"), Acquired: true})
	big := make([]collections.RowLockBatchEntry, 1, rowLockBatchEntriesPoolMaxCap+16)
	big[0] = collections.RowLockBatchEntry{ID: []byte("big"), Acquired: true}
	releaseRowLockBatchEntries(ptr2, big)
	if big[0].ID != nil {
		t.Fatalf("big slice was not scrubbed")
	}
	if cap(*ptr2) > rowLockBatchEntriesPoolMaxCap {
		t.Fatalf("*ptr2 retained oversized cap %d", cap(*ptr2))
	}
}

func TestW23_4_RCLockBatchEntries_TrackerLifecycleAndSQL(t *testing.T) {
	ctx := context.Background()
	conn, db := w23_4_openTestDB(t)

	if _, err := db.ExecContext(ctx, `CREATE TABLE w23_4_rc_items (
		id BIGINT PRIMARY KEY,
		val BIGINT NOT NULL,
		tag TEXT NOT NULL
	) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, w23_4_buildMultiInsertSQL("w23_4_rc_items", 1, 256)); err != nil {
		t.Fatalf("seed INSERT: %v", err)
	}

	// 1. Direct stmtRowLockTracker lifecycle: initial >32 pooled lock, restoreAll retry reuse,
	//    second-batch lock (:324 pooled path), fast-append growth detaching recordsPoolPtr,
	//    and backwards merge growth (:406) detaching recordsPoolPtr.
	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	batch1 := make([][]byte, 64)
	for i := range batch1 {
		batch1[i] = encodeInt64PKID(int64(i*2 + 1)) // odd IDs: 1, 3, ..., 127
	}
	batch2 := make([][]byte, 64)
	for i := range batch2 {
		batch2[i] = encodeInt64PKID(int64(i*2 + 2)) // even IDs: 2, 4, ..., 128 (interleaved -> merge growth!)
	}
	batch3 := make([][]byte, 64)
	for i := range batch3 {
		batch3[i] = encodeInt64PKID(int64(129 + i)) // strictly greater -> fast-append growth!
	}

	var tracker stmtRowLockTracker
	tracker.init(tx, "w23_4_rc_items")
	defer tracker.release()

	live1, _, err := tracker.lockIDsSorted(ctx, batch1)
	if err != nil || len(live1) != len(batch1) {
		t.Fatalf("lockIDsSorted(batch1): live=%d err=%v", len(live1), err)
	}
	if tracker.recordsPoolPtr == nil {
		t.Fatalf("expected tracker.recordsPoolPtr != nil for 64-ID initial lock")
	}
	firstPoolPtr := tracker.recordsPoolPtr

	// restoreAll() must restore locks and retain pooled slice for retry reuse.
	tracker.restoreAll()
	if tracker.len() != 0 {
		t.Fatalf("expected tracker.len() == 0 after restoreAll, got %d", tracker.len())
	}
	if tracker.recordsPoolPtr != firstPoolPtr {
		t.Fatalf("expected restoreAll to retain recordsPoolPtr for retry reuse")
	}

	// Retry reuses the same pooled backing slice.
	live1Retry, _, err := tracker.lockIDsSorted(ctx, batch1)
	if err != nil || len(live1Retry) != len(batch1) {
		t.Fatalf("retry lockIDsSorted(batch1): live=%d err=%v", len(live1Retry), err)
	}
	if tracker.recordsPoolPtr != firstPoolPtr {
		t.Fatalf("retry did not reuse recordsPoolPtr")
	}

	// Constrain cap to len(batch1) so the second 64-ID call deterministically
	// triggers :406 merge growth reallocation even if sync.Pool returned a larger slice.
	tracker.records = tracker.records[:len(tracker.records):len(tracker.records)]
	// Second call with interleaved 64 IDs exercises :324 pooled batch + :406 merge growth.
	live2, _, err := tracker.lockIDsSorted(ctx, batch2)
	if err != nil || len(live2) != len(batch2) {
		t.Fatalf("lockIDsSorted(batch2): live=%d err=%v", len(live2), err)
	}
	if tracker.len() != 128 {
		t.Fatalf("expected tracker.len() == 128 after merge, got %d", tracker.len())
	}
	if tracker.recordsPoolPtr != nil {
		t.Fatalf("expected recordsPoolPtr == nil after merge growth reallocation")
	}
	// Verify old pooled slice was scrubbed immediately on detachment.
	oldBacking := (*firstPoolPtr)[:cap(*firstPoolPtr)]
	for i := range oldBacking {
		if oldBacking[i].ID != nil || oldBacking[i].Acquired {
			t.Fatalf("detached firstPoolPtr slot %d not scrubbed: %+v", i, oldBacking[i])
		}
	}

	// Reset and test fast-append growth detaching recordsPoolPtr.
	tracker.restoreAll()
	tracker.release()
	tracker.init(tx, "w23_4_rc_items")
	if _, _, err := tracker.lockIDsSorted(ctx, batch1); err != nil {
		t.Fatalf("fast-append setup lockIDsSorted(batch1): %v", err)
	}
	if tracker.recordsPoolPtr == nil {
		t.Fatalf("expected pooled recordsPoolPtr before fast-append")
	}
	appendPoolPtr := tracker.recordsPoolPtr
	tracker.records = tracker.records[:len(tracker.records):len(tracker.records)]
	if _, _, err := tracker.lockIDsSorted(ctx, batch3); err != nil {
		t.Fatalf("fast-append lockIDsSorted(batch3): %v", err)
	}
	if tracker.len() != 128 {
		t.Fatalf("expected tracker.len() == 128 after fast-append, got %d", tracker.len())
	}
	if tracker.recordsPoolPtr != nil {
		t.Fatalf("expected recordsPoolPtr == nil after fast-append growth reallocation")
	}
	appendOld := (*appendPoolPtr)[:cap(*appendPoolPtr)]
	for i := range appendOld {
		if appendOld[i].ID != nil || appendOld[i].Acquired {
			t.Fatalf("fast-append detached pool slot %d not scrubbed: %+v", i, appendOld[i])
		}
	}
	tracker.restoreAll()
	tracker.release()
	if err := tx.Abort(); err != nil {
		t.Fatalf("tx.Abort: %v", err)
	}

	// 2. End-to-end SQL: SELECT ... FOR UPDATE (>32 rows) + UPDATE ... FROM (VALUES ...) commit & rollback.
	sqlTx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	rows, err := sqlTx.QueryContext(ctx, w23_4_buildSelectForUpdateInSQL("w23_4_rc_items", 1, 64))
	if err != nil {
		_ = sqlTx.Rollback()
		t.Fatalf("SELECT FOR UPDATE: %v", err)
	}
	gotRows := 0
	for rows.Next() {
		var id, val int64
		if err := rows.Scan(&id, &val); err != nil {
			_ = rows.Close()
			_ = sqlTx.Rollback()
			t.Fatalf("Scan: %v", err)
		}
		gotRows++
	}
	if err := rows.Close(); err != nil {
		_ = sqlTx.Rollback()
		t.Fatalf("rows.Close: %v", err)
	}
	if gotRows != 64 {
		_ = sqlTx.Rollback()
		t.Fatalf("SELECT FOR UPDATE returned %d rows, want 64", gotRows)
	}
	if _, err := sqlTx.ExecContext(ctx, w22_1_buildUpdateFromValuesSQL("w23_4_rc_items", 1, 64, 5)); err != nil {
		_ = sqlTx.Rollback()
		t.Fatalf("UPDATE FROM VALUES commit tx: %v", err)
	}
	if err := sqlTx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// Rollback path: UPDATE FROM VALUES (>32 rows) rolled back must restore locks and values.
	rbTx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx rollback: %v", err)
	}
	if _, err := rbTx.ExecContext(ctx, w22_1_buildUpdateFromValuesSQL("w23_4_rc_items", 1, 64, 100)); err != nil {
		_ = rbTx.Rollback()
		t.Fatalf("UPDATE FROM VALUES rollback tx: %v", err)
	}
	if err := rbTx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	var gotVal int64
	if err := db.QueryRowContext(ctx, `SELECT val FROM w23_4_rc_items WHERE id = 1`).Scan(&gotVal); err != nil {
		t.Fatalf("verify val: %v", err)
	}
	if gotVal != 15 {
		t.Fatalf("row 1 val = %d, want 15 (10 + 5, rollback 100 discarded)", gotVal)
	}

	// 3. Concurrent -race stress: disjoint ranges of SELECT FOR UPDATE + UPDATE FROM VALUES.
	const workers = 4
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			startID := 1 + w*40
			selSQL := w23_4_buildSelectForUpdateInSQL("w23_4_rc_items", startID, 40)
			updSQL := w22_1_buildUpdateFromValuesSQL("w23_4_rc_items", startID, 40, 1)
			for iter := 0; iter < 5; iter++ {
				wtx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					errCh <- err
					return
				}
				r, err := wtx.QueryContext(ctx, selSQL)
				if err != nil {
					_ = wtx.Rollback()
					errCh <- err
					return
				}
				cnt := 0
				for r.Next() {
					var id, val int64
					if err := r.Scan(&id, &val); err != nil {
						_ = r.Close()
						_ = wtx.Rollback()
						errCh <- err
						return
					}
					cnt++
				}
				_ = r.Close()
				if cnt != 40 {
					_ = wtx.Rollback()
					errCh <- fmt.Errorf("worker %d got %d rows, want 40", w, cnt)
					return
				}
				if _, err := wtx.ExecContext(ctx, updSQL); err != nil {
					_ = wtx.Rollback()
					errCh <- err
					return
				}
				if err := wtx.Commit(); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent RC worker failed: %v", err)
	}
}

func TestW23_4_EvalValuesListWithOptions_PooledRowsAndErrorCleanup(t *testing.T) {
	ctx := context.Background()

	parsed1, err := Parse(w23_4_buildValuesSQL(64, 1))
	if err != nil {
		t.Fatalf("Parse values 1: %v", err)
	}
	sel1 := parsed1.(*SelectStmt)

	parsed2, err := Parse(w23_4_buildValuesSQL(64, 1000))
	if err != nil {
		t.Fatalf("Parse values 2: %v", err)
	}
	sel2 := parsed2.(*SelectStmt)

	ec := &extendedExecCtx{
		ctx:    ctx,
		budget: newMemBudget(query.QueryOptions{}),
	}

	// 1. usePool=true attaches both pooledRows and pooledSlab and releases/scrubs cleanly.
	tbl1, err := ec.evalValuesListWithOptions(sel1, nil, true, "v", []string{"id", "tag"})
	if err != nil {
		t.Fatalf("evalValuesListWithOptions(usePool=true): %v", err)
	}
	if tbl1.pooledRows == nil || tbl1.pooledSlab == nil {
		t.Fatalf("expected pooledRows and pooledSlab attached: pooledRows=%v pooledSlab=%v", tbl1.pooledRows, tbl1.pooledSlab)
	}
	if len(tbl1.rows) != 64 || tbl1.rows[0][0].I64 != 1 || tbl1.rows[63][1].AsString() != "row_64" {
		t.Fatalf("unexpected tbl1 rows: len=%d first=%+v last=%+v", len(tbl1.rows), tbl1.rows[0], tbl1.rows[63])
	}
	rowsHandle := tbl1.pooledRows
	tbl1.releaseOwnedSlab()
	if tbl1.pooledRows != nil || tbl1.pooledSlab != nil || tbl1.rows != nil {
		t.Fatalf("releaseOwnedSlab did not clear tbl1 fields")
	}
	scrubbed := (*rowsHandle)[:cap(*rowsHandle)]
	for i, r := range scrubbed {
		if r != nil {
			t.Fatalf("pooledRows slot %d not scrubbed after releaseOwnedSlab: %+v", i, r)
		}
	}

	// 2. Consecutive pooled call sees fresh values with zero aliasing.
	tbl2, err := ec.evalValuesListWithOptions(sel2, nil, true, "v", []string{"id", "tag"})
	if err != nil {
		t.Fatalf("evalValuesListWithOptions(sel2): %v", err)
	}
	if tbl2.pooledRows == nil || len(tbl2.rows) != 64 || tbl2.rows[0][0].I64 != 1000 || tbl2.rows[63][1].AsString() != "row_1063" {
		t.Fatalf("unexpected tbl2 rows: len=%d first=%+v last=%+v", len(tbl2.rows), tbl2.rows[0], tbl2.rows[63])
	}
	tbl2.releaseOwnedSlab()

	// 3. usePool=false must NOT attach pooledRows or pooledSlab.
	tblUnpooled, err := ec.evalValuesListWithOptions(sel1, nil, false, "v", []string{"id", "tag"})
	if err != nil {
		t.Fatalf("evalValuesListWithOptions(usePool=false): %v", err)
	}
	if tblUnpooled.pooledRows != nil || tblUnpooled.pooledSlab != nil {
		t.Fatalf("usePool=false unexpectedly attached pool handles: pooledRows=%v pooledSlab=%v", tblUnpooled.pooledRows, tblUnpooled.pooledSlab)
	}

	// 4. Error paths (row width mismatch and ErrMemoryLimitExceeded) must return pooledRows via defer.
	badSel := *sel1
	badSel.Values = [][]Expr{sel1.Values[0], sel1.Values[1], {sel1.Values[0][0]}}
	if badTbl, err := ec.evalValuesListWithOptions(&badSel, nil, true, "v", nil); err == nil || badTbl != nil {
		t.Fatalf("expected width error, got tbl=%v err=%v", badTbl, err)
	}

	ecTight := &extendedExecCtx{
		ctx:    ctx,
		budget: &memBudget{limit: 64},
	}
	if tightTbl, err := ecTight.evalValuesListWithOptions(sel1, nil, true, "v", nil); !errors.Is(err, query.ErrMemoryLimitExceeded) || tightTbl != nil {
		t.Fatalf("expected ErrMemoryLimitExceeded, got tbl=%v err=%v", tightTbl, err)
	}

	// 5. Concurrent -race check across pooled evalValuesListWithOptions + releaseOwnedSlab.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, err := Parse(w23_4_buildValuesSQL(64, g*100+1))
			if err != nil {
				errCh <- err
				return
			}
			sel := p.(*SelectStmt)
			localEC := &extendedExecCtx{ctx: ctx, budget: newMemBudget(query.QueryOptions{})}
			for iter := 0; iter < 20; iter++ {
				tbl, err := localEC.evalValuesListWithOptions(sel, nil, true, "v", []string{"id", "tag"})
				if err != nil {
					errCh <- err
					return
				}
				wantFirst := int64(g*100 + 1)
				if len(tbl.rows) != 64 || tbl.rows[0][0].I64 != wantFirst {
					tbl.releaseOwnedSlab()
					errCh <- fmt.Errorf("goroutine %d saw %d, want %d", g, tbl.rows[0][0].I64, wantFirst)
					return
				}
				tbl.releaseOwnedSlab()
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent evalValuesListWithOptions failed: %v", err)
	}
}

func TestW23_4_PrepareInsertRowSchemaCore_MultiRowSlicePool(t *testing.T) {
	ctx := context.Background()
	conn, db := w23_4_openTestDB(t)

	if _, err := db.ExecContext(ctx, `CREATE TABLE w23_4_ins (
		id BIGINT PRIMARY KEY,
		val BIGINT NOT NULL,
		tag TEXT NOT NULL
	) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	col, err := conn.mgr.OpenCollection("w23_4_ins")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	schema := col.Meta().Options.RowSchema

	// 1. Pooled multi-row INSERTs across numRows = 2, 1024, 4096.
	for _, numRows := range []int{2, 1024, 4096} {
		parsed, err := Parse(w23_4_buildMultiInsertSQL("w23_4_ins", 1, numRows))
		if err != nil {
			t.Fatalf("Parse(%d): %v", numRows, err)
		}
		stmt := parsed.(*InsertStmt)
		ids, rowVals, lease, err := prepareInsertRowSchemaCore(ctx, conn.mgr, col, schema, stmt, nil, -1, true)
		if err != nil {
			t.Fatalf("prepareInsertRowSchemaCore(%d): %v", numRows, err)
		}
		if lease.single != nil {
			lease.release()
			t.Fatalf("numRows=%d: expected lease.single == nil", numRows)
		}
		if lease.idsPoolPtr == nil || lease.rowValsPoolPtr == nil {
			lease.release()
			t.Fatalf("numRows=%d: expected pooled idsPoolPtr and rowValsPoolPtr", numRows)
		}
		if len(ids) != numRows || len(rowVals) != numRows {
			lease.release()
			t.Fatalf("numRows=%d: got ids=%d rowVals=%d", numRows, len(ids), len(rowVals))
		}
		idsPtr := lease.idsPoolPtr
		rvPtr := lease.rowValsPoolPtr

		lease.release()
		if lease.idsPoolPtr != nil || lease.rowValsPoolPtr != nil {
			t.Fatalf("numRows=%d: release did not nil pool pointers", numRows)
		}
		idsBacking := (*idsPtr)[:cap(*idsPtr)]
		for i, b := range idsBacking {
			if b != nil {
				t.Fatalf("numRows=%d: idsPoolPtr slot %d not scrubbed", numRows, i)
			}
		}
		rvBacking := (*rvPtr)[:cap(*rvPtr)]
		for i, r := range rvBacking {
			if r != nil {
				t.Fatalf("numRows=%d: rowValsPoolPtr slot %d not scrubbed", numRows, i)
			}
		}
	}

	// 2. Unpooled multi-row INSERT must NOT attach pool pointers.
	parsedUnpooled, err := Parse(w23_4_buildMultiInsertSQL("w23_4_ins", 1, 4))
	if err != nil {
		t.Fatalf("Parse unpooled: %v", err)
	}
	idsU, rvU, leaseU, err := prepareInsertRowSchemaCore(ctx, conn.mgr, col, schema, parsedUnpooled.(*InsertStmt), nil, -1, false)
	if err != nil {
		t.Fatalf("prepareInsertRowSchemaCore unpooled: %v", err)
	}
	if leaseU.idsPoolPtr != nil || leaseU.rowValsPoolPtr != nil || len(idsU) != 4 || len(rvU) != 4 {
		t.Fatalf("unexpected unpooled state: idsPtr=%v rvPtr=%v len=(%d,%d)", leaseU.idsPoolPtr, leaseU.rowValsPoolPtr, len(idsU), len(rvU))
	}

	// 3. Error rollback path (mid-batch NOT NULL violation) must release & scrub pooled slices via defer.
	var badSB strings.Builder
	badSB.WriteString("INSERT INTO w23_4_ins (id, val, tag) VALUES ")
	for i := 0; i < 64; i++ {
		if i > 0 {
			badSB.WriteString(", ")
		}
		if i == 63 {
			fmt.Fprintf(&badSB, "(%d, NULL, 'bad')", i+1)
		} else {
			fmt.Fprintf(&badSB, "(%d, %d, 'ok_%d')", i+1, i*10, i)
		}
	}
	parsedErr, err := Parse(badSB.String())
	if err != nil {
		t.Fatalf("Parse err insert: %v", err)
	}
	_, _, errLease, err := prepareInsertRowSchemaCore(ctx, conn.mgr, col, schema, parsedErr.(*InsertStmt), nil, -1, true)
	if err == nil {
		t.Fatalf("expected NOT NULL error on row 63")
	}
	if errLease.idsPoolPtr != nil || errLease.rowValsPoolPtr != nil {
		t.Fatalf("error path did not release multi-row slice pool pointers: idsPtr=%v rvPtr=%v", errLease.idsPoolPtr, errLease.rowValsPoolPtr)
	}

	// 4. Concurrent -race stress across goroutines.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, err := Parse(w23_4_buildMultiInsertSQL("w23_4_ins", g*1000+1, 64))
			if err != nil {
				errCh <- err
				return
			}
			st := p.(*InsertStmt)
			for iter := 0; iter < 20; iter++ {
				ids, rvs, l, err := prepareInsertRowSchemaCore(ctx, conn.mgr, col, schema, st, nil, -1, true)
				if err != nil {
					errCh <- err
					return
				}
				if len(ids) != 64 || len(rvs) != 64 || rvs[0][0].Int64 != int64(g*1000+1) {
					l.release()
					errCh <- fmt.Errorf("goroutine %d saw unexpected row0 id %d", g, rvs[0][0].Int64)
					return
				}
				l.release()
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent prepareInsertRowSchemaCore failed: %v", err)
	}
}

func BenchmarkW23_4_StmtRowLockTracker_LockIDsSorted_128(b *testing.B) {
	ctx := context.Background()
	conn, db := w23_4_openTestDB(b)
	if _, err := db.ExecContext(ctx, `CREATE TABLE w23_4_bench_lock (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, tag TEXT NOT NULL) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, w23_4_buildMultiInsertSQL("w23_4_bench_lock", 1, 128)); err != nil {
		b.Fatalf("seed: %v", err)
	}
	ids := make([][]byte, 128)
	for i := range ids {
		ids[i] = encodeInt64PKID(int64(i + 1))
	}
	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		b.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Warm transaction row-lock map and pool.
	warm := acquirePooledStmtRowLockTracker(tx, "w23_4_bench_lock")
	if _, _, err := warm.raw().lockIDsSorted(ctx, ids); err != nil {
		b.Fatalf("warm lockIDsSorted: %v", err)
	}
	releasePooledStmtRowLockTracker(warm)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p := acquirePooledStmtRowLockTracker(tx, "w23_4_bench_lock")
		if _, _, err := p.raw().lockIDsSorted(ctx, ids); err != nil {
			releasePooledStmtRowLockTracker(p)
			b.Fatalf("lockIDsSorted: %v", err)
		}
		releasePooledStmtRowLockTracker(p)
	}
}

func BenchmarkW23_4_EvalValuesListPooled_128(b *testing.B) {
	ctx := context.Background()
	parsed, err := Parse(w23_4_buildValuesSQL(128, 1))
	if err != nil {
		b.Fatalf("Parse: %v", err)
	}
	sel := parsed.(*SelectStmt)
	ec := &extendedExecCtx{ctx: ctx, budget: newMemBudget(query.QueryOptions{})}

	// Warm pools.
	warm, err := ec.evalValuesListWithOptions(sel, nil, true, "v", []string{"id", "tag"})
	if err != nil {
		b.Fatalf("warm evalValuesListWithOptions: %v", err)
	}
	warm.releaseOwnedSlab()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ec.budget.used = 0
		tbl, err := ec.evalValuesListWithOptions(sel, nil, true, "v", []string{"id", "tag"})
		if err != nil {
			b.Fatalf("evalValuesListWithOptions: %v", err)
		}
		tbl.releaseOwnedSlab()
	}
}

func BenchmarkW23_4_PrepareInsertRowSchemaCore_MultiRow_128(b *testing.B) {
	ctx := context.Background()
	conn, db := w23_4_openTestDB(b)
	if _, err := db.ExecContext(ctx, `CREATE TABLE w23_4_bench_ins (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, tag TEXT NOT NULL) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	col, err := conn.mgr.OpenCollection("w23_4_bench_ins")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	schema := col.Meta().Options.RowSchema
	parsed, err := Parse(w23_4_buildMultiInsertSQL("w23_4_bench_ins", 1, 128))
	if err != nil {
		b.Fatalf("Parse: %v", err)
	}
	stmt := parsed.(*InsertStmt)

	// Warm pools.
	_, _, warmLease, err := prepareInsertRowSchemaCore(ctx, conn.mgr, col, schema, stmt, nil, -1, true)
	if err != nil {
		b.Fatalf("warm prepareInsertRowSchemaCore: %v", err)
	}
	warmLease.release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, lease, err := prepareInsertRowSchemaCore(ctx, conn.mgr, col, schema, stmt, nil, -1, true)
		if err != nil {
			b.Fatalf("prepareInsertRowSchemaCore: %v", err)
		}
		lease.release()
	}
}
