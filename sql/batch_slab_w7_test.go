package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func w7_1385_openNativeCOWDB(tb testing.TB) (*treedb.DB, *Connector, *stdsql.DB) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, tb.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.DisableBackgroundPrune = true
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	conn := NewConnector(mgr)
	db := stdsql.OpenDB(conn)
	tb.Cleanup(func() {
		_ = db.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = owner.Close()
	})
	return owner, conn, db
}

func w7_1385_cowStatUint64(tb testing.TB, owner *treedb.DB, key string) uint64 {
	tb.Helper()
	stats := owner.Stats()
	raw, ok := stats[key]
	if !ok {
		return 0
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		tb.Fatalf("parse stat %s=%q: %v", key, raw, err)
	}
	return v
}

func w7_1385_buildInsertSQL(table string, startID, n int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "INSERT INTO %s (id, balance, tag, active) VALUES ", table)
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		id := startID + i
		fmt.Fprintf(&b, "(%d, %d, 'row_%d', %t)", id, id*100, id, id%2 == 0)
	}
	return b.String()
}

func w7_1385_buildUpdateFromValuesSQL(table string, startID, n int, deltaOffset int64) string {
	var b strings.Builder
	fmt.Fprintf(&b, "UPDATE %s SET balance = balance + v.delta FROM (VALUES ", table)
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		id := startID + i
		delta := int64((i%50)+1) + deltaOffset
		fmt.Fprintf(&b, "(%d, %d)", id, delta)
	}
	fmt.Fprintf(&b, ") AS v(id, delta) WHERE %s.id = v.id", table)
	return b.String()
}

func TestW7_1385_ExtractPointIDSetFixedPKSlabAllocs(t *testing.T) {
	const n = 1024
	list := make([]Expr, n)
	for i := 0; i < n; i++ {
		// Unsorted order to exercise canonical sort + dedup too.
		v := int64(n - i)
		list[i] = &LiteralExpr{Val: query.Int64Value(v)}
	}
	where := &InExpr{
		Child: &IdentExpr{Parts: []string{"id"}},
		List:  list,
	}
	schema := &collections.RowSchema{
		OrderedPrimaryKeyIDs: true,
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "balance", Type: collections.RowColInt64},
		},
	}

	ids, ok, err := extractPointIDSetPredicateForSchema(where, nil, schema, "accounts", "")
	if err != nil || !ok || len(ids) != n {
		t.Fatalf("extractPointIDSetPredicateForSchema: ok=%v len=%d err=%v", ok, len(ids), err)
	}
	for i := 0; i < n; i++ {
		want, encOK := encodePKQueryValueForSeek(schema.Columns[0], query.Int64Value(int64(i+1)))
		if !encOK {
			t.Fatalf("encodePKQueryValueForSeek(%d) failed", i+1)
		}
		if !bytes.Equal(ids[i], want) {
			t.Fatalf("ids[%d]=%q want %q", i, ids[i], want)
		}
		if cap(ids[i]) != 16 {
			t.Fatalf("ids[%d] cap=%d want 16 (3-index cap clamp)", i, cap(ids[i]))
		}
	}

	// Verify uint64 and float64 fixed-width PKs, NULL skipping, and deduplication.
	for _, colType := range []collections.RowColumnType{collections.RowColUint64, collections.RowColFloat64} {
		s := &collections.RowSchema{
			OrderedPrimaryKeyIDs: true,
			Columns: []collections.RowColumnDef{
				{Name: "id", Type: colType, PrimaryKey: true},
			},
		}
		var itemList []Expr
		if colType == collections.RowColUint64 {
			itemList = []Expr{
				&LiteralExpr{Val: query.NullValue()},
				&LiteralExpr{Val: query.Int64Value(20)},
				&LiteralExpr{Val: query.Uint64Value(5)},
				&LiteralExpr{Val: query.Uint64Value(20)},
			}
		} else {
			itemList = []Expr{
				&LiteralExpr{Val: query.NullValue()},
				&LiteralExpr{Val: query.Float64Value(2.5)},
				&LiteralExpr{Val: query.Float64Value(-1.25)},
				&LiteralExpr{Val: query.Float64Value(2.5)},
			}
		}
		w := &InExpr{Child: &IdentExpr{Parts: []string{"id"}}, List: itemList}
		got, gOK, gErr := extractPointIDSetPredicateForSchema(w, nil, s, "t", "")
		if gErr != nil || !gOK || len(got) != 2 {
			t.Fatalf("colType=%v: ok=%v len=%d err=%v", colType, gOK, len(got), gErr)
		}
		for idx, raw := range got {
			if len(raw) != 16 || cap(raw) != 16 {
				t.Fatalf("colType=%v idx=%d len=%d cap=%d want 16/16", colType, idx, len(raw), cap(raw))
			}
		}
		if bytes.Compare(got[0], got[1]) >= 0 {
			t.Fatalf("colType=%v not sorted ascending: %q >= %q", colType, got[0], got[1])
		}
	}

	// Allocation gate: 1024 fixed-width 16B PKs must allocate <= 4 byte slabs
	// (plus ids header + sort closure = <= 6 total allocs), not >= 1024!
	allocs := testing.AllocsPerRun(5, func() {
		got, gOK, gErr := extractPointIDSetPredicateForSchema(where, nil, schema, "accounts", "")
		if gErr != nil || !gOK || len(got) != n {
			t.Fatalf("unexpected result: ok=%v len=%d err=%v", gOK, len(got), gErr)
		}
	})
	if allocs > 6 {
		t.Fatalf("extractPointIDSetPredicateForSchema(1024 int64 PKs) allocs=%.1f, want <= 6 (slab-allocated 16B seek keys)", allocs)
	}
}

func TestW7_1385_UpdateOpsSlabPoolAndLease(t *testing.T) {
	cases := []struct {
		n       int
		wantOK  bool
		wantIdx int
		wantCap int
	}{
		{-1, false, 0, 0},
		{0, false, 0, 0},
		{1, true, 0, 16},
		{16, true, 0, 16},
		{17, true, 1, 32},
		{1024, true, 6, 1024},
		{65536, true, updateOpsSlabPoolCount - 1, 65536},
		{65537, false, 0, 0},
	}
	for _, tc := range cases {
		idx, capGot, ok := updateOpsSlabPoolClass(tc.n)
		if ok != tc.wantOK || idx != tc.wantIdx || capGot != tc.wantCap {
			t.Fatalf("updateOpsSlabPoolClass(%d) = (%d, %d, %v), want (%d, %d, %v)",
				tc.n, idx, capGot, ok, tc.wantIdx, tc.wantCap, tc.wantOK)
		}
	}

	// Oversized slabs must stay unpooled (handle == nil).
	big, bigH := getPooledUpdateOpsSlab(maxPooledUpdateOpsSlabLen + 1)
	if len(big) != maxPooledUpdateOpsSlabLen+1 || bigH != nil {
		t.Fatalf("oversized slab: len=%d h=%v, want unpooled", len(big), bigH)
	}

	// Verify inline + overflow lease slots (>8) respect 3-index usedLen cap and clear every slot on release.
	var lease updateOpsLease
	handles := make([]*pooledUpdateOpsSlab, 0, 10)
	colDef := &collections.RowColumnDef{Name: "balance", Type: collections.RowColInt64}
	for i := 0; i < 10; i++ {
		s, h := getPooledUpdateOpsSlab(17)
		if h == nil || len(s) != 17 || cap(s) != len(s) || cap(h.buf) != 32 || h.usedLen != 17 {
			t.Fatalf("chunk %d invalid: len=%d cap=%d h=%+v", i, len(s), cap(s), h)
		}
		for j := range s {
			s[j] = compiledUpdateOp{
				Path:     fmt.Sprintf("col_%d_%d", i, j),
				Kind:     updateOpInc,
				DeltaI64: int64(j + 1),
				Val:      query.StringValue("secret"),
				RowCol:   colDef,
			}
		}
		lease.add(h)
		handles = append(handles, h)
	}
	if lease.isEmpty() {
		t.Fatalf("expected non-empty lease")
	}
	lease.release()
	if !lease.isEmpty() {
		t.Fatalf("expected empty lease after release")
	}
	for i, h := range handles {
		if h.usedLen != 0 {
			t.Fatalf("handle %d usedLen=%d want 0 after release", i, h.usedLen)
		}
		for j, op := range h.buf[:cap(h.buf)] {
			if op.Path != "" || op.Kind != 0 || op.DeltaI64 != 0 || op.RowCol != nil || op.Val.Bytes != nil {
				t.Fatalf("handle %d slot %d not cleared after release: %+v", i, j, op)
			}
		}
	}
	lease.release() // idempotent

	// Verify usedLen == 0 fallback clears the full classCap.
	_, hf := getPooledUpdateOpsSlab(17)
	if hf == nil || cap(hf.buf) != 32 {
		t.Fatalf("getPooledUpdateOpsSlab(17) fallback: h=%+v", hf)
	}
	for j := range hf.buf[:cap(hf.buf)] {
		hf.buf[j] = compiledUpdateOp{
			Path:     fmt.Sprintf("tail_%d", j),
			Kind:     updateOpInc,
			DeltaI64: int64(j + 1),
			Val:      query.StringValue("secret"),
			RowCol:   colDef,
		}
	}
	hf.usedLen = 0
	putPooledUpdateOpsSlab(hf)
	for j, op := range hf.buf[:cap(hf.buf)] {
		if op.Path != "" || op.Kind != 0 || op.DeltaI64 != 0 || op.RowCol != nil || op.Val.Bytes != nil {
			t.Fatalf("fallback slot %d not cleared after putPooledUpdateOpsSlab: %+v", j, op)
		}
	}

	// Tight budget must fall back to exact unpooled when rounded class exceeds budget.
	opSize := int64(unsafe.Sizeof(compiledUpdateOp{}))
	tightBudget := &memBudget{limit: 20 * opSize}
	slab, h := acquireUpdateOpsSlabForBudget(tightBudget, 17, 1, true)
	if len(slab) != 17 || h != nil {
		t.Fatalf("tight budget rounded class (32) should fall back to exact unpooled: len=%d h=%v", len(slab), h)
	}
}

func TestW7_1385_TxSelectValueChunkerPoolAndRelease(t *testing.T) {
	// 1. Pooled chunker borrows from valuesSlabPools, cap-clamps, and clears all slots on release.
	vc := txSelectValueChunker{cols: 3, usePool: true}
	first := vc.alloc(0, 0)
	if len(first) != 3 || cap(first) != 3 || vc.hasPooledHandles() {
		t.Fatalf("first row should be exact unpooled: len=%d cap=%d pooled=%v", len(first), cap(first), vc.hasPooledHandles())
	}
	for i := 0; i < 40; i++ {
		s := vc.alloc(0, 0)
		if len(s) != 3 || cap(s) != 3 {
			t.Fatalf("row %d len=%d cap=%d want 3/3", i, len(s), cap(s))
		}
		s[0] = query.Int64Value(int64(i))
		s[1] = query.StringValue(fmt.Sprintf("val_%d", i))
		s[2] = query.BoolValue(i%2 == 0)
	}
	if !vc.hasPooledHandles() {
		t.Fatalf("expected pooled handles after 40 rows")
	}
	captured := append([]*pooledValuesSlab(nil), vc.handles...)
	releaseFn := vc.detachRelease()
	if releaseFn == nil {
		t.Fatalf("expected non-nil detachRelease func")
	}
	if vc.hasPooledHandles() || vc.buf != nil {
		t.Fatalf("detachRelease did not reset chunker ownership")
	}
	releaseFn()
	for hi, h := range captured {
		for si, v := range h.buf[:cap(h.buf)] {
			if v.Kind != 0 || v.Bytes != nil || v.Elems != nil || v.I64 != 0 {
				t.Fatalf("handle %d slot %d not cleared after release: %+v", hi, si, v)
			}
		}
	}
	releaseFn() // idempotent second call

	// 2. Tight memory budget must fall back to exact unpooled when rounded pool class doesn't fit.
	valBytes := int64(unsafe.Sizeof(query.Value{}))
	// cols=3, startRows=16 => need=48, rounded classCap=64.
	// Allow 50 values (< 64 classCap) in budget -> must fall back to exact unpooled (0 handles).
	tightVC := txSelectValueChunker{cols: 3, usePool: true}
	_ = tightVC.alloc(50*valBytes, 0) // row 0 exact
	_ = tightVC.alloc(50*valBytes, 0) // row 1 allocates exact 48 unpooled (64*valBytes > 50*valBytes)
	if tightVC.hasPooledHandles() {
		t.Fatalf("tight budget borrowed rounded pool class exceeding maxMem-memUsed")
	}
	if len(tightVC.buf) != txSelectValChunkStartRows*3 {
		t.Fatalf("tight budget exact chunk len=%d want %d", len(tightVC.buf), txSelectValChunkStartRows*3)
	}
	tightVC.release()

	// 3. End-to-end executeSelectInTxWithPool with ORDER BY exercises pooled orderChunker
	// + pooled valChunker + releaseValues hook cleanly.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, conn, db := w7_1385_openNativeCOWDB(t)
	if _, err := db.ExecContext(ctx, `CREATE TABLE sel_w7 (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, tag TEXT NOT NULL, active BOOLEAN NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.ExecContext(ctx, w7_1385_buildInsertSQL("sel_w7", 1, 64)); err != nil {
		t.Fatalf("seed: %v", err)
	}
	col, err := conn.mgr.OpenCollection("sel_w7")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}
	parsed, err := Parse(`SELECT id, balance, tag FROM sel_w7 ORDER BY balance DESC`)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	sel := parsed.(*SelectStmt)
	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	_, res, releaseValues, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx, nil, sel, nil, query.QueryOptions{}, true)
	if err != nil {
		t.Fatalf("executeSelectInTxWithPool: %v", err)
	}
	if releaseValues == nil {
		t.Fatalf("expected non-nil releaseValues for 64-row pooled select")
	}
	if len(res.Rows) != 64 {
		releaseValues()
		t.Fatalf("rows=%d want 64", len(res.Rows))
	}
	if res.Rows[0].Values[0].I64 != 64 || res.Rows[63].Values[0].I64 != 1 {
		releaseValues()
		t.Fatalf("ORDER BY DESC mismatch: first=%d last=%d", res.Rows[0].Values[0].I64, res.Rows[63].Values[0].I64)
	}
	releaseValues()
	releaseValues() // idempotent
}

func TestW7_1385_TxInsertAndReturningParity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, _, db := w7_1385_openNativeCOWDB(t)
	db.SetMaxOpenConns(8)

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE transfers_w7 (
			id BIGINT PRIMARY KEY,
			balance BIGINT NOT NULL CHECK (balance >= 0),
			tag TEXT NOT NULL,
			active BOOLEAN NOT NULL
		) ENGINE = row
	`); err != nil {
		t.Fatalf("create table: %v", err)
	}

	const batchSize = 1024
	// 1. Transactional INSERT (execInsertInTx)
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	res, err := tx.ExecContext(ctx, w7_1385_buildInsertSQL("transfers_w7", 1, batchSize))
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx1 insert: %v", err)
	}
	if n, _ := res.RowsAffected(); n != batchSize {
		_ = tx.Rollback()
		t.Fatalf("tx1 rows affected=%d want %d", n, batchSize)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx1 commit: %v", err)
	}

	// 2. Transactional INSERT ... RETURNING (execInsertReturningInTx)
	tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("begin tx2: %v", err)
	}
	rows, err := tx2.QueryContext(ctx, w7_1385_buildInsertSQL("transfers_w7", batchSize+1, batchSize)+" RETURNING id, balance, tag, active")
	if err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 insert returning: %v", err)
	}
	seen := 0
	for rows.Next() {
		var (
			id, bal int64
			tag     string
			active  bool
		)
		if err := rows.Scan(&id, &bal, &tag, &active); err != nil {
			_ = rows.Close()
			_ = tx2.Rollback()
			t.Fatalf("scan returning row %d: %v", seen, err)
		}
		wantID := int64(batchSize + 1 + seen)
		if id != wantID || bal != wantID*100 || tag != fmt.Sprintf("row_%d", wantID) || active != (wantID%2 == 0) {
			_ = rows.Close()
			_ = tx2.Rollback()
			t.Fatalf("returning row %d mismatch: got (%d,%d,%q,%v)", seen, id, bal, tag, active)
		}
		seen++
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		_ = tx2.Rollback()
		t.Fatalf("rows.Err: %v", err)
	}
	_ = rows.Close()
	if seen != batchSize {
		_ = tx2.Rollback()
		t.Fatalf("returning count=%d want %d", seen, batchSize)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("tx2 commit: %v", err)
	}

	// 3. Error path (CHECK violation) + concurrent tx inserts under -race
	txErr, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("begin txErr: %v", err)
	}
	if _, err := txErr.ExecContext(ctx, `INSERT INTO transfers_w7 (id, balance, tag, active) VALUES (90001, 10, 'ok', true), (90002, -5, 'bad', false)`); err == nil {
		_ = txErr.Rollback()
		t.Fatalf("expected CHECK violation error")
	}
	_ = txErr.Rollback()

	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for g := 0; g < 4; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			base := 10000 + g*256
			gtx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				errCh <- err
				return
			}
			if _, err := gtx.ExecContext(ctx, w7_1385_buildInsertSQL("transfers_w7", base, 128)); err != nil {
				_ = gtx.Rollback()
				errCh <- err
				return
			}
			if err := gtx.Commit(); err != nil {
				errCh <- err
				return
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent tx insert failed: %v", err)
	}

	var total int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM transfers_w7`).Scan(&total); err != nil {
		t.Fatalf("count: %v", err)
	}
	wantTotal := int64(batchSize*2 + 4*128)
	if total != wantTotal {
		t.Fatalf("total rows=%d want %d", total, wantTotal)
	}
}

func TestW7_1385_MultiUpdateRCConflictRebase(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, _, db := w7_1385_openNativeCOWDB(t)
	db.SetMaxOpenConns(8)

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE accts_rebase_w7 (
			id BIGINT PRIMARY KEY,
			balance BIGINT NOT NULL,
			tag TEXT NOT NULL,
			active BOOLEAN NOT NULL
		) ENGINE = row
	`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	const n = 64
	if _, err := db.ExecContext(ctx, w7_1385_buildInsertSQL("accts_rebase_w7", 1, n)); err != nil {
		t.Fatalf("seed rows: %v", err)
	}

	// tx1 stages a multi-row RC delta rebase (+1000 on each row) and stays open.
	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	sqlTx1 := w7_1385_buildUpdateFromValuesSQL("accts_rebase_w7", 1, n, 1000)
	if _, err := tx1.ExecContext(ctx, sqlTx1); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("tx1 multi-update: %v", err)
	}
	if txUpdateOpsRegistryLen() == 0 {
		_ = tx1.Rollback()
		t.Fatalf("expected tx1 updateOpsLease to remain attached until Commit/Rollback")
	}

	// Concurrent goroutine runs multiple multi-UPDATEs (exercising updateOpsSlabPools
	// borrow + clear + reuse) and commits conflicts on the EXACT SAME rows BEFORE
	// tx1 commits!
	var wg sync.WaitGroup
	errCh := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for round := 0; round < 3; round++ {
			tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				errCh <- err
				return
			}
			sqlTx2 := w7_1385_buildUpdateFromValuesSQL("accts_rebase_w7", 1, n, 10)
			if _, err := tx2.ExecContext(ctx, sqlTx2); err != nil {
				_ = tx2.Rollback()
				errCh <- err
				return
			}
			if err := tx2.Commit(); err != nil {
				errCh <- err
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		_ = tx1.Rollback()
		t.Fatalf("tx2 conflict update: %v", err)
	}

	// Now commit tx1: triggers commit-time conflict rebase of tx1's staged rowOps!
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 commit (RC conflict rebase): %v", err)
	}
	if regLen := txUpdateOpsRegistryLen(); regLen != 0 {
		t.Fatalf("post-commit txUpdateOpsRegistryLen=%d want 0", regLen)
	}

	// Verify EVERY row has exact initial + tx1_delta + 3*tx2_delta!
	for i := 0; i < n; i++ {
		id := int64(1 + i)
		base := id * 100
		tx1Delta := int64((i%50)+1) + 1000
		tx2Delta := int64((i%50)+1) + 10
		want := base + tx1Delta + 3*tx2Delta
		var got int64
		if err := db.QueryRowContext(ctx, `SELECT balance FROM accts_rebase_w7 WHERE id = $1`, id).Scan(&got); err != nil {
			t.Fatalf("select id=%d: %v", id, err)
		}
		if got != want {
			t.Fatalf("row id=%d balance=%d want %d (RC rebase corrupted compiledUpdateOp?)", id, got, want)
		}
	}

	// Also verify Rollback cleans up attached updateOpsLease with zero leaks.
	txRB, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("begin txRB: %v", err)
	}
	if _, err := txRB.ExecContext(ctx, sqlTx1); err != nil {
		_ = txRB.Rollback()
		t.Fatalf("txRB multi-update: %v", err)
	}
	if err := txRB.Rollback(); err != nil {
		t.Fatalf("txRB rollback: %v", err)
	}
	if regLen := txUpdateOpsRegistryLen(); regLen != 0 {
		t.Fatalf("post-rollback txUpdateOpsRegistryLen=%d want 0", regLen)
	}
}

func TestW7_1385_TxSingleRowUpdateMaterializerReuse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	owner, _, db := w7_1385_openNativeCOWDB(t)
	db.SetMaxOpenConns(8)

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE accts_mat_w7 (
			id BIGINT PRIMARY KEY,
			balance BIGINT NOT NULL,
			tag TEXT NOT NULL,
			active BOOLEAN NOT NULL,
			meta JSON
		) ENGINE = row
	`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	for i := 1; i <= 32; i++ {
		if _, err := db.ExecContext(ctx, `INSERT INTO accts_mat_w7 (id, balance, tag, active, meta) VALUES ($1, $2, $3, $4, '{"k":"v"}')`, i, i*100, fmt.Sprintf("row_%d", i), i%2 == 0); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}

	baseActiveCuts := w7_1385_cowStatUint64(t, owner, "treedb.cache.cow.active_cuts")

	// 1. 20 consecutive single-row UPDATEs in one RC tx must open only 1 materializer
	// and reuse it across the remaining 19 UPDATEs!
	opensBefore := txMaterializerOpenCount.Load()
	reusesBefore := txMaterializerReuseHits.Load()

	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	for i := 1; i <= 20; i++ {
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`UPDATE accts_mat_w7 SET tag = 'u%d' WHERE id = %d`, i, i)); err != nil {
			_ = tx.Rollback()
			t.Fatalf("update %d: %v", i, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	deltaOpens := txMaterializerOpenCount.Load() - opensBefore
	deltaReuses := txMaterializerReuseHits.Load() - reusesBefore
	if deltaOpens != 1 || deltaReuses < 19 {
		t.Fatalf("20 consecutive UPDATEs in one tx: opens=%d (want 1), reuses=%d (want >= 19)", deltaOpens, deltaReuses)
	}
	if regLen := txMatRegistryLen(); regLen != 0 {
		t.Fatalf("post-commit txMatRegistryLen=%d want 0", regLen)
	}
	if views := w7_1385_cowStatUint64(t, owner, "treedb.cache.cow.views"); views != 0 {
		t.Fatalf("post-commit cow.views=%d want 0", views)
	}
	if activeCuts := w7_1385_cowStatUint64(t, owner, "treedb.cache.cow.active_cuts"); activeCuts != baseActiveCuts {
		t.Fatalf("post-commit cow.active_cuts=%d want baseline %d", activeCuts, baseActiveCuts)
	}

	// 2. Same-tx INSERT + UPDATE AND concurrent RC tx introducing a brand-new JSON
	// template shape while txNewTpl holds a cached materializer: both must succeed!
	txNewTpl, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("begin txNewTpl: %v", err)
	}
	// Warm cached materializer on txNewTpl before any new template exists.
	if _, err := txNewTpl.ExecContext(ctx, `UPDATE accts_mat_w7 SET tag = 'warm' WHERE id = 1`); err != nil {
		_ = txNewTpl.Rollback()
		t.Fatalf("warm update: %v", err)
	}
	// Concurrent committed tx inserts a row with a brand-new nested JSON template!
	if _, err := db.ExecContext(ctx, `INSERT INTO accts_mat_w7 (id, balance, tag, active, meta) VALUES (500, 5000, 'brand_new', true, '{"brand_new_template_field":{"nested":42,"arr":[1,2,3]}}')`); err != nil {
		_ = txNewTpl.Rollback()
		t.Fatalf("concurrent insert new template: %v", err)
	}
	// txNewTpl updates the concurrently inserted row (RC sees it, triggers template-not-found fallback if needed)
	if _, err := txNewTpl.ExecContext(ctx, `UPDATE accts_mat_w7 SET tag = 'patched_concurrent_tpl' WHERE id = 500`); err != nil {
		_ = txNewTpl.Rollback()
		t.Fatalf("update concurrent new template row: %v", err)
	}
	// txNewTpl inserts another brand-new template in the same tx and updates it immediately.
	if _, err := txNewTpl.ExecContext(ctx, `INSERT INTO accts_mat_w7 (id, balance, tag, active, meta) VALUES (501, 5010, 'same_tx', false, '{"same_tx_only_field":999}')`); err != nil {
		_ = txNewTpl.Rollback()
		t.Fatalf("same-tx insert new template: %v", err)
	}
	if _, err := txNewTpl.ExecContext(ctx, `UPDATE accts_mat_w7 SET tag = 'patched_same_tx_tpl' WHERE id = 501`); err != nil {
		_ = txNewTpl.Rollback()
		t.Fatalf("update same-tx new template row: %v", err)
	}
	if err := txNewTpl.Commit(); err != nil {
		t.Fatalf("commit txNewTpl: %v", err)
	}
	var got500, got501 string
	if err := db.QueryRowContext(ctx, `SELECT tag FROM accts_mat_w7 WHERE id = 500`).Scan(&got500); err != nil || got500 != "patched_concurrent_tpl" {
		t.Fatalf("id=500 tag=%q err=%v want patched_concurrent_tpl", got500, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT tag FROM accts_mat_w7 WHERE id = 501`).Scan(&got501); err != nil || got501 != "patched_same_tx_tpl" {
		t.Fatalf("id=501 tag=%q err=%v want patched_same_tx_tpl", got501, err)
	}

	// 3. Rollback() also releases all COW materializer captures cleanly (zero leaked
	// views/active_cuts and external_leases/bytes do not grow above pre-tx baseline).
	preRBLeases := w7_1385_cowStatUint64(t, owner, "treedb.cache.cow.external_leases")
	preRBBytes := w7_1385_cowStatUint64(t, owner, "treedb.cache.cow.external_bytes")
	txRB, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("begin txRB: %v", err)
	}
	if _, err := txRB.ExecContext(ctx, `UPDATE accts_mat_w7 SET tag = 'rb1' WHERE id = 1`); err != nil {
		_ = txRB.Rollback()
		t.Fatalf("txRB update: %v", err)
	}
	if regLen := txMatRegistryLen(); regLen == 0 {
		_ = txRB.Rollback()
		t.Fatalf("expected active tx-scoped materializer entry while txRB is open")
	}
	if err := txRB.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if regLen := txMatRegistryLen(); regLen != 0 {
		t.Fatalf("post-rollback txMatRegistryLen=%d want 0", regLen)
	}
	if views := w7_1385_cowStatUint64(t, owner, "treedb.cache.cow.views"); views != 0 {
		t.Fatalf("post-rollback cow.views=%d want 0", views)
	}
	if activeCuts := w7_1385_cowStatUint64(t, owner, "treedb.cache.cow.active_cuts"); activeCuts != baseActiveCuts {
		t.Fatalf("post-rollback cow.active_cuts=%d want baseline %d", activeCuts, baseActiveCuts)
	}
	if leases := w7_1385_cowStatUint64(t, owner, "treedb.cache.cow.external_leases"); leases > preRBLeases {
		t.Fatalf("post-rollback external_leases=%d leaked above pre-tx %d", leases, preRBLeases)
	}
	if extBytes := w7_1385_cowStatUint64(t, owner, "treedb.cache.cow.external_bytes"); extBytes > preRBBytes {
		t.Fatalf("post-rollback external_bytes=%d leaked above pre-tx %d", extBytes, preRBBytes)
	}
}

func TestW7_1385_ValuesSlabAuditB4096AndErrorRelease(t *testing.T) {
	// Verify b=4096 with 2-col VALUES and 6-col joined width stays within maxPooledValuesSlabLen (65536).
	if _, cap2, ok2 := valuesSlabPoolClass(4096 * 2); !ok2 || cap2 != 8192 {
		t.Fatalf("valuesSlabPoolClass(4096*2) = (%d, %v), want (8192, true)", cap2, ok2)
	}
	if _, cap6, ok6 := valuesSlabPoolClass(4096 * 6); !ok6 || cap6 != 32768 {
		t.Fatalf("valuesSlabPoolClass(4096*6) = (%d, %v), want (32768, true)", cap6, ok6)
	}

	// Verify evalValuesListPooled releases slab handle + refunds pool rounding slack
	// cleanly on mid-list syntax error (budget.used retains only row0's exact bytes,
	// zero leftover pool slackBytes).
	ctx := context.Background()
	_, conn, _ := w7_1385_openNativeCOWDB(t)
	ec := &extendedExecCtx{
		ctx:    ctx,
		mgr:    conn.mgr,
		budget: newMemBudget(query.QueryOptions{MaxMemoryBytes: 1 << 20}),
	}
	badValues := &SelectStmt{
		Values: [][]Expr{
			{&LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(10)}},
			{&LiteralExpr{Val: query.Int64Value(2)}}, // mismatched row width triggers early return
		},
	}
	if tbl, err := ec.evalValuesListPooled(badValues, nil); err == nil || tbl != nil {
		t.Fatalf("expected row-width error from evalValuesListPooled, got tbl=%v err=%v", tbl, err)
	}
	wantRow0Bytes := estimateRowBytes([]query.Value{query.Int64Value(1), query.Int64Value(10)})
	if ec.budget.used != wantRow0Bytes {
		t.Fatalf("expected budget.used==%d (row0 exact bytes, pool slack refunded) after evalValuesListPooled error release, got %d", wantRow0Bytes, ec.budget.used)
	}
}

func TestW7_1385_Helium1_DeltaLeaseAttachedBeforeStageDeltaRebases(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, conn, db := w7_1385_openNativeCOWDB(t)

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE accts_h1_w7 (
			id BIGINT PRIMARY KEY,
			balance BIGINT NOT NULL CHECK (balance >= 0),
			narrow SMALLINT NOT NULL,
			tag TEXT NOT NULL,
			active BOOLEAN NOT NULL
		) ENGINE = row
	`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	for i := 1; i <= 16; i++ {
		if _, err := db.ExecContext(ctx, `INSERT INTO accts_h1_w7 (id, balance, narrow, tag, active) VALUES ($1, $2, $3, $4, $5)`,
			i, i*100, i*10, fmt.Sprintf("r_%d", i), i%2 == 0); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}

	// 1. Speculative CHECK failure after row 0 staged in stageDeltaRebases:
	// deltaLease is attached BEFORE stageDeltaRebases runs, stays live until
	// tx ends, and survives subsequent RC conflict rebase + Commit cleanly.
	drvConn, err := conn.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = drvConn.Close() }()
	sc := drvConn.(*sqlConn)
	drvTx, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	rawTx := sc.activeTx

	if _, err := sc.ExecContext(ctx, `
		UPDATE accts_h1_w7
		SET balance = balance + v.delta
		FROM (VALUES (1, 50), (2, -999999), (3, 50)) AS v(id, delta)
		WHERE accts_h1_w7.id = v.id
	`, nil); err == nil {
		_ = drvTx.Rollback()
		t.Fatalf("expected CHECK violation error")
	}
	if !hasTxUpdateOpsLeases(rawTx) {
		_ = drvTx.Rollback()
		t.Fatalf("expected deltaLease attached before stageDeltaRebases to remain owned by active tx until Commit/Rollback")
	}

	// Stage a valid delta rebase in the same tx, force a concurrent conflict, and commit.
	if _, err := sc.ExecContext(ctx, `
		UPDATE accts_h1_w7
		SET balance = balance + v.delta
		FROM (VALUES (1, 25), (3, 35)) AS v(id, delta)
		WHERE accts_h1_w7.id = v.id
	`, nil); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("valid multi-update after failed statement: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		UPDATE accts_h1_w7
		SET balance = balance + v.delta
		FROM (VALUES (1, 5), (3, 7)) AS v(id, delta)
		WHERE accts_h1_w7.id = v.id
	`); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("concurrent conflict update: %v", err)
	}
	if err := drvTx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if hasTxUpdateOpsLeases(rawTx) || txUpdateOpsRegistryLen() != 0 {
		t.Fatalf("expected zero remaining updateOpsLeases after Commit, len=%d", txUpdateOpsRegistryLen())
	}

	var b1, b2, b3 int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accts_h1_w7 WHERE id = 1`).Scan(&b1); err != nil || b1 != 130 {
		t.Fatalf("id=1 balance=%d err=%v want 130", b1, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accts_h1_w7 WHERE id = 2`).Scan(&b2); err != nil || b2 != 200 {
		t.Fatalf("id=2 balance=%d err=%v want 200", b2, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accts_h1_w7 WHERE id = 3`).Scan(&b3); err != nil || b3 != 342 {
		t.Fatalf("id=3 balance=%d err=%v want 342", b3, err)
	}

	// 2. Non-CHECK mid-loop error in stageDeltaRebases (SMALLINT overflow on row 2
	// after row 1 staged): deltaLease remains attached until Rollback() completes.
	drvTx2, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx 2: %v", err)
	}
	rawTx2 := sc.activeTx
	if _, err := sc.ExecContext(ctx, `
		UPDATE accts_h1_w7
		SET narrow = narrow + v.delta
		FROM (VALUES (1, 5), (2, 40000)) AS v(id, delta)
		WHERE accts_h1_w7.id = v.id
	`, nil); err == nil {
		_ = drvTx2.Rollback()
		t.Fatalf("expected SMALLINT overflow error")
	}
	if !hasTxUpdateOpsLeases(rawTx2) {
		_ = drvTx2.Rollback()
		t.Fatalf("expected deltaLease to remain attached to rawTx2 until Rollback")
	}
	if err := drvTx2.Rollback(); err != nil {
		t.Fatalf("Rollback 2: %v", err)
	}
	if hasTxUpdateOpsLeases(rawTx2) || txUpdateOpsRegistryLen() != 0 {
		t.Fatalf("expected zero updateOpsLeases after Rollback 2, len=%d", txUpdateOpsRegistryLen())
	}
}

func TestW7_1385_Helium2_DetachDDLUnlockDoesNotPrematurelyReleaseUpdateOpsLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, conn, db := w7_1385_openNativeCOWDB(t)

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE accts_h2_w7 (
			id BIGINT PRIMARY KEY,
			balance BIGINT NOT NULL,
			tag TEXT NOT NULL,
			active BOOLEAN NOT NULL
		) ENGINE = row
	`); err != nil {
		t.Fatalf("create accts_h2_w7: %v", err)
	}
	if _, err := db.ExecContext(ctx, w7_1385_buildInsertSQL("accts_h2_w7", 1, 16)); err != nil {
		t.Fatalf("seed accts_h2_w7: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE fk_parent_h2 (id BIGINT PRIMARY KEY) ENGINE = row`); err != nil {
		t.Fatalf("create fk_parent_h2: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE fk_child_h2 (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES fk_parent_h2(id) DEFERRABLE INITIALLY DEFERRED) ENGINE = row`); err != nil {
		t.Fatalf("create fk_child_h2: %v", err)
	}

	drvConn, err := conn.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = drvConn.Close() }()
	sc := drvConn.(*sqlConn)

	// 1. Verify beforeCommitTestHook (which runs AFTER detachTxDDLUnlock + clearActiveTx
	// and BEFORE tx.Commit) observes intact updateOpsLeases, AND a concurrent conflict
	// committed at that exact point rebases cleanly during tx.Commit!
	drvTx, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx 1: %v", err)
	}
	rawTx1 := sc.activeTx
	if err := sc.acquireTxDDLReadLock(ctx); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("acquireTxDDLReadLock: %v", err)
	}
	if _, err := sc.ExecContext(ctx, `
		UPDATE accts_h2_w7
		SET balance = balance + v.delta
		FROM (VALUES (1, 11), (2, 22)) AS v(id, delta)
		WHERE accts_h2_w7.id = v.id
	`, nil); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("stage multi-update 1: %v", err)
	}
	hookRan := false
	sc.beforeCommitTestHook = func() {
		hookRan = true
		if !hasTxUpdateOpsLeases(rawTx1) {
			t.Errorf("updateOpsLease was prematurely released before tx.Commit()")
		}
		if _, cErr := db.ExecContext(ctx, `
			UPDATE accts_h2_w7
			SET balance = balance + v.delta
			FROM (VALUES (1, 1000), (2, 2000)) AS v(id, delta)
			WHERE accts_h2_w7.id = v.id
		`); cErr != nil {
			t.Errorf("concurrent conflict in beforeCommitTestHook: %v", cErr)
		}
	}
	err = drvTx.Commit()
	sc.beforeCommitTestHook = nil
	if err != nil {
		t.Fatalf("Commit 1: %v", err)
	}
	if !hookRan {
		t.Fatalf("expected beforeCommitTestHook to run")
	}
	if hasTxUpdateOpsLeases(rawTx1) || txUpdateOpsRegistryLen() != 0 {
		t.Fatalf("updateOpsLease not released after Commit 1: len=%d", txUpdateOpsRegistryLen())
	}
	var got1, got2 int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accts_h2_w7 WHERE id = 1`).Scan(&got1); err != nil || got1 != 100+11+1000 {
		t.Fatalf("id=1 balance=%d err=%v want %d", got1, err, 100+11+1000)
	}
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accts_h2_w7 WHERE id = 2`).Scan(&got2); err != nil || got2 != 200+22+2000 {
		t.Fatalf("id=2 balance=%d err=%v want %d", got2, err, 200+22+2000)
	}

	// 2. Verify detachTxDDLUnlock() + releaseTxDDLUnlock() before tx.Abort() does NOT
	// release updateOpsLeases early on Rollback!
	drvTx2, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx 2: %v", err)
	}
	rawTx2 := sc.activeTx
	if err := sc.acquireTxDDLReadLock(ctx); err != nil {
		_ = drvTx2.Rollback()
		t.Fatalf("acquireTxDDLReadLock 2: %v", err)
	}
	if _, err := sc.ExecContext(ctx, `
		UPDATE accts_h2_w7
		SET balance = balance + v.delta
		FROM (VALUES (3, 33), (4, 44)) AS v(id, delta)
		WHERE accts_h2_w7.id = v.id
	`, nil); err != nil {
		_ = drvTx2.Rollback()
		t.Fatalf("stage multi-update 2: %v", err)
	}
	unlock := sc.detachTxDDLUnlock()
	releaseTxDDLUnlock(unlock)
	if !hasTxUpdateOpsLeases(rawTx2) {
		_ = drvTx2.Rollback()
		t.Fatalf("releaseTxDDLUnlock prematurely released updateOpsLeases before tx.Abort()")
	}
	if err := drvTx2.Rollback(); err != nil {
		t.Fatalf("Rollback 2: %v", err)
	}
	if hasTxUpdateOpsLeases(rawTx2) || txUpdateOpsRegistryLen() != 0 {
		t.Fatalf("updateOpsLease not released after Rollback 2: len=%d", txUpdateOpsRegistryLen())
	}

	// 3. Verify commitActiveTx deferred-FK violation abort path cleans up leases strictly after Commit returns error.
	drvTx3, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx 3: %v", err)
	}
	rawTx3 := sc.activeTx
	if _, err := sc.ExecContext(ctx, `
		UPDATE accts_h2_w7
		SET balance = balance + v.delta
		FROM (VALUES (5, 55), (6, 66)) AS v(id, delta)
		WHERE accts_h2_w7.id = v.id
	`, nil); err != nil {
		_ = drvTx3.Rollback()
		t.Fatalf("stage multi-update 3: %v", err)
	}
	if _, err := sc.ExecContext(ctx, `INSERT INTO fk_child_h2 (id, pid) VALUES (1, 999999)`, nil); err != nil {
		_ = drvTx3.Rollback()
		t.Fatalf("stage deferred FK child insert: %v", err)
	}
	if !hasTxUpdateOpsLeases(rawTx3) {
		_ = drvTx3.Rollback()
		t.Fatalf("expected active updateOpsLease before deferred-FK Commit failure")
	}
	if err := drvTx3.Commit(); err == nil {
		t.Fatalf("expected deferred FK violation on Commit 3")
	}
	if hasTxUpdateOpsLeases(rawTx3) || txUpdateOpsRegistryLen() != 0 {
		t.Fatalf("updateOpsLease leaked after deferred-FK Commit abort: len=%d", txUpdateOpsRegistryLen())
	}
}

func TestW7_1385_Helium3_TxMaterializerRefreshAndTemplateNotFoundCacheReplace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	owner, conn, db := w7_1385_openNativeCOWDB(t)

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE accts_h3_w7 (
			id BIGINT PRIMARY KEY,
			balance BIGINT NOT NULL,
			tag TEXT NOT NULL,
			active BOOLEAN NOT NULL,
			meta JSON
		) ENGINE = row
	`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	for i := 1; i <= 16; i++ {
		if _, err := db.ExecContext(ctx, `INSERT INTO accts_h3_w7 (id, balance, tag, active, meta) VALUES ($1, $2, $3, $4, '{"seed":1}')`,
			i, i*100, fmt.Sprintf("r_%d", i), i%2 == 0); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}

	baseActiveCuts := w7_1385_cowStatUint64(t, owner, "treedb.cache.cow.active_cuts")

	drvConn, err := conn.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = drvConn.Close() }()
	sc := drvConn.(*sqlConn)

	// Part A: refreshReadCommittedSnapshot keeps cached txMat when no concurrent
	// commit occurred, and closes it immediately when the RC snapshot advances.
	drvTxA, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx A: %v", err)
	}
	rawTxA := sc.activeTx
	if _, err := sc.ExecContext(ctx, `UPDATE accts_h3_w7 SET tag = 'a1' WHERE id = 1`, nil); err != nil {
		_ = drvTxA.Rollback()
		t.Fatalf("update a1: %v", err)
	}
	if !hasTxMaterializers(rawTxA) {
		_ = drvTxA.Rollback()
		t.Fatalf("expected cached tx materializer after update a1")
	}
	if err := sc.refreshReadCommittedSnapshot(); err != nil {
		_ = drvTxA.Rollback()
		t.Fatalf("refreshReadCommittedSnapshot unchanged: %v", err)
	}
	if !hasTxMaterializers(rawTxA) {
		_ = drvTxA.Rollback()
		t.Fatalf("refreshReadCommittedSnapshot should preserve cached tx materializer when snapshot did not advance")
	}
	if _, err := db.ExecContext(ctx, `UPDATE accts_h3_w7 SET tag = 'concurrent_commit' WHERE id = 16`); err != nil {
		_ = drvTxA.Rollback()
		t.Fatalf("concurrent commit: %v", err)
	}
	if err := sc.refreshReadCommittedSnapshot(); err != nil {
		_ = drvTxA.Rollback()
		t.Fatalf("refreshReadCommittedSnapshot after concurrent commit: %v", err)
	}
	if hasTxMaterializers(rawTxA) {
		_ = drvTxA.Rollback()
		t.Fatalf("refreshReadCommittedSnapshot must close stale cached tx materializers when snapshot advances")
	}
	if err := drvTxA.Commit(); err != nil {
		t.Fatalf("Commit A: %v", err)
	}

	// Part B: Mid-statement template-v1-not-found (e.g. snapshot advanced during
	// row-lock refresh while txMatRegistry still holds an older cached txMat)
	// replaces the cached txMat ONCE and reuses it across all remaining N-1 rows
	// and subsequent statements!
	drvTxB, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx B: %v", err)
	}
	rawTxB := sc.activeTx
	if _, err := sc.ExecContext(ctx, `UPDATE accts_h3_w7 SET tag = 'warm_b' WHERE id = 1`, nil); err != nil {
		_ = drvTxB.Rollback()
		t.Fatalf("warm_b: %v", err)
	}
	if !hasTxMaterializers(rawTxB) {
		_ = drvTxB.Rollback()
		t.Fatalf("expected warm cached tx materializer on rawTxB")
	}

	const newTplRows = 12
	for i := 0; i < newTplRows; i++ {
		id := 201 + i
		if _, err := db.ExecContext(ctx,
			`INSERT INTO accts_h3_w7 (id, balance, tag, active, meta) VALUES ($1, $2, 'new_tpl', true, '{"helium3_brand_new_tpl":{"deep":7,"arr":[1,2,3]}}')`,
			id, id*10); err != nil {
			_ = drvTxB.Rollback()
			t.Fatalf("insert new template row %d: %v", id, err)
		}
	}
	// Advance rawTxB directly (bypassing sc.refreshReadCommittedSnapshot) to
	// simulate mid-statement LockKeyForReadCommittedRefresh advancing rawTxB
	// while txMatRegistry[rawTxB] still holds the pre-insert materializer.
	if err := rawTxB.RefreshSnapshot(); err != nil {
		_ = drvTxB.Rollback()
		t.Fatalf("rawTxB.RefreshSnapshot: %v", err)
	}

	parsedBatch, err := Parse(`UPDATE accts_h3_w7 SET tag = 'patched_batch_h3' WHERE id >= 201`)
	if err != nil {
		_ = drvTxB.Rollback()
		t.Fatalf("Parse batch update: %v", err)
	}
	opensBefore := txMaterializerOpenCount.Load()
	reusesBefore := txMaterializerReuseHits.Load()
	affected, err := execUpdateInTx(ctx, sc, conn.mgr, rawTxB, &sc.stagedTemplateJSON, parsedBatch.(*UpdateStmt), nil, query.QueryOptions{})
	if err != nil {
		_ = drvTxB.Rollback()
		t.Fatalf("execUpdateInTx 12 new-template rows: %v", err)
	}
	if affected != newTplRows {
		_ = drvTxB.Rollback()
		t.Fatalf("affected=%d want %d", affected, newTplRows)
	}
	deltaOpens := txMaterializerOpenCount.Load() - opensBefore
	deltaReuses := txMaterializerReuseHits.Load() - reusesBefore
	if deltaOpens != 1 {
		_ = drvTxB.Rollback()
		t.Fatalf("12 new-template rows opened %d materializers, want 1 (cached replacement reused for rows 1..11)", deltaOpens)
	}
	if deltaReuses < 1 {
		_ = drvTxB.Rollback()
		t.Fatalf("expected cached materializer reuse hits >= 1, got %d", deltaReuses)
	}

	// Subsequent single-row update on one of those new-template rows must reuse
	// the replaced cached materializer with 0 new opens!
	parsedSingle, err := Parse(`UPDATE accts_h3_w7 SET tag = 'patched_single_h3' WHERE id = 205`)
	if err != nil {
		_ = drvTxB.Rollback()
		t.Fatalf("Parse single update: %v", err)
	}
	opensBeforeSingle := txMaterializerOpenCount.Load()
	reusesBeforeSingle := txMaterializerReuseHits.Load()
	affectedSingle, err := execUpdateInTx(ctx, sc, conn.mgr, rawTxB, &sc.stagedTemplateJSON, parsedSingle.(*UpdateStmt), nil, query.QueryOptions{})
	if err != nil || affectedSingle != 1 {
		_ = drvTxB.Rollback()
		t.Fatalf("execUpdateInTx single row: affected=%d err=%v", affectedSingle, err)
	}
	if gotOpens := txMaterializerOpenCount.Load() - opensBeforeSingle; gotOpens != 0 {
		_ = drvTxB.Rollback()
		t.Fatalf("subsequent single-row update opened %d materializers, want 0", gotOpens)
	}
	if gotReuses := txMaterializerReuseHits.Load() - reusesBeforeSingle; gotReuses < 1 {
		_ = drvTxB.Rollback()
		t.Fatalf("subsequent single-row update reuses=%d, want >= 1", gotReuses)
	}

	if err := drvTxB.Commit(); err != nil {
		t.Fatalf("Commit B: %v", err)
	}
	if regLen := txMatRegistryLen(); regLen != 0 {
		t.Fatalf("post-commit txMatRegistryLen=%d want 0", regLen)
	}
	if views := w7_1385_cowStatUint64(t, owner, "treedb.cache.cow.views"); views != 0 {
		t.Fatalf("post-commit cow.views=%d want 0", views)
	}
	if activeCuts := w7_1385_cowStatUint64(t, owner, "treedb.cache.cow.active_cuts"); activeCuts != baseActiveCuts {
		t.Fatalf("post-commit cow.active_cuts=%d want %d", activeCuts, baseActiveCuts)
	}

	// Verify Rollback after cached txMat open + unchanged refresh releases all
	// COW external leases/bytes without growing above pre-tx baseline.
	preRBLeases := w7_1385_cowStatUint64(t, owner, "treedb.cache.cow.external_leases")
	preRBBytes := w7_1385_cowStatUint64(t, owner, "treedb.cache.cow.external_bytes")
	drvTxRB, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx RB: %v", err)
	}
	if _, err := sc.ExecContext(ctx, `UPDATE accts_h3_w7 SET tag = 'rb_h3' WHERE id = 205`, nil); err != nil {
		_ = drvTxRB.Rollback()
		t.Fatalf("update rb_h3: %v", err)
	}
	if err := drvTxRB.Rollback(); err != nil {
		t.Fatalf("Rollback RB: %v", err)
	}
	if leases := w7_1385_cowStatUint64(t, owner, "treedb.cache.cow.external_leases"); leases > preRBLeases {
		t.Fatalf("post-rollback external_leases=%d leaked above %d", leases, preRBLeases)
	}
	if extBytes := w7_1385_cowStatUint64(t, owner, "treedb.cache.cow.external_bytes"); extBytes > preRBBytes {
		t.Fatalf("post-rollback external_bytes=%d leaked above %d", extBytes, preRBBytes)
	}
}

func TestW7_1385_Helium4_TxSelectValueChunkerSlackAccounting(t *testing.T) {
	valBytes := int64(unsafe.Sizeof(query.Value{}))

	// 1. Single pooled chunker retains rounded power-of-two pool-class slack
	// across chunk progression so chunk 2 never over-borrows past maxMem.
	{
		vc := txSelectValueChunker{cols: 3, usePool: true}
		// maxMem fits 51 consumed slots (row 0 exact + 16 chunk1 rows) + 256 slots.
		// Because chunk1 (need=48, classCap=64) retains 16 slots of rounded pool
		// slack in handles[0], only 240 slots remain at row 17 (< 256 classCap,
		// >= 192 exact chunk2 need).
		maxMem := (51 + 256) * valBytes
		var used int64
		_ = vc.alloc(maxMem, used) // row 0 exact (3 slots)
		used += 3 * valBytes
		if vc.slackBytes != 0 {
			t.Fatalf("row 0 slackBytes=%d want 0", vc.slackBytes)
		}
		for row := 1; row <= 16; row++ {
			_ = vc.alloc(maxMem, used)
			used += 3 * valBytes
		}
		if len(vc.handles) != 1 {
			t.Fatalf("after chunk1 expected 1 pooled handle, got %d", len(vc.handles))
		}
		if wantSlack := (64 - 48) * valBytes; vc.slackBytes != wantSlack {
			t.Fatalf("after consuming chunk1 (48 of 64), slackBytes=%d want %d", vc.slackBytes, wantSlack)
		}
		// Row 17 triggers chunk2 (rows=64, need=192, classCap=256). With 16*valBytes
		// slack still pinned by handles[0], remaining budget is 240*valBytes < 256*valBytes,
		// so chunk2 MUST fall back to exact 192-slot unpooled allocation!
		_ = vc.alloc(maxMem, used)
		if len(vc.handles) != 1 {
			t.Fatalf("chunk2 over-borrowed 256-slot pooled slab despite 16-slot active slack (handles=%d, want 1)", len(vc.handles))
		}
		if len(vc.buf) != 192 {
			t.Fatalf("chunk2 exact fallback len=%d want 192", len(vc.buf))
		}
		vc.release()
		if vc.slackBytes != 0 {
			t.Fatalf("post-release slackBytes=%d want 0", vc.slackBytes)
		}
	}

	// 2. Paired valChunker + orderChunker sharing sharedSlack on the same row
	// never double-spend remaining maxMem.
	{
		var sharedSlack int64
		valC := txSelectValueChunker{cols: 3, usePool: true, sharedSlack: &sharedSlack}
		ordC := txSelectValueChunker{cols: 3, usePool: true, sharedSlack: &sharedSlack}
		maxMem := 100 * valBytes

		// Row 0 exact (3 + 3 = 6 slots)
		_ = valC.alloc(maxMem, 0)
		_ = ordC.alloc(maxMem, 3*valBytes)
		memUsed := 6 * valBytes

		// Row 1: 94 slots remain. valC borrows 64-slot pooled slab (consuming 3,
		// leaving 61 slots of sharedSlack). ordC sees 100 - (6+3) - 61 = 30 slots
		// remaining -> clamps to exact 30-slot unpooled chunk instead of a second
		// 64-slot pooled slab!
		vals := valC.alloc(maxMem, memUsed)
		if len(valC.handles) != 1 || sharedSlack != 61*valBytes {
			t.Fatalf("after valC row 1: handles=%d sharedSlack=%d want 1 / %d", len(valC.handles), sharedSlack, 61*valBytes)
		}
		_ = ordC.alloc(maxMem, memUsed+int64(len(vals))*valBytes)
		if len(ordC.handles) != 0 {
			t.Fatalf("ordC over-borrowed pooled slab exceeding shared maxMem (handles=%d)", len(ordC.handles))
		}
		if len(ordC.buf) != 30 {
			t.Fatalf("ordC clamped chunk len=%d want 30", len(ordC.buf))
		}
		ordC.release()
		releaseVal := valC.detachRelease()
		if sharedSlack != 0 {
			t.Fatalf("sharedSlack after release+detachRelease=%d want 0", sharedSlack)
		}
		if releaseVal != nil {
			releaseVal()
		}
	}

	// 3. End-to-end executeSelectInTxWithPool(..., true) with ORDER BY preserves
	// exact MaxMemoryBytes success and exactBytes-1 ErrMemoryLimitExceeded.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, conn, db := w7_1385_openNativeCOWDB(t)
	if _, err := db.ExecContext(ctx, `CREATE TABLE sel_h4_w7 (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, tag TEXT NOT NULL, active BOOLEAN NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.ExecContext(ctx, w7_1385_buildInsertSQL("sel_h4_w7", 1, 10)); err != nil {
		t.Fatalf("seed: %v", err)
	}
	col, err := conn.mgr.OpenCollection("sel_h4_w7")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	parsed, err := Parse(`SELECT id, balance, tag FROM sel_h4_w7 WHERE id IN (1,2,3,4,5,6,7,8,9,10) ORDER BY balance DESC`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	sel := parsed.(*SelectStmt)
	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	_, unbounded, relUnbounded, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx, nil, sel, nil, query.QueryOptions{}, true)
	if err != nil {
		t.Fatalf("unbounded executeSelectInTxWithPool: %v", err)
	}
	var exactBytes int64
	for _, r := range unbounded.Rows {
		rb := int64(len(r.ID)) + 64
		for _, v := range r.Values {
			rb += query.ValueApproxBytes(v)
		}
		rb += query.ValueApproxBytes(r.Values[1]) // ORDER BY balance
		exactBytes += rb
	}
	if relUnbounded != nil {
		relUnbounded()
	}

	_, resExact, relExact, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx, nil, sel, nil, query.QueryOptions{MaxMemoryBytes: exactBytes}, true)
	if err != nil {
		t.Fatalf("exact MaxMemoryBytes (%d) with poolValues=true failed: %v", exactBytes, err)
	}
	if len(resExact.Rows) != 10 || resExact.Rows[0].Values[0].I64 != 10 || resExact.Rows[9].Values[0].I64 != 1 {
		if relExact != nil {
			relExact()
		}
		t.Fatalf("exact budget rows mismatch: len=%d", len(resExact.Rows))
	}
	if relExact != nil {
		relExact()
	}

	_, _, relFail, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx, nil, sel, nil, query.QueryOptions{MaxMemoryBytes: exactBytes - 1}, true)
	if relFail != nil {
		relFail()
		t.Fatalf("expected nil releaseValues on error")
	}
	if !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("MaxMemoryBytes=%d got err=%v, want ErrMemoryLimitExceeded", exactBytes-1, err)
	}
}

func BenchmarkTxInsertRowSchema_1024(b *testing.B) {
	_, _, db := w7_1385_openNativeCOWDB(b)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE bench_tx_ins (
			id BIGINT PRIMARY KEY,
			balance BIGINT NOT NULL,
			tag TEXT NOT NULL,
			active BOOLEAN NOT NULL
		) ENGINE = row
	`); err != nil {
		b.Fatalf("create table: %v", err)
	}
	insertSQL := w7_1385_buildInsertSQL("bench_tx_ins", 1, 1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			b.Fatalf("begin: %v", err)
		}
		if _, err := tx.ExecContext(ctx, insertSQL); err != nil {
			_ = tx.Rollback()
			b.Fatalf("insert: %v", err)
		}
		if err := tx.Rollback(); err != nil {
			b.Fatalf("rollback: %v", err)
		}
	}
}

func BenchmarkTxMultiUpdate_1024(b *testing.B) {
	_, _, db := w7_1385_openNativeCOWDB(b)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE bench_tx_mupd (
			id BIGINT PRIMARY KEY,
			balance BIGINT NOT NULL,
			tag TEXT NOT NULL,
			active BOOLEAN NOT NULL
		) ENGINE = row
	`); err != nil {
		b.Fatalf("create table: %v", err)
	}
	if _, err := db.ExecContext(ctx, w7_1385_buildInsertSQL("bench_tx_mupd", 1, 1024)); err != nil {
		b.Fatalf("seed: %v", err)
	}
	updSQL := w7_1385_buildUpdateFromValuesSQL("bench_tx_mupd", 1, 1024, 1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			b.Fatalf("begin: %v", err)
		}
		if _, err := tx.ExecContext(ctx, updSQL); err != nil {
			_ = tx.Rollback()
			b.Fatalf("update: %v", err)
		}
		if err := tx.Commit(); err != nil {
			b.Fatalf("commit: %v", err)
		}
	}
}

func BenchmarkTxSingleRowUpdate_MaterializerCache(b *testing.B) {
	_, _, db := w7_1385_openNativeCOWDB(b)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE bench_tx_supd (
			id BIGINT PRIMARY KEY,
			balance BIGINT NOT NULL,
			tag TEXT NOT NULL,
			active BOOLEAN NOT NULL
		) ENGINE = row
	`); err != nil {
		b.Fatalf("create table: %v", err)
	}
	if _, err := db.ExecContext(ctx, w7_1385_buildInsertSQL("bench_tx_supd", 1, 16)); err != nil {
		b.Fatalf("seed: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			b.Fatalf("begin: %v", err)
		}
		for k := 1; k <= 8; k++ {
			if _, err := tx.ExecContext(ctx, `UPDATE bench_tx_supd SET tag = $1 WHERE id = $2`, "v", k); err != nil {
				_ = tx.Rollback()
				b.Fatalf("update %d: %v", k, err)
			}
		}
		if err := tx.Commit(); err != nil {
			b.Fatalf("commit: %v", err)
		}
	}
}
