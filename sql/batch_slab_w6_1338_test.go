package sql

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"unsafe"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func w6c1OpenConnectorAndDB(tb testing.TB) (*Connector, *sql.DB) {
	tb.Helper()
	dc, err := (&treedbDriver{}).OpenConnector(tb.TempDir())
	if err != nil {
		tb.Fatalf("open connector: %v", err)
	}
	conn := dc.(*Connector)
	db := sql.OpenDB(conn)
	tb.Cleanup(func() {
		_ = db.Close()
		_ = conn.Close()
	})
	return conn, db
}

func w6c1BuildInsertSQL(table string, n int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "INSERT INTO %s (id, balance, tag, active) VALUES ", table)
	for i := 1; i <= n; i++ {
		if i > 1 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%d, %d, 'row_%d', %t)", i, i*100, i, i%2 == 0)
	}
	return b.String()
}

func w6c1BuildUpdateFromValuesSQL(table string, n int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "UPDATE %s SET balance = balance + v.delta FROM (VALUES ", table)
	for i := 1; i <= n; i++ {
		if i > 1 {
			b.WriteByte(',')
		}
		delta := int64((i % 100) + 1)
		if i%2 == 0 {
			delta = -delta
		}
		fmt.Fprintf(&b, "(%d, %d)", i, delta)
	}
	fmt.Fprintf(&b, ") AS v(id, delta) WHERE %s.id = v.id", table)
	return b.String()
}

func TestW6C1_ValuesSlabPoolClassesAndZeroRetention(t *testing.T) {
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
		{32, true, 1, 32},
		{33, true, 2, 64},
		{65536, true, valuesSlabPoolCount - 1, 65536},
		{65537, false, 0, 0},
	}
	for _, tc := range cases {
		idx, capGot, ok := valuesSlabPoolClass(tc.n)
		if ok != tc.wantOK || idx != tc.wantIdx || capGot != tc.wantCap {
			t.Fatalf("valuesSlabPoolClass(%d) = (%d, %d, %v), want (%d, %d, %v)",
				tc.n, idx, capGot, ok, tc.wantIdx, tc.wantCap, tc.wantOK)
		}
	}

	// Oversized slabs must stay unpooled (handle == nil).
	big, bigHandle := getPooledValuesSlab(maxPooledValuesSlabLen + 1)
	if len(big) != maxPooledValuesSlabLen+1 || bigHandle != nil {
		t.Fatalf("oversized slab: len=%d handle=%v, want len=%d handle=nil", len(big), bigHandle, maxPooledValuesSlabLen+1)
	}

	// Verify returned slice is 3-index capped to n and putPooledValuesSlab zeroes
	// all used slots (leaving no stale values across full capacity).
	slab, h := getPooledValuesSlab(17)
	if len(slab) != 17 || cap(slab) != len(slab) || h == nil || cap(h.buf) != 32 || h.usedLen != 17 {
		t.Fatalf("getPooledValuesSlab(17): len=%d cap=%d h=%+v", len(slab), cap(slab), h)
	}
	for i := range slab {
		slab[i] = query.StringValue(fmt.Sprintf("secret_%d", i))
	}
	putPooledValuesSlab(h)
	if h.usedLen != 0 {
		t.Fatalf("usedLen not reset after putPooledValuesSlab: %d", h.usedLen)
	}
	for i, v := range h.buf[:cap(h.buf)] {
		if v.Kind != 0 || v.Bytes != nil || v.Elems != nil || v.I64 != 0 {
			t.Fatalf("slot %d not cleared after putPooledValuesSlab: %+v", i, v)
		}
	}

	// Verify usedLen == 0 fallback clears the full classCap.
	_, hf := getPooledValuesSlab(17)
	if hf == nil || cap(hf.buf) != 32 {
		t.Fatalf("getPooledValuesSlab(17) fallback: h=%+v", hf)
	}
	for i := range hf.buf[:cap(hf.buf)] {
		hf.buf[i] = query.StringValue(fmt.Sprintf("tail_%d", i))
	}
	hf.usedLen = 0
	putPooledValuesSlab(hf)
	for i, v := range hf.buf[:cap(hf.buf)] {
		if v.Kind != 0 || v.Bytes != nil || v.Elems != nil || v.I64 != 0 {
			t.Fatalf("fallback slot %d not cleared after putPooledValuesSlab: %+v", i, v)
		}
	}
}

func TestW6C1_RowValuesSlabPoolAndLease(t *testing.T) {
	if _, _, ok := rowValuesSlabPoolClass(0); ok {
		t.Fatalf("expected class(0) to be unpooled")
	}
	if _, _, ok := rowValuesSlabPoolClass(maxPooledRowValuesSlabLen + 1); ok {
		t.Fatalf("expected class(max+1) to be unpooled")
	}
	big, bigH := getPooledRowValuesSlab(maxPooledRowValuesSlabLen + 1)
	if len(big) != maxPooledRowValuesSlabLen+1 || bigH != nil {
		t.Fatalf("oversized row slab should be unpooled")
	}

	// Exercise inline + overflow lease slots (>8 chunks).
	var lease insertRowValuesLease
	handles := make([]*pooledRowValuesSlab, 0, 10)
	for i := 0; i < 10; i++ {
		s, h := getPooledRowValuesSlab(17)
		if h == nil || len(s) != 17 || cap(h.buf) != 32 {
			t.Fatalf("chunk %d invalid: len=%d h=%+v", i, len(s), h)
		}
		for j := range h.buf[:cap(h.buf)] {
			h.buf[j] = collections.RowString(fmt.Sprintf("chunk_%d_%d", i, j))
		}
		lease.add(h)
		handles = append(handles, h)
	}
	lease.release()
	for i, h := range handles {
		for j, rv := range h.buf[:cap(h.buf)] {
			if rv.String != "" || rv.Bytes != nil || rv.Float32Vector != nil || rv.IsNull {
				t.Fatalf("handle %d slot %d not cleared: %+v", i, j, rv)
			}
		}
	}
}

func TestW6C1_MemTableReleaseAndCloneOwnership(t *testing.T) {
	slab, h := getPooledValuesSlab(16)
	tbl := newMemTable([]string{"id", "lbl"})
	tbl.rows = [][]query.Value{slab[0:2:2]}
	tbl.rows[0][0] = query.Int64Value(42)
	tbl.rows[0][1] = query.StringValue("alpha")
	tbl.pooledSlab = h

	cloned := tbl.cloneWithAlias("a", "t")
	if cloned.pooledSlab != nil {
		t.Fatalf("cloneWithAlias must not duplicate pooledSlab ownership")
	}
	// Releasing clone must be a safe no-op and leave tbl intact.
	cloned.releaseOwnedSlab()
	if tbl.pooledSlab == nil || len(tbl.rows) != 1 || tbl.rows[0][1].AsString() != "alpha" {
		t.Fatalf("clone release mutated original memTable")
	}
	// Releasing owner detaches rows, clears slab, and is idempotent.
	tbl.releaseOwnedSlab()
	if tbl.pooledSlab != nil || tbl.rows != nil {
		t.Fatalf("releaseOwnedSlab did not clear pooledSlab/rows")
	}
	if h.buf[1].Bytes != nil || h.buf[0].I64 != 0 {
		t.Fatalf("pooled slab not cleared on releaseOwnedSlab")
	}
	tbl.releaseOwnedSlab() // idempotent second call
}

func TestW6C1_EncodeOrderedRowPKIDIntoParity(t *testing.T) {
	intCol := collections.RowColumnDef{Name: "id", Type: collections.RowColInt64, PrimaryKey: true}
	for _, v := range []int64{math.MinInt64, -1000, -1, 0, 1, 1000, math.MaxInt64} {
		rv := collections.RowInt64(v)
		want, err := collections.EncodeRowPrimaryKeyID(intCol, rv)
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(int64 %d): %v", v, err)
		}
		var got [16]byte
		if !encodeOrderedRowPKIDInto(got[:], intCol, rv) {
			t.Fatalf("encodeOrderedRowPKIDInto(int64 %d) returned false", v)
		}
		if !bytes.Equal(got[:], want) {
			t.Fatalf("int64 %d: got %x, want %x", v, got[:], want)
		}
	}

	uintCol := collections.RowColumnDef{Name: "id", Type: collections.RowColUint64, PrimaryKey: true}
	for _, v := range []uint64{0, 1, 42, math.MaxInt64, math.MaxUint64} {
		rv := collections.RowUint64(v)
		want, err := collections.EncodeRowPrimaryKeyID(uintCol, rv)
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(uint64 %d): %v", v, err)
		}
		var got [16]byte
		if !encodeOrderedRowPKIDInto(got[:], uintCol, rv) {
			t.Fatalf("encodeOrderedRowPKIDInto(uint64 %d) returned false", v)
		}
		if !bytes.Equal(got[:], want) {
			t.Fatalf("uint64 %d: got %x, want %x", v, got[:], want)
		}
	}

	floatCol := collections.RowColumnDef{Name: "id", Type: collections.RowColFloat64, PrimaryKey: true}
	for _, v := range []float64{-1e100, -1.5, math.Copysign(0, -1), 0.0, 1.5, 1e100} {
		rv := collections.RowFloat64(v)
		want, err := collections.EncodeRowPrimaryKeyID(floatCol, rv)
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(float64 %v): %v", v, err)
		}
		var got [16]byte
		if !encodeOrderedRowPKIDInto(got[:], floatCol, rv) {
			t.Fatalf("encodeOrderedRowPKIDInto(float64 %v) returned false", v)
		}
		if !bytes.Equal(got[:], want) {
			t.Fatalf("float64 %v: got %x, want %x", v, got[:], want)
		}
	}
	var got [16]byte
	if encodeOrderedRowPKIDInto(got[:], floatCol, collections.RowFloat64(math.NaN())) {
		t.Fatalf("NaN must return false and fall back to error path")
	}
	if encodeOrderedRowPKIDInto(got[:], floatCol, collections.RowFloat64(math.Inf(1))) {
		t.Fatalf("+Inf must return false and fall back to error path")
	}
	if encodeOrderedRowPKIDInto(got[:], intCol, collections.RowNull()) {
		t.Fatalf("NULL must return false and fall back to error path")
	}
}

func TestW6C1_ZeroCrossQueryContaminationSequentialAndConcurrent(t *testing.T) {
	_, db := w6c1OpenConnectorAndDB(t)
	if _, err := db.Exec(`CREATE TABLE w6c1_items (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, tag TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("create table: %v", err)
	}

	// Sequential inserts across 1-row, 16-row, 80-row, and 300-row chunk boundaries.
	if _, err := db.Exec(`INSERT INTO w6c1_items (id, balance, tag) VALUES (1, 100, 'single_row_1')`); err != nil {
		t.Fatalf("insert 1 row: %v", err)
	}
	const totalRows = 300
	var ins strings.Builder
	ins.WriteString(`INSERT INTO w6c1_items (id, balance, tag) VALUES `)
	for i := 2; i <= totalRows; i++ {
		if i > 2 {
			ins.WriteByte(',')
		}
		fmt.Fprintf(&ins, "(%d, %d, 'init_%04d')", i, i*10, i)
	}
	if _, err := db.Exec(ins.String()); err != nil {
		t.Fatalf("insert multi-row: %v", err)
	}

	// Run multiple sequential UPDATE ... FROM (VALUES ...) batches of identical size
	// with distinct strings so pooled []query.Value slabs are aggressively reused.
	for round := 0; round < 6; round++ {
		var upd strings.Builder
		upd.WriteString(`UPDATE w6c1_items SET balance = balance + v.d, tag = v.t FROM (VALUES `)
		for i := 1; i <= 64; i++ {
			if i > 1 {
				upd.WriteByte(',')
			}
			id := i + (round%3)*64
			fmt.Fprintf(&upd, "(%d, %d, 'r%d_row%03d_payload')", id, round+1, round, id)
		}
		upd.WriteString(`) AS v(id, d, t) WHERE w6c1_items.id = v.id`)
		if _, err := db.Exec(upd.String()); err != nil {
			t.Fatalf("round %d update: %v", round, err)
		}
	}

	// Verify exact strings and balances (no cross-round bleed).
	for id := 1; id <= 192; id++ {
		var bal int64
		var tag string
		if err := db.QueryRow(`SELECT balance, tag FROM w6c1_items WHERE id = $1`, id).Scan(&bal, &tag); err != nil {
			t.Fatalf("select id=%d: %v", id, err)
		}
		// group 0 (1..64) updated in rounds 0, 3 -> deltas 1+4 = 5, last round 3
		// group 1 (65..128) updated in rounds 1, 4 -> deltas 2+5 = 7, last round 4
		// group 2 (129..192) updated in rounds 2, 5 -> deltas 3+6 = 9, last round 5
		group := (id - 1) / 64
		lastRound := group + 3
		wantDelta := int64((group + 1) + (group + 4))
		initBal := int64(id * 10)
		if id == 1 {
			initBal = 100
		}
		wantTag := fmt.Sprintf("r%d_row%03d_payload", lastRound, id)
		if bal != initBal+wantDelta || tag != wantTag {
			t.Fatalf("id=%d got (bal=%d, tag=%q), want (bal=%d, tag=%q)", id, bal, tag, initBal+wantDelta, wantTag)
		}
	}

	// Concurrent non-overlapping UPDATE ... FROM (VALUES ...) in READ COMMITTED txs under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			base := 201 + worker*20
			for iter := 0; iter < 5; iter++ {
				tx, err := db.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelReadCommitted})
				if err != nil {
					errCh <- err
					return
				}
				var q strings.Builder
				q.WriteString(`UPDATE w6c1_items SET balance = balance + v.d, tag = v.t FROM (VALUES `)
				for j := 0; j < 20; j++ {
					if j > 0 {
						q.WriteByte(',')
					}
					id := base + j
					fmt.Fprintf(&q, "(%d, 1, 'w%d_i%d_id%d')", id, worker, iter, id)
				}
				q.WriteString(`) AS v(id, d, t) WHERE w6c1_items.id = v.id`)
				if _, err := tx.Exec(q.String()); err != nil {
					_ = tx.Rollback()
					errCh <- err
					return
				}
				if err := tx.Commit(); err != nil {
					errCh <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent update error: %v", err)
	}
	for worker := 0; worker < 4; worker++ {
		base := 201 + worker*20
		for j := 0; j < 20; j++ {
			id := base + j
			var bal int64
			var tag string
			if err := db.QueryRow(`SELECT balance, tag FROM w6c1_items WHERE id = $1`, id).Scan(&bal, &tag); err != nil {
				t.Fatalf("verify concurrent id=%d: %v", id, err)
			}
			wantBal := int64(id*10 + 5)
			wantTag := fmt.Sprintf("w%d_i4_id%d", worker, id)
			if bal != wantBal || tag != wantTag {
				t.Fatalf("concurrent id=%d got (%d, %q), want (%d, %q)", id, bal, tag, wantBal, wantTag)
			}
		}
	}
}

func TestW6C1_UpdateFromValuesReturningAndResidualWhereAndFirstMatch(t *testing.T) {
	_, db := w6c1OpenConnectorAndDB(t)
	if _, err := db.Exec(`CREATE TABLE w6c1_ret (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, tag TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO w6c1_ret (id, balance, tag) VALUES (1, 100, 'a'), (2, 200, 'b'), (3, 300, 'c'), (4, 400, 'd')`); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// 1. Autocommit UPDATE ... FROM (VALUES ...) with duplicate keys, residual WHERE, and RETURNING referencing both target and FROM columns.
	rows, err := db.Query(`
		UPDATE w6c1_ret AS t
		SET balance = t.balance + v.delta, tag = v.note
		FROM (VALUES (1, 50, 'first_1'), (1, 999, 'dup_1'), (2, -250, 'skip_neg'), (3, 75, 'ok_3')) AS v(id, delta, note)
		WHERE t.id = v.id AND t.balance + v.delta >= 0
		RETURNING t.id, t.balance, t.tag, v.delta, v.note
	`)
	if err != nil {
		t.Fatalf("autocommit update returning: %v", err)
	}
	defer func() { _ = rows.Close() }()
	type retRow struct {
		id, bal, delta int64
		tag, note      string
	}
	var got []retRow
	for rows.Next() {
		var r retRow
		if err := rows.Scan(&r.id, &r.bal, &r.tag, &r.delta, &r.note); err != nil {
			t.Fatalf("scan returning: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	want := []retRow{
		{id: 1, bal: 150, tag: "first_1", delta: 50, note: "first_1"},
		{id: 3, bal: 375, tag: "ok_3", delta: 75, note: "ok_3"},
	}
	if len(got) != len(want) {
		t.Fatalf("autocommit returning rows = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d = %+v, want %+v", i, got[i], want[i])
		}
	}

	// 2. Transactional UPDATE ... FROM (VALUES ...) RETURNING (exact PK join, no residual WHERE).
	tx, err := db.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	txRows, err := tx.Query(`
		UPDATE w6c1_ret
		SET balance = balance + v.delta
		FROM (VALUES (2, 10, 'tx_2'), (2, 888, 'tx_2_dup'), (4, -40, 'tx_4')) AS v(id, delta, note)
		WHERE w6c1_ret.id = v.id
		RETURNING w6c1_ret.id, w6c1_ret.balance, v.note
	`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx update returning: %v", err)
	}
	var txGot []string
	for txRows.Next() {
		var id, bal int64
		var note string
		if err := txRows.Scan(&id, &bal, &note); err != nil {
			_ = txRows.Close()
			_ = tx.Rollback()
			t.Fatalf("scan tx returning: %v", err)
		}
		txGot = append(txGot, fmt.Sprintf("%d:%d:%s", id, bal, note))
	}
	_ = txRows.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit tx: %v", err)
	}
	wantTx := []string{"2:210:tx_2", "4:360:tx_4"}
	if strings.Join(txGot, ",") != strings.Join(wantTx, ",") {
		t.Fatalf("tx returning = %v, want %v", txGot, wantTx)
	}

	// 3. DELETE ... USING (VALUES ...) RETURNING + non-RETURNING DELETE ... USING.
	delRows, err := db.Query(`
		DELETE FROM w6c1_ret
		USING (VALUES (4, 'bye_4')) AS v(id, reason)
		WHERE w6c1_ret.id = v.id
		RETURNING w6c1_ret.id, v.reason
	`)
	if err != nil {
		t.Fatalf("delete using returning: %v", err)
	}
	var delID int64
	var delReason string
	if !delRows.Next() {
		t.Fatalf("expected 1 deleted returning row")
	}
	if err := delRows.Scan(&delID, &delReason); err != nil {
		t.Fatalf("scan delete returning: %v", err)
	}
	_ = delRows.Close()
	if delID != 4 || delReason != "bye_4" {
		t.Fatalf("delete returning = (%d, %q), want (4, \"bye_4\")", delID, delReason)
	}
	res, err := db.Exec(`DELETE FROM w6c1_ret USING (VALUES (3)) AS v(id) WHERE w6c1_ret.id = v.id`)
	if err != nil {
		t.Fatalf("delete using: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("delete using affected = %d, want 1", n)
	}
}

func TestW6C1_MemoryBudgetAndInsertErrorPaths(t *testing.T) {
	conn, db := w6c1OpenConnectorAndDB(t)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w6c1_bud (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, note TEXT DEFAULT 'def') ENGINE = row`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	// Insert with NOT NULL error mid-batch across chunk boundary (row 20 violates NOT NULL).
	var badIns strings.Builder
	badIns.WriteString(`INSERT INTO w6c1_bud (id, val, note) VALUES `)
	for i := 1; i <= 25; i++ {
		if i > 1 {
			badIns.WriteByte(',')
		}
		if i == 20 {
			fmt.Fprintf(&badIns, "(%d, NULL, 'bad')", i)
		} else {
			fmt.Fprintf(&badIns, "(%d, %d, DEFAULT)", i, i*10)
		}
	}
	if _, err := db.ExecContext(ctx, badIns.String()); err == nil {
		t.Fatalf("expected NOT NULL error on mid-batch row 20")
	}

	// Seed 64 valid rows cleanly after error path (verifies pooled slabs were released cleanly).
	var goodIns strings.Builder
	goodIns.WriteString(`INSERT INTO w6c1_bud (id, val, note) VALUES `)
	for i := 1; i <= 64; i++ {
		if i > 1 {
			goodIns.WriteByte(',')
		}
		fmt.Fprintf(&goodIns, "(%d, %d, DEFAULT)", i, i*10)
	}
	if _, err := db.ExecContext(ctx, goodIns.String()); err != nil {
		t.Fatalf("seed valid rows: %v", err)
	}

	// Tight MaxMemoryBytes on evalValuesList, loadCollectionRowsByIDsWithOptions, and evalMultiDMLJoin.
	tightOpts := query.QueryOptions{MaxMemoryBytes: 512}
	updSQL := w6c1BuildUpdateFromValuesSQL("w6c1_bud", 64)
	parsed, err := Parse(strings.ReplaceAll(updSQL, "balance", "val"))
	if err != nil {
		t.Fatalf("parse update: %v", err)
	}
	uStmt := parsed.(*UpdateStmt)
	_, err = evalMultiDMLJoin(
		withMultiDMLOmitDoc(ctx),
		conn.mgr,
		uStmt.Table, uStmt.Alias, uStmt.From, uStmt.FromJoins, uStmt.Where,
		nil, tightOpts, newMemBudget(tightOpts), nil,
	)
	if !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("evalMultiDMLJoin under tight budget: got err=%v, want ErrMemoryLimitExceeded", err)
	}

	col, err := conn.mgr.OpenCollection("w6c1_bud")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}
	ids := make([][]byte, 64)
	for i := 0; i < 64; i++ {
		ids[i] = encodeInt64PKID(int64(i + 1))
	}
	if _, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "w6c1_bud", "w6c1_bud", ids, newMemBudget(tightOpts), false); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("loadCollectionRowsByIDsWithOptions under tight budget: got err=%v, want ErrMemoryLimitExceeded", err)
	}
}

func TestW6C1_BudgetClassCapFallbackAndSlackAccounting(t *testing.T) {
	valSize := int64(unsafe.Sizeof(query.Value{}))

	// 1. Boundary where exact 32769 cells fit in MaxMemoryBytes, but rounded
	// classCap (65536 cells) does NOT fit: must fall back to exact-size unpooled slab.
	const exactLarge = 32769
	exactLargeBytes := int64(exactLarge) * valSize
	bLarge := &memBudget{limit: exactLargeBytes + int64(exactLarge)*24}
	slabLarge, hLarge := acquireValuesSlabForBudget(bLarge, exactLarge, 1)
	if len(slabLarge) != exactLarge || cap(slabLarge) != exactLarge || hLarge != nil {
		t.Fatalf("exact-size fallback for 32769 cells failed: len=%d cap=%d handle=%v", len(slabLarge), cap(slabLarge), hLarge)
	}
	if bLarge.used != 0 {
		t.Fatalf("unpooled fallback must not charge slack to budget.used: got %d", bLarge.used)
	}

	// 2. Boundary with evalValuesListPooled on 33 rows x 1 col (next class = 64):
	// budget allows exact 33 rows (33*(valSize+24)), NOT 64 cells -> must succeed
	// via exact-size unpooled fallback with pooledSlab == nil.
	var sb strings.Builder
	sb.WriteString("VALUES ")
	for i := 1; i <= 33; i++ {
		if i > 1 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "(%d)", i)
	}
	parsed, err := Parse(sb.String())
	if err != nil {
		t.Fatalf("parse VALUES(33): %v", err)
	}
	sel33 := parsed.(*SelectStmt)
	exact33Total := int64(33) * (valSize + 24)
	ecExact := &extendedExecCtx{
		ctx:    context.Background(),
		budget: &memBudget{limit: exact33Total},
	}
	tblExact, err := ecExact.evalValuesListPooled(sel33, nil)
	if err != nil {
		t.Fatalf("evalValuesListPooled at exact 33-row budget failed: %v", err)
	}
	if tblExact.pooledSlab != nil {
		t.Fatalf("expected unpooled exact-size fallback when classCap(64) exceeds budget, got pooledSlab=%+v", tblExact.pooledSlab)
	}
	if len(tblExact.rows) != 33 || ecExact.budget.used != exact33Total {
		t.Fatalf("exact 33-row eval: len=%d used=%d want 33, %d", len(tblExact.rows), ecExact.budget.used, exact33Total)
	}

	// 1 byte tighter than exact 33 rows must still fail with ErrMemoryLimitExceeded.
	ecTooTight := &extendedExecCtx{
		ctx:    context.Background(),
		budget: &memBudget{limit: exact33Total - 1},
	}
	if _, err := ecTooTight.evalValuesListPooled(sel33, nil); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("evalValuesListPooled 1 byte under exact budget: got err=%v, want ErrMemoryLimitExceeded", err)
	}

	// 3. When budget fits full rounded classCap(64) + 33*24 headers, must borrow
	// pooled slab, account for (64-33)*valSize unused slack while live, and refund
	// that slack cleanly on releaseOwnedSlab().
	class64BudgetLimit := int64(64)*valSize + int64(33)*24
	wantSlack := int64(64-33) * valSize
	ecPooled := &extendedExecCtx{
		ctx:    context.Background(),
		budget: &memBudget{limit: class64BudgetLimit},
	}
	tblPooled, err := ecPooled.evalValuesListPooled(sel33, nil)
	if err != nil {
		t.Fatalf("evalValuesListPooled at full classCap budget failed: %v", err)
	}
	if tblPooled.pooledSlab == nil || cap(tblPooled.pooledSlab.buf) != 64 {
		t.Fatalf("expected pooled class-64 slab, got %+v", tblPooled.pooledSlab)
	}
	if ecPooled.budget.used != exact33Total+wantSlack {
		t.Fatalf("live budget.used = %d, want %d (rows %d + slack %d)", ecPooled.budget.used, exact33Total+wantSlack, exact33Total, wantSlack)
	}
	tblPooled.releaseOwnedSlab()
	if ecPooled.budget.used != exact33Total {
		t.Fatalf("post-release budget.used = %d, want %d (slack refunded)", ecPooled.budget.used, exact33Total)
	}
}

func TestW6C1_OrdinarySelectValuesDoesNotBorrowPool(t *testing.T) {
	parsed, err := Parse(`VALUES (1, 'a'), (2, 'b'), (3, 'c')`)
	if err != nil {
		t.Fatalf("parse VALUES: %v", err)
	}
	sel := parsed.(*SelectStmt)
	ec := &extendedExecCtx{
		ctx:    context.Background(),
		budget: newMemBudget(query.QueryOptions{}),
	}

	// Default evalValuesList (used by evalValuesSource / ordinary SELECT) must NOT
	// borrow from the DML slab pool.
	ordinaryTbl, err := ec.evalValuesList(sel, nil)
	if err != nil {
		t.Fatalf("evalValuesList: %v", err)
	}
	if ordinaryTbl.pooledSlab != nil {
		t.Fatalf("ordinary evalValuesList must not attach pooledSlab, got %+v", ordinaryTbl.pooledSlab)
	}
	if len(ordinaryTbl.rows) != 3 || ordinaryTbl.rows[2][1].AsString() != "c" {
		t.Fatalf("unexpected ordinary VALUES rows: %+v", ordinaryTbl.rows)
	}

	// Explicit opt-in evalValuesListPooled (used by evalMultiDMLJoin) borrows and releases cleanly.
	pooledTbl, err := ec.evalValuesListPooled(sel, nil)
	if err != nil {
		t.Fatalf("evalValuesListPooled: %v", err)
	}
	if pooledTbl.pooledSlab == nil {
		t.Fatalf("evalValuesListPooled should attach pooledSlab when within budget")
	}
	pooledTbl.releaseOwnedSlab()
	if pooledTbl.pooledSlab != nil || pooledTbl.rows != nil {
		t.Fatalf("releaseOwnedSlab did not clear pooledTbl")
	}

	// End-to-end ordinary SELECT * FROM (VALUES ...) executes cleanly.
	_, db := w6c1OpenConnectorAndDB(t)
	rows, err := db.Query(`SELECT id, lbl FROM (VALUES (10, 'x'), (20, 'y')) AS v(id, lbl) ORDER BY id`)
	if err != nil {
		t.Fatalf("select from values: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var got []string
	for rows.Next() {
		var id int64
		var lbl string
		if err := rows.Scan(&id, &lbl); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, fmt.Sprintf("%d:%s", id, lbl))
	}
	if strings.Join(got, ",") != "10:x,20:y" {
		t.Fatalf("select from values = %v, want [10:x 20:y]", got)
	}
}

func TestW6C1_PooledValuesSlackDoesNotRejectTightBudgetString(t *testing.T) {
	valSize := int64(unsafe.Sizeof(query.Value{}))

	// 1. Direct evalValuesListPooled with 1 row containing a 1-byte string 'a':
	// budget == 16*valSize + 24 passes rounded classCap(16) + 1 row header, then
	// the 1-byte string payload tips 16*valSize + 25 > limit. Must detach to
	// exact-size unpooled slab (2*valSize + 25 <= limit) instead of failing!
	parsed, err := Parse(`VALUES (1, 'a')`)
	if err != nil {
		t.Fatalf("parse VALUES: %v", err)
	}
	sel := parsed.(*SelectStmt)
	tightLimit := int64(16)*valSize + 24
	ec := &extendedExecCtx{
		ctx:    context.Background(),
		budget: &memBudget{limit: tightLimit},
	}
	tbl, err := ec.evalValuesListPooled(sel, nil)
	if err != nil {
		t.Fatalf("evalValuesListPooled with 1-byte string at rounded class boundary must not fail: %v", err)
	}
	if tbl.pooledSlab != nil {
		t.Fatalf("expected detach to exact-size unpooled slab, got pooledSlab=%+v", tbl.pooledSlab)
	}
	wantExact := int64(2)*valSize + 24 + 1
	if ec.budget.used != wantExact {
		t.Fatalf("budget.used = %d, want exact %d", ec.budget.used, wantExact)
	}
	if len(tbl.rows) != 1 || tbl.rows[0][0].I64 != 1 || tbl.rows[0][1].AsString() != "a" {
		t.Fatalf("unexpected row after detach: %+v", tbl.rows)
	}

	// 2. End-to-end evalMultiDMLJoin with a tight budget that fits exact rows
	// (fromTbl + targetTbl + joinedTbl) + non-empty strings, NOT rounded pool slack.
	conn, db := w6c1OpenConnectorAndDB(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE w6c1_tight_str (id BIGINT PRIMARY KEY, tag TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w6c1_tight_str (id, tag) VALUES (1, 'old')`); err != nil {
		t.Fatalf("seed row: %v", err)
	}
	updParsed, err := Parse(`UPDATE w6c1_tight_str SET tag = v.t FROM (VALUES (1, 'new_val')) AS v(id, t) WHERE w6c1_tight_str.id = v.id`)
	if err != nil {
		t.Fatalf("parse update: %v", err)
	}
	uStmt := updParsed.(*UpdateStmt)

	// Measure exact unpooled memory usage first on a generous budget (post-release
	// used reflects exact populated fromTbl + targetTbl + joinedTbl rows).
	measureBudget := newMemBudget(query.QueryOptions{MaxMemoryBytes: 1 << 20})
	measureRes, err := evalMultiDMLJoin(
		withMultiDMLOmitDoc(ctx), conn.mgr,
		uStmt.Table, uStmt.Alias, uStmt.From, uStmt.FromJoins, uStmt.Where,
		nil, query.QueryOptions{MaxMemoryBytes: 1 << 20}, measureBudget, nil,
	)
	if err != nil {
		t.Fatalf("measure evalMultiDMLJoin: %v", err)
	}
	measureRes.releaseJoinedSlab()
	exactUsed := measureBudget.used

	// Re-run with MaxMemoryBytes == exactUsed (too tight for 3x rounded 16-cell
	// pool slacks, but exact for the actual rows + strings): must SUCCEED.
	tightOpts := query.QueryOptions{MaxMemoryBytes: exactUsed}
	tightRes, err := evalMultiDMLJoin(
		withMultiDMLOmitDoc(ctx), conn.mgr,
		uStmt.Table, uStmt.Alias, uStmt.From, uStmt.FromJoins, uStmt.Where,
		nil, tightOpts, newMemBudget(tightOpts), nil,
	)
	if err != nil {
		t.Fatalf("evalMultiDMLJoin at exact budget (%d bytes) failed due to pool slack: %v", exactUsed, err)
	}
	defer tightRes.releaseJoinedSlab()
	if len(tightRes.matchedIDs) != 1 || len(tightRes.joinedTbl.rows) != 1 {
		t.Fatalf("expected 1 matched row, got matched=%d rows=%d", len(tightRes.matchedIDs), len(tightRes.joinedTbl.rows))
	}
}

func TestW6C1_SingleVisibleRowKeepsStandaloneByteCopies(t *testing.T) {
	conn, db := w6c1OpenConnectorAndDB(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE w6c1_one_row (id BIGINT PRIMARY KEY, tag TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	// Use 20-byte text values (24B allocator class) alongside 16-byte hex _id
	// (16B allocator class): standalone copies live in distinct size-class spans
	// and can never be adjacent at offset +16, whereas chunked copies pack
	// contiguously inside idChunk at exact offset +16.
	if _, err := db.ExecContext(ctx, `INSERT INTO w6c1_one_row (id, tag) VALUES (1, 'short_visible_tag_01'), (2, 'short_visible_tag_02')`); err != nil {
		t.Fatalf("seed rows: %v", err)
	}
	col, err := conn.mgr.OpenCollection("w6c1_one_row")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Single visible row lookup (even with missing IDs ahead of it): both _id and
	// tag on row 0 must use exact standalone copies (no 4 KiB idChunk allocated).
	oneIDs := [][]byte{encodeInt64PKID(999), encodeInt64PKID(1)}
	oneTbl, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "w6c1_one_row", "w6c1_one_row", oneIDs, newMemBudget(query.QueryOptions{}), false)
	if err != nil {
		t.Fatalf("load single visible row: %v", err)
	}
	defer oneTbl.releaseOwnedSlab()
	if len(oneTbl.rows) != 1 {
		t.Fatalf("expected 1 visible row, got %d", len(oneTbl.rows))
	}
	idIdx := oneTbl.colIndex["_id"]
	tagIdx := oneTbl.colIndex["tag"]
	r0ID := oneTbl.rows[0][idIdx].Bytes
	r0Tag := oneTbl.rows[0][tagIdx].Bytes
	if len(r0ID) != 16 || string(r0Tag) != "short_visible_tag_01" {
		t.Fatalf("unexpected row 0 values: id=%q tag=%q", string(r0ID), string(r0Tag))
	}
	p0ID := uintptr(unsafe.Pointer(&r0ID[0]))
	p0Tag := uintptr(unsafe.Pointer(&r0Tag[0]))
	if p0Tag == p0ID+uintptr(len(r0ID)) {
		t.Fatalf("first visible row packed _id and tag into a shared 4 KiB chunk; want standalone copies")
	}

	// Two visible rows: row 0 stays standalone, row 1 enables chunking and packs
	// _id and tag contiguously inside idChunk.
	twoIDs := [][]byte{encodeInt64PKID(1), encodeInt64PKID(2)}
	twoTbl, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "w6c1_one_row", "w6c1_one_row", twoIDs, newMemBudget(query.QueryOptions{}), false)
	if err != nil {
		t.Fatalf("load two visible rows: %v", err)
	}
	defer twoTbl.releaseOwnedSlab()
	if len(twoTbl.rows) != 2 {
		t.Fatalf("expected 2 visible rows, got %d", len(twoTbl.rows))
	}
	r1ID := twoTbl.rows[1][idIdx].Bytes
	r1Tag := twoTbl.rows[1][tagIdx].Bytes
	if len(r1ID) != 16 || string(r1Tag) != "short_visible_tag_02" {
		t.Fatalf("unexpected row 1 values: id=%q tag=%q", string(r1ID), string(r1Tag))
	}
	p1ID := uintptr(unsafe.Pointer(&r1ID[0]))
	p1Tag := uintptr(unsafe.Pointer(&r1Tag[0]))
	if p1Tag != p1ID+uintptr(len(r1ID)) {
		t.Fatalf("second visible row did not pack _id and tag into shared chunk (p1ID=%x p1Tag=%x)", p1ID, p1Tag)
	}
}

func TestW6C1_SparsePointLookupBudgetAccounting(t *testing.T) {
	conn, db := w6c1OpenConnectorAndDB(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE w6c1_sparse (id BIGINT PRIMARY KEY, payload TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	payload := strings.Repeat("x", 8192)
	if _, err := db.ExecContext(ctx, `INSERT INTO w6c1_sparse (id, payload) VALUES (1, $1)`, payload); err != nil {
		t.Fatalf("seed row: %v", err)
	}
	col, err := conn.mgr.OpenCollection("w6c1_sparse")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	valSize := int64(unsafe.Sizeof(query.Value{}))
	// Build 101 candidate IDs: 100 missing + 1 surviving row (id=1).
	sparseIDs := make([][]byte, 0, 101)
	for i := 1000; i < 1100; i++ {
		sparseIDs = append(sparseIDs, encodeInt64PKID(int64(i)))
	}
	sparseIDs = append(sparseIDs, encodeInt64PKID(1))

	// 1. Generous budget: rowSlab (101 * 4 cols = 404 -> classCap 512) is retained
	// while out is live, so budget.used must account for ALL 512 retained cells,
	// and releaseOwnedSlab() must refund the 508 unused cells.
	genBudget := &memBudget{limit: 1 << 20}
	genTbl, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "w6c1_sparse", "w6c1_sparse", sparseIDs, genBudget, false)
	if err != nil {
		t.Fatalf("sparse load under generous budget: %v", err)
	}
	nCols := len(genTbl.columns) // _id, id, payload, _doc = 4
	_, classCap, _ := valuesSlabPoolClass(len(sparseIDs) * nCols)
	minRetained := int64(classCap)*valSize + 24 + int64(len(payload)) + 16
	if genBudget.used < minRetained {
		t.Fatalf("sparse live budget.used = %d, want >= %d (all %d retained slab cells + payload)", genBudget.used, minRetained, classCap)
	}
	genTbl.releaseOwnedSlab()
	wantAfterRelease := int64(nCols)*valSize + 24 + int64(len(payload)) + 16
	if genBudget.used != wantAfterRelease {
		t.Fatalf("sparse post-release budget.used = %d, want exact survivor charge %d", genBudget.used, wantAfterRelease)
	}

	// 2. All-missing lookup (0 survivors): all preallocated slab bytes and pool
	// slack must be refunded cleanly on return.
	missBudget := &memBudget{limit: 1 << 20}
	missTbl, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "w6c1_sparse", "w6c1_sparse", sparseIDs[:100], missBudget, false)
	if err != nil {
		t.Fatalf("all-missing load: %v", err)
	}
	if len(missTbl.rows) != 0 || missTbl.pooledSlab != nil || missBudget.used != 0 {
		t.Fatalf("all-missing load must release slab and refund budget: rows=%d pooled=%v used=%d", len(missTbl.rows), missTbl.pooledSlab, missBudget.used)
	}

	// 3. Tight budget where 101*nCols raw slab fits initially, then the 8 KiB
	// payload on the 1 surviving row tips slab+payload > limit while the single
	// surviving row + payload fits: must compact to exact size, refund unused
	// candidate slots, and succeed!
	tightLimit := int64(len(sparseIDs)*nCols)*valSize + 4096 // fits 404 cells, NOT 404 cells + 8 KiB payload
	if tightLimit < wantAfterRelease {
		t.Fatalf("test setup bug: tightLimit=%d < single survivor=%d", tightLimit, wantAfterRelease)
	}
	tightBudget := &memBudget{limit: tightLimit}
	tightTbl, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "w6c1_sparse", "w6c1_sparse", sparseIDs, tightBudget, false)
	if err != nil {
		t.Fatalf("sparse load under tight budget must compact instead of failing: %v", err)
	}
	if tightTbl.pooledSlab != nil {
		t.Fatalf("expected compacted exact-size unpooled table under tight budget, got pooledSlab=%+v", tightTbl.pooledSlab)
	}
	if len(tightTbl.rows) != 1 || tightBudget.used != wantAfterRelease || tightBudget.used > tightBudget.limit {
		t.Fatalf("tight sparse result: rows=%d used=%d want=%d limit=%d", len(tightTbl.rows), tightBudget.used, wantAfterRelease, tightBudget.limit)
	}

	// 4. Budget smaller than the 1 surviving row + 8 KiB payload must still fail
	// with ErrMemoryLimitExceeded.
	tooTightBudget := &memBudget{limit: wantAfterRelease - 1}
	if _, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "w6c1_sparse", "w6c1_sparse", sparseIDs, tooTightBudget, false); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("sparse load below 1-survivor budget: got err=%v, want ErrMemoryLimitExceeded", err)
	}
}

func TestW6C1_NonPKAndSourceJoinDoNotCarryPoolSlack(t *testing.T) {
	conn, db := w6c1OpenConnectorAndDB(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE w6c1_nonpk (id BIGINT PRIMARY KEY, code BIGINT NOT NULL, val BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("create w6c1_nonpk: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w6c1_nonpk (id, code, val) VALUES (1, 10, 100)`); err != nil {
		t.Fatalf("seed w6c1_nonpk: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE w6c1_aux (code BIGINT PRIMARY KEY, delta BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("create w6c1_aux: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w6c1_aux (code, delta) VALUES (10, 5)`); err != nil {
		t.Fatalf("seed w6c1_aux: %v", err)
	}

	// 1. Non-PK predicate: fromTbl (1 row x 2 cols -> class 16) must detach its
	// pooled slab before loading targetTbl so tight MaxMemoryBytes == exactUsed succeeds.
	nonPKParsed, err := Parse(`UPDATE w6c1_nonpk SET val = val + v.d FROM (VALUES (10, 5)) AS v(code, d) WHERE w6c1_nonpk.code = v.code`)
	if err != nil {
		t.Fatalf("parse non-PK update: %v", err)
	}
	uNonPK := nonPKParsed.(*UpdateStmt)
	measureBudget := newMemBudget(query.QueryOptions{MaxMemoryBytes: 1 << 20})
	measureRes, err := evalMultiDMLJoin(
		withMultiDMLOmitDoc(ctx), conn.mgr,
		uNonPK.Table, uNonPK.Alias, uNonPK.From, uNonPK.FromJoins, uNonPK.Where,
		nil, query.QueryOptions{MaxMemoryBytes: 1 << 20}, measureBudget, nil,
	)
	if err != nil {
		t.Fatalf("measure non-PK join: %v", err)
	}
	if measureRes.usedPKFastPath || len(measureRes.matchedIDs) != 1 {
		t.Fatalf("expected non-PK path with 1 match, got fast=%v matched=%d", measureRes.usedPKFastPath, len(measureRes.matchedIDs))
	}
	exactNonPK := measureBudget.used
	tightNonPKOpts := query.QueryOptions{MaxMemoryBytes: exactNonPK}
	tightNonPKRes, err := evalMultiDMLJoin(
		withMultiDMLOmitDoc(ctx), conn.mgr,
		uNonPK.Table, uNonPK.Alias, uNonPK.From, uNonPK.FromJoins, uNonPK.Where,
		nil, tightNonPKOpts, newMemBudget(tightNonPKOpts), nil,
	)
	if err != nil {
		t.Fatalf("non-PK evalMultiDMLJoin at exact budget (%d) failed due to VALUES pool slack: %v", exactNonPK, err)
	}
	if len(tightNonPKRes.matchedIDs) != 1 {
		t.Fatalf("expected 1 match on tight non-PK join, got %d", len(tightNonPKRes.matchedIDs))
	}

	// 2. Source join (len(fromJoins) > 0): leading VALUES must stay unpooled so
	// execMemJoin never carries leading VALUES pool rounding slack.
	srcJoinParsed, err := Parse(`UPDATE w6c1_nonpk SET val = val + a.delta FROM (VALUES (10)) AS v(code) JOIN w6c1_aux AS a ON v.code = a.code WHERE w6c1_nonpk.code = v.code`)
	if err != nil {
		t.Fatalf("parse source-join update: %v", err)
	}
	uSrcJoin := srcJoinParsed.(*UpdateStmt)
	measureSrcBudget := newMemBudget(query.QueryOptions{MaxMemoryBytes: 1 << 20})
	measureSrcRes, err := evalMultiDMLJoin(
		withMultiDMLOmitDoc(ctx), conn.mgr,
		uSrcJoin.Table, uSrcJoin.Alias, uSrcJoin.From, uSrcJoin.FromJoins, uSrcJoin.Where,
		nil, query.QueryOptions{MaxMemoryBytes: 1 << 20}, measureSrcBudget, nil,
	)
	if err != nil {
		t.Fatalf("measure source-join: %v", err)
	}
	if len(measureSrcRes.matchedIDs) != 1 {
		t.Fatalf("expected 1 match on source-join, got %d", len(measureSrcRes.matchedIDs))
	}
	exactSrcJoin := measureSrcBudget.used
	tightSrcOpts := query.QueryOptions{MaxMemoryBytes: exactSrcJoin}
	tightSrcRes, err := evalMultiDMLJoin(
		withMultiDMLOmitDoc(ctx), conn.mgr,
		uSrcJoin.Table, uSrcJoin.Alias, uSrcJoin.From, uSrcJoin.FromJoins, uSrcJoin.Where,
		nil, tightSrcOpts, newMemBudget(tightSrcOpts), nil,
	)
	if err != nil {
		t.Fatalf("source-join evalMultiDMLJoin at exact budget (%d) failed due to leading VALUES pool slack: %v", exactSrcJoin, err)
	}
	if len(tightSrcRes.matchedIDs) != 1 {
		t.Fatalf("expected 1 match on tight source-join, got %d", len(tightSrcRes.matchedIDs))
	}
}

func TestW6C1_ReturningNeverCarriesJoinedSlabPadding(t *testing.T) {
	conn, db := w6c1OpenConnectorAndDB(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE w6c1_ret_tight (id BIGINT PRIMARY KEY, val BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w6c1_ret_tight (id, val) VALUES (1, 100), (2, 200)`); err != nil {
		t.Fatalf("seed rows: %v", err)
	}

	updParsed, err := Parse(`UPDATE w6c1_ret_tight SET val = val + v.d FROM (VALUES (1, 5)) AS v(id, d) WHERE w6c1_ret_tight.id = v.id RETURNING w6c1_ret_tight.id, w6c1_ret_tight.val, v.d`)
	if err != nil {
		t.Fatalf("parse update returning: %v", err)
	}
	uStmt := updParsed.(*UpdateStmt)

	// 1. Verify evalMultiDMLJoin without withMultiDMLOmitDoc (the RETURNING path)
	// does NOT attach a pooled slab to joinedTbl (zero pool padding carried out).
	checkBudget := newMemBudget(query.QueryOptions{MaxMemoryBytes: 1 << 20})
	joinRes, err := evalMultiDMLJoin(
		ctx, conn.mgr,
		uStmt.Table, uStmt.Alias, uStmt.From, uStmt.FromJoins, uStmt.Where,
		nil, query.QueryOptions{MaxMemoryBytes: 1 << 20}, checkBudget, nil,
	)
	if err != nil {
		t.Fatalf("evalMultiDMLJoin for returning: %v", err)
	}
	if joinRes.joinedTbl.pooledSlab != nil {
		t.Fatalf("RETURNING path must not carry pooled joinedSlab, got %+v", joinRes.joinedTbl.pooledSlab)
	}

	// 2. Find exact tight MaxMemoryBytes for execUpdateReturning:
	// compute the exact post-join + returning budget (with padding it would need
	// at least +10*sizeof(query.Value) more for a 16-cell joined class).
	valSize := int64(unsafe.Sizeof(query.Value{}))
	// Exact joinUsed + returning doc/op/projection overhead for 1 row is small;
	// verify that a tight budget strictly below (exactTotal + 8*valSize) passes.
	genRows, _, err := execUpdateReturning(ctx, conn.mgr, uStmt, nil, query.QueryOptions{MaxMemoryBytes: 1 << 20}, defaultDMLChunkSize)
	if err != nil {
		t.Fatalf("execUpdateReturning generous: %v", err)
	}
	_ = genRows.Close()

	// Reset row 1 and run execUpdateReturning with a tight MaxMemoryBytes:
	// exact RETURNING overhead on top of checkBudget.used is ~1500 B (< 20*valSize),
	// whereas carrying a rounded 16-cell joined slab (6 real cols -> 10*valSize
	// padding) would require ~2300 B (~29*valSize) on top of checkBudget.used.
	if _, err := db.ExecContext(ctx, `UPDATE w6c1_ret_tight SET val = 100 WHERE id = 1`); err != nil {
		t.Fatalf("reset row 1: %v", err)
	}
	tightLimit := checkBudget.used + 20*valSize // fits exact RETURNING (~19*valSize), fails if 10*valSize joined padding were carried (~29*valSize)
	tightRows, _, err := execUpdateReturning(ctx, conn.mgr, uStmt, nil, query.QueryOptions{MaxMemoryBytes: tightLimit}, defaultDMLChunkSize)
	if err != nil {
		t.Fatalf("execUpdateReturning under tight budget (%d): %v", tightLimit, err)
	}
	_ = tightRows.Close()

	// Also verify DELETE ... USING ... RETURNING under a tight budget that fits
	// exact RETURNING but would fail with 10*valSize joined padding.
	delParsed, err := Parse(`DELETE FROM w6c1_ret_tight USING (VALUES (2, 'bye')) AS v(id, note) WHERE w6c1_ret_tight.id = v.id RETURNING w6c1_ret_tight.id, v.note`)
	if err != nil {
		t.Fatalf("parse delete returning: %v", err)
	}
	dStmt := delParsed.(*DeleteStmt)
	delCheckBudget := newMemBudget(query.QueryOptions{MaxMemoryBytes: 1 << 20})
	delJoinRes, err := evalMultiDMLJoin(
		ctx, conn.mgr,
		dStmt.Table, dStmt.Alias, dStmt.Using, dStmt.UsingJoins, dStmt.Where,
		nil, query.QueryOptions{MaxMemoryBytes: 1 << 20}, delCheckBudget, nil,
	)
	if err != nil {
		t.Fatalf("evalMultiDMLJoin for delete returning: %v", err)
	}
	if delJoinRes.joinedTbl.pooledSlab != nil {
		t.Fatalf("DELETE RETURNING path must not carry pooled joinedSlab, got %+v", delJoinRes.joinedTbl.pooledSlab)
	}
	delRows, err := execDeleteReturning(ctx, conn.mgr, dStmt, nil, query.QueryOptions{MaxMemoryBytes: delCheckBudget.used + 20*valSize}, defaultDMLChunkSize)
	if err != nil {
		t.Fatalf("execDeleteReturning under tight budget: %v", err)
	}
	_ = delRows.Close()
}

func TestW6C1_SparseUnpooledLookupCompactsBeforeJoin(t *testing.T) {
	conn, db := w6c1OpenConnectorAndDB(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE w6c1_sparse_join (id BIGINT PRIMARY KEY, val BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w6c1_sparse_join (id, val) VALUES (1, 100)`); err != nil {
		t.Fatalf("seed row: %v", err)
	}
	col, err := conn.mgr.OpenCollection("w6c1_sparse_join")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	valSize := int64(unsafe.Sizeof(query.Value{}))
	// 41 candidate IDs (40 missing + 1 surviving row): 41*4 = 164 cells, whose
	// rounded pool class is 256 cells. Set budget so 164 cells fit (unpooled
	// exact fallback, rowSlabHandle == nil), NOT 256 cells.
	ids := make([][]byte, 0, 41)
	for i := 1000; i < 1040; i++ {
		ids = append(ids, encodeInt64PKID(int64(i)))
	}
	ids = append(ids, encodeInt64PKID(1))

	const nCols = 4 // _id, id, val, _doc
	exactSlabBytes := int64(len(ids)*nCols) * valSize
	unpooledSparseLimit := exactSlabBytes + 512 // allows 164-cell unpooled slab + 1 row dynamic bytes, NOT 256-cell pool class
	bDirect := &memBudget{limit: unpooledSparseLimit}
	tbl, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "w6c1_sparse_join", "w6c1_sparse_join", ids, bDirect, false)
	if err != nil {
		t.Fatalf("sparse exact-fallback load: %v", err)
	}
	if tbl.pooledSlab != nil {
		t.Fatalf("expected unpooled exact-fallback slab, got pooledSlab=%+v", tbl.pooledSlab)
	}
	wantSurvivorBytes := int64(nCols)*valSize + 24 + 16 // 1 surviving row (_id=16B)
	if bDirect.used != wantSurvivorBytes {
		t.Fatalf("sparse unpooled lookup did not compact/refund unused slots before return: used=%d, want=%d", bDirect.used, wantSurvivorBytes)
	}

	// End-to-end evalMultiDMLJoin with 40 missing + 1 surviving row under a tight
	// budget where the unpooled 164-cell lookup fits on its own, leaving < 100 B
	// of headroom if NOT compacted — so the subsequent joined row (6*valSize + 24)
	// can ONLY succeed if loadCollectionRowsByIDsWithOptions compacted & refunded
	// the 40 unused candidate slots before returning!
	var upd strings.Builder
	upd.WriteString(`UPDATE w6c1_sparse_join SET val = val + v.d FROM (VALUES `)
	for i := 1000; i < 1040; i++ {
		fmt.Fprintf(&upd, "(%d, 1),", i)
	}
	upd.WriteString(`(1, 5)) AS v(id, d) WHERE w6c1_sparse_join.id = v.id`)
	parsed, err := Parse(upd.String())
	if err != nil {
		t.Fatalf("parse sparse update: %v", err)
	}
	uStmt := parsed.(*UpdateStmt)

	// Measure fromTbl exact bytes: 41 rows x (2*valSize + 24).
	fromExact := int64(41) * (2*valSize + 24)
	// Set limit so fromTbl + 164-cell unpooled target slab fits (with 100B margin),
	// NOT 256-cell target pool class, AND NOT uncompacted target slab + joined row!
	joinTightLimit := fromExact + exactSlabBytes + 100
	if joinTightLimit >= fromExact+int64(256)*valSize {
		t.Fatalf("test setup error: limit=%d should force unpooled fallback below 256-cell class", joinTightLimit)
	}
	if joinTightLimit >= fromExact+exactSlabBytes+(6*valSize+24) {
		t.Fatalf("test setup error: limit=%d should fail join unless sparse unpooled slab was compacted", joinTightLimit)
	}
	tightOpts := query.QueryOptions{MaxMemoryBytes: joinTightLimit}
	res, err := evalMultiDMLJoin(
		withMultiDMLOmitDoc(ctx), conn.mgr,
		uStmt.Table, uStmt.Alias, uStmt.From, uStmt.FromJoins, uStmt.Where,
		nil, tightOpts, newMemBudget(tightOpts), nil,
	)
	if err != nil {
		t.Fatalf("sparse evalMultiDMLJoin failed (unpooled lookup slab not compacted before join): %v", err)
	}
	defer res.releaseJoinedSlab()
	if len(res.matchedIDs) != 1 || len(res.joinedTbl.rows) != 1 {
		t.Fatalf("expected 1 matched row, got matched=%d rows=%d", len(res.matchedIDs), len(res.joinedTbl.rows))
	}
}

func BenchmarkPrepareInsertRowSchema_1024(b *testing.B) {
	conn, db := w6c1OpenConnectorAndDB(b)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE bench_ins (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, tag TEXT NOT NULL, active BOOLEAN NOT NULL) ENGINE = row`); err != nil {
		b.Fatalf("create table: %v", err)
	}
	col, err := conn.mgr.OpenCollection("bench_ins")
	if err != nil {
		b.Fatalf("open col: %v", err)
	}
	schema := col.Meta().Options.RowSchema
	parsed, err := Parse(w6c1BuildInsertSQL("bench_ins", 1024))
	if err != nil {
		b.Fatalf("parse insert: %v", err)
	}
	stmt := parsed.(*InsertStmt)

	b.Run("Direct", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ids, rows, err := prepareInsertRowSchema(ctx, conn.mgr, col, schema, stmt, nil, -1)
			if err != nil || len(ids) != 1024 || len(rows) != 1024 {
				b.Fatalf("prepareInsertRowSchema: ids=%d rows=%d err=%v", len(ids), len(rows), err)
			}
		}
	})

	b.Run("PooledCore", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ids, rows, lease, err := prepareInsertRowSchemaCore(ctx, conn.mgr, col, schema, stmt, nil, -1, true)
			if err != nil || len(ids) != 1024 || len(rows) != 1024 {
				b.Fatalf("prepareInsertRowSchemaCore: ids=%d rows=%d err=%v", len(ids), len(rows), err)
			}
			lease.release()
		}
	})
}

func BenchmarkEvalMultiDMLJoin_UpdateFromValues_1024(b *testing.B) {
	conn, db := w6c1OpenConnectorAndDB(b)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE bench_join (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, tag TEXT NOT NULL, active BOOLEAN NOT NULL) ENGINE = row`); err != nil {
		b.Fatalf("create table: %v", err)
	}
	if _, err := db.ExecContext(ctx, w6c1BuildInsertSQL("bench_join", 1024)); err != nil {
		b.Fatalf("seed rows: %v", err)
	}
	col, err := conn.mgr.OpenCollection("bench_join")
	if err != nil {
		b.Fatalf("open col: %v", err)
	}
	schema := col.Meta().Options.RowSchema
	parsed, err := Parse(w6c1BuildUpdateFromValuesSQL("bench_join", 1024))
	if err != nil {
		b.Fatalf("parse update: %v", err)
	}
	stmt := parsed.(*UpdateStmt)
	joinCtx := withMultiDMLOmitDoc(ctx)

	b.Run("IntDeltaFastPath", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			budget := newMemBudget(query.QueryOptions{})
			joinRes, err := evalMultiDMLJoin(joinCtx, conn.mgr, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Where, nil, query.QueryOptions{}, budget, nil)
			if err != nil || len(joinRes.matchedIDs) != 1024 {
				b.Fatalf("evalMultiDMLJoin: matched=%d err=%v", len(joinRes.matchedIDs), err)
			}
			ops, ok, err := tryCompileMultiUpdateIntDeltaOps(joinRes, stmt.Assignments, nil, schema)
			if err != nil || !ok || len(ops) != 1024 {
				b.Fatalf("tryCompileMultiUpdateIntDeltaOps: ok=%v len=%d err=%v", ok, len(ops), err)
			}
		}
	})

	b.Run("EvalMultiUpdateOps", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			budget := newMemBudget(query.QueryOptions{})
			joinRes, err := evalMultiDMLJoin(joinCtx, conn.mgr, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Where, nil, query.QueryOptions{}, budget, nil)
			if err != nil || len(joinRes.matchedIDs) != 1024 {
				b.Fatalf("evalMultiDMLJoin: matched=%d err=%v", len(joinRes.matchedIDs), err)
			}
			ops, err := evalMultiUpdateOps(joinRes, stmt.Assignments, nil, schema)
			if err != nil || len(ops) != 1024 {
				b.Fatalf("evalMultiUpdateOps: len=%d err=%v", len(ops), err)
			}
		}
	})
}
