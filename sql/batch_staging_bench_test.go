package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func openBatchStagingTestDB(t *testing.T, opts ...Option) (*stdsql.DB, *Connector) {
	t.Helper()
	drvConnector, err := (&treedbDriver{}).OpenConnector(t.TempDir())
	if err != nil {
		t.Fatalf("OpenConnector: %v", err)
	}
	baseConn := drvConnector.(*Connector)
	if len(opts) == 0 {
		db := stdsql.OpenDB(baseConn)
		t.Cleanup(func() {
			_ = db.Close()
			_ = baseConn.Close()
		})
		return db, baseConn
	}
	customConn := NewConnector(baseConn.mgr, opts...)
	db := stdsql.OpenDB(customConn)
	t.Cleanup(func() {
		_ = db.Close()
		_ = baseConn.Close()
	})
	return db, customConn
}

func openBatchStagingBenchDB(b *testing.B, opts ...Option) (*stdsql.DB, *Connector) {
	b.Helper()
	drvConnector, err := (&treedbDriver{}).OpenConnector(b.TempDir())
	if err != nil {
		b.Fatalf("OpenConnector: %v", err)
	}
	baseConn := drvConnector.(*Connector)
	if len(opts) == 0 {
		db := stdsql.OpenDB(baseConn)
		b.Cleanup(func() {
			_ = db.Close()
			_ = baseConn.Close()
		})
		return db, baseConn
	}
	customConn := NewConnector(baseConn.mgr, opts...)
	db := stdsql.OpenDB(customConn)
	b.Cleanup(func() {
		_ = db.Close()
		_ = baseConn.Close()
	})
	return db, customConn
}

func bulkInsertIDValRows(t testing.TB, ctx context.Context, db *stdsql.DB, table string, total int) {
	t.Helper()
	const chunk = 500
	for start := 1; start <= total; start += chunk {
		end := start + chunk - 1
		if end > total {
			end = total
		}
		var sb strings.Builder
		sb.WriteString("INSERT INTO ")
		sb.WriteString(table)
		sb.WriteString(" (id, val) VALUES ")
		for i := start; i <= end; i++ {
			if i > start {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d, %d)", i, i*10)
		}
		if _, err := db.ExecContext(ctx, sb.String()); err != nil {
			t.Fatalf("bulk INSERT %s [%d..%d]: %v", table, start, end, err)
		}
	}
}

func TestSelectInTxPKInPointSetFastPathForUpdate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn := openBatchStagingTestDB(t)
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(16)

	if _, err := db.ExecContext(ctx, `CREATE TABLE items (id INT PRIMARY KEY, val INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	bulkInsertIDValRows(t, ctx, db, "items", 10000)

	// 1. WithMaxScanDocs(10) must NOT trip on a 10,000-row table when querying
	//    with WHERE id IN (500, 1, 250, NULL, 1) ORDER BY id DESC FOR UPDATE.
	limitedDB := stdsql.OpenDB(NewConnector(conn.mgr, WithMaxScanDocs(10)))
	defer func() { _ = limitedDB.Close() }()

	beforeHits := txPKInPointFastPathHits.Load()
	tx, err := limitedDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	rows, err := tx.QueryContext(ctx, `SELECT id, val FROM items WHERE id IN (500, 1, 250, NULL, 1) ORDER BY id DESC FOR UPDATE`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("SELECT IN FOR UPDATE with MaxScanDocs(10): %v", err)
	}
	type pair struct{ id, val int64 }
	var got []pair
	for rows.Next() {
		var p pair
		if err := rows.Scan(&p.id, &p.val); err != nil {
			_ = rows.Close()
			_ = tx.Rollback()
			t.Fatalf("Scan: %v", err)
		}
		got = append(got, p)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		_ = tx.Rollback()
		t.Fatalf("rows.Err: %v", err)
	}
	_ = rows.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if delta := txPKInPointFastPathHits.Load() - beforeHits; delta != 1 {
		t.Fatalf("txPKInPointFastPathHits delta = %d, want 1", delta)
	}
	want := []pair{{500, 5000}, {250, 2500}, {1, 10}}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d: got %v, want %v", i, got[i], want[i])
		}
	}

	// 2. Concurrent unordered IN (2, 1) vs IN (1, 2) FOR UPDATE must acquire
	//    locks in canonical bytes.Compare order and complete without deadlock.
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			q := `SELECT id, val FROM items WHERE id IN (1, 2) ORDER BY id ASC FOR UPDATE`
			if idx%2 == 1 {
				q = `SELECT id, val FROM items WHERE id IN (2, 1) ORDER BY id DESC FOR UPDATE`
			}
			for iter := 0; iter < 10; iter++ {
				tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					errCh <- fmt.Errorf("w=%d iter=%d BeginTx: %w", idx, iter, err)
					return
				}
				rs, err := tx.QueryContext(ctx, q)
				if err != nil {
					_ = tx.Rollback()
					errCh <- fmt.Errorf("w=%d iter=%d Query: %w", idx, iter, err)
					return
				}
				cnt := 0
				for rs.Next() {
					cnt++
				}
				if err := rs.Err(); err != nil {
					_ = rs.Close()
					_ = tx.Rollback()
					errCh <- fmt.Errorf("w=%d iter=%d rs.Err: %w", idx, iter, err)
					return
				}
				_ = rs.Close()
				if cnt != 2 {
					_ = tx.Rollback()
					errCh <- fmt.Errorf("w=%d iter=%d got %d rows, want 2", idx, iter, cnt)
					return
				}
				if _, err := tx.ExecContext(ctx, `UPDATE items SET val = val + 1 WHERE id IN (1, 2)`); err != nil {
					_ = tx.Rollback()
					errCh <- fmt.Errorf("w=%d iter=%d Update: %w", idx, iter, err)
					return
				}
				if err := tx.Commit(); err != nil {
					errCh <- fmt.Errorf("w=%d iter=%d Commit: %w", idx, iter, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// 3. EvalPlanQual refresh: tx1 holds row lock on key 1, updates both key 1
	//    and key 2, while tx2 waits on key 1 inside SELECT ... WHERE id IN (2, 1)
	//    ORDER BY id DESC FOR UPDATE. When tx1 commits, key 1 refreshes tx2's
	//    snapshot and key 2 MUST re-read and return the refreshed value.
	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, `UPDATE items SET val = 777 WHERE id = 1`); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("tx1 UPDATE 1: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, `UPDATE items SET val = 888 WHERE id = 2`); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("tx1 UPDATE 2: %v", err)
	}

	tx2Done := make(chan []pair, 1)
	tx2Err := make(chan error, 1)
	tx2Started := make(chan struct{})
	go func() {
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			tx2Err <- err
			return
		}
		// Pin tx2's initial snapshot before tx1 commits.
		var initVal int64
		if err := tx2.QueryRowContext(ctx, `SELECT val FROM items WHERE id = 2`).Scan(&initVal); err != nil {
			_ = tx2.Rollback()
			tx2Err <- err
			return
		}
		close(tx2Started)
		// Unordered IN (2, 1) locks canonical ascending: 1 first (waits for tx1),
		// refreshes snapshot, then re-reads and re-evaluates key 2.
		rs, err := tx2.QueryContext(ctx, `SELECT id, val FROM items WHERE id IN (2, 1) ORDER BY id DESC FOR UPDATE`)
		if err != nil {
			_ = tx2.Rollback()
			tx2Err <- err
			return
		}
		var out []pair
		for rs.Next() {
			var p pair
			if err := rs.Scan(&p.id, &p.val); err != nil {
				_ = rs.Close()
				_ = tx2.Rollback()
				tx2Err <- err
				return
			}
			out = append(out, p)
		}
		if err := rs.Err(); err != nil {
			_ = rs.Close()
			_ = tx2.Rollback()
			tx2Err <- err
			return
		}
		_ = rs.Close()
		if err := tx2.Commit(); err != nil {
			tx2Err <- err
			return
		}
		tx2Done <- out
	}()

	<-tx2Started
	time.Sleep(50 * time.Millisecond)
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 Commit: %v", err)
	}
	select {
	case err := <-tx2Err:
		t.Fatalf("tx2 error: %v", err)
	case got2 := <-tx2Done:
		want2 := []pair{{2, 888}, {1, 777}}
		if len(got2) != len(want2) || got2[0] != want2[0] || got2[1] != want2[1] {
			t.Fatalf("EvalPlanQual refreshed rows = %v, want %v", got2, want2)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for tx2")
	}
}

func TestSelectInTxPKInOrderByLimitAndNulls(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn := openBatchStagingTestDB(t)
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(8)

	if _, err := db.ExecContext(ctx, `CREATE TABLE kv_in (id INT PRIMARY KEY, grp INT, val INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	for i := 1; i <= 30; i++ {
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO kv_in (id, grp, val) VALUES (%d, %d, %d)`, i, i%3, i*100)); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	limitedDB := stdsql.OpenDB(NewConnector(conn.mgr, WithMaxScanDocs(10)))
	defer func() { _ = limitedDB.Close() }()

	// 1. All-NULL IN list returns 0 rows without scanning.
	beforeHits := txPKInPointFastPathHits.Load()
	tx, err := limitedDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx all-NULL: %v", err)
	}
	rs, err := tx.QueryContext(ctx, `SELECT id FROM kv_in WHERE id IN (NULL, NULL)`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("all-NULL IN: %v", err)
	}
	count := 0
	for rs.Next() {
		count++
	}
	_ = rs.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit all-NULL: %v", err)
	}
	if count != 0 {
		t.Fatalf("all-NULL IN returned %d rows, want 0", count)
	}
	if delta := txPKInPointFastPathHits.Load() - beforeHits; delta != 1 {
		t.Fatalf("all-NULL IN fast-path hits delta = %d, want 1", delta)
	}

	// 2. ORDER BY DESC OFFSET 1 LIMIT 2 (both plain and FOR UPDATE).
	for _, suffix := range []string{"", " FOR UPDATE"} {
		tx, err := limitedDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx limit: %v", err)
		}
		rs, err := tx.QueryContext(ctx, `SELECT id FROM kv_in WHERE id IN (10, 5, 1, 20, 15, NULL) ORDER BY id DESC OFFSET 1 LIMIT 2`+suffix)
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("OFFSET/LIMIT%s: %v", suffix, err)
		}
		var ids []int64
		for rs.Next() {
			var id int64
			if err := rs.Scan(&id); err != nil {
				_ = rs.Close()
				_ = tx.Rollback()
				t.Fatalf("Scan: %v", err)
			}
			ids = append(ids, id)
		}
		_ = rs.Close()
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		if len(ids) != 2 || ids[0] != 15 || ids[1] != 10 {
			t.Fatalf("OFFSET/LIMIT%s got %v, want [15 10]", suffix, ids)
		}
	}

	// 3. DISTINCT over IN set.
	tx, err = limitedDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx DISTINCT: %v", err)
	}
	rs, err = tx.QueryContext(ctx, `SELECT DISTINCT grp FROM kv_in WHERE id IN (3, 6, 4, 7) ORDER BY grp ASC`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("DISTINCT IN: %v", err)
	}
	var grps []int64
	for rs.Next() {
		var g int64
		if err := rs.Scan(&g); err != nil {
			_ = rs.Close()
			_ = tx.Rollback()
			t.Fatalf("Scan: %v", err)
		}
		grps = append(grps, g)
	}
	_ = rs.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit DISTINCT: %v", err)
	}
	if len(grps) != 2 || grps[0] != 0 || grps[1] != 1 {
		t.Fatalf("DISTINCT IN got %v, want [0 1]", grps)
	}

	// 4. NOT IN must NOT take the PK IN fast path.
	beforeHits = txPKInPointFastPathHits.Load()
	tx, err = db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx NOT IN: %v", err)
	}
	rs, err = tx.QueryContext(ctx, `SELECT id FROM kv_in WHERE id NOT IN (1, 2, 3)`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("NOT IN: %v", err)
	}
	notInCount := 0
	for rs.Next() {
		notInCount++
	}
	_ = rs.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit NOT IN: %v", err)
	}
	if notInCount != 27 {
		t.Fatalf("NOT IN count = %d, want 27", notInCount)
	}
	if delta := txPKInPointFastPathHits.Load() - beforeHits; delta != 0 {
		t.Fatalf("NOT IN fast-path hits delta = %d, want 0", delta)
	}

	// 5. SKIP LOCKED and NOWAIT semantics.
	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()
	var lockedID int64
	if err := tx1.QueryRowContext(ctx, `SELECT id FROM kv_in WHERE id = 1 FOR UPDATE`).Scan(&lockedID); err != nil {
		t.Fatalf("tx1 lock 1: %v", err)
	}

	txSkip, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("txSkip BeginTx: %v", err)
	}
	rs, err = txSkip.QueryContext(ctx, `SELECT id FROM kv_in WHERE id IN (1, 2) ORDER BY id ASC FOR UPDATE SKIP LOCKED`)
	if err != nil {
		_ = txSkip.Rollback()
		t.Fatalf("SKIP LOCKED: %v", err)
	}
	var skippedIDs []int64
	for rs.Next() {
		var id int64
		if err := rs.Scan(&id); err != nil {
			_ = rs.Close()
			_ = txSkip.Rollback()
			t.Fatalf("Scan: %v", err)
		}
		skippedIDs = append(skippedIDs, id)
	}
	_ = rs.Close()
	if err := txSkip.Commit(); err != nil {
		t.Fatalf("txSkip Commit: %v", err)
	}
	if len(skippedIDs) != 1 || skippedIDs[0] != 2 {
		t.Fatalf("SKIP LOCKED got %v, want [2]", skippedIDs)
	}

	txNW, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("txNW BeginTx: %v", err)
	}
	_, nwErr := txNW.QueryContext(ctx, `SELECT id FROM kv_in WHERE id IN (1, 2) FOR UPDATE NOWAIT`)
	_ = txNW.Rollback()
	if nwErr == nil || (!errors.Is(nwErr, collections.ErrLockNotAvailable) && !hasSQLState(nwErr, "55P03")) {
		t.Fatalf("NOWAIT err = %v, want ErrLockNotAvailable / 55P03", nwErr)
	}

	// 6. UUID _id invalid syntax returns SQLSTATE 22P02.
	uuidSchema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "_id", Type: collections.RowColString, DeclaredType: "uuid"},
		},
	}
	_, _, uuidErr := extractPointIDSetPredicateForSchema(
		&InExpr{
			Child: &IdentExpr{Parts: []string{"_id"}},
			List: []Expr{
				&LiteralExpr{Val: query.StringValue("550e8400-e29b-41d4-a716-446655440000")},
				&LiteralExpr{Val: query.StringValue("not-a-uuid")},
			},
		},
		nil,
		uuidSchema,
		"u",
		"u",
	)
	if !hasSQLState(uuidErr, "22P02") {
		t.Fatalf("invalid UUID in IN list err = %v, want SQLSTATE 22P02", uuidErr)
	}

	// 7. Empty non-UUID _id strings in IN list are skipped (and UUID _id still rejects "").
	if _, err := db.ExecContext(ctx, `CREATE TABLE raw_id_in ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE raw_id_in: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO raw_id_in (_id, _doc) VALUES ('existing', '{"val":42}')`); err != nil {
		t.Fatalf("INSERT raw_id_in: %v", err)
	}
	tx, err = db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx empty _id: %v", err)
	}
	rs, err = tx.QueryContext(ctx, `SELECT _id FROM raw_id_in WHERE _id IN ('')`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("_id IN (''): %v", err)
	}
	emptyCount := 0
	for rs.Next() {
		emptyCount++
	}
	if err := rs.Err(); err != nil {
		_ = rs.Close()
		_ = tx.Rollback()
		t.Fatalf("_id IN ('') rs.Err: %v", err)
	}
	_ = rs.Close()
	if emptyCount != 0 {
		_ = tx.Rollback()
		t.Fatalf("_id IN ('') returned %d rows, want 0", emptyCount)
	}
	rs, err = tx.QueryContext(ctx, `SELECT _id FROM raw_id_in WHERE _id IN ('', 'existing')`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("_id IN ('', 'existing'): %v", err)
	}
	var gotRawIDs []string
	for rs.Next() {
		var s string
		if err := rs.Scan(&s); err != nil {
			_ = rs.Close()
			_ = tx.Rollback()
			t.Fatalf("Scan raw _id: %v", err)
		}
		gotRawIDs = append(gotRawIDs, s)
	}
	if err := rs.Err(); err != nil {
		_ = rs.Close()
		_ = tx.Rollback()
		t.Fatalf("_id IN ('', 'existing') rs.Err: %v", err)
	}
	_ = rs.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit empty _id: %v", err)
	}
	if len(gotRawIDs) != 1 || gotRawIDs[0] != "existing" {
		t.Fatalf("_id IN ('', 'existing') got %v, want [existing]", gotRawIDs)
	}
	_, _, uuidEmptyErr := extractPointIDSetPredicateForSchema(
		&InExpr{
			Child: &IdentExpr{Parts: []string{"_id"}},
			List:  []Expr{&LiteralExpr{Val: query.StringValue("")}},
		},
		nil,
		uuidSchema,
		"u",
		"u",
	)
	if !hasSQLState(uuidEmptyErr, "22P02") {
		t.Fatalf("empty UUID in IN list err = %v, want SQLSTATE 22P02", uuidEmptyErr)
	}

	// 8. MaxScanDocs(1) rejects 2 existing IDs with ErrScanLimitExceeded, while
	//    unordered non-DISTINCT unlocked LIMIT 1 stops after 1 row cleanly.
	oneDocDB := stdsql.OpenDB(NewConnector(conn.mgr, WithMaxScanDocs(1)))
	defer func() { _ = oneDocDB.Close() }()

	tx, err = oneDocDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx MaxScanDocs(1) overflow: %v", err)
	}
	_, scanLimitErr := tx.QueryContext(ctx, `SELECT id FROM kv_in WHERE id IN (1, 2)`)
	_ = tx.Rollback()
	if !errors.Is(scanLimitErr, query.ErrScanLimitExceeded) {
		t.Fatalf("MaxScanDocs(1) with 2 existing IDs err = %v, want ErrScanLimitExceeded", scanLimitErr)
	}

	tx, err = oneDocDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx MaxScanDocs(1) LIMIT 1: %v", err)
	}
	rs, err = tx.QueryContext(ctx, `SELECT id FROM kv_in WHERE id IN (1, 2, 3, 4, 5) LIMIT 1`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("MaxScanDocs(1) LIMIT 1: %v", err)
	}
	var limitOneIDs []int64
	for rs.Next() {
		var id int64
		if err := rs.Scan(&id); err != nil {
			_ = rs.Close()
			_ = tx.Rollback()
			t.Fatalf("Scan LIMIT 1: %v", err)
		}
		limitOneIDs = append(limitOneIDs, id)
	}
	if err := rs.Err(); err != nil {
		_ = rs.Close()
		_ = tx.Rollback()
		t.Fatalf("LIMIT 1 rs.Err: %v", err)
	}
	_ = rs.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit LIMIT 1: %v", err)
	}
	if len(limitOneIDs) != 1 || limitOneIDs[0] != 1 {
		t.Fatalf("LIMIT 1 got %v, want [1]", limitOneIDs)
	}
}

func TestTransactionInsertBatchAtomicityAndSavepoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, conn := openBatchStagingTestDB(t)
	mgr := conn.mgr
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "batch_docs",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("batch_docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("k0"), []byte(`{"v":0}`)); err != nil {
		t.Fatalf("seed k0: %v", err)
	}

	// Closed tx.
	txClosed, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	_ = txClosed.Abort()
	if err := txClosed.InsertBatch("batch_docs", [][]byte{[]byte("x")}, [][]byte{[]byte(`{"v":1}`)}); !errors.Is(err, collections.ErrTxnClosed) {
		t.Fatalf("closed InsertBatch err = %v, want ErrTxnClosed", err)
	}

	// ReadOnly tx.
	txRO, err := mgr.BeginTransaction(collections.TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("BeginTransaction RO: %v", err)
	}
	defer func() { _ = txRO.Abort() }()
	if err := txRO.InsertBatch("batch_docs", [][]byte{[]byte("x")}, [][]byte{[]byte(`{"v":1}`)}); !errors.Is(err, collections.ErrTxnReadOnly) {
		t.Fatalf("read-only InsertBatch err = %v, want ErrTxnReadOnly", err)
	}

	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Length mismatch.
	if err := tx.InsertBatch("batch_docs", [][]byte{[]byte("a")}, [][]byte{[]byte(`{}`), []byte(`{}`)}); err == nil {
		t.Fatal("expected length mismatch error")
	}
	// Empty ID leaves zero writes.
	if err := tx.InsertBatch("batch_docs", [][]byte{[]byte("a"), {}}, [][]byte{[]byte(`{"v":1}`), []byte(`{"v":2}`)}); err == nil {
		t.Fatal("expected empty id error")
	}
	if doc, err := tx.Get("batch_docs", []byte("a")); err != nil || doc != nil {
		t.Fatalf("empty id left partial write: doc=%q err=%v", doc, err)
	}
	// Intra-batch duplicate leaves zero writes.
	if err := tx.InsertBatch("batch_docs", [][]byte{[]byte("a"), []byte("b"), []byte("a")}, [][]byte{[]byte(`{"v":1}`), []byte(`{"v":2}`), []byte(`{"v":3}`)}); !errors.Is(err, collections.ErrDocumentExists) {
		t.Fatalf("intra-batch dup err = %v, want ErrDocumentExists", err)
	}
	if doc, err := tx.Get("batch_docs", []byte("a")); err != nil || doc != nil {
		t.Fatalf("intra-batch dup left partial write: doc=%q err=%v", doc, err)
	}
	// Existing key in snapshot leaves zero writes.
	if err := tx.InsertBatch("batch_docs", [][]byte{[]byte("a"), []byte("k0")}, [][]byte{[]byte(`{"v":1}`), []byte(`{"v":2}`)}); !errors.Is(err, collections.ErrDocumentExists) {
		t.Fatalf("existing key err = %v, want ErrDocumentExists", err)
	}
	if doc, err := tx.Get("batch_docs", []byte("a")); err != nil || doc != nil {
		t.Fatalf("existing key left partial write: doc=%q err=%v", doc, err)
	}

	// Valid batch inside savepoint, then rollback savepoint.
	if err := tx.Savepoint("sp1"); err != nil {
		t.Fatalf("Savepoint: %v", err)
	}
	if err := tx.InsertBatch("batch_docs", [][]byte{[]byte("a"), []byte("b")}, [][]byte{[]byte(`{"v":1}`), []byte(`{"v":2}`)}); err != nil {
		t.Fatalf("InsertBatch under sp1: %v", err)
	}
	if doc, err := tx.Get("batch_docs", []byte("b")); err != nil || !bytes.Equal(doc, []byte(`{"v":2}`)) {
		t.Fatalf("RYOW Get(b) = %q, %v", doc, err)
	}
	if err := tx.RollbackToSavepoint("sp1"); err != nil {
		t.Fatalf("RollbackToSavepoint: %v", err)
	}
	if doc, err := tx.Get("batch_docs", []byte("a")); err != nil || doc != nil {
		t.Fatalf("after rollback Get(a) = %q, %v", doc, err)
	}

	// Delete k0 and re-insert k0 + new key c in one InsertBatch.
	if deleted, err := tx.Delete("batch_docs", []byte("k0")); err != nil || !deleted {
		t.Fatalf("Delete(k0) = %v, %v", deleted, err)
	}
	if err := tx.InsertBatch("batch_docs", [][]byte{[]byte("k0"), []byte("c")}, [][]byte{[]byte(`{"v":10}`), []byte(`{"v":3}`)}); err != nil {
		t.Fatalf("re-insert InsertBatch: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	got, err := col.Get([]byte("k0"))
	if err != nil || !bytes.Equal(got, []byte(`{"v":10}`)) {
		t.Fatalf("committed k0 = %q, %v", got, err)
	}
	gotC, err := col.Get([]byte("c"))
	if err != nil || !bytes.Equal(gotC, []byte(`{"v":3}`)) {
		t.Fatalf("committed c = %q, %v", gotC, err)
	}
}

func TestExecInsertInTxBatchRollbackParity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn := openBatchStagingTestDB(t)
	if _, err := db.ExecContext(ctx, `CREATE TABLE chk_ins (id INT PRIMARY KEY, v INT CHECK (v > 0)) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE chk_ins: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO chk_ins (id, v) VALUES (2, 100)`); err != nil {
		t.Fatalf("seed chk_ins: %v", err)
	}

	// 1. conn != nil path: row 0 violates CHECK, row 2 duplicates existing PK 2 -> PK error wins!
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	_, insErr := tx.ExecContext(ctx, `INSERT INTO chk_ins (id, v) VALUES (10, -5), (11, 20), (2, 30)`)
	if !errors.Is(insErr, collections.ErrDocumentExists) && !hasSQLState(insErr, "23505") {
		_ = tx.Rollback()
		t.Fatalf("conn!=nil PK-before-CHECK err = %v, want ErrDocumentExists/23505", insErr)
	}
	var cnt int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM chk_ins`).Scan(&cnt); err != nil {
		_ = tx.Rollback()
		t.Fatalf("COUNT after failed insert: %v", err)
	}
	if cnt != 1 {
		_ = tx.Rollback()
		t.Fatalf("expected 1 row after failed insert, got %d", cnt)
	}
	_ = tx.Rollback()

	// 2. conn != nil path: CHECK fails with no PK dup -> CHECK error and zero staged rows.
	tx2, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx tx2: %v", err)
	}
	_, chkErr := tx2.ExecContext(ctx, `INSERT INTO chk_ins (id, v) VALUES (20, 5), (21, -1)`)
	if chkErr == nil || (!hasSQLState(chkErr, "23514") && !strings.Contains(chkErr.Error(), "violates check constraint")) {
		_ = tx2.Rollback()
		t.Fatalf("conn!=nil CHECK err = %v, want check constraint violation (23514)", chkErr)
	}
	if err := tx2.QueryRowContext(ctx, `SELECT COUNT(*) FROM chk_ins`).Scan(&cnt); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("COUNT tx2: %v", err)
	}
	if cnt != 1 {
		_ = tx2.Rollback()
		t.Fatalf("expected 1 row after CHECK fail, got %d", cnt)
	}
	_ = tx2.Rollback()

	// 3. conn == nil direct execInsertInTx path: PK-before-CHECK and CHECK rollback parity.
	rawTx, err := conn.mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = rawTx.Abort() }()
	var staged map[string]map[string][]byte

	parsedPKDup, err := Parse(`INSERT INTO chk_ins (id, v) VALUES (30, -5), (31, 20), (2, 30)`)
	if err != nil {
		t.Fatalf("Parse parsedPKDup: %v", err)
	}
	if _, err := execInsertInTx(ctx, nil, conn.mgr, rawTx, &staged, parsedPKDup.(*InsertStmt), nil, -1); !errors.Is(err, collections.ErrDocumentExists) {
		t.Fatalf("conn==nil PK-before-CHECK err = %v, want ErrDocumentExists", err)
	}
	parsedChk, err := Parse(`INSERT INTO chk_ins (id, v) VALUES (30, 10), (31, -1)`)
	if err != nil {
		t.Fatalf("Parse parsedChk: %v", err)
	}
	if _, err := execInsertInTx(ctx, nil, conn.mgr, rawTx, &staged, parsedChk.(*InsertStmt), nil, -1); err == nil || (!hasSQLState(err, "23514") && !strings.Contains(err.Error(), "violates check constraint")) {
		t.Fatalf("conn==nil CHECK err = %v, want check constraint violation (23514)", err)
	}
	parsedOK, err := Parse(`INSERT INTO chk_ins (id, v) VALUES (30, 10), (31, 20)`)
	if err != nil {
		t.Fatalf("Parse parsedOK: %v", err)
	}
	if n, err := execInsertInTx(ctx, nil, conn.mgr, rawTx, &staged, parsedOK.(*InsertStmt), nil, -1); err != nil || n != 2 {
		t.Fatalf("conn==nil valid insert = (%d, %v), want (2, nil)", n, err)
	}
	if err := rawTx.Commit(ctx); err != nil {
		t.Fatalf("rawTx Commit: %v", err)
	}

	// 4. VALUES slab arity-mismatch syntax error preserved even when overflowing rowWidth.
	var sb strings.Builder
	sb.WriteString("VALUES ")
	for i := 0; i < 40; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		if i == 35 {
			fmt.Fprintf(&sb, "(%d, %d, %d)", i, i, i)
		} else {
			fmt.Fprintf(&sb, "(%d, %d)", i, i)
		}
	}
	if _, err := Parse(sb.String()); err == nil || !errors.Is(err, ErrSyntax) {
		t.Fatalf("VALUES arity mismatch err = %v, want ErrSyntax", err)
	}
}

func TestUpdateFromValuesMaterializerReuseAndRebaseSafety(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _ := openBatchStagingTestDB(t)
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(16)

	// TemplateV1 (default row table) with generated column.
	if _, err := db.ExecContext(ctx, `CREATE TABLE mat_t (id INT PRIMARY KEY, balance INT, doubled INT GENERATED ALWAYS AS (balance * 2) STORED) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE mat_t: %v", err)
	}
	var insVals []string
	for i := 1; i <= 64; i++ {
		insVals = append(insVals, fmt.Sprintf("(%d, %d)", i, i*10))
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO mat_t (id, balance) VALUES `+strings.Join(insVals, ", ")); err != nil {
		t.Fatalf("INSERT mat_t: %v", err)
	}

	// Multi-row UPDATE ... FROM (VALUES ...) exercises hoisted materializer reuse
	// and generated-column recomputation across all rows in the statement.
	var updVals []string
	for i := 1; i <= 64; i++ {
		updVals = append(updVals, fmt.Sprintf("(%d, %d)", i, i))
	}
	valuesSQL := strings.Join(updVals, ", ")
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx update: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE mat_t SET balance = balance + v.d FROM (VALUES `+valuesSQL+`) AS v(id, d) WHERE mat_t.id = v.id`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE FROM VALUES: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit update: %v", err)
	}

	// Multi-row UPDATE ... RETURNING exercises execUpdateReturningInTx materializer reuse.
	txRet, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx ret: %v", err)
	}
	rs, err := txRet.QueryContext(ctx, `UPDATE mat_t SET balance = balance + 5 WHERE id >= 1 AND id <= 10 RETURNING id, balance, doubled`)
	if err != nil {
		_ = txRet.Rollback()
		t.Fatalf("UPDATE RETURNING: %v", err)
	}
	retCount := 0
	for rs.Next() {
		var id, bal, dbl int64
		if err := rs.Scan(&id, &bal, &dbl); err != nil {
			_ = rs.Close()
			_ = txRet.Rollback()
			t.Fatalf("Scan ret: %v", err)
		}
		wantBal := id*11 + 5
		if bal != wantBal || dbl != wantBal*2 {
			_ = rs.Close()
			_ = txRet.Rollback()
			t.Fatalf("id=%d got (bal=%d, dbl=%d), want (%d, %d)", id, bal, dbl, wantBal, wantBal*2)
		}
		retCount++
	}
	_ = rs.Close()
	if err := txRet.Commit(); err != nil {
		t.Fatalf("Commit ret: %v", err)
	}
	if retCount != 10 {
		t.Fatalf("RETURNING count = %d, want 10", retCount)
	}

	// Concurrent RC delta rebase on TemplateV1 with generated column ensures
	// #1153's commit-time rebaseFn receives nil materializer (zero use-after-close under -race).
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	const workers = 6
	const iters = 10
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for it := 0; it < iters; it++ {
				t2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					errCh <- err
					return
				}
				if _, err := t2.ExecContext(ctx, `UPDATE mat_t SET balance = balance + 1 WHERE id = 20`); err != nil {
					_ = t2.Rollback()
					errCh <- err
					return
				}
				if err := t2.Commit(); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	var gotBal, gotDbl int64
	if err := db.QueryRowContext(ctx, `SELECT balance, doubled FROM mat_t WHERE id = 20`).Scan(&gotBal, &gotDbl); err != nil {
		t.Fatalf("verify id=20: %v", err)
	}
	wantBal20 := int64(20*11 + workers*iters)
	if gotBal != wantBal20 || gotDbl != wantBal20*2 {
		t.Fatalf("id=20 after concurrent rebase: got (%d, %d), want (%d, %d)", gotBal, gotDbl, wantBal20, wantBal20*2)
	}
}

func BenchmarkSelectInTxPKInForUpdate100k(b *testing.B) {
	ctx := context.Background()
	db, _ := openBatchStagingBenchDB(b)
	if _, err := db.ExecContext(ctx, `CREATE TABLE bench_in (id INT PRIMARY KEY, val INT) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	bulkInsertIDValRows(b, ctx, db, "bench_in", 100000)

	const numIDs = 256
	var sb strings.Builder
	sb.WriteString(`SELECT id, val FROM bench_in WHERE id IN (`)
	for i := 0; i < numIDs; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "%d", (i*389)%100000+1)
	}
	sb.WriteString(`) ORDER BY id DESC FOR UPDATE`)
	q := sb.String()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			b.Fatalf("BeginTx: %v", err)
		}
		rs, err := tx.QueryContext(ctx, q)
		if err != nil {
			_ = tx.Rollback()
			b.Fatalf("Query: %v", err)
		}
		rows := 0
		for rs.Next() {
			rows++
		}
		if err := rs.Err(); err != nil {
			_ = rs.Close()
			_ = tx.Rollback()
			b.Fatalf("rs.Err: %v", err)
		}
		_ = rs.Close()
		if rows != numIDs {
			_ = tx.Rollback()
			b.Fatalf("got %d rows, want %d", rows, numIDs)
		}
		if err := tx.Commit(); err != nil {
			b.Fatalf("Commit: %v", err)
		}
	}
}

func BenchmarkTransactionalValuesUpdateAndInsert(b *testing.B) {
	ctx := context.Background()
	for _, n := range []int{256, 1024} {
		b.Run(fmt.Sprintf("Insert_n%d", n), func(b *testing.B) {
			db, _ := openBatchStagingBenchDB(b)
			if _, err := db.ExecContext(ctx, `CREATE TABLE bench_ins (id INT PRIMARY KEY, val INT) ENGINE = row`); err != nil {
				b.Fatalf("CREATE TABLE: %v", err)
			}
			var sb strings.Builder
			sb.WriteString(`INSERT INTO bench_ins (id, val) VALUES `)
			for i := 1; i <= n; i++ {
				if i > 1 {
					sb.WriteByte(',')
				}
				fmt.Fprintf(&sb, "(%d, %d)", i, i*10)
			}
			q := sb.String()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					b.Fatalf("BeginTx: %v", err)
				}
				if _, err := tx.ExecContext(ctx, q); err != nil {
					_ = tx.Rollback()
					b.Fatalf("INSERT: %v", err)
				}
				// Rollback keeps dataset size stable across iterations while
				// measuring full parse + encode + InsertBatch staging cost.
				if err := tx.Rollback(); err != nil {
					b.Fatalf("Rollback: %v", err)
				}
			}
		})

		b.Run(fmt.Sprintf("UpdateFromValues_n%d", n), func(b *testing.B) {
			db, _ := openBatchStagingBenchDB(b)
			if _, err := db.ExecContext(ctx, `CREATE TABLE bench_upd (id INT PRIMARY KEY, val INT) ENGINE = row`); err != nil {
				b.Fatalf("CREATE TABLE: %v", err)
			}
			bulkInsertIDValRows(b, ctx, db, "bench_upd", n*4)
			var sb strings.Builder
			for i := 1; i <= n; i++ {
				if i > 1 {
					sb.WriteByte(',')
				}
				fmt.Fprintf(&sb, "(%d, 1)", i*3)
			}
			q := `UPDATE bench_upd SET val = val + v.d FROM (VALUES ` + sb.String() + `) AS v(id, d) WHERE bench_upd.id = v.id`
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					b.Fatalf("BeginTx: %v", err)
				}
				if _, err := tx.ExecContext(ctx, q); err != nil {
					_ = tx.Rollback()
					b.Fatalf("UPDATE: %v", err)
				}
				if err := tx.Commit(); err != nil {
					b.Fatalf("Commit: %v", err)
				}
			}
		})
	}
}
