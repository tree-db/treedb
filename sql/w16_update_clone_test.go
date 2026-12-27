package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"fmt"
	"testing"
	"time"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestW16_SingleUpdateDeltaRebaseIsolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, conn, db := w7_1385_openNativeCOWDB(t)

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE w16_accts (
			id BIGINT PRIMARY KEY,
			balance BIGINT NOT NULL
		) ENGINE = row
	`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w16_accts (id, balance) VALUES (1, 100), (2, 200), (3, 300)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	drvConn, err := conn.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = drvConn.Close() }()
	sc := drvConn.(*sqlConn)

	// 1. Stage three separate single-row delta UPDATEs in one RC tx so each
	// subsequent UPDATE recycles and overwrites updScratch.pkBuf and opsBuf.
	// Also place a savepoint before row 3 and roll back to it, verifying the
	// tx-scoped arena for rows 1 & 2 stays intact until Commit returns!
	drvTx, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if err := sc.acquireTxDDLReadLock(ctx); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("acquireTxDDLReadLock: %v", err)
	}

	parsed1, err := Parse(`UPDATE w16_accts SET balance = balance + 11 WHERE id = 1`)
	if err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("Parse 1: %v", err)
	}
	parsed2, err := Parse(`UPDATE w16_accts SET balance = balance + 22 WHERE id = 2`)
	if err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("Parse 2: %v", err)
	}
	parsed3, err := Parse(`UPDATE w16_accts SET balance = balance + 33 WHERE id = 3`)
	if err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("Parse 3: %v", err)
	}
	rawTx := sc.activeTx
	if _, err := execUpdateInTx(ctx, sc, conn.mgr, rawTx, &sc.stagedTemplateJSON, parsed1.(*UpdateStmt), nil, query.QueryOptions{}); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("execUpdateInTx 1: %v", err)
	}
	if _, err := execUpdateInTx(ctx, sc, conn.mgr, rawTx, &sc.stagedTemplateJSON, parsed2.(*UpdateStmt), nil, query.QueryOptions{}); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("execUpdateInTx 2: %v", err)
	}
	if _, err := sc.ExecContext(ctx, `SAVEPOINT sp_w16`, nil); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("SAVEPOINT: %v", err)
	}
	if _, err := execUpdateInTx(ctx, sc, conn.mgr, rawTx, &sc.stagedTemplateJSON, parsed3.(*UpdateStmt), nil, query.QueryOptions{}); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("execUpdateInTx 3: %v", err)
	}
	if _, err := sc.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp_w16`, nil); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("ROLLBACK TO SAVEPOINT: %v", err)
	}

	// Mutate pooled updScratch explicitly by running another single-row UPDATE
	// on row 3 with a totally different delta before Commit fires rebaseFn.
	parsed4, err := Parse(`UPDATE w16_accts SET balance = balance + 44 WHERE id = 3`)
	if err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("Parse 4: %v", err)
	}
	if _, err := execUpdateInTx(ctx, sc, conn.mgr, rawTx, &sc.stagedTemplateJSON, parsed4.(*UpdateStmt), nil, query.QueryOptions{}); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("execUpdateInTx 4: %v", err)
	}

	hookRan := false
	sc.beforeCommitTestHook = func() {
		hookRan = true
		if _, cErr := db.ExecContext(ctx, `UPDATE w16_accts SET balance = balance + 1000 WHERE id = 1`); cErr != nil {
			t.Errorf("concurrent conflict row 1: %v", cErr)
		}
		if _, cErr := db.ExecContext(ctx, `UPDATE w16_accts SET balance = balance + 2000 WHERE id = 2`); cErr != nil {
			t.Errorf("concurrent conflict row 2: %v", cErr)
		}
		if _, cErr := db.ExecContext(ctx, `UPDATE w16_accts SET balance = balance + 3000 WHERE id = 3`); cErr != nil {
			t.Errorf("concurrent conflict row 3: %v", cErr)
		}
	}
	err = drvTx.Commit()
	sc.beforeCommitTestHook = nil
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if !hookRan {
		t.Fatalf("expected beforeCommitTestHook to run")
	}
	if txUpdateOpsRegistryLen() != 0 {
		t.Fatalf("expected empty txUpdateOpsRegistry after Commit, got %d", txUpdateOpsRegistryLen())
	}

	want := map[int64]int64{
		1: 100 + 11 + 1000,
		2: 200 + 22 + 2000,
		3: 300 + 44 + 3000,
	}
	for id, wantBal := range want {
		var got int64
		if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT balance FROM w16_accts WHERE id = %d`, id)).Scan(&got); err != nil {
			t.Fatalf("SELECT row %d: %v", id, err)
		}
		if got != wantBal {
			t.Fatalf("row %d balance = %d, want %d", id, got, wantBal)
		}
	}

	// 2. Rollback releases txUpdateOpsRegistry cleanly too.
	drvTx2, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx 2: %v", err)
	}
	if err := sc.acquireTxDDLReadLock(ctx); err != nil {
		_ = drvTx2.Rollback()
		t.Fatalf("acquireTxDDLReadLock 2: %v", err)
	}
	if _, err := execUpdateInTx(ctx, sc, conn.mgr, sc.activeTx, &sc.stagedTemplateJSON, parsed1.(*UpdateStmt), nil, query.QueryOptions{}); err != nil {
		_ = drvTx2.Rollback()
		t.Fatalf("execUpdateInTx rollback case: %v", err)
	}
	if err := drvTx2.Rollback(); err != nil {
		t.Fatalf("Rollback 2: %v", err)
	}
	if txUpdateOpsRegistryLen() != 0 {
		t.Fatalf("expected empty txUpdateOpsRegistry after Rollback, got %d", txUpdateOpsRegistryLen())
	}
}

func TestW16_MultiKeyLockTrackerRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, conn, db := w7_1385_openNativeCOWDB(t)

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE w16_lk (
			id BIGINT PRIMARY KEY,
			val BIGINT NOT NULL
		) ENGINE = row
	`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w16_lk (id, val) VALUES (1,1),(2,2),(3,3),(4,4),(5,5),(6,6),(7,7),(8,8),(9,9),(10,10),(11,11),(12,12)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Pre-lock a mix of keys with distinct prior modes.
	keys := make([][]byte, 12)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("pk-%02d", i+1))
	}
	if ok, _, _, _, err := tx.LockKeyForReadCommittedRefresh(ctx, "w16_lk", keys[1], collections.RowLockModeShare, false, false); err != nil || !ok {
		t.Fatalf("pre-lock key[1] share: ok=%v err=%v", ok, err)
	}
	if ok, _, _, _, err := tx.LockKeyForReadCommittedRefresh(ctx, "w16_lk", keys[5], collections.RowLockModeNoKeyUpdate, false, false); err != nil || !ok {
		t.Fatalf("pre-lock key[5] nokeyupdate: ok=%v err=%v", ok, err)
	}
	if ok, _, _, _, err := tx.LockKeyForReadCommittedRefresh(ctx, "w16_lk", keys[9], collections.RowLockModeUpdate, false, false); err != nil || !ok {
		t.Fatalf("pre-lock key[9] update: ok=%v err=%v", ok, err)
	}

	tracker := acquirePooledStmtRowLockTracker(tx, "w16_lk")
	// Record in unsorted order (exceeding inline keyInline=64 and buf=8), mutating
	// the caller's scratch slice after every record to verify true key isolation.
	order := []int{11, 1, 9, 3, 5, 0, 10, 2, 8, 4, 7, 6, 1, 5}
	scratch := make([]byte, 16)
	for _, idx := range order {
		prevMode, hadLock := tx.RowLockInfo("w16_lk", keys[idx])
		acquired, _, _, _, err := tx.LockKeyForReadCommittedRefresh(ctx, "w16_lk", keys[idx], collections.RowLockModeUpdate, false, false)
		if err != nil || !acquired {
			t.Fatalf("upgrade lock key[%d]: ok=%v err=%v", idx, acquired, err)
		}
		scratch = append(scratch[:0], keys[idx]...)
		tracker.recordKeyCopy(scratch, prevMode, hadLock)
		// Overwrite scratch immediately to confirm no aliasing.
		copy(scratch, bytes.Repeat([]byte("X"), len(scratch)))
	}
	// Oversized key (> pooledStmtRowLockKeyMaxCap) must also be isolated and
	// restored cleanly without corrupting the pooled buffer.
	bigKey := bytes.Repeat([]byte("B"), pooledStmtRowLockKeyMaxCap+17)
	prevBig, hadBig := tx.RowLockInfo("w16_lk", bigKey)
	if ok, _, _, _, err := tx.LockKeyForReadCommittedRefresh(ctx, "w16_lk", bigKey, collections.RowLockModeUpdate, false, false); err != nil || !ok {
		t.Fatalf("lock bigKey: ok=%v err=%v", ok, err)
	}
	bigScratch := append([]byte(nil), bigKey...)
	tracker.recordKeyCopy(bigScratch, prevBig, hadBig)
	copy(bigScratch, bytes.Repeat([]byte("Z"), len(bigScratch)))
	// Roll back without calling commit().
	releasePooledStmtRowLockTracker(tracker)
	if gotMode, gotHad := tx.RowLockInfo("w16_lk", bigKey); gotHad {
		t.Fatalf("after rollback bigKey: got (mode=%v, had=%v), want unlocked", gotMode, gotHad)
	}

	// Subsequent pooled acquire must keep keyBuf bounded (<= pooledStmtRowLockKeyMaxCap)
	// and achieve 0 allocs/op on steady-state single-key recordKeyCopy.
	smallKey := []byte("pk-steady")
	trWarm := acquirePooledStmtRowLockTracker(tx, "w16_lk")
	trWarm.recordKeyCopy(smallKey, 0, false)
	trWarm.commit()
	releasePooledStmtRowLockTracker(trWarm)
	allocs := testing.AllocsPerRun(100, func() {
		tr := acquirePooledStmtRowLockTracker(tx, "w16_lk")
		tr.recordKeyCopy(smallKey, 0, false)
		tr.commit()
		releasePooledStmtRowLockTracker(tr)
	})
	if allocs != 0 {
		t.Fatalf("steady-state pooledStmtRowLockTracker.recordKeyCopy allocs = %.1f, want 0", allocs)
	}

	wantMode := func(idx int) (collections.RowLockMode, bool) {
		switch idx {
		case 1:
			return collections.RowLockModeShare, true
		case 5:
			return collections.RowLockModeNoKeyUpdate, true
		case 9:
			return collections.RowLockModeUpdate, true
		default:
			return 0, false
		}
	}
	for i := range keys {
		gotMode, gotHad := tx.RowLockInfo("w16_lk", keys[i])
		wm, wh := wantMode(i)
		if gotHad != wh || (wh && gotMode != wm) {
			t.Fatalf("after rollback key[%d]: got (mode=%v, had=%v), want (mode=%v, had=%v)", i, gotMode, gotHad, wm, wh)
		}
	}
}

func BenchmarkW16_SingleUpdateDeltaRebase(b *testing.B) {
	ctx := context.Background()
	_, conn, db := w7_1385_openNativeCOWDB(b)
	if _, err := db.ExecContext(ctx, `CREATE TABLE w16_bu (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE=row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w16_bu (id, balance) VALUES (1, 0)`); err != nil {
		b.Fatalf("INSERT: %v", err)
	}
	parsed, err := Parse(`UPDATE w16_bu SET balance = balance + 1 WHERE id = 1`)
	if err != nil {
		b.Fatalf("Parse: %v", err)
	}
	stmt := parsed.(*UpdateStmt)

	drvConn, err := conn.Connect(ctx)
	if err != nil {
		b.Fatalf("Connect: %v", err)
	}
	defer func() { _ = drvConn.Close() }()
	sc := drvConn.(*sqlConn)

	// Warm pools.
	tx, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		b.Fatalf("warmup BeginTx: %v", err)
	}
	if _, err := execUpdateInTx(ctx, sc, conn.mgr, sc.activeTx, &sc.stagedTemplateJSON, stmt, nil, query.QueryOptions{}); err != nil {
		_ = tx.Rollback()
		b.Fatalf("warmup execUpdateInTx: %v", err)
	}
	if err := tx.Commit(); err != nil {
		b.Fatalf("warmup Commit: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	// Run batches of 64 updates per RC transaction so we measure steady-state
	// execUpdateInTx single-row delta rebase staging allocations accurately.
	for i := 0; i < b.N; {
		tx, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
		if err != nil {
			b.Fatalf("BeginTx: %v", err)
		}
		batch := 64
		if b.N-i < batch {
			batch = b.N - i
		}
		for j := 0; j < batch; j++ {
			if _, err := execUpdateInTx(ctx, sc, conn.mgr, sc.activeTx, &sc.stagedTemplateJSON, stmt, nil, query.QueryOptions{}); err != nil {
				_ = tx.Rollback()
				b.Fatalf("execUpdateInTx: %v", err)
			}
			i++
		}
		if err := tx.Commit(); err != nil {
			b.Fatalf("Commit: %v", err)
		}
	}
}

func BenchmarkW16_RowLockTrackerRecord(b *testing.B) {
	ctx := context.Background()
	_, conn, db := w7_1385_openNativeCOWDB(b)
	if _, err := db.ExecContext(ctx, `CREATE TABLE w16_blk (id BIGINT PRIMARY KEY, val BIGINT NOT NULL) ENGINE=row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		b.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	k := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}
	// Warm pool.
	tr := acquirePooledStmtRowLockTracker(tx, "w16_blk")
	tr.recordKeyCopy(k, 0, false)
	tr.commit()
	releasePooledStmtRowLockTracker(tr)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tr := acquirePooledStmtRowLockTracker(tx, "w16_blk")
		tr.recordKeyCopy(k, 0, false)
		tr.commit()
		releasePooledStmtRowLockTracker(tr)
	}
}
