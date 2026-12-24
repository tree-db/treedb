package sql

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestLockedRowReuse_SelectForUpdateThenUpdate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, cleanup := openRCLockingTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	var vals []string
	for i := 1; i <= 64; i++ {
		vals = append(vals, fmt.Sprintf("(%d, %d)", i, 1000+i))
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES `+strings.Join(vals, ", ")); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	t.Run("single_pk_for_update_then_update", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Rollback() }()

		var bal int64
		if err := tx.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1 FOR UPDATE`).Scan(&bal); err != nil {
			t.Fatalf("SELECT FOR UPDATE: %v", err)
		}
		if bal != 1001 {
			t.Fatalf("balance before update: got %d, want 1001", bal)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance + 49 WHERE id = 1`); err != nil {
			t.Fatalf("UPDATE: %v", err)
		}
		if err := tx.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal); err != nil {
			t.Fatalf("SELECT after update: %v", err)
		}
		if bal != 1050 {
			t.Fatalf("RYOW balance after update: got %d, want 1050", bal)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	})

	t.Run("multi_pk_in_for_update_then_values_update", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Rollback() }()

		var inList []string
		var vPairs []string
		for i := 2; i <= 33; i++ {
			inList = append(inList, fmt.Sprintf("%d", i))
			vPairs = append(vPairs, fmt.Sprintf("(%d, %d)", i, i*10))
		}
		rows, err := tx.QueryContext(ctx, `SELECT id, balance FROM accounts WHERE id IN (`+strings.Join(inList, ", ")+`) FOR UPDATE`)
		if err != nil {
			t.Fatalf("SELECT IN FOR UPDATE: %v", err)
		}
		gotCount := 0
		for rows.Next() {
			var id, bal int64
			if err := rows.Scan(&id, &bal); err != nil {
				_ = rows.Close()
				t.Fatalf("Scan: %v", err)
			}
			if bal != 1000+id {
				_ = rows.Close()
				t.Fatalf("id=%d balance: got %d, want %d", id, bal, 1000+id)
			}
			gotCount++
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			t.Fatalf("rows.Err: %v", err)
		}
		_ = rows.Close()
		if gotCount != 32 {
			t.Fatalf("expected 32 locked rows, got %d", gotCount)
		}

		res, err := tx.ExecContext(ctx, `
			UPDATE accounts
			SET balance = accounts.balance + v.delta
			FROM (VALUES `+strings.Join(vPairs, ", ")+`) AS v(id, delta)
			WHERE accounts.id = v.id`)
		if err != nil {
			t.Fatalf("UPDATE FROM VALUES: %v", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			t.Fatalf("RowsAffected: %v", err)
		}
		if affected != 32 {
			t.Fatalf("affected: got %d, want 32", affected)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}

		for i := 2; i <= 33; i++ {
			var bal int64
			if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = $1`, i).Scan(&bal); err != nil {
				t.Fatalf("verify id=%d: %v", i, err)
			}
			want := int64(1000 + i + i*10)
			if bal != want {
				t.Fatalf("id=%d balance after commit: got %d, want %d", i, bal, want)
			}
		}
	})
}

func TestLockedRowReuse_SavepointRollbackInvalidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, cleanup := openRCLockingTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 500), (2, 800)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Lock rows 1 and 2 via FOR UPDATE (populating lockedReadCache).
	rows, err := tx.QueryContext(ctx, `SELECT id, balance FROM accounts WHERE id IN (1, 2) FOR UPDATE`)
	if err != nil {
		t.Fatalf("SELECT FOR UPDATE: %v", err)
	}
	for rows.Next() {
	}
	_ = rows.Close()

	if _, err := tx.ExecContext(ctx, `SAVEPOINT sp1`); err != nil {
		t.Fatalf("SAVEPOINT sp1: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = 999 WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE id=1: %v", err)
	}
	var bal int64
	if err := tx.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal); err != nil {
		t.Fatalf("SELECT id=1 before rollback: %v", err)
	}
	if bal != 999 {
		t.Fatalf("expected 999 before rollback, got %d", bal)
	}

	if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
		t.Fatalf("ROLLBACK TO SAVEPOINT sp1: %v", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal); err != nil {
		t.Fatalf("SELECT id=1 after rollback: %v", err)
	}
	if bal != 500 {
		t.Fatalf("expected 500 after savepoint rollback, got %d", bal)
	}

	// Update again after savepoint rollback and verify commit sees the new value.
	if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance + 75 WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE after rollback: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal); err != nil {
		t.Fatalf("verify id=1: %v", err)
	}
	if bal != 575 {
		t.Fatalf("expected 575 after commit, got %d", bal)
	}
}

func TestLockedRowReuse_DeleteAfterSelectForUpdate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, cleanup := openRCLockingTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 100), (2, 200)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	var bal int64
	if err := tx.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1 FOR UPDATE`).Scan(&bal); err != nil {
		t.Fatalf("SELECT FOR UPDATE: %v", err)
	}
	if bal != 100 {
		t.Fatalf("got %d, want 100", bal)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM accounts WHERE id = 1`); err != nil {
		t.Fatalf("DELETE: %v", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal); err != stdsql.ErrNoRows {
		t.Fatalf("expected ErrNoRows after DELETE, got err=%v bal=%d", err, bal)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal); err != stdsql.ErrNoRows {
		t.Fatalf("expected ErrNoRows after commit, got err=%v bal=%d", err, bal)
	}
}

func TestLockedRowReuse_ForShareUpgradeAndDowngradeRestore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, cleanup := openRCLockingTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 100), (2, 200)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// Session 1 takes FOR SHARE on row 1.
	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()

	var bal int64
	if err := tx1.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1 FOR SHARE`).Scan(&bal); err != nil {
		t.Fatalf("tx1 SELECT FOR SHARE: %v", err)
	}
	if bal != 100 {
		t.Fatalf("tx1 bal: got %d, want 100", bal)
	}

	// Session 2 holds FOR UPDATE on row 2 so an attempted multi-row FOR UPDATE NOWAIT
	// in tx1 succeeds on row 1 (upgrading Share -> Update), then fails on row 2 and
	// restores row 1 back to Share via RestoreRowLock.
	tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx2 BeginTx: %v", err)
	}
	defer func() { _ = tx2.Rollback() }()

	if err := tx2.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 2 FOR UPDATE`).Scan(&bal); err != nil {
		t.Fatalf("tx2 SELECT FOR UPDATE id=2: %v", err)
	}

	// tx1 attempts to upgrade row 1 via FOR UPDATE with LIMIT 1 after predicate mismatch
	// or NOWAIT conflict on row 2.
	rows, err := tx1.QueryContext(ctx, `SELECT id, balance FROM accounts WHERE id IN (1, 2) ORDER BY id FOR UPDATE NOWAIT`)
	if err == nil {
		for rows.Next() {
		}
		err = rows.Err()
		_ = rows.Close()
	}
	if !isLockNotAvailableErr(err) {
		t.Fatalf("expected ErrLockNotAvailable on tx1 FOR UPDATE NOWAIT, got %v", err)
	}

	// Release tx2 and verify tx1 still reads consistent row 1 and can commit cleanly.
	if err := tx2.Rollback(); err != nil {
		t.Fatalf("tx2 Rollback: %v", err)
	}
	if err := tx1.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal); err != nil {
		t.Fatalf("tx1 SELECT after failed upgrade: %v", err)
	}
	if bal != 100 {
		t.Fatalf("tx1 bal after failed upgrade: got %d, want 100", bal)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 Commit: %v", err)
	}
}

func TestLockedRowReuse_ConcurrentUpdateBeforeAndAfterForUpdate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, cleanup := openRCLockingTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 1000)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// Session A starts RC transaction and pins an initial snapshot at balance=1000.
	txA, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("txA BeginTx: %v", err)
	}
	defer func() { _ = txA.Rollback() }()

	var balA int64
	if err := txA.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&balA); err != nil {
		t.Fatalf("txA initial SELECT: %v", err)
	}
	if balA != 1000 {
		t.Fatalf("txA initial bal: got %d, want 1000", balA)
	}

	// Session B commits an update to balance=2500 BEFORE Session A runs FOR UPDATE.
	if _, err := db.ExecContext(ctx, `UPDATE accounts SET balance = 2500 WHERE id = 1`); err != nil {
		t.Fatalf("Session B UPDATE: %v", err)
	}

	// Session A runs SELECT ... FOR UPDATE (refreshes to 2500 and caches in lockedReadCache).
	if err := txA.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1 FOR UPDATE`).Scan(&balA); err != nil {
		t.Fatalf("txA SELECT FOR UPDATE: %v", err)
	}
	if balA != 2500 {
		t.Fatalf("txA FOR UPDATE bal: got %d, want 2500", balA)
	}

	// Session C concurrently tries to UPDATE id=1 while Session A holds FOR UPDATE.
	cStarted := make(chan struct{})
	cDone := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		txC, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			cDone <- err
			return
		}
		close(cStarted)
		if _, err := txC.ExecContext(ctx, `UPDATE accounts SET balance = balance + 1 WHERE id = 1`); err != nil {
			_ = txC.Rollback()
			cDone <- err
			return
		}
		cDone <- txC.Commit()
	}()
	<-cStarted
	time.Sleep(30 * time.Millisecond)

	// Session A updates id=1 using its cached locked row (2500 + 50 = 2550) and commits.
	if _, err := txA.ExecContext(ctx, `UPDATE accounts SET balance = balance + 50 WHERE id = 1`); err != nil {
		t.Fatalf("txA UPDATE: %v", err)
	}
	if err := txA.Commit(); err != nil {
		t.Fatalf("txA Commit: %v", err)
	}

	if err := <-cDone; err != nil {
		t.Fatalf("Session C failed: %v", err)
	}
	wg.Wait()

	var finalBal int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&finalBal); err != nil {
		t.Fatalf("final SELECT: %v", err)
	}
	if finalBal != 2551 {
		t.Fatalf("final balance: got %d, want 2551", finalBal)
	}
}

func TestLockedRowReuse_AlterTableInvalidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, cleanup := openRCLockingTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 400)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	var bal int64
	if err := tx.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1 FOR UPDATE`).Scan(&bal); err != nil {
		t.Fatalf("SELECT FOR UPDATE: %v", err)
	}
	if bal != 400 {
		t.Fatalf("bal: got %d, want 400", bal)
	}

	if _, err := tx.ExecContext(ctx, `ALTER TABLE accounts ADD COLUMN note TEXT`); err != nil {
		t.Fatalf("ALTER TABLE: %v", err)
	}

	var note stdsql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT balance, note FROM accounts WHERE id = 1`).Scan(&bal, &note); err != nil {
		t.Fatalf("SELECT after ALTER TABLE: %v", err)
	}
	if bal != 400 || note.Valid {
		t.Fatalf("after ALTER TABLE: got (%d, %+v), want (400, NULL)", bal, note)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE accounts SET note = 'migrated' WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE after ALTER TABLE: %v", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT balance, note FROM accounts WHERE id = 1`).Scan(&bal, &note); err != nil {
		t.Fatalf("SELECT after UPDATE: %v", err)
	}
	if bal != 400 || !note.Valid || note.String != "migrated" {
		t.Fatalf("after UPDATE: got (%d, %+v), want (400, 'migrated')", bal, note)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}

func BenchmarkSelectForUpdateThenUpdate_1024(b *testing.B) {
	ctx := context.Background()
	db, cleanup := openRCLockingTestDB(b)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	const nRows = 1024
	var insertVals []string
	var inList []string
	var valuesPairs []string
	insertVals = make([]string, 0, nRows)
	inList = make([]string, 0, nRows)
	valuesPairs = make([]string, 0, nRows)
	for i := 1; i <= nRows; i++ {
		insertVals = append(insertVals, fmt.Sprintf("(%d, %d)", i, 1000000))
		inList = append(inList, fmt.Sprintf("%d", i))
		delta := 1
		if i%2 == 0 {
			delta = -1
		}
		valuesPairs = append(valuesPairs, fmt.Sprintf("(%d, %d)", i, delta))
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES `+strings.Join(insertVals, ", ")); err != nil {
		b.Fatalf("INSERT: %v", err)
	}

	selectSQL := `SELECT id, balance FROM accounts WHERE id IN (` + strings.Join(inList, ", ") + `) FOR UPDATE`
	updateSQL := `UPDATE accounts SET balance = accounts.balance + v.delta FROM (VALUES ` + strings.Join(valuesPairs, ", ") + `) AS v(id, delta) WHERE accounts.id = v.id`

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			b.Fatalf("BeginTx: %v", err)
		}
		rows, err := tx.QueryContext(ctx, selectSQL)
		if err != nil {
			_ = tx.Rollback()
			b.Fatalf("SELECT FOR UPDATE: %v", err)
		}
		for rows.Next() {
			var id, bal int64
			if err := rows.Scan(&id, &bal); err != nil {
				_ = rows.Close()
				_ = tx.Rollback()
				b.Fatalf("Scan: %v", err)
			}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			_ = tx.Rollback()
			b.Fatalf("rows.Err: %v", err)
		}
		_ = rows.Close()

		if _, err := tx.ExecContext(ctx, updateSQL); err != nil {
			_ = tx.Rollback()
			b.Fatalf("UPDATE: %v", err)
		}
		if err := tx.Commit(); err != nil {
			b.Fatalf("Commit: %v", err)
		}
	}
}
