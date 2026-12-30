package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/collections"
)

func openRCLockingTestDB(t testing.TB) (*stdsql.DB, func()) {
	t.Helper()
	db, err := stdsql.Open("treedb", t.TempDir())
	if err != nil {
		t.Fatalf("sql.Open(treedb): %v", err)
	}
	db.SetMaxOpenConns(64)
	db.SetMaxIdleConns(64)
	return db, func() { _ = db.Close() }
}

func isTxnConflictErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, collections.ErrTxnConflict) || strings.Contains(err.Error(), "transaction write conflict")
}

func isLockNotAvailableErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, collections.ErrLockNotAvailable) || strings.Contains(err.Error(), "could not obtain lock")
}

func TestUpdateReadCommittedConcurrentContendedNoConflict(t *testing.T) {
	t.Run("point_update_c16", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 0), (2, 10000)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		const workers = 16
		const iters = 200
		errCh := make(chan error, workers)
		var conflicts atomic.Int64

		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(workerID int) {
				defer wg.Done()
				for i := 0; i < iters; i++ {
					tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
					if err != nil {
						errCh <- fmt.Errorf("w=%d i=%d BeginTx: %w", workerID, i, err)
						return
					}
					if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance + 1 WHERE id = 1`); err != nil {
						_ = tx.Rollback()
						if isTxnConflictErr(err) {
							conflicts.Add(1)
						}
						errCh <- fmt.Errorf("w=%d i=%d UPDATE: %w", workerID, i, err)
						return
					}
					if err := tx.Commit(); err != nil {
						if isTxnConflictErr(err) {
							conflicts.Add(1)
						}
						errCh <- fmt.Errorf("w=%d i=%d Commit: %w", workerID, i, err)
						return
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)

		var errs []error
		for err := range errCh {
			errs = append(errs, err)
		}
		if len(errs) > 0 {
			t.Fatalf("expected 0 errors (0 40001), got %d errors (%d conflicts); first: %v", len(errs), conflicts.Load(), errs[0])
		}

		var bal int64
		if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal); err != nil {
			t.Fatalf("SELECT balance: %v", err)
		}
		want := int64(workers * iters)
		if bal != want {
			t.Fatalf("account 1 balance = %d, want %d", bal, want)
		}
	})

	t.Run("from_values_randomized_order_c16", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 10000), (2, 10000)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		const workers = 16
		const iters = 200
		errCh := make(chan error, workers)
		var conflicts atomic.Int64

		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(workerID int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(int64(workerID + 100)))
				for i := 0; i < iters; i++ {
					var q string
					if rng.Intn(2) == 0 {
						q = `UPDATE accounts SET balance = balance + v.delta FROM (VALUES (2, -1), (1, 1)) AS v(id, delta) WHERE accounts.id = v.id`
					} else {
						q = `UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, 1), (2, -1)) AS v(id, delta) WHERE accounts.id = v.id`
					}
					tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
					if err != nil {
						errCh <- fmt.Errorf("w=%d i=%d BeginTx: %w", workerID, i, err)
						return
					}
					res, err := tx.ExecContext(ctx, q)
					if err != nil {
						_ = tx.Rollback()
						if isTxnConflictErr(err) {
							conflicts.Add(1)
						}
						errCh <- fmt.Errorf("w=%d i=%d UPDATE FROM: %w", workerID, i, err)
						return
					}
					if n, _ := res.RowsAffected(); n != 2 {
						_ = tx.Rollback()
						errCh <- fmt.Errorf("w=%d i=%d RowsAffected=%d, want 2", workerID, i, n)
						return
					}
					if err := tx.Commit(); err != nil {
						if isTxnConflictErr(err) {
							conflicts.Add(1)
						}
						errCh <- fmt.Errorf("w=%d i=%d Commit: %w", workerID, i, err)
						return
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)

		var errs []error
		for err := range errCh {
			errs = append(errs, err)
		}
		if len(errs) > 0 {
			t.Fatalf("expected 0 errors (0 40001), got %d errors (%d conflicts); first: %v", len(errs), conflicts.Load(), errs[0])
		}

		var b1, b2 int64
		if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&b1); err != nil {
			t.Fatalf("SELECT 1: %v", err)
		}
		if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 2`).Scan(&b2); err != nil {
			t.Fatalf("SELECT 2: %v", err)
		}
		delta := int64(workers * iters)
		if b1 != 10000+delta || b2 != 10000-delta || b1+b2 != 20000 {
			t.Fatalf("balances conservation failed: b1=%d b2=%d sum=%d (want %d, %d, 20000)", b1, b2, b1+b2, 10000+delta, 10000-delta)
		}
	})
}

func TestUpdateReadCommittedEvalPlanQualRecheck(t *testing.T) {
	t.Run("predicate_invalidated_returns_0_and_releases_lock", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE items (id INT PRIMARY KEY, status TEXT, qty INT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO items (id, status, qty) VALUES (10, 'open', 5)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 BeginTx: %v", err)
		}
		defer func() { _ = tx1.Rollback() }()

		res1, err := tx1.ExecContext(ctx, `UPDATE items SET status = 'claimed', qty = qty - 1 WHERE id = 10 AND status = 'open'`)
		if err != nil {
			t.Fatalf("tx1 UPDATE: %v", err)
		}
		if n, _ := res1.RowsAffected(); n != 1 {
			t.Fatalf("tx1 RowsAffected = %d, want 1", n)
		}

		// Tx2 must block on Tx1's row lock, NOT fail fast or update optimistically.
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx2 BeginTx: %v", err)
		}
		defer func() { _ = tx2.Rollback() }()

		type updRes struct {
			n   int64
			err error
		}
		tx2Started := make(chan struct{})
		tx2Done := make(chan updRes, 1)
		go func() {
			close(tx2Started)
			r, uErr := tx2.ExecContext(ctx, `UPDATE items SET status = 'claimed', qty = qty - 1 WHERE id = 10 AND status = 'open'`)
			if uErr != nil {
				tx2Done <- updRes{err: uErr}
				return
			}
			n, _ := r.RowsAffected()
			tx2Done <- updRes{n: n}
		}()

		<-tx2Started
		select {
		case r := <-tx2Done:
			t.Fatalf("tx2 did not block on tx1 row lock: got n=%d err=%v", r.n, r.err)
		case <-time.After(100 * time.Millisecond):
		}

		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 Commit: %v", err)
		}

		var got updRes
		select {
		case got = <-tx2Done:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for tx2 after tx1 commit")
		}
		if got.err != nil {
			t.Fatalf("tx2 UPDATE error: %v", got.err)
		}
		if got.n != 0 {
			t.Fatalf("tx2 RowsAffected = %d, want 0 after EvalPlanQual re-eval", got.n)
		}

		// Tx2 must have released row 10's lock since WHERE no longer matched.
		tx3, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx3 BeginTx: %v", err)
		}
		defer func() { _ = tx3.Rollback() }()
		var id int64
		if err := tx3.QueryRowContext(ctx, `SELECT id FROM items WHERE id = 10 FOR UPDATE NOWAIT`).Scan(&id); err != nil {
			t.Fatalf("tx3 SELECT FOR UPDATE NOWAIT failed (tx2 leaked lock!): %v", err)
		}

		if err := tx2.Commit(); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}

		var status string
		var qty int64
		if err := db.QueryRowContext(ctx, `SELECT status, qty FROM items WHERE id = 10`).Scan(&status, &qty); err != nil {
			t.Fatalf("SELECT verify: %v", err)
		}
		if status != "claimed" || qty != 4 {
			t.Fatalf("final row 10: status=%q qty=%d, want 'claimed', 4", status, qty)
		}
	})

	t.Run("check_constraint_failure_restores_only_new_locks", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE wallets (id INT PRIMARY KEY, balance INT CHECK (balance >= 0)) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO wallets (id, balance) VALUES (1, 100), (2, 10)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 BeginTx: %v", err)
		}
		defer func() { _ = tx1.Rollback() }()

		// Pre-existing lock held by tx1 on row 1.
		var lockedID int64
		if err := tx1.QueryRowContext(ctx, `SELECT id FROM wallets WHERE id = 1 FOR UPDATE`).Scan(&lockedID); err != nil {
			t.Fatalf("tx1 lock row 1: %v", err)
		}

		// Multi-row UPDATE touching row 1 (already locked) and row 2 (new lock); row 2 violates CHECK.
		if _, err := tx1.ExecContext(ctx, `
			UPDATE wallets
			SET balance = balance + v.delta
			FROM (VALUES (1, 5), (2, -50)) AS v(id, delta)
			WHERE wallets.id = v.id`); err == nil {
			t.Fatalf("expected CHECK constraint failure")
		}

		// Row 2 lock MUST have been restored/released by failed statement.
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx2 BeginTx: %v", err)
		}
		defer func() { _ = tx2.Rollback() }()
		if err := tx2.QueryRowContext(ctx, `SELECT id FROM wallets WHERE id = 2 FOR UPDATE NOWAIT`).Scan(&lockedID); err != nil {
			t.Fatalf("tx2 NOWAIT on row 2 failed (failed statement leaked lock!): %v", err)
		}

		// Row 1 pre-existing lock MUST still be held by tx1.
		if err := tx2.QueryRowContext(ctx, `SELECT id FROM wallets WHERE id = 1 FOR UPDATE NOWAIT`).Scan(&lockedID); !isLockNotAvailableErr(err) {
			t.Fatalf("tx2 NOWAIT on row 1 err = %v, want ErrLockNotAvailable", err)
		}

		// Zero partial writes in tx1.
		var b1, b2 int64
		if err := tx1.QueryRowContext(ctx, `SELECT balance FROM wallets WHERE id = 1`).Scan(&b1); err != nil {
			t.Fatalf("tx1 read 1: %v", err)
		}
		if err := tx1.QueryRowContext(ctx, `SELECT balance FROM wallets WHERE id = 2`).Scan(&b2); err != nil {
			t.Fatalf("tx1 read 2: %v", err)
		}
		if b1 != 100 || b2 != 10 {
			t.Fatalf("partial write detected in tx1: b1=%d b2=%d, want 100, 10", b1, b2)
		}
	})

	t.Run("non_pk_join_fallback_opposite_perturbations_no_deadlock", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE ledger (id INT PRIMARY KEY, grp INT, balance INT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO ledger (id, grp, balance) VALUES (1, 1, 10000), (2, 1, 10000), (3, 1, 10000)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		const workers = 8
		const iters = 80
		errCh := make(chan error, workers)
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(workerID int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(int64(workerID + 500)))
				for i := 0; i < iters; i++ {
					var q string
					if workerID%2 == 0 {
						// Fallback join via OR clause (disables PK fast path).
						if rng.Intn(2) == 0 {
							q = `UPDATE ledger SET balance = balance + v.delta FROM (VALUES (3, -1), (1, 1)) AS v(id, delta) WHERE (ledger.id = v.id OR ledger.id = -1)`
						} else {
							q = `UPDATE ledger SET balance = balance + v.delta FROM (VALUES (1, 1), (3, -1)) AS v(id, delta) WHERE (ledger.id = v.id OR ledger.id = -1)`
						}
					} else {
						// Concurrently update overlapping rows in opposite order to force pass-2 re-evaluation.
						if i%2 == 0 {
							q = `UPDATE ledger SET balance = balance + 1 WHERE grp = 1 AND (id = 1 OR id = 2 OR id = 3)`
						} else {
							q = `UPDATE ledger SET balance = balance - 1 WHERE grp = 1 AND (id = 3 OR id = 2 OR id = 1)`
						}
					}
					tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
					if err != nil {
						errCh <- fmt.Errorf("w=%d i=%d BeginTx: %w", workerID, i, err)
						return
					}
					if _, err := tx.ExecContext(ctx, q); err != nil {
						_ = tx.Rollback()
						errCh <- fmt.Errorf("w=%d i=%d Exec: %w", workerID, i, err)
						return
					}
					if err := tx.Commit(); err != nil {
						errCh <- fmt.Errorf("w=%d i=%d Commit: %w", workerID, i, err)
						return
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)

		for err := range errCh {
			t.Fatalf("fallback concurrent error: %v", err)
		}

		var b1, b2, b3 int64
		if err := db.QueryRowContext(ctx, `SELECT balance FROM ledger WHERE id = 1`).Scan(&b1); err != nil {
			t.Fatalf("SELECT 1: %v", err)
		}
		if err := db.QueryRowContext(ctx, `SELECT balance FROM ledger WHERE id = 2`).Scan(&b2); err != nil {
			t.Fatalf("SELECT 2: %v", err)
		}
		if err := db.QueryRowContext(ctx, `SELECT balance FROM ledger WHERE id = 3`).Scan(&b3); err != nil {
			t.Fatalf("SELECT 3: %v", err)
		}
		delta := int64((workers / 2) * iters)
		if b1 != 10000+delta || b2 != 10000 || b3 != 10000-delta || b1+b2+b3 != 30000 {
			t.Fatalf("ledger conservation failed: b1=%d b2=%d b3=%d sum=%d (want %d, 10000, %d, 30000)", b1, b2, b3, b1+b2+b3, 10000+delta, 10000-delta)
		}
	})

	t.Run("non_pk_join_retry_stays_within_original_target_set", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE items2 (id INT PRIMARY KEY, grp INT, v INT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO items2 (id, grp, v) VALUES (1, 0, 10), (2, 1, 20), (3, 1, 30)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		// Tx1 updates row 2 (holding lock on 2) AND flips row 1 (grp 0 -> 1).
		// Tx2's initial fallback join matched only {2, 3}; on refresh retry, it
		// must stay within {2, 3} and NOT lock or mutate row 1.
		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 BeginTx: %v", err)
		}
		defer func() { _ = tx1.Rollback() }()
		if _, err := tx1.ExecContext(ctx, `UPDATE items2 SET v = 25 WHERE id = 2`); err != nil {
			t.Fatalf("tx1 UPDATE 2: %v", err)
		}
		if _, err := tx1.ExecContext(ctx, `UPDATE items2 SET grp = 1 WHERE id = 1`); err != nil {
			t.Fatalf("tx1 UPDATE 1: %v", err)
		}

		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx2 BeginTx: %v", err)
		}
		defer func() { _ = tx2.Rollback() }()

		tx2Done := make(chan error, 1)
		go func() {
			_, uErr := tx2.ExecContext(ctx, `
				UPDATE items2
				SET v = v + src.d
				FROM (VALUES (1, 100)) AS src(g, d)
				WHERE items2.grp = src.g`)
			tx2Done <- uErr
		}()

		time.Sleep(80 * time.Millisecond)
		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 Commit: %v", err)
		}

		select {
		case err := <-tx2Done:
			if err != nil {
				t.Fatalf("tx2 UPDATE error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for tx2")
		}

		// Row 1 did not match pass 0, so tx2 must NOT hold a lock on row 1.
		tx3, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx3 BeginTx: %v", err)
		}
		defer func() { _ = tx3.Rollback() }()
		var id int64
		if err := tx3.QueryRowContext(ctx, `SELECT id FROM items2 WHERE id = 1 FOR UPDATE NOWAIT`).Scan(&id); err != nil {
			t.Fatalf("tx3 NOWAIT on row 1 failed (tx2 locked newly-matching row 1!): %v", err)
		}

		if err := tx2.Commit(); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}

		var v1, v2, v3 int64
		_ = db.QueryRowContext(ctx, `SELECT v FROM items2 WHERE id = 1`).Scan(&v1)
		_ = db.QueryRowContext(ctx, `SELECT v FROM items2 WHERE id = 2`).Scan(&v2)
		_ = db.QueryRowContext(ctx, `SELECT v FROM items2 WHERE id = 3`).Scan(&v3)
		if v1 != 10 || v2 != 125 || v3 != 130 {
			t.Fatalf("items2 after refresh retry: v1=%d v2=%d v3=%d, want 10, 125, 130", v1, v2, v3)
		}
	})

	t.Run("concurrent_delete_before_lock_returns_0", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE items (id INT PRIMARY KEY, status TEXT, qty INT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO items (id, status, qty) VALUES (10, 'open', 5)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 BeginTx: %v", err)
		}
		defer func() { _ = tx1.Rollback() }()
		if _, err := tx1.ExecContext(ctx, `DELETE FROM items WHERE id = 10`); err != nil {
			t.Fatalf("tx1 DELETE: %v", err)
		}

		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx2 BeginTx: %v", err)
		}
		defer func() { _ = tx2.Rollback() }()

		type updRes struct {
			n   int64
			err error
		}
		done := make(chan updRes, 1)
		go func() {
			r, uErr := tx2.ExecContext(ctx, `UPDATE items SET qty = 99 WHERE id = 10`)
			if uErr != nil {
				done <- updRes{err: uErr}
				return
			}
			n, _ := r.RowsAffected()
			done <- updRes{n: n}
		}()

		time.Sleep(80 * time.Millisecond)
		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 Commit: %v", err)
		}

		select {
		case r := <-done:
			if r.err != nil {
				t.Fatalf("tx2 UPDATE error: %v", r.err)
			}
			if r.n != 0 {
				t.Fatalf("tx2 RowsAffected = %d, want 0 after concurrent DELETE", r.n)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for tx2")
		}
		if err := tx2.Commit(); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}
	})

	t.Run("repeatable_read_negative_control", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 100)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
		if err != nil {
			t.Fatalf("tx1 BeginTx: %v", err)
		}
		defer func() { _ = tx1.Rollback() }()
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
		if err != nil {
			t.Fatalf("tx2 BeginTx: %v", err)
		}
		defer func() { _ = tx2.Rollback() }()

		if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = balance + 1 WHERE id = 1`); err != nil {
			t.Fatalf("tx1 UPDATE: %v", err)
		}
		if _, err := tx2.ExecContext(ctx, `UPDATE accounts SET balance = balance + 2 WHERE id = 1`); err != nil {
			t.Fatalf("tx2 UPDATE: %v", err)
		}
		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 Commit: %v", err)
		}
		if err := tx2.Commit(); !errors.Is(err, collections.ErrTxnConflict) {
			t.Fatalf("tx2 Commit err = %v, want ErrTxnConflict", err)
		}
	})

	t.Run("staged_write_ryow_conflict_propagates_40001_and_restores_new_locks", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		drvConnector, err := (&treedbDriver{}).OpenConnector(t.TempDir())
		if err != nil {
			t.Fatalf("OpenConnector: %v", err)
		}
		conn := drvConnector.(*Connector)
		db := stdsql.OpenDB(conn)
		defer func() {
			_ = db.Close()
			_ = conn.Close()
		}()
		db.SetMaxOpenConns(64)
		db.SetMaxIdleConns(64)
		mgr := conn.mgr

		if _, err := db.ExecContext(ctx, `CREATE TABLE wallets2 (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO wallets2 (id, balance) VALUES (1, 100), (2, 200)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		// tx1 stages a write on row 1 (holding lock + snapBaseSeq on row 1).
		// Commit an out-of-band MVCC Transaction modifying row 1 so txnKeyVer
		// records the concurrent modification, then verify tx1's second UPDATE
		// touching row 2 (new lock) and row 1 (staged write + conflict) returns
		// ErrTxnConflict (40001) and releases row 2's newly acquired lock.
		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 BeginTx: %v", err)
		}
		defer func() { _ = tx1.Rollback() }()
		if _, err := tx1.ExecContext(ctx, `UPDATE wallets2 SET balance = 110 WHERE id = 1`); err != nil {
			t.Fatalf("tx1 seed UPDATE 1: %v", err)
		}
		col, err := mgr.OpenCollection("wallets2")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		pkID, ok := encodePKQueryValueForSeek(col.Meta().Options.RowSchema.Columns[0], mustIntValForTest(1))
		if !ok {
			t.Fatalf("failed to encode pk 1")
		}
		var enc collections.TemplateV1Encoder
		replDoc, err := enc.EncodeDocumentJSON([]byte(`{"id":1,"balance":120}`))
		if err != nil {
			t.Fatalf("EncodeDocumentJSON: %v", err)
		}
		rawTx, err := mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		if _, err := rawTx.Replace("wallets2", pkID, replDoc); err != nil {
			_ = rawTx.Abort()
			t.Fatalf("rawTx.Replace: %v", err)
		}
		if err := rawTx.Commit(ctx); err != nil {
			t.Fatalf("rawTx.Commit: %v", err)
		}
		if _, err := tx1.ExecContext(ctx, `
			UPDATE wallets2
			SET balance = balance + v.delta
			FROM (VALUES (2, 5), (1, 5)) AS v(id, delta)
			WHERE wallets2.id = v.id`); !isTxnConflictErr(err) {
			t.Fatalf("expected ErrTxnConflict on staged write conflict, got %v", err)
		}

		// Zero partial write on row 2 inside tx1.
		var b2 int64
		if err := tx1.QueryRowContext(ctx, `SELECT balance FROM wallets2 WHERE id = 2`).Scan(&b2); err != nil {
			t.Fatalf("tx1 SELECT 2: %v", err)
		}
		if b2 != 200 {
			t.Fatalf("tx1 row 2 balance = %d, want 200 (partial write!)", b2)
		}

		// Row 2 lock newly acquired during the failed statement MUST be released.
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx2 BeginTx: %v", err)
		}
		defer func() { _ = tx2.Rollback() }()
		var id int64
		if err := tx2.QueryRowContext(ctx, `SELECT id FROM wallets2 WHERE id = 2 FOR UPDATE NOWAIT`).Scan(&id); err != nil {
			t.Fatalf("tx2 NOWAIT on row 2 failed (conflict statement leaked lock!): %v", err)
		}
	})
}

func TestDeleteReadCommitted(t *testing.T) {
	t.Run("eval_plan_qual_recheck_0_rows_and_lock_release", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE jobs (id INT PRIMARY KEY, status TEXT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO jobs (id, status) VALUES (10, 'pending')`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 BeginTx: %v", err)
		}
		defer func() { _ = tx1.Rollback() }()
		if _, err := tx1.ExecContext(ctx, `UPDATE jobs SET status = 'running' WHERE id = 10`); err != nil {
			t.Fatalf("tx1 UPDATE: %v", err)
		}

		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx2 BeginTx: %v", err)
		}
		defer func() { _ = tx2.Rollback() }()

		type delRes struct {
			n   int64
			err error
		}
		done := make(chan delRes, 1)
		go func() {
			r, dErr := tx2.ExecContext(ctx, `DELETE FROM jobs WHERE id = 10 AND status = 'pending'`)
			if dErr != nil {
				done <- delRes{err: dErr}
				return
			}
			n, _ := r.RowsAffected()
			done <- delRes{n: n}
		}()

		select {
		case r := <-done:
			t.Fatalf("tx2 DELETE did not block on tx1 lock: n=%d err=%v", r.n, r.err)
		case <-time.After(100 * time.Millisecond):
		}

		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 Commit: %v", err)
		}

		var got delRes
		select {
		case got = <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for tx2 DELETE")
		}
		if got.err != nil {
			t.Fatalf("tx2 DELETE error: %v", got.err)
		}
		if got.n != 0 {
			t.Fatalf("tx2 DELETE RowsAffected = %d, want 0", got.n)
		}

		// Row 10 lock must be released.
		tx3, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx3 BeginTx: %v", err)
		}
		defer func() { _ = tx3.Rollback() }()
		var id int64
		if err := tx3.QueryRowContext(ctx, `SELECT id FROM jobs WHERE id = 10 FOR UPDATE NOWAIT`).Scan(&id); err != nil {
			t.Fatalf("tx3 NOWAIT failed (DELETE leaked lock!): %v", err)
		}
	})

	t.Run("update_and_delete_returning_point_loader_and_order", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE accts (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO accts (id, balance) VALUES (1, 100), (2, 200), (3, 300)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Rollback() }()

		before := multiDMLPointFastPathHits.Load()
		rows, err := tx.QueryContext(ctx, `
			UPDATE accts
			SET balance = balance + v.delta
			FROM (VALUES (3, 30), (1, 10), (2, 20)) AS v(id, delta)
			WHERE accts.id = v.id
			RETURNING accts.id, accts.balance`)
		if err != nil {
			t.Fatalf("UPDATE RETURNING: %v", err)
		}
		if delta := multiDMLPointFastPathHits.Load() - before; delta != 1 {
			_ = rows.Close()
			t.Fatalf("UPDATE RETURNING fast path delta = %d, want 1", delta)
		}
		var updIDs, updBals []int64
		for rows.Next() {
			var id, bal int64
			if err := rows.Scan(&id, &bal); err != nil {
				_ = rows.Close()
				t.Fatalf("Scan: %v", err)
			}
			updIDs = append(updIDs, id)
			updBals = append(updBals, bal)
		}
		_ = rows.Close()
		if len(updIDs) != 3 || updIDs[0] != 3 || updIDs[1] != 1 || updIDs[2] != 2 ||
			updBals[0] != 330 || updBals[1] != 110 || updBals[2] != 220 {
			t.Fatalf("UPDATE RETURNING order/values = ids:%v bals:%v, want [3 1 2] [330 110 220]", updIDs, updBals)
		}

		before = multiDMLPointFastPathHits.Load()
		drows, err := tx.QueryContext(ctx, `
			DELETE FROM accts
			USING (VALUES (2), (3)) AS v(id)
			WHERE accts.id = v.id
			RETURNING accts.id`)
		if err != nil {
			t.Fatalf("DELETE USING RETURNING: %v", err)
		}
		if delta := multiDMLPointFastPathHits.Load() - before; delta != 1 {
			_ = drows.Close()
			t.Fatalf("DELETE USING RETURNING fast path delta = %d, want 1", delta)
		}
		var delIDs []int64
		for drows.Next() {
			var id int64
			if err := drows.Scan(&id); err != nil {
				_ = drows.Close()
				t.Fatalf("Scan: %v", err)
			}
			delIDs = append(delIDs, id)
		}
		_ = drows.Close()
		if len(delIDs) != 2 || delIDs[0] != 2 || delIDs[1] != 3 {
			t.Fatalf("DELETE USING RETURNING order = %v, want [2 3]", delIDs)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	})

	t.Run("delete_using_point_loader", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE del_items (id INT PRIMARY KEY, v INT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO del_items (id, v) VALUES (1, 10), (2, 20), (3, 30)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Rollback() }()

		before := multiDMLPointFastPathHits.Load()
		res, err := tx.ExecContext(ctx, `DELETE FROM del_items USING (VALUES (3), (1)) AS v(id) WHERE del_items.id = v.id`)
		if err != nil {
			t.Fatalf("DELETE USING: %v", err)
		}
		if delta := multiDMLPointFastPathHits.Load() - before; delta != 1 {
			t.Fatalf("DELETE USING fast path delta = %d, want 1", delta)
		}
		if n, _ := res.RowsAffected(); n != 2 {
			t.Fatalf("RowsAffected = %d, want 2", n)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	})

	t.Run("update_returning_eval_plan_qual_recheck", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE tickets (id INT PRIMARY KEY, status TEXT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO tickets (id, status) VALUES (1, 'open')`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 BeginTx: %v", err)
		}
		defer func() { _ = tx1.Rollback() }()
		if _, err := tx1.ExecContext(ctx, `UPDATE tickets SET status = 'closed' WHERE id = 1`); err != nil {
			t.Fatalf("tx1 UPDATE: %v", err)
		}

		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx2 BeginTx: %v", err)
		}
		defer func() { _ = tx2.Rollback() }()

		type retRes struct {
			count int
			err   error
		}
		done := make(chan retRes, 1)
		go func() {
			rows, qErr := tx2.QueryContext(ctx, `UPDATE tickets SET status = 'claimed' WHERE id = 1 AND status = 'open' RETURNING id`)
			if qErr != nil {
				done <- retRes{err: qErr}
				return
			}
			cnt := 0
			for rows.Next() {
				cnt++
			}
			rErr := rows.Err()
			_ = rows.Close()
			done <- retRes{count: cnt, err: rErr}
		}()

		select {
		case r := <-done:
			t.Fatalf("tx2 UPDATE RETURNING did not block: count=%d err=%v", r.count, r.err)
		case <-time.After(100 * time.Millisecond):
		}

		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 Commit: %v", err)
		}
		select {
		case r := <-done:
			if r.err != nil {
				t.Fatalf("tx2 UPDATE RETURNING error: %v", r.err)
			}
			if r.count != 0 {
				t.Fatalf("tx2 UPDATE RETURNING count = %d, want 0", r.count)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for tx2 UPDATE RETURNING")
		}
		if err := tx2.Commit(); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}
	})
}

func BenchmarkSQLReadCommittedContendedUpdateFromValues(b *testing.B) {
	ctx := context.Background()
	db, cleanup := openRCLockingTestDB(b)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	const numAccounts = 8
	var vals []string
	for i := 1; i <= numAccounts; i++ {
		vals = append(vals, fmt.Sprintf("(%d, 1000000)", i))
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES `+strings.Join(vals, ", ")); err != nil {
		b.Fatalf("INSERT: %v", err)
	}

	const c = 16
	qAsc := `UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, -1), (2, 1)) AS v(id, delta) WHERE accounts.id = v.id`
	qDesc := `UPDATE accounts SET balance = balance + v.delta FROM (VALUES (2, 1), (1, -1)) AS v(id, delta) WHERE accounts.id = v.id`

	b.ReportAllocs()
	var conflicts atomic.Int64
	var committed atomic.Int64
	var counter atomic.Int64

	b.SetParallelism(c)
	b.ResetTimer()
	start := time.Now()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := counter.Add(1)
			q := qAsc
			if n&1 == 1 {
				q = qDesc
			}
			tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				b.Errorf("BeginTx: %v", err)
				return
			}
			if _, err := tx.ExecContext(ctx, q); err != nil {
				_ = tx.Rollback()
				if isTxnConflictErr(err) {
					conflicts.Add(1)
					continue
				}
				b.Errorf("Exec: %v", err)
				return
			}
			if err := tx.Commit(); err != nil {
				if isTxnConflictErr(err) {
					conflicts.Add(1)
					continue
				}
				b.Errorf("Commit: %v", err)
				return
			}
			committed.Add(1)
		}
	})
	elapsed := time.Since(start).Seconds()
	b.ReportMetric(float64(conflicts.Load()), "40001")
	if elapsed > 0 {
		b.ReportMetric(float64(committed.Load())/elapsed, "tx/s")
	}
}

func TestMultiDMLSkipRCLockContextFlag(t *testing.T) {
	ctx := context.Background()
	if multiDMLSkipRCLockFromCtx(ctx) {
		t.Fatalf("expected default ctx to not skip RC lock")
	}
	skipCtx := withMultiDMLSkipRCLock(ctx)
	if !multiDMLSkipRCLockFromCtx(skipCtx) {
		t.Fatalf("expected withMultiDMLSkipRCLock ctx to skip RC lock")
	}
	db, conn, cleanup := openStreamTestDB(t)
	defer cleanup()
	if _, err := db.ExecContext(ctx, `CREATE TABLE skip_tbl (id INT PRIMARY KEY, v INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()
	if !shouldRCLockDML(ctx, tx, "skip_tbl") {
		t.Fatalf("expected shouldRCLockDML true for RC tx without skip flag")
	}
	if shouldRCLockDML(skipCtx, tx, "skip_tbl") {
		t.Fatalf("expected shouldRCLockDML false when withMultiDMLSkipRCLock is set")
	}
}

func TestUpdateAndDeleteReadCommittedMoreThan8Rows(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, cleanup := openRCLockingTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE big_rc (id INT PRIMARY KEY, v INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	var ins []string
	var vals []string
	for i := 1; i <= 20; i++ {
		ins = append(ins, fmt.Sprintf("(%d, %d)", i, i*10))
		vals = append(vals, fmt.Sprintf("(%d, 1)", 21-i))
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO big_rc (id, v) VALUES `+strings.Join(ins, ", ")); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	// General WHERE touching >8 rows exercises heap-backed order/survived/seen paths.
	res, err := tx.ExecContext(ctx, `UPDATE big_rc SET v = v + 5 WHERE id >= 1`)
	if err != nil {
		t.Fatalf("general UPDATE >8 rows: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 20 {
		t.Fatalf("general UPDATE RowsAffected = %d, want 20", n)
	}

	// PK fast-path UPDATE FROM VALUES touching >8 rows in descending order.
	res, err = tx.ExecContext(ctx, `UPDATE big_rc SET v = v + src.d FROM (VALUES `+strings.Join(vals, ", ")+`) AS src(id, d) WHERE big_rc.id = src.id`)
	if err != nil {
		t.Fatalf("UPDATE FROM >8 rows: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 20 {
		t.Fatalf("UPDATE FROM RowsAffected = %d, want 20", n)
	}

	// General DELETE touching >8 rows.
	res, err = tx.ExecContext(ctx, `DELETE FROM big_rc WHERE id > 5`)
	if err != nil {
		t.Fatalf("DELETE >8 rows: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 15 {
		t.Fatalf("DELETE RowsAffected = %d, want 15", n)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	var sum int64
	if err := db.QueryRowContext(ctx, `SELECT SUM(v) FROM big_rc`).Scan(&sum); err != nil {
		t.Fatalf("SELECT SUM: %v", err)
	}
	// Remaining ids 1..5: sum(i*10 + 5 + 1) = 150 + 30 = 180.
	if sum != 180 {
		t.Fatalf("SUM(v) = %d, want 180", sum)
	}
}

func TestUpdateFromWithBeforeRowTriggerReadCommitted(t *testing.T) {
	runCase := func(t *testing.T, withReturning bool, concurrentDelete bool) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE trig_accts (id INT PRIMARY KEY, status TEXT, balance INT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE trig_accts: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE TABLE trig_log (msg TEXT NOT NULL)`); err != nil {
			t.Fatalf("CREATE TABLE trig_log: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE FUNCTION trig_fn() RETURNS TRIGGER AS $$ INSERT INTO trig_log (msg) VALUES ('b'); $$ LANGUAGE SQL`); err != nil {
			t.Fatalf("CREATE FUNCTION: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE TRIGGER trig_bu BEFORE UPDATE ON trig_accts FOR EACH ROW EXECUTE FUNCTION trig_fn()`); err != nil {
			t.Fatalf("CREATE TRIGGER: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO trig_accts (id, status, balance) VALUES (1, 'open', 100), (2, 'open', 200)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		// tx1 holds locks on rows 1 and 2:
		// - invalidates row 1 (either status='closed' or DELETE)
		// - updates row 2 balance 200 -> 250 while keeping status='open'
		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 BeginTx: %v", err)
		}
		defer func() { _ = tx1.Rollback() }()
		if concurrentDelete {
			if _, err := tx1.ExecContext(ctx, `DELETE FROM trig_accts WHERE id = 1`); err != nil {
				t.Fatalf("tx1 DELETE 1: %v", err)
			}
		} else {
			if _, err := tx1.ExecContext(ctx, `UPDATE trig_accts SET status = 'closed', balance = 999 WHERE id = 1`); err != nil {
				t.Fatalf("tx1 UPDATE 1: %v", err)
			}
		}
		if _, err := tx1.ExecContext(ctx, `UPDATE trig_accts SET balance = 250 WHERE id = 2`); err != nil {
			t.Fatalf("tx1 UPDATE 2: %v", err)
		}

		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx2 BeginTx: %v", err)
		}
		defer func() { _ = tx2.Rollback() }()

		type retRow struct {
			id  int64
			tag string
			bal int64
		}
		type outcome struct {
			affected int64
			rows     []retRow
			err      error
		}
		done := make(chan outcome, 1)
		go func() {
			if withReturning {
				rs, qErr := tx2.QueryContext(ctx, `
					UPDATE trig_accts
					SET balance = trig_accts.balance + v.delta
					FROM (VALUES (1, 10, 'tag1'), (2, 20, 'tag2')) AS v(id, delta, tag)
					WHERE trig_accts.id = v.id AND trig_accts.status = 'open'
					RETURNING trig_accts.id, v.tag, trig_accts.balance`)
				if qErr != nil {
					done <- outcome{err: qErr}
					return
				}
				var got []retRow
				for rs.Next() {
					var r retRow
					if sErr := rs.Scan(&r.id, &r.tag, &r.bal); sErr != nil {
						_ = rs.Close()
						done <- outcome{err: sErr}
						return
					}
					got = append(got, r)
				}
				rErr := rs.Err()
				_ = rs.Close()
				done <- outcome{rows: got, err: rErr}
				return
			}
			res, uErr := tx2.ExecContext(ctx, `
				UPDATE trig_accts
				SET balance = trig_accts.balance + v.delta
				FROM (VALUES (1, 10, 'tag1'), (2, 20, 'tag2')) AS v(id, delta, tag)
				WHERE trig_accts.id = v.id AND trig_accts.status = 'open'`)
			if uErr != nil {
				done <- outcome{err: uErr}
				return
			}
			n, _ := res.RowsAffected()
			done <- outcome{affected: n}
		}()

		select {
		case o := <-done:
			t.Fatalf("tx2 did not block on tx1 row locks: %+v", o)
		case <-time.After(100 * time.Millisecond):
		}

		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 Commit: %v", err)
		}

		var got outcome
		select {
		case got = <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for tx2")
		}
		if got.err != nil {
			t.Fatalf("tx2 error: %v", got.err)
		}
		if withReturning {
			if len(got.rows) != 1 || got.rows[0].id != 2 || got.rows[0].tag != "tag2" || got.rows[0].bal != 270 {
				t.Fatalf("RETURNING rows = %+v, want [{id:2 tag:tag2 bal:270}]", got.rows)
			}
		} else if got.affected != 1 {
			t.Fatalf("RowsAffected = %d, want 1", got.affected)
		}

		// Row 1 lock must have been released after EvalPlanQual dropped it (if it still exists).
		if !concurrentDelete {
			tx3, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				t.Fatalf("tx3 BeginTx: %v", err)
			}
			defer func() { _ = tx3.Rollback() }()
			var id int64
			if err := tx3.QueryRowContext(ctx, `SELECT id FROM trig_accts WHERE id = 1 FOR UPDATE NOWAIT`).Scan(&id); err != nil {
				t.Fatalf("tx3 NOWAIT on row 1 failed (lock leaked!): %v", err)
			}
		}

		if err := tx2.Commit(); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}

		var bal2 int64
		if err := db.QueryRowContext(ctx, `SELECT balance FROM trig_accts WHERE id = 2`).Scan(&bal2); err != nil {
			t.Fatalf("SELECT row 2: %v", err)
		}
		if bal2 != 270 {
			t.Fatalf("row 2 final balance = %d, want 270 (250 + 20, not stale 200 + 20)", bal2)
		}
		if !concurrentDelete {
			var status1 string
			var bal1 int64
			if err := db.QueryRowContext(ctx, `SELECT status, balance FROM trig_accts WHERE id = 1`).Scan(&status1, &bal1); err != nil {
				t.Fatalf("SELECT row 1: %v", err)
			}
			if status1 != "closed" || bal1 != 999 {
				t.Fatalf("row 1 = (%q, %d), want ('closed', 999)", status1, bal1)
			}
		}
	}

	t.Run("exec_predicate_invalidated", func(t *testing.T) { runCase(t, false, false) })
	t.Run("returning_predicate_invalidated_and_from_cols_aligned", func(t *testing.T) { runCase(t, true, false) })
	t.Run("returning_concurrent_delete_and_from_cols_aligned", func(t *testing.T) { runCase(t, true, true) })
}

func TestUpdateAndDeleteReadCommittedEmptyTextPK(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, cleanup := openRCLockingTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE empty_pk (id TEXT PRIMARY KEY, v INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE empty_pk: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO empty_pk (id, v) VALUES ('a', 1)`); err != nil {
		t.Fatalf("INSERT empty_pk: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE empty_json WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE empty_json: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO empty_json (_id, v) VALUES ('a', 1)`); err != nil {
		t.Fatalf("INSERT empty_json: %v", err)
	}

	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	for _, tc := range []struct {
		name string
		sql  string
		ret  bool
	}{
		{name: "update_empty_pk", sql: `UPDATE empty_pk SET v = 9 WHERE id = ''`},
		{name: "update_returning_empty_pk", sql: `UPDATE empty_pk SET v = 9 WHERE id = '' RETURNING id`, ret: true},
		{name: "delete_empty_pk", sql: `DELETE FROM empty_pk WHERE id = ''`},
		{name: "delete_returning_empty_pk", sql: `DELETE FROM empty_pk WHERE id = '' RETURNING id`, ret: true},
		{name: "update_empty_id_json", sql: `UPDATE empty_json SET v = 9 WHERE _id = ''`},
		{name: "delete_empty_id_json", sql: `DELETE FROM empty_json WHERE _id = ''`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.ret {
				rows, err := tx.QueryContext(ctx, tc.sql)
				if err != nil {
					t.Fatalf("%s: unexpected error: %v", tc.name, err)
				}
				cnt := 0
				for rows.Next() {
					cnt++
				}
				rErr := rows.Err()
				_ = rows.Close()
				if rErr != nil || cnt != 0 {
					t.Fatalf("%s: rows=%d err=%v, want 0 rows, nil", tc.name, cnt, rErr)
				}
				return
			}
			res, err := tx.ExecContext(ctx, tc.sql)
			if err != nil {
				t.Fatalf("%s: unexpected error: %v", tc.name, err)
			}
			if n, _ := res.RowsAffected(); n != 0 {
				t.Fatalf("%s: RowsAffected=%d, want 0", tc.name, n)
			}
		})
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}

func TestUpdateReadCommittedContendedMoreThan8AndDuplicates(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	db, cleanup := openRCLockingTestDB(t)
	defer cleanup()

	const nRows = 12
	if _, err := db.ExecContext(ctx, `CREATE TABLE big_dup_accts (id INT PRIMARY KEY, balance INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	var ins []string
	for i := 1; i <= nRows; i++ {
		ins = append(ins, fmt.Sprintf("(%d, 10000)", i))
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO big_dup_accts (id, balance) VALUES `+strings.Join(ins, ", ")); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	const workers = 8
	const iters = 40
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(workerID + 900)))
			for it := 0; it < iters; it++ {
				order := rng.Perm(nRows)
				var vals []string
				for _, idx := range order {
					id := idx + 1
					delta := 1
					if id%2 == 0 {
						delta = -1
					}
					vals = append(vals, fmt.Sprintf("(%d, %d)", id, delta))
				}
				// Append duplicate candidate IDs with large decoy deltas (ignored by first-match).
				vals = append(vals, fmt.Sprintf("(%d, 99999)", order[0]+1), fmt.Sprintf("(%d, -99999)", order[1]+1))
				q := `UPDATE big_dup_accts SET balance = balance + v.delta FROM (VALUES ` + strings.Join(vals, ", ") + `) AS v(id, delta) WHERE big_dup_accts.id = v.id`
				tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					errCh <- fmt.Errorf("w=%d it=%d BeginTx: %w", workerID, it, err)
					return
				}
				res, err := tx.ExecContext(ctx, q)
				if err != nil {
					_ = tx.Rollback()
					errCh <- fmt.Errorf("w=%d it=%d UPDATE: %w", workerID, it, err)
					return
				}
				if n, _ := res.RowsAffected(); n != nRows {
					_ = tx.Rollback()
					errCh <- fmt.Errorf("w=%d it=%d RowsAffected=%d, want %d", workerID, it, n, nRows)
					return
				}
				if err := tx.Commit(); err != nil {
					errCh <- fmt.Errorf("w=%d it=%d Commit: %w", workerID, it, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("contended >8/dup error: %v", err)
	}

	delta := int64(workers * iters)
	for id := 1; id <= nRows; id++ {
		var bal int64
		if err := db.QueryRowContext(ctx, `SELECT balance FROM big_dup_accts WHERE id = $1`, id).Scan(&bal); err != nil {
			t.Fatalf("SELECT id=%d: %v", id, err)
		}
		want := int64(10000) + delta
		if id%2 == 0 {
			want = int64(10000) - delta
		}
		if bal != want {
			t.Fatalf("id=%d balance=%d, want %d", id, bal, want)
		}
	}
}

func TestUpdateAndDeleteReturningMissingKeyReleasesLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	drvConnector, err := (&treedbDriver{}).OpenConnector(t.TempDir())
	if err != nil {
		t.Fatalf("OpenConnector: %v", err)
	}
	conn := drvConnector.(*Connector)
	db := stdsql.OpenDB(conn)
	defer func() {
		_ = db.Close()
		_ = conn.Close()
	}()
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(16)

	if _, err := db.ExecContext(ctx, `CREATE TABLE miss_tbl (id INT PRIMARY KEY, v INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO miss_tbl (id, v) VALUES (1, 10)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	col, err := conn.mgr.OpenCollection("miss_tbl")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	missingID, ok := encodePKQueryValueForSeek(col.Meta().Options.RowSchema.Columns[0], mustIntValForTest(999))
	if !ok {
		t.Fatalf("failed to encode missing pk 999")
	}

	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()

	for _, tc := range []struct {
		name string
		sql  string
	}{
		{name: "update_returning_missing", sql: `UPDATE miss_tbl SET v = 99 WHERE id = 999 RETURNING id`},
		{name: "delete_returning_missing", sql: `DELETE FROM miss_tbl WHERE id = 999 RETURNING id`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := tx1.QueryContext(ctx, tc.sql)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			cnt := 0
			for rows.Next() {
				cnt++
			}
			rErr := rows.Err()
			_ = rows.Close()
			if rErr != nil || cnt != 0 {
				t.Fatalf("%s: cnt=%d err=%v, want 0, nil", tc.name, cnt, rErr)
			}

			// Prove tx1 holds NO lock on missing key 999 via NOWAIT LockKey from a separate tx.
			probe, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
			if err != nil {
				t.Fatalf("BeginTransaction probe: %v", err)
			}
			defer func() { _ = probe.Abort() }()
			acquired, _, _, _, lErr := probe.LockKeyForReadCommittedRefresh(ctx, "miss_tbl", missingID, collections.RowLockModeUpdate, true, false)
			if lErr != nil || !acquired {
				t.Fatalf("%s: probe LockKey(NOWAIT) on missing key 999 got acquired=%v err=%v (tx1 leaked lock!)", tc.name, acquired, lErr)
			}
		})
	}
}

func TestUpdateFromPartitionBoundsReadCommittedNoTriggers(t *testing.T) {
	runCase := func(t *testing.T, returning bool, multiChild bool, outOfRange bool) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE part_rc (id INT, part_key INT, val INT) PARTITION BY RANGE (part_key)`); err != nil {
			t.Fatalf("CREATE TABLE part_rc: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE TABLE part_rc_0 PARTITION OF part_rc FOR VALUES FROM (0) TO (100)`); err != nil {
			t.Fatalf("CREATE TABLE part_rc_0: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE TABLE part_rc_1 PARTITION OF part_rc FOR VALUES FROM (100) TO (200)`); err != nil {
			t.Fatalf("CREATE TABLE part_rc_1: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO part_rc (id, part_key, val) VALUES (1, 90, 10), (2, 150, 20)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		initKey := int64(90)
		tx1NewKey := int64(95)
		delta := int64(8) // preflight: 90+8=98 (valid in p0); locked: 95+8=103 (moves to p1)
		wantErrSubstr := "moving row across partitions"
		if outOfRange {
			initKey = 150
			tx1NewKey = 195
			delta = 10 // preflight: 150+10=160 (valid in p1); locked: 195+10=205 (no partition)
			wantErrSubstr = "no partition of relation"
		}
		lockID := int64(1)
		if outOfRange {
			lockID = 2
		}

		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 BeginTx: %v", err)
		}
		defer func() { _ = tx1.Rollback() }()
		if _, err := tx1.ExecContext(ctx, fmt.Sprintf(`UPDATE part_rc SET part_key = %d WHERE id = %d`, tx1NewKey, lockID)); err != nil {
			t.Fatalf("tx1 UPDATE: %v", err)
		}

		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx2 BeginTx: %v", err)
		}
		defer func() { _ = tx2.Rollback() }()

		values := fmt.Sprintf(`(%d, %d)`, lockID, delta)
		if multiChild {
			values = fmt.Sprintf(`(%d, %d), (2, 1)`, lockID, delta)
		}
		query := fmt.Sprintf(`UPDATE part_rc SET part_key = part_rc.part_key + v.delta FROM (VALUES %s) AS v(id, delta) WHERE part_rc.id = v.id`, values)
		if returning {
			query += ` RETURNING id, part_key`
		}

		done := make(chan error, 1)
		go func() {
			if returning {
				rows, qErr := tx2.QueryContext(ctx, query)
				if qErr != nil {
					done <- qErr
					return
				}
				for rows.Next() {
				}
				rErr := rows.Err()
				_ = rows.Close()
				done <- rErr
				return
			}
			_, eErr := tx2.ExecContext(ctx, query)
			done <- eErr
		}()

		select {
		case err := <-done:
			t.Fatalf("tx2 UPDATE did not block on tx1 lock (initKey=%d): err=%v", initKey, err)
		case <-time.After(100 * time.Millisecond):
		}

		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 Commit: %v", err)
		}

		var gotErr error
		select {
		case gotErr = <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for tx2 UPDATE")
		}
		if gotErr == nil {
			t.Fatalf("tx2 UPDATE succeeded, want error containing %q", wantErrSubstr)
		}
		if !outOfRange && !errors.Is(gotErr, ErrUnsupportedSQL) {
			t.Fatalf("tx2 UPDATE error = %v, want ErrUnsupportedSQL", gotErr)
		}
		if !strings.Contains(gotErr.Error(), wantErrSubstr) {
			t.Fatalf("tx2 UPDATE error = %v, want substring %q", gotErr, wantErrSubstr)
		}
		if err := tx2.Commit(); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}

		// Verify zero out-of-bounds row was written and sibling child rolled back.
		var gotKey1, gotKey2 int64
		if err := db.QueryRowContext(ctx, `SELECT part_key FROM part_rc_0 WHERE id = 1`).Scan(&gotKey1); err != nil {
			t.Fatalf("SELECT part_rc_0 id=1: %v", err)
		}
		if err := db.QueryRowContext(ctx, `SELECT part_key FROM part_rc_1 WHERE id = 2`).Scan(&gotKey2); err != nil {
			t.Fatalf("SELECT part_rc_1 id=2: %v", err)
		}
		if outOfRange {
			if gotKey1 != 90 || gotKey2 != 195 {
				t.Fatalf("post-error keys = (p0:%d, p1:%d), want (90, 195)", gotKey1, gotKey2)
			}
		} else {
			if gotKey1 != 95 || gotKey2 != 150 {
				t.Fatalf("post-error keys = (p0:%d, p1:%d), want (95, 150)", gotKey1, gotKey2)
			}
		}
	}

	t.Run("exec_cross_partition", func(t *testing.T) { runCase(t, false, false, false) })
	t.Run("returning_cross_partition", func(t *testing.T) { runCase(t, true, false, false) })
	t.Run("exec_multi_child_rollback", func(t *testing.T) { runCase(t, false, true, false) })
	t.Run("returning_multi_child_rollback", func(t *testing.T) { runCase(t, true, true, false) })
	t.Run("exec_no_partition_found", func(t *testing.T) { runCase(t, false, false, true) })
}

func TestMultiDMLPKJoinResidualPredicateReadCommitted(t *testing.T) {
	runCase := func(t *testing.T, isDelete bool, returning bool) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE pk_res_tbl (id INT PRIMARY KEY, status TEXT, v INT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO pk_res_tbl (id, status, v) VALUES (1, 'open', 10), (2, 'closed', 20)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 BeginTx: %v", err)
		}
		defer func() { _ = tx1.Rollback() }()
		if _, err := tx1.ExecContext(ctx, `UPDATE pk_res_tbl SET v = 11 WHERE id = 1`); err != nil {
			t.Fatalf("tx1 UPDATE row 1: %v", err)
		}

		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx2 BeginTx: %v", err)
		}
		defer func() { _ = tx2.Rollback() }()

		var query string
		if isDelete {
			query = `DELETE FROM pk_res_tbl USING (VALUES (1), (2)) AS f(id) WHERE pk_res_tbl.id = f.id AND pk_res_tbl.status = 'open'`
			if returning {
				query += ` RETURNING pk_res_tbl.id`
			}
		} else if returning {
			query = `UPDATE pk_res_tbl SET v = v + f.d FROM (VALUES (1, 100), (2, 200)) AS f(id, d) WHERE pk_res_tbl.id = f.id AND pk_res_tbl.status = 'open' RETURNING pk_res_tbl.id, pk_res_tbl.v`
		} else {
			// Non-delta relative expression ensures the pessimistic PK-join
			// residual-predicate locking path is exercised (pure v + f.d without
			// RETURNING now uses RC delta rebasing per #2046).
			query = `UPDATE pk_res_tbl SET v = v * 2 + f.d FROM (VALUES (1, 100), (2, 200)) AS f(id, d) WHERE pk_res_tbl.id = f.id AND pk_res_tbl.status = 'open'`
		}

		beforeHits := multiDMLPointFastPathHits.Load()
		type dmlRes struct {
			affected int64
			ids      []int64
			err      error
		}
		done := make(chan dmlRes, 1)
		go func() {
			if returning {
				rows, qErr := tx2.QueryContext(ctx, query)
				if qErr != nil {
					done <- dmlRes{err: qErr}
					return
				}
				var ids []int64
				for rows.Next() {
					var id, v int64
					if isDelete {
						if sErr := rows.Scan(&id); sErr != nil {
							_ = rows.Close()
							done <- dmlRes{err: sErr}
							return
						}
					} else {
						if sErr := rows.Scan(&id, &v); sErr != nil {
							_ = rows.Close()
							done <- dmlRes{err: sErr}
							return
						}
					}
					ids = append(ids, id)
				}
				rErr := rows.Err()
				_ = rows.Close()
				done <- dmlRes{affected: int64(len(ids)), ids: ids, err: rErr}
				return
			}
			res, eErr := tx2.ExecContext(ctx, query)
			if eErr != nil {
				done <- dmlRes{err: eErr}
				return
			}
			n, _ := res.RowsAffected()
			done <- dmlRes{affected: n}
		}()

		select {
		case r := <-done:
			t.Fatalf("tx2 DML did not block on tx1 lock: %+v", r)
		case <-time.After(100 * time.Millisecond):
		}

		// Flip row 2 to match the residual predicate before tx1 commits.
		// If tx2 had eagerly locked candidate PK 2 before checking the residual
		// predicate, this statement would block or deadlock.
		if _, err := tx1.ExecContext(ctx, `UPDATE pk_res_tbl SET status = 'open' WHERE id = 2`); err != nil {
			t.Fatalf("tx1 UPDATE row 2: %v", err)
		}
		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 Commit: %v", err)
		}

		var got dmlRes
		select {
		case got = <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for tx2 DML")
		}
		if got.err != nil {
			t.Fatalf("tx2 DML error: %v", got.err)
		}
		if multiDMLPointFastPathHits.Load()-beforeHits < 1 {
			t.Fatalf("expected PK point fast path to execute")
		}
		if got.affected != 1 {
			t.Fatalf("tx2 affected = %d (ids=%v), want 1 (row 1 only)", got.affected, got.ids)
		}
		if returning && (len(got.ids) != 1 || got.ids[0] != 1) {
			t.Fatalf("tx2 RETURNING ids = %v, want [1]", got.ids)
		}

		// While tx2 is still open, verify row 2 is NOT locked by tx2.
		tx3, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx3 BeginTx: %v", err)
		}
		defer func() { _ = tx3.Rollback() }()
		var probeID int64
		if err := tx3.QueryRowContext(ctx, `SELECT id FROM pk_res_tbl WHERE id = 2 FOR UPDATE NOWAIT`).Scan(&probeID); err != nil {
			t.Fatalf("tx3 NOWAIT on row 2 failed (tx2 locked non-qualifying row!): %v", err)
		}
		_ = tx3.Rollback()

		if err := tx2.Commit(); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}

		// Row 2 must be untouched by tx2 (still v=20, status='open').
		var status2 string
		var v2 int64
		if err := db.QueryRowContext(ctx, `SELECT status, v FROM pk_res_tbl WHERE id = 2`).Scan(&status2, &v2); err != nil {
			t.Fatalf("SELECT row 2: %v", err)
		}
		if status2 != "open" || v2 != 20 {
			t.Fatalf("row 2 = (%q, %d), want (\"open\", 20)", status2, v2)
		}
		// Row 1 must reflect tx1's committed update plus tx2's DML.
		var v1 int64
		err1 := db.QueryRowContext(ctx, `SELECT v FROM pk_res_tbl WHERE id = 1`).Scan(&v1)
		if isDelete {
			if !errors.Is(err1, stdsql.ErrNoRows) {
				t.Fatalf("row 1 after DELETE: v=%d err=%v, want ErrNoRows", v1, err1)
			}
		} else {
			wantV1 := int64(111)
			if !returning {
				wantV1 = 122
			}
			if err1 != nil || v1 != wantV1 {
				t.Fatalf("row 1 after UPDATE: v=%d err=%v, want %d, nil", v1, err1, wantV1)
			}
		}
	}

	t.Run("update_from_exec", func(t *testing.T) { runCase(t, false, false) })
	t.Run("update_from_returning", func(t *testing.T) { runCase(t, false, true) })
	t.Run("delete_using_exec", func(t *testing.T) { runCase(t, true, false) })
	t.Run("delete_using_returning", func(t *testing.T) { runCase(t, true, true) })

	t.Run("all_fail_residual_no_locks", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE pk_res_none (id INT PRIMARY KEY, status TEXT, v INT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO pk_res_none (id, status, v) VALUES (1, 'closed', 10), (2, 'closed', 20)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}
		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 BeginTx: %v", err)
		}
		defer func() { _ = tx1.Rollback() }()

		before := multiDMLPointFastPathHits.Load()
		res, err := tx1.ExecContext(ctx, `UPDATE pk_res_none SET v = v + f.d FROM (VALUES (1, 100), (2, 200)) AS f(id, d) WHERE pk_res_none.id = f.id AND pk_res_none.status = 'open'`)
		if err != nil {
			t.Fatalf("UPDATE: %v", err)
		}
		if delta := multiDMLPointFastPathHits.Load() - before; delta != 1 {
			t.Fatalf("fast path delta = %d, want 1", delta)
		}
		if n, _ := res.RowsAffected(); n != 0 {
			t.Fatalf("RowsAffected = %d, want 0", n)
		}
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx2 BeginTx: %v", err)
		}
		defer func() { _ = tx2.Rollback() }()
		for _, id := range []int{1, 2} {
			var got int
			if err := tx2.QueryRowContext(ctx, fmt.Sprintf(`SELECT id FROM pk_res_none WHERE id = %d FOR UPDATE NOWAIT`, id)).Scan(&got); err != nil {
				t.Fatalf("tx2 NOWAIT on id=%d failed (tx1 locked non-qualifying row!): %v", id, err)
			}
		}
	})
}
