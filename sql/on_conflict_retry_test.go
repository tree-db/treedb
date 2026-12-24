package sql_test

import (
	"context"
	"testing"
	"time"

	"treedb.dev/collections"
	tdbsql "treedb.dev/sql"
)

func TestOnConflictAutocommitRetryPinsClockAndDefaults(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()

	db := tdbsql.OpenDB(mgr)
	defer db.Close()

	var sv int64
	if err := db.QueryRowContext(ctx, `SELECT setval('oc_ins_seq', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval oc_ins_seq: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT setval('oc_upd_seq', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval oc_upd_seq: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE oc_retry (
			id INT PRIMARY KEY,
			note TEXT NOT NULL,
			ins_n INT NOT NULL DEFAULT nextval('oc_ins_seq'),
			upd_n INT NOT NULL DEFAULT nextval('oc_upd_seq'),
			ts TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
		)
	`); err != nil {
		t.Fatalf("CREATE TABLE oc_retry: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO oc_retry (id, note, ins_n, upd_n, ts) VALUES (1, 'init', 0, 0, '2026-01-01 00:00:00')`); err != nil {
		t.Fatalf("seed row: %v", err)
	}

	var (
		attempts     int
		attempt0Time time.Time
		attempt1Time time.Time
	)
	hookCtx := tdbsql.WithOnConflictBeforeCommitHookForTest(ctx, func(attempt int, tx *collections.Transaction) error {
		attempts++
		if attempt == 0 {
			attempt0Time = time.Now()
			// Sleep so a re-captured statement clock on retry would visibly differ.
			time.Sleep(15 * time.Millisecond)
			// Commit a competing write on row 1 so tx.Commit returns ErrTxnConflict
			// and forces execInsertOnConflictAutocommitCore to retry attempt 1.
			_, err := db.ExecContext(ctx, `UPDATE oc_retry SET note = 'concurrent' WHERE id = 1`)
			return err
		}
		attempt1Time = time.Now()
		return nil
	})

	if _, err := db.ExecContext(hookCtx, `
		INSERT INTO oc_retry (id, note, ins_n, upd_n, ts)
		VALUES (1, 'from_conflict', DEFAULT, DEFAULT, DEFAULT)
		ON CONFLICT (id) DO UPDATE SET
			upd_n = DEFAULT,
			ts = DEFAULT
	`); err != nil {
		t.Fatalf("INSERT ON CONFLICT: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want 2 (attempt 0 must conflict and retry)", attempts)
	}

	var (
		note   string
		updN   int64
		tsText string
	)
	if err := db.QueryRowContext(ctx, `SELECT note, upd_n, ts FROM oc_retry WHERE id = 1`).Scan(&note, &updN, &tsText); err != nil {
		t.Fatalf("SELECT committed row: %v", err)
	}
	if note != "concurrent" {
		t.Fatalf("note = %q, want \"concurrent\"", note)
	}
	// Attempt 0 evaluates INSERT defaults (ins_n -> oc_ins_seq=1, upd_n -> oc_upd_seq=1)
	// and then evaluates DO UPDATE defaults for the conflicting row (upd_n -> oc_upd_seq=2).
	// On internal ErrTxnConflict retry (attempt 1), neither side re-evaluates defaults.
	if updN != 2 {
		t.Fatalf("upd_n = %d, want 2 (INSERT took 1, DO UPDATE took 2; retry must not advance)", updN)
	}

	var insNext, updNext int64
	if err := db.QueryRowContext(ctx, `SELECT nextval('oc_ins_seq')`).Scan(&insNext); err != nil {
		t.Fatalf("nextval oc_ins_seq: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT nextval('oc_upd_seq')`).Scan(&updNext); err != nil {
		t.Fatalf("nextval oc_upd_seq: %v", err)
	}
	if insNext != 2 {
		t.Fatalf("oc_ins_seq nextval = %d, want 2 (INSERT DEFAULT nextval must advance only once across retries)", insNext)
	}
	if updNext != 3 {
		t.Fatalf("oc_upd_seq nextval = %d, want 3 (INSERT + DO UPDATE DEFAULT nextval must not advance again on retry)", updNext)
	}

	gotTS, err := time.Parse("2006-01-02 15:04:05.999999", tsText)
	if err != nil {
		t.Fatalf("parse ts %q: %v", tsText, err)
	}
	if gotTS.After(attempt0Time.UTC().Add(time.Millisecond)) {
		t.Fatalf("statement clock drifted into retry: got ts=%v, attempt0Time=%v, attempt1Time=%v", gotTS, attempt0Time.UTC(), attempt1Time.UTC())
	}
}

func TestOnConflictAutocommitRetry_OutlastsContendingBurst(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()

	db := tdbsql.OpenDB(mgr)
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE oc_burst (id INT PRIMARY KEY, v BIGINT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE oc_burst: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO oc_burst (id, v) VALUES (1, 0)`); err != nil {
		t.Fatalf("seed row: %v", err)
	}

	// Simulate a 220ms burst of contending commits on row 1 driven by a virtual
	// clock advanced only by retry waits (longer than the old 140ms unjittered
	// wrapping backoff window across 64 retries, well within the jittered
	// exponential backoff window).
	const burstDuration = 220 * time.Millisecond
	var (
		virtualElapsed time.Duration
		attempts       int
		forcedRetries  int
	)
	sleepCtx := tdbsql.WithOnConflictSleepHookForTest(ctx, func(_ context.Context, d time.Duration) error {
		virtualElapsed += d
		return nil
	})
	hookCtx := tdbsql.WithOnConflictBeforeCommitHookForTest(sleepCtx, func(attempt int, tx *collections.Transaction) error {
		attempts++
		if virtualElapsed < burstDuration {
			forcedRetries++
			_, err := db.ExecContext(ctx, `UPDATE oc_burst SET v = v + 1 WHERE id = 1`)
			return err
		}
		return nil
	})

	if _, err := db.ExecContext(hookCtx, `
		INSERT INTO oc_burst (id, v) VALUES (1, 1)
		ON CONFLICT (id) DO UPDATE SET v = oc_burst.v + EXCLUDED.v
	`); err != nil {
		t.Fatalf("INSERT ON CONFLICT exhausted retries after %d attempts (virtual=%v): %v", attempts, virtualElapsed, err)
	}
	if forcedRetries == 0 || attempts <= 1 {
		t.Fatalf("expected contending burst to force retries, got forcedRetries=%d attempts=%d virtualElapsed=%v", forcedRetries, attempts, virtualElapsed)
	}

	var gotV int64
	if err := db.QueryRowContext(ctx, `SELECT v FROM oc_burst WHERE id = 1`).Scan(&gotV); err != nil {
		t.Fatalf("SELECT v: %v", err)
	}
	if gotV != int64(attempts) {
		t.Fatalf("v = %d, want %d (attempts=%d; lost update!)", gotV, attempts, attempts)
	}
}

func TestOnConflictAutocommitRetry_RetriesInnerErrTxnConflict(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()

	db := tdbsql.OpenDB(mgr)
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE oc_inner (id INT PRIMARY KEY, v BIGINT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE oc_inner: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO oc_inner (id, v) VALUES (1, 10)`); err != nil {
		t.Fatalf("seed row: %v", err)
	}

	var execCalls, beforeCommitCalls int
	afterCtx := tdbsql.WithOnConflictAfterExecHookForTest(ctx, func(_ *collections.Transaction) error {
		execCalls++
		if execCalls == 1 {
			return collections.ErrTxnConflict
		}
		return nil
	})
	hookCtx := tdbsql.WithOnConflictBeforeCommitHookForTest(afterCtx, func(_ int, _ *collections.Transaction) error {
		beforeCommitCalls++
		return nil
	})

	if _, err := db.ExecContext(hookCtx, `
		INSERT INTO oc_inner (id, v) VALUES (1, 5)
		ON CONFLICT (id) DO UPDATE SET v = oc_inner.v + EXCLUDED.v
	`); err != nil {
		t.Fatalf("INSERT ON CONFLICT failed to retry inner ErrTxnConflict: %v", err)
	}
	if execCalls != 2 || beforeCommitCalls != 1 {
		t.Fatalf("execCalls=%d beforeCommitCalls=%d, want 2 and 1", execCalls, beforeCommitCalls)
	}

	var gotV int64
	if err := db.QueryRowContext(ctx, `SELECT v FROM oc_inner WHERE id = 1`).Scan(&gotV); err != nil {
		t.Fatalf("SELECT v: %v", err)
	}
	if gotV != 15 {
		t.Fatalf("v = %d, want 15 (aborted first attempt leaked or committed twice)", gotV)
	}
}

func TestOnConflictRetryBackoff_ExponentialAndJittered(t *testing.T) {
	const (
		base = 250 * time.Microsecond
		capD = 25 * time.Millisecond
	)
	for _, attempt := range []int{-1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 20, 63} {
		eff := attempt
		if eff < 0 {
			eff = 0
		}
		limit := base
		for i := 0; i < eff && limit < capD; i++ {
			limit *= 2
		}
		if limit > capD {
			limit = capD
		}
		half := limit / 2
		for s := 0; s < 32; s++ {
			d := tdbsql.OnConflictRetryBackoffForTest(attempt)
			if d < half || d > limit {
				t.Fatalf("attempt=%d backoff=%v outside [%v, %v]", attempt, d, half, limit)
			}
		}
	}

	// Verify jitter produces distinct values across repeated samples at the same attempt.
	seen := make(map[time.Duration]struct{}, 32)
	for i := 0; i < 64; i++ {
		seen[tdbsql.OnConflictRetryBackoffForTest(7)] = struct{}{}
	}
	if len(seen) < 4 {
		t.Fatalf("expected jittered backoff values at attempt=7, got only %d distinct value(s)", len(seen))
	}
}
