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
