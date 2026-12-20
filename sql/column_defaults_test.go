package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	tdbsql "treedb.dev/sql"
)

func colDefOpenDB(t *testing.T, dir string) *stdsql.DB {
	t.Helper()
	db, err := stdsql.Open("treedb", dir)
	if err != nil {
		t.Fatalf("open treedb %q: %v", dir, err)
	}
	return db
}

func colDefAssertSQLState(t *testing.T, err error, wantCode string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error with SQLSTATE %s, got nil", wantCode)
	}
	var stateErr *tdbsql.SQLStateError
	if !errors.As(err, &stateErr) {
		t.Fatalf("expected *SQLStateError(%s), got %T: %v", wantCode, err, err)
	}
	if stateErr.Code != wantCode {
		t.Fatalf("SQLSTATE = %q, want %q (err: %v)", stateErr.Code, wantCode, err)
	}
}

func TestColumnDefaultsLuxoNotesAndExplicitDefault(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	const notesDDL = `CREATE TABLE "notes" (
		"id" SERIAL PRIMARY KEY,
		"body" TEXT NOT NULL DEFAULT '',
		"created_at" TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		"done" BOOLEAN NOT NULL DEFAULT FALSE,
		"pinned" BOOLEAN NOT NULL DEFAULT FALSE,
		"tag" TEXT NOT NULL DEFAULT 'general',
		"title" TEXT NOT NULL,
		"updated_at" TIMESTAMPTZ NOT NULL DEFAULT NOW()
	);`
	if _, err := db.ExecContext(ctx, notesDDL); err != nil {
		t.Fatalf("CREATE TABLE notes: %v", err)
	}

	before := time.Now().UTC().Add(-time.Second)
	if _, err := db.ExecContext(ctx, `INSERT INTO "notes" ("title") VALUES ('first')`); err != nil {
		t.Fatalf("INSERT omitted defaults: %v", err)
	}
	after := time.Now().UTC().Add(time.Second)

	var (
		id        int64
		body      string
		createdAt string
		done      bool
		pinned    bool
		tag       string
		title     string
		updatedAt string
	)
	if err := db.QueryRowContext(ctx, `SELECT "id", "body", "created_at", "done", "pinned", "tag", "title", "updated_at" FROM "notes" WHERE "title" = 'first'`).
		Scan(&id, &body, &createdAt, &done, &pinned, &tag, &title, &updatedAt); err != nil {
		t.Fatalf("SELECT first note: %v", err)
	}
	if id != 1 || body != "" || done || pinned || tag != "general" || title != "first" {
		t.Fatalf("unexpected row values: id=%d body=%q done=%v pinned=%v tag=%q title=%q", id, body, done, pinned, tag, title)
	}
	if createdAt != updatedAt {
		t.Fatalf("expected created_at == updated_at for single statement, got %q vs %q", createdAt, updatedAt)
	}
	ts, err := time.Parse("2006-01-02 15:04:05.999999-07", createdAt)
	if err != nil {
		ts, err = time.Parse("2006-01-02 15:04:05-07", createdAt)
	}
	if err != nil {
		t.Fatalf("TIMESTAMPTZ DEFAULT NOW() produced invalid timestamp %q: %v", createdAt, err)
	}
	if ts.Before(before) || ts.After(after) {
		t.Fatalf("timestamp %s outside [%s, %s]", ts, before, after)
	}

	// Explicit DEFAULT keyword in VALUES list.
	if _, err := db.ExecContext(ctx, `INSERT INTO "notes" ("id", "body", "created_at", "done", "pinned", "tag", "title", "updated_at") VALUES (DEFAULT, DEFAULT, DEFAULT, DEFAULT, DEFAULT, DEFAULT, 'second', DEFAULT)`); err != nil {
		t.Fatalf("INSERT explicit DEFAULT: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT "id", "body", "done", "pinned", "tag" FROM "notes" WHERE "title" = 'second'`).
		Scan(&id, &body, &done, &pinned, &tag); err != nil {
		t.Fatalf("SELECT second note: %v", err)
	}
	if id != 2 || body != "" || done || pinned || tag != "general" {
		t.Fatalf("unexpected explicit DEFAULT row: id=%d body=%q done=%v pinned=%v tag=%q", id, body, done, pinned, tag)
	}
}

func TestColumnDefaultsTypesExpressionsAndTemporalSemantics(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	const ddl = `CREATE TABLE events (
		id INT PRIMARY KEY,
		flag_true BOOLEAN NOT NULL DEFAULT TRUE,
		flag_false BOOLEAN NOT NULL DEFAULT FALSE,
		score INT NOT NULL DEFAULT 42,
		neg INT NOT NULL DEFAULT -7,
		ratio DOUBLE PRECISION NOT NULL DEFAULT 3.5,
		calc INT NOT NULL DEFAULT 10 + 5,
		ts_plain TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
		ts_prec TIMESTAMP(6) NOT NULL DEFAULT NOW(),
		ts_tz TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		ts_tz_prec TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
		ev_date DATE NOT NULL DEFAULT CURRENT_DATE,
		note TEXT NOT NULL DEFAULT 'hi'
	);`
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE events: %v", err)
	}

	zoneCtx := tdbsql.WithSessionParamLookup(ctx, func(key string) (string, bool) {
		return "America/New_York", key == "timezone"
	})
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	txBefore := time.Now().UTC()
	if _, err := conn.ExecContext(ctx, "BEGIN"); err != nil {
		t.Fatal(err)
	}
	txAfter := time.Now().UTC()
	time.Sleep(25 * time.Millisecond)

	if _, err := conn.ExecContext(zoneCtx, `INSERT INTO events (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT event 1: %v", err)
	}
	if _, err := conn.ExecContext(zoneCtx, `INSERT INTO events (id) VALUES (2)`); err != nil {
		t.Fatalf("INSERT event 2: %v", err)
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		t.Fatal(err)
	}

	var (
		flagTrue, flagFalse    bool
		score, neg, calc       int64
		ratio                  float64
		tsPlain, tsPrec        string
		tsTZ, tsTZPrec, evDate string
		note                   string
		tsPlain2, tsTZ2        string
	)
	if err := conn.QueryRowContext(ctx, `SELECT flag_true, flag_false, score, neg, ratio, calc, ts_plain, ts_prec, ts_tz, ts_tz_prec, ev_date, note FROM events WHERE id = 1`).
		Scan(&flagTrue, &flagFalse, &score, &neg, &ratio, &calc, &tsPlain, &tsPrec, &tsTZ, &tsTZPrec, &evDate, &note); err != nil {
		t.Fatalf("SELECT event 1: %v", err)
	}
	if !flagTrue || flagFalse || score != 42 || neg != -7 || ratio != 3.5 || calc != 15 || note != "hi" {
		t.Fatalf("unexpected scalar defaults: flagTrue=%v flagFalse=%v score=%d neg=%d ratio=%v calc=%d note=%q", flagTrue, flagFalse, score, neg, ratio, calc, note)
	}

	// TIMESTAMP and TIMESTAMP(6) must NOT carry timezone offsets.
	tzSuffixRe := regexp.MustCompile(`[+-]\d{2}(:\d{2})?$`)
	if tzSuffixRe.MatchString(tsPlain) {
		t.Fatalf("TIMESTAMP default unexpectedly included timezone offset: %q", tsPlain)
	}
	if tzSuffixRe.MatchString(tsPrec) {
		t.Fatalf("TIMESTAMP(6) default unexpectedly included timezone offset: %q", tsPrec)
	}
	// TIMESTAMPTZ and TIMESTAMPTZ(6) MUST carry timezone offsets.
	if !tzSuffixRe.MatchString(tsTZ) {
		t.Fatalf("TIMESTAMPTZ default missing timezone offset: %q", tsTZ)
	}
	if !tzSuffixRe.MatchString(tsTZPrec) {
		t.Fatalf("TIMESTAMPTZ(6) default missing timezone offset: %q", tsTZPrec)
	}

	nyLoc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	verifyCurrentTimestampWindow(t, tsPlain, txBefore.In(nyLoc), txAfter.In(nyLoc))
	verifyCurrentTimestampWindow(t, tsPrec, txBefore.In(nyLoc), txAfter.In(nyLoc))
	if wantDate := txBefore.In(nyLoc).Format("2006-01-02"); evDate != wantDate && evDate != txAfter.In(nyLoc).Format("2006-01-02") {
		t.Fatalf("CURRENT_DATE default = %q, want %q", evDate, wantDate)
	}

	// Transaction timestamp stability across statements in the same tx.
	if err := conn.QueryRowContext(ctx, `SELECT ts_plain, ts_tz FROM events WHERE id = 2`).Scan(&tsPlain2, &tsTZ2); err != nil {
		t.Fatalf("SELECT event 2: %v", err)
	}
	if tsPlain2 != tsPlain || tsTZ2 != tsTZ {
		t.Fatalf("expected tx-stable defaults: (%q,%q) vs (%q,%q)", tsPlain, tsTZ, tsPlain2, tsTZ2)
	}
}

func TestColumnDefaultsRejectionsAndNonRowEngines(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	stateCases := []struct {
		name string
		ddl  string
		code string
	}{
		{"default_after_constraint", `CREATE TABLE t1 (a INT CONSTRAINT c1 DEFAULT 1)`, "42601"},
		{"duplicate_default", `CREATE TABLE t2 (a INT DEFAULT 1 DEFAULT 2)`, "42601"},
		{"default_with_serial", `CREATE TABLE t3 (a SERIAL DEFAULT 1)`, "42601"},
		{"default_with_generated", `CREATE TABLE t4 (a INT, b INT DEFAULT 1 GENERATED ALWAYS AS (a + 1) STORED)`, "42601"},
		{"generated_with_default", `CREATE TABLE t5 (a INT, b INT GENERATED ALWAYS AS (a + 1) STORED DEFAULT 1)`, "42601"},
		{"default_param", `CREATE TABLE t6 (a INT DEFAULT $1)`, "42601"},
	}
	for _, tc := range stateCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := db.ExecContext(ctx, tc.ddl)
			colDefAssertSQLState(t, err, tc.code)
		})
	}

	errCases := []struct {
		name       string
		ddl        string
		wantSubstr string
	}{
		{"default_ident", `CREATE TABLE e1 (a INT DEFAULT foo)`, "DEFAULT"},
		{"default_subquery", `CREATE TABLE e2 (a INT DEFAULT (SELECT 1))`, "DEFAULT"},
		{"default_aggregate", `CREATE TABLE e3 (a INT DEFAULT COUNT(*))`, "DEFAULT"},
		{"int_default_now", `CREATE TABLE e4 (a INT DEFAULT NOW())`, "DEFAULT"},
		{"bigint_default_current_timestamp", `CREATE TABLE e5 (a BIGINT DEFAULT CURRENT_TIMESTAMP)`, "DEFAULT"},
		{"int_default_current_date", `CREATE TABLE e6 (a INT DEFAULT CURRENT_DATE)`, "DEFAULT"},
		{"engine_document", `CREATE TABLE e7 (a TEXT DEFAULT 'x') ENGINE = document`, "row schema"},
		{"engine_column", `CREATE TABLE e8 (a INT DEFAULT 1) ENGINE = column`, "row schema"},
		{"engine_vector", `CREATE TABLE e9 (a VECTOR(2), b TEXT DEFAULT 'x') ENGINE = vector`, "row schema"},
		{"engine_hybrid_non_row", `CREATE TABLE e10 (a TEXT DEFAULT 'x') ENGINE = hybrid WITH (document_format = 'json')`, "row schema"},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := db.ExecContext(ctx, tc.ddl)
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.ddl)
			}
			if strings.Contains(err.Error(), "invalid CHECK expression") {
				t.Fatalf("error leaked CHECK label: %v", err)
			}
			if !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Fatalf("error %q missing substring %q", err.Error(), tc.wantSubstr)
			}
		})
	}
}

func TestColumnDefaultsPersistAcrossReopen(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	db1 := colDefOpenDB(t, dir)
	if _, err := db1.ExecContext(ctx, `CREATE TABLE prefs (id INT PRIMARY KEY, theme TEXT NOT NULL DEFAULT 'light', active BOOLEAN NOT NULL DEFAULT TRUE)`); err != nil {
		db1.Close()
		t.Fatalf("CREATE TABLE prefs: %v", err)
	}
	if _, err := db1.ExecContext(ctx, `INSERT INTO prefs (id) VALUES (1)`); err != nil {
		db1.Close()
		t.Fatalf("INSERT prefs 1: %v", err)
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("close db1: %v", err)
	}

	db2 := colDefOpenDB(t, dir)
	defer db2.Close()
	if _, err := db2.ExecContext(ctx, `INSERT INTO prefs (id) VALUES (2)`); err != nil {
		t.Fatalf("INSERT prefs 2 after reopen: %v", err)
	}
	var theme string
	var active bool
	if err := db2.QueryRowContext(ctx, `SELECT theme, active FROM prefs WHERE id = 2`).Scan(&theme, &active); err != nil {
		t.Fatalf("SELECT prefs 2 after reopen: %v", err)
	}
	if theme != "light" || !active {
		t.Fatalf("after reopen got theme=%q active=%v, want 'light', true", theme, active)
	}
}

func TestColumnDefaultsDomainAndEnumValidation(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TYPE note_tag AS ENUM ('general', 'work')`); err != nil {
		t.Fatalf("CREATE TYPE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE enum_ok (id INT PRIMARY KEY, tag note_tag NOT NULL DEFAULT 'general')`); err != nil {
		t.Fatalf("CREATE TABLE enum_ok: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO enum_ok (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT enum_ok: %v", err)
	}
	var got string
	if err := db.QueryRowContext(ctx, `SELECT tag FROM enum_ok WHERE id = 1`).Scan(&got); err != nil {
		t.Fatalf("SELECT enum_ok: %v", err)
	}
	if got != "general" {
		t.Fatalf("enum default = %q, want 'general'", got)
	}

	if _, err := db.ExecContext(ctx, `CREATE TABLE enum_bad (id INT PRIMARY KEY, tag note_tag NOT NULL DEFAULT 'invalid')`); err != nil {
		t.Fatalf("CREATE TABLE enum_bad: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO enum_bad (id) VALUES (1)`); err == nil {
		t.Fatal("expected enum validation error on INSERT with invalid DEFAULT, got nil")
	}

	if _, err := db.ExecContext(ctx, `CREATE DOMAIN coldef_pos AS INT NOT NULL DEFAULT 10 CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE dom_ok (id INT PRIMARY KEY, n coldef_pos DEFAULT 5)`); err != nil {
		t.Fatalf("CREATE TABLE dom_ok: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO dom_ok (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT dom_ok: %v", err)
	}
	var domVal int64
	if err := db.QueryRowContext(ctx, `SELECT n FROM dom_ok WHERE id = 1`).Scan(&domVal); err != nil {
		t.Fatalf("SELECT dom_ok: %v", err)
	}
	if domVal != 5 {
		t.Fatalf("domain column default = %d, want 5", domVal)
	}

	if _, err := db.ExecContext(ctx, `CREATE TABLE dom_bad (id INT PRIMARY KEY, n coldef_pos DEFAULT -1)`); err != nil {
		t.Fatalf("CREATE TABLE dom_bad: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO dom_bad (id) VALUES (1)`); err == nil {
		t.Fatal("expected domain CHECK validation error on INSERT with DEFAULT -1, got nil")
	}

	if _, err := db.ExecContext(ctx, `CREATE TABLE nn_null_def (id INT PRIMARY KEY, v INT NOT NULL DEFAULT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE nn_null_def: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO nn_null_def (id) VALUES (1)`); err == nil {
		t.Fatal("expected NOT NULL error on INSERT with DEFAULT NULL, got nil")
	}
}
