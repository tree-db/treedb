package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/query"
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
		{"engine_document_bad_default_ident", `CREATE TABLE e7_ident (a INT DEFAULT foo) ENGINE = document`, "DEFAULT"},
		{"engine_document_bad_default_now", `CREATE TABLE e7_now (a INT DEFAULT NOW()) ENGINE = document`, "DEFAULT"},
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
	if _, err := db.ExecContext(ctx, `CREATE TABLE doc_default_ok (a TEXT DEFAULT 'x', n BIGINT NOT NULL DEFAULT 0) ENGINE = document`); err != nil {
		t.Fatalf("expected valid DEFAULT on ENGINE = document to succeed, got %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE doc_default_ok ADD COLUMN extra INT DEFAULT 1`); err == nil || !strings.Contains(err.Error(), "DEFAULT") {
		t.Fatalf("expected ALTER TABLE ADD COLUMN DEFAULT rejection on ENGINE = document, got %v", err)
	}
	// Document-table DEFAULT cast referencing a user type must record dependency and block DROP TYPE.
	if _, err := db.ExecContext(ctx, `CREATE TYPE doc_mood AS ENUM ('happy', 'sad')`); err != nil {
		t.Fatalf("CREATE TYPE doc_mood: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE doc_default_enum (m TEXT DEFAULT 'happy'::doc_mood) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE doc_default_enum: %v", err)
	}
	if _, err := db.ExecContext(ctx, `DROP TYPE doc_mood`); err == nil {
		t.Fatalf("expected DROP TYPE doc_mood to fail while referenced by doc_default_enum DEFAULT")
	}
	// Transactional CREATE TABLE with DEFAULT cast referencing a user type must also validate and track dependency.
	if _, err := db.ExecContext(ctx, `CREATE TYPE doc_tx_mood AS ENUM ('ok', 'err')`); err != nil {
		t.Fatalf("CREATE TYPE doc_tx_mood: %v", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `CREATE TABLE doc_tx_default_enum (m TEXT DEFAULT 'ok'::doc_tx_mood) ENGINE = document WITH (document_format = 'json')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx CREATE TABLE doc_tx_default_enum: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit: %v", err)
	}
	if _, err := db.ExecContext(ctx, `DROP TYPE doc_tx_mood`); err == nil {
		t.Fatalf("expected DROP TYPE doc_tx_mood to fail while referenced by doc_tx_default_enum DEFAULT")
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

func TestColumnDefaultsAlterAddColumnRejected(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE alter_def_tbl (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	_, err := db.ExecContext(ctx, `ALTER TABLE alter_def_tbl ADD COLUMN status TEXT DEFAULT 'new'`)
	if err == nil {
		t.Fatal("expected ALTER TABLE ... ADD COLUMN ... DEFAULT to be rejected, got nil")
	}
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("expected ErrUnsupportedSQL, got %T: %v", err, err)
	}
	if !strings.Contains(err.Error(), "DEFAULT") {
		t.Fatalf("expected error mentioning DEFAULT, got: %v", err)
	}
}

func TestColumnDefaultsLikeIncludingDefaults(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE like_def_src (id SERIAL PRIMARY KEY, tag TEXT NOT NULL DEFAULT 'general', score INT NOT NULL DEFAULT 7)`); err != nil {
		t.Fatalf("CREATE TABLE like_def_src: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE like_def_copy (LIKE like_def_src INCLUDING DEFAULTS)`); err != nil {
		t.Fatalf("CREATE TABLE like_def_copy: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO like_def_copy (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT omitting defaulted columns on LIKE copy: %v", err)
	}
	var tag string
	var score int64
	if err := db.QueryRowContext(ctx, `SELECT tag, score FROM like_def_copy WHERE id = 1`).Scan(&tag, &score); err != nil {
		t.Fatalf("SELECT like_def_copy: %v", err)
	}
	if tag != "general" || score != 7 {
		t.Fatalf("LIKE INCLUDING DEFAULTS got tag=%q score=%d, want 'general', 7", tag, score)
	}

	if _, err := db.ExecContext(ctx, `CREATE TABLE like_all_copy (LIKE like_def_src INCLUDING ALL)`); err != nil {
		t.Fatalf("CREATE TABLE like_all_copy: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO like_all_copy (id) VALUES (2)`); err != nil {
		t.Fatalf("INSERT omitting defaulted columns on LIKE INCLUDING ALL copy: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT tag, score FROM like_all_copy WHERE id = 2`).Scan(&tag, &score); err != nil {
		t.Fatalf("SELECT like_all_copy: %v", err)
	}
	if tag != "general" || score != 7 {
		t.Fatalf("LIKE INCLUDING ALL got tag=%q score=%d, want 'general', 7", tag, score)
	}

	if _, err := db.ExecContext(ctx, `CREATE TABLE like_plain_copy (LIKE like_def_src)`); err != nil {
		t.Fatalf("CREATE TABLE like_plain_copy: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO like_plain_copy (id) VALUES (3)`); err == nil {
		t.Fatal("expected plain LIKE copy without INCLUDING DEFAULTS to reject omitted NOT NULL column")
	}
}

func TestColumnDefaultsPartitionInheritance(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE part_def_parent (id INT NOT NULL, tag TEXT NOT NULL DEFAULT 'general', score INT NOT NULL DEFAULT 11) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE parent: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_def_child PARTITION OF part_def_parent FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE child: %v", err)
	}
	// Through parent: omitted and explicit DEFAULT.
	if _, err := db.ExecContext(ctx, `INSERT INTO part_def_parent (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT parent omitted: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_def_parent (id, tag, score) VALUES (2, DEFAULT, DEFAULT)`); err != nil {
		t.Fatalf("INSERT parent explicit DEFAULT: %v", err)
	}
	// Directly into child: omitted and explicit DEFAULT.
	if _, err := db.ExecContext(ctx, `INSERT INTO part_def_child (id) VALUES (3)`); err != nil {
		t.Fatalf("INSERT child omitted: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_def_child (id, tag, score) VALUES (4, DEFAULT, DEFAULT)`); err != nil {
		t.Fatalf("INSERT child explicit DEFAULT: %v", err)
	}
	for _, id := range []int{1, 2, 3, 4} {
		var tag string
		var score int64
		if err := db.QueryRowContext(ctx, `SELECT tag, score FROM part_def_parent WHERE id = $1`, id).Scan(&tag, &score); err != nil {
			t.Fatalf("SELECT id=%d: %v", id, err)
		}
		if tag != "general" || score != 11 {
			t.Fatalf("id=%d got tag=%q score=%d, want 'general', 11", id, tag, score)
		}
	}
}

func TestColumnDefaultsCompoundTemporalExpressions(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	const ddl = `CREATE TABLE compound_ts (
		id INT PRIMARY KEY,
		date_cast TEXT NOT NULL DEFAULT CURRENT_DATE::TEXT,
		ts_cast TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP::TEXT,
		date_coal TEXT NOT NULL DEFAULT COALESCE(CURRENT_DATE, 'fallback')
	);`
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE compound_ts: %v", err)
	}
	before := time.Now().UTC()
	if _, err := db.ExecContext(ctx, `INSERT INTO compound_ts (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT compound_ts: %v", err)
	}
	after := time.Now().UTC()

	var dateCast, tsCast, dateCoal string
	if err := db.QueryRowContext(ctx, `SELECT date_cast, ts_cast, date_coal FROM compound_ts WHERE id = 1`).Scan(&dateCast, &tsCast, &dateCoal); err != nil {
		t.Fatalf("SELECT compound_ts: %v", err)
	}
	wantDateBefore := before.Format("2006-01-02")
	wantDateAfter := after.Format("2006-01-02")
	if dateCast != wantDateBefore && dateCast != wantDateAfter {
		t.Fatalf("CURRENT_DATE::TEXT = %q, want %q or %q", dateCast, wantDateBefore, wantDateAfter)
	}
	if dateCoal != dateCast {
		t.Fatalf("COALESCE(CURRENT_DATE, 'fallback') = %q, want %q", dateCoal, dateCast)
	}
	tzSuffixRe := regexp.MustCompile(`[+-]\d{2}(:\d{2})?$`)
	if !tzSuffixRe.MatchString(tsCast) {
		t.Fatalf("CURRENT_TIMESTAMP::TEXT missing timezone offset: %q", tsCast)
	}
}

func TestColumnDefaultsInformationSchemaColumns(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE info_defs (id INT PRIMARY KEY, score INT DEFAULT 42, plain TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE info_defs: %v", err)
	}
	rows, err := db.QueryContext(ctx, `SELECT column_name, column_default FROM information_schema.columns WHERE table_name = 'info_defs' ORDER BY ordinal_position`)
	if err != nil {
		t.Fatalf("SELECT information_schema.columns: %v", err)
	}
	defer rows.Close()

	got := map[string]stdsql.NullString{}
	for rows.Next() {
		var name string
		var def stdsql.NullString
		if err := rows.Scan(&name, &def); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got[name] = def
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d columns, want 3: %+v", len(got), got)
	}
	if got["id"].Valid {
		t.Fatalf("id column_default = %+v, want NULL", got["id"])
	}
	if !got["score"].Valid || got["score"].String != "42" {
		t.Fatalf("score column_default = %+v, want '42'", got["score"])
	}
	if got["plain"].Valid {
		t.Fatalf("plain column_default = %+v, want NULL", got["plain"])
	}
}

func TestColumnDefaultsAlterDropDefault(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	// Non-transactional DROP DEFAULT.
	if _, err := db.ExecContext(ctx, `CREATE TABLE drop_def_nontx (id INT PRIMARY KEY, v INT DEFAULT 7)`); err != nil {
		t.Fatalf("CREATE TABLE drop_def_nontx: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE drop_def_nontx ALTER COLUMN v DROP DEFAULT`); err != nil {
		t.Fatalf("ALTER DROP DEFAULT (non-tx): %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO drop_def_nontx (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT drop_def_nontx: %v", err)
	}
	var gotVal stdsql.NullInt64
	if err := db.QueryRowContext(ctx, `SELECT v FROM drop_def_nontx WHERE id = 1`).Scan(&gotVal); err != nil {
		t.Fatalf("SELECT drop_def_nontx: %v", err)
	}
	if gotVal.Valid {
		t.Fatalf("non-tx DROP DEFAULT inserted %d, want NULL", gotVal.Int64)
	}
	var catDef stdsql.NullString
	if err := db.QueryRowContext(ctx, `SELECT column_default FROM information_schema.columns WHERE table_name = 'drop_def_nontx' AND column_name = 'v'`).Scan(&catDef); err != nil {
		t.Fatalf("SELECT info_schema non-tx: %v", err)
	}
	if catDef.Valid {
		t.Fatalf("non-tx DROP DEFAULT column_default = %q, want NULL", catDef.String)
	}

	// Transactional DROP DEFAULT.
	if _, err := db.ExecContext(ctx, `CREATE TABLE drop_def_tx (id INT PRIMARY KEY, v INT DEFAULT 9)`); err != nil {
		t.Fatalf("CREATE TABLE drop_def_tx: %v", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE drop_def_tx ALTER COLUMN v DROP DEFAULT`); err != nil {
		tx.Rollback()
		t.Fatalf("ALTER DROP DEFAULT (tx): %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("COMMIT DROP DEFAULT (tx): %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO drop_def_tx (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT drop_def_tx: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT v FROM drop_def_tx WHERE id = 1`).Scan(&gotVal); err != nil {
		t.Fatalf("SELECT drop_def_tx: %v", err)
	}
	if gotVal.Valid {
		t.Fatalf("tx DROP DEFAULT inserted %d, want NULL", gotVal.Int64)
	}
	if err := db.QueryRowContext(ctx, `SELECT column_default FROM information_schema.columns WHERE table_name = 'drop_def_tx' AND column_name = 'v'`).Scan(&catDef); err != nil {
		t.Fatalf("SELECT info_schema tx: %v", err)
	}
	if catDef.Valid {
		t.Fatalf("tx DROP DEFAULT column_default = %q, want NULL", catDef.String)
	}
}

func TestColumnDefaultsPartitionTimestampDeclaredType(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE part_ts_parent (id INT NOT NULL, ts TIMESTAMP NOT NULL DEFAULT NOW(), tstz TIMESTAMPTZ NOT NULL DEFAULT NOW()) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_ts_parent: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_ts_child PARTITION OF part_ts_parent FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE part_ts_child: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_ts_parent (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT parent: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_ts_child (id) VALUES (2)`); err != nil {
		t.Fatalf("INSERT child: %v", err)
	}

	tzSuffixRe := regexp.MustCompile(`[+-]\d{2}(:\d{2})?$`)
	for _, id := range []int{1, 2} {
		var ts, tstz string
		if err := db.QueryRowContext(ctx, `SELECT ts, tstz FROM part_ts_parent WHERE id = $1`, id).Scan(&ts, &tstz); err != nil {
			t.Fatalf("SELECT id=%d: %v", id, err)
		}
		if tzSuffixRe.MatchString(ts) {
			t.Fatalf("id=%d TIMESTAMP default unexpectedly included timezone offset: %q", id, ts)
		}
		if !tzSuffixRe.MatchString(tstz) {
			t.Fatalf("id=%d TIMESTAMPTZ default missing timezone offset: %q", id, tstz)
		}
	}
}

func TestColumnDefaultsAlterColumnTypeIncompatibleDefault(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	// Non-transactional ALTER COLUMN TYPE with incompatible default.
	if _, err := db.ExecContext(ctx, `CREATE TABLE alter_type_nontx (id INT PRIMARY KEY, v INT DEFAULT 7)`); err != nil {
		t.Fatalf("CREATE TABLE alter_type_nontx: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO alter_type_nontx (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT alter_type_nontx: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE alter_type_nontx ALTER COLUMN v TYPE TEXT`); err == nil {
		t.Fatal("expected non-tx ALTER COLUMN TYPE with incompatible default to fail")
	} else if !strings.Contains(err.Error(), "DROP DEFAULT") {
		t.Fatalf("expected DROP DEFAULT hint, got: %v", err)
	}
	// Verify schema was not mutated: omitting insert still stores integer 7.
	if _, err := db.ExecContext(ctx, `INSERT INTO alter_type_nontx (id) VALUES (2)`); err != nil {
		t.Fatalf("INSERT after failed non-tx ALTER: %v", err)
	}
	var gotInt int64
	if err := db.QueryRowContext(ctx, `SELECT v FROM alter_type_nontx WHERE id = 2`).Scan(&gotInt); err != nil {
		t.Fatalf("SELECT after failed non-tx ALTER: %v", err)
	}
	if gotInt != 7 {
		t.Fatalf("after failed non-tx ALTER got %d, want 7", gotInt)
	}

	// Dropping default allows ALTER COLUMN TYPE to succeed.
	if _, err := db.ExecContext(ctx, `ALTER TABLE alter_type_nontx ALTER COLUMN v DROP DEFAULT, ALTER COLUMN v TYPE TEXT`); err != nil {
		t.Fatalf("ALTER DROP DEFAULT + TYPE TEXT: %v", err)
	}

	// Transactional ALTER COLUMN TYPE with incompatible default.
	if _, err := db.ExecContext(ctx, `CREATE TABLE alter_type_tx (id INT PRIMARY KEY, v INT DEFAULT 9)`); err != nil {
		t.Fatalf("CREATE TABLE alter_type_tx: %v", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE alter_type_tx ALTER COLUMN v TYPE TEXT`); err == nil {
		tx.Rollback()
		t.Fatal("expected tx ALTER COLUMN TYPE with incompatible default to fail")
	} else if !strings.Contains(err.Error(), "DROP DEFAULT") {
		tx.Rollback()
		t.Fatalf("expected DROP DEFAULT hint in tx, got: %v", err)
	}
	_ = tx.Rollback()
	if _, err := db.ExecContext(ctx, `INSERT INTO alter_type_tx (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT after failed tx ALTER: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT v FROM alter_type_tx WHERE id = 1`).Scan(&gotInt); err != nil {
		t.Fatalf("SELECT after failed tx ALTER: %v", err)
	}
	if gotInt != 9 {
		t.Fatalf("after failed tx ALTER got %d, want 9", gotInt)
	}
}

func TestColumnDefaultsJSONPathRejected(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	_, err := db.ExecContext(ctx, `CREATE TABLE json_path_def (v TEXT DEFAULT ('{"key":"value"}'::JSONB ->> 'key'))`)
	if err == nil {
		t.Fatal("expected JSON path expression in DEFAULT to be rejected at CREATE TABLE time")
	}
	if !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("expected ErrUnsupportedSQL, got %T: %v", err, err)
	}
	if !strings.Contains(err.Error(), "DEFAULT") {
		t.Fatalf("expected error mentioning DEFAULT, got: %v", err)
	}
}

func TestColumnDefaultsUpdateSetDefault(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE upd_defs (id INT PRIMARY KEY, n INT NOT NULL DEFAULT 7, tag TEXT DEFAULT 'general')`); err != nil {
		t.Fatalf("CREATE TABLE upd_defs: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO upd_defs (id, n, tag) VALUES (1, 99, 'custom')`); err != nil {
		t.Fatalf("INSERT upd_defs: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE upd_defs SET n = DEFAULT, tag = DEFAULT WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE SET DEFAULT: %v", err)
	}
	var n int64
	var tag string
	if err := db.QueryRowContext(ctx, `SELECT n, tag FROM upd_defs WHERE id = 1`).Scan(&n, &tag); err != nil {
		t.Fatalf("SELECT upd_defs: %v", err)
	}
	if n != 7 || tag != "general" {
		t.Fatalf("UPDATE SET DEFAULT got n=%d tag=%q, want 7, 'general'", n, tag)
	}
}

func TestColumnDefaultsDeclaredIDDefault(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE id_def_omit (_id TEXT DEFAULT 'fixed', v INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE id_def_omit: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO id_def_omit (v) VALUES (1)`); err != nil {
		t.Fatalf("INSERT omitted _id: %v", err)
	}
	var id string
	if err := db.QueryRowContext(ctx, `SELECT _id FROM id_def_omit WHERE v = 1`).Scan(&id); err != nil {
		t.Fatalf("SELECT _id: %v", err)
	}
	if id != "fixed" {
		t.Fatalf("omitted _id default = %q, want 'fixed'", id)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO id_def_omit (v) VALUES (2)`); err == nil {
		t.Fatal("expected duplicate-key error on second omitted _id default insert")
	}

	if _, err := db.ExecContext(ctx, `CREATE TABLE id_def_expl (_id TEXT DEFAULT 'fixed', v INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE id_def_expl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO id_def_expl (_id, v) VALUES (DEFAULT, 1)`); err != nil {
		t.Fatalf("INSERT explicit DEFAULT _id: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO id_def_expl (_id, v) VALUES (DEFAULT, 2)`); err == nil {
		t.Fatal("expected duplicate-key error on second explicit DEFAULT _id insert")
	}
}

func TestColumnDefaultsSequenceNextval(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var initVal int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('coldef_seq', 9)`).Scan(&initVal); err != nil {
		t.Fatalf("setval coldef_seq: %v", err)
	}
	if initVal != 9 {
		t.Fatalf("setval = %d, want 9", initVal)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE seq_def_tbl (id INT PRIMARY KEY DEFAULT nextval('coldef_seq'), name TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE seq_def_tbl: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO seq_def_tbl (name) VALUES ('a')`); err != nil {
		t.Fatalf("INSERT a: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO seq_def_tbl (name) VALUES ('b')`); err != nil {
		t.Fatalf("INSERT b: %v", err)
	}
	var idA, idB int64
	if err := conn.QueryRowContext(ctx, `SELECT id FROM seq_def_tbl WHERE name = 'a'`).Scan(&idA); err != nil {
		t.Fatalf("SELECT a: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT id FROM seq_def_tbl WHERE name = 'b'`).Scan(&idB); err != nil {
		t.Fatalf("SELECT b: %v", err)
	}
	if idA != 10 || idB != 11 {
		t.Fatalf("nextval defaults got (%d, %d), want (10, 11)", idA, idB)
	}
}

func TestColumnDefaultsAlterTypeToEnumDomainValidatesDefault(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TYPE coldef_status AS ENUM ('valid')`); err != nil {
		t.Fatalf("CREATE TYPE: %v", err)
	}

	// Empty table: TEXT DEFAULT 'invalid' -> coldef_status must fail.
	if _, err := db.ExecContext(ctx, `CREATE TABLE alter_enum_empty (id INT PRIMARY KEY, s TEXT DEFAULT 'invalid')`); err != nil {
		t.Fatalf("CREATE TABLE alter_enum_empty: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE alter_enum_empty ALTER COLUMN s TYPE coldef_status`); err == nil {
		t.Fatal("expected ALTER TYPE to enum with invalid default on empty table to fail")
	} else if !strings.Contains(err.Error(), "DROP DEFAULT") {
		t.Fatalf("expected DROP DEFAULT hint, got: %v", err)
	}

	// Non-empty table whose existing rows are valid, while the default is invalid.
	if _, err := db.ExecContext(ctx, `CREATE TABLE alter_enum_rows (id INT PRIMARY KEY, s TEXT DEFAULT 'invalid')`); err != nil {
		t.Fatalf("CREATE TABLE alter_enum_rows: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO alter_enum_rows (id, s) VALUES (1, 'valid')`); err != nil {
		t.Fatalf("INSERT alter_enum_rows: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE alter_enum_rows ALTER COLUMN s TYPE coldef_status`); err == nil {
		t.Fatal("expected ALTER TYPE to enum with invalid default on valid-rows table to fail")
	} else if !strings.Contains(err.Error(), "DROP DEFAULT") {
		t.Fatalf("expected DROP DEFAULT hint, got: %v", err)
	}

	// Domain CHECK constraint validation on ALTER COLUMN TYPE.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN coldef_pos2 AS INT CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE alter_dom_bad (id INT PRIMARY KEY, n INT DEFAULT -5)`); err != nil {
		t.Fatalf("CREATE TABLE alter_dom_bad: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE alter_dom_bad ALTER COLUMN n TYPE coldef_pos2`); err == nil {
		t.Fatal("expected ALTER TYPE to domain with invalid default to fail")
	} else if !strings.Contains(err.Error(), "DROP DEFAULT") {
		t.Fatalf("expected DROP DEFAULT hint for domain, got: %v", err)
	}
}

func TestColumnDefaultsVolatileUpdatePerRowAndZeroMatch(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('upd_seq_s', 100)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE upd_seq (id INT PRIMARY KEY, n INT NOT NULL DEFAULT nextval('upd_seq_s'))`); err != nil {
		t.Fatalf("CREATE TABLE upd_seq: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO upd_seq (id, n) VALUES (1, 1), (2, 2), (3, 3)`); err != nil {
		t.Fatalf("INSERT upd_seq: %v", err)
	}

	// Zero-match point and query-wide UPDATE must consume 0 sequence values.
	if _, err := conn.ExecContext(ctx, `UPDATE upd_seq SET n = DEFAULT WHERE id = 999`); err != nil {
		t.Fatalf("zero-match point UPDATE: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE upd_seq SET n = DEFAULT WHERE id > 100`); err != nil {
		t.Fatalf("zero-match scan UPDATE: %v", err)
	}
	var cur int64
	if err := conn.QueryRowContext(ctx, `SELECT currval('upd_seq_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval after zero-match: %v", err)
	}
	if cur != 100 {
		t.Fatalf("zero-match UPDATE consumed sequence: currval=%d, want 100", cur)
	}

	// Multi-row UPDATE must assign distinct sequence values per matched row.
	if _, err := conn.ExecContext(ctx, `UPDATE upd_seq SET n = DEFAULT WHERE id <= 3`); err != nil {
		t.Fatalf("multi-row UPDATE: %v", err)
	}
	rows, err := conn.QueryContext(ctx, `SELECT n FROM upd_seq ORDER BY id`)
	if err != nil {
		t.Fatalf("SELECT upd_seq: %v", err)
	}
	defer rows.Close()
	seen := map[int64]bool{}
	for rows.Next() {
		var n int64
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		if seen[n] {
			t.Fatalf("duplicate sequence value %d assigned by multi-row UPDATE", n)
		}
		seen[n] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if !seen[101] || !seen[102] || !seen[103] || len(seen) != 3 {
		t.Fatalf("expected {101, 102, 103}, got %v", seen)
	}
	// Transactional multi-row UPDATE also gets distinct values.
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE upd_seq SET n = DEFAULT WHERE id = 999`); err != nil {
		tx.Rollback()
		t.Fatalf("tx zero-match UPDATE: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE upd_seq SET n = DEFAULT WHERE id <= 2`); err != nil {
		tx.Rollback()
		t.Fatalf("tx multi-row UPDATE: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("COMMIT: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('upd_seq_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval after tx UPDATE: %v", err)
	}
	if cur != 105 {
		t.Fatalf("after tx UPDATE currval=%d, want 105", cur)
	}
}

func TestColumnDefaultsAlterTypePreservesSequenceState(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('alt_seq_s', 200)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE alt_seq_tbl (id INT PRIMARY KEY, n INT DEFAULT nextval('alt_seq_s'))`); err != nil {
		t.Fatalf("CREATE TABLE alt_seq_tbl: %v", err)
	}
	// Compatible ALTER TYPE must not advance the sequence.
	if _, err := conn.ExecContext(ctx, `ALTER TABLE alt_seq_tbl ALTER COLUMN n TYPE BIGINT`); err != nil {
		t.Fatalf("ALTER TYPE BIGINT: %v", err)
	}
	var cur int64
	if err := conn.QueryRowContext(ctx, `SELECT currval('alt_seq_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval after BIGINT alter: %v", err)
	}
	if cur != 200 {
		t.Fatalf("ALTER TYPE BIGINT advanced sequence: currval=%d, want 200", cur)
	}
	// Incompatible ALTER TYPE must fail statically and also preserve sequence state.
	if _, err := conn.ExecContext(ctx, `ALTER TABLE alt_seq_tbl ALTER COLUMN n TYPE TEXT`); err == nil {
		t.Fatal("expected ALTER TYPE TEXT on nextval default to fail")
	} else if !strings.Contains(err.Error(), "DROP DEFAULT") {
		t.Fatalf("expected DROP DEFAULT hint, got: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('alt_seq_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval after failed TEXT alter: %v", err)
	}
	if cur != 200 {
		t.Fatalf("failed ALTER TYPE TEXT advanced sequence: currval=%d, want 200", cur)
	}
	// Next INSERT consumes 201.
	if _, err := conn.ExecContext(ctx, `INSERT INTO alt_seq_tbl (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT after alters: %v", err)
	}
	var got int64
	if err := conn.QueryRowContext(ctx, `SELECT n FROM alt_seq_tbl WHERE id = 1`).Scan(&got); err != nil {
		t.Fatalf("SELECT alt_seq_tbl: %v", err)
	}
	if got != 201 {
		t.Fatalf("post-alter INSERT got %d, want 201", got)
	}
}

func TestColumnDefaultsPartitionedUpdateSequenceDefault(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('part_upd_s', 10)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_upd_tbl (id INT NOT NULL, n INT NOT NULL DEFAULT nextval('part_upd_s')) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE parent: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_upd_c1 PARTITION OF part_upd_tbl FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_upd_c2 PARTITION OF part_upd_tbl FOR VALUES FROM (10) TO (20)`); err != nil {
		t.Fatalf("CREATE TABLE c2: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_upd_tbl (id, n) VALUES (1, 1), (11, 2)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	// Zero-row match must not advance sequence.
	if _, err := conn.ExecContext(ctx, `UPDATE part_upd_tbl SET n = DEFAULT WHERE id = 999`); err != nil {
		t.Fatalf("partitioned UPDATE 0-row match: %v", err)
	}
	var cur int64
	if err := conn.QueryRowContext(ctx, `SELECT currval('part_upd_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval after 0-row match: %v", err)
	}
	if cur != 10 {
		t.Fatalf("0-row partitioned UPDATE consumed sequence: currval=%d, want 10", cur)
	}

	// Two-row match across two partitions advances sequence exactly twice (11, 12).
	if _, err := conn.ExecContext(ctx, `UPDATE part_upd_tbl SET n = DEFAULT`); err != nil {
		t.Fatalf("partitioned UPDATE volatile DEFAULT: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('part_upd_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval: %v", err)
	}
	if cur != 12 {
		t.Fatalf("partitioned UPDATE volatile DEFAULT currval=%d, want 12", cur)
	}
	var n1, n11 int64
	if err := conn.QueryRowContext(ctx, `SELECT n FROM part_upd_tbl WHERE id = 1`).Scan(&n1); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT n FROM part_upd_tbl WHERE id = 11`).Scan(&n11); err != nil {
		t.Fatal(err)
	}
	if !((n1 == 11 && n11 == 12) || (n1 == 12 && n11 == 11)) {
		t.Fatalf("partitioned rows got n1=%d n11=%d, want {11,12}", n1, n11)
	}

	// Partitioned UPDATE ... FROM with volatile DEFAULT evaluates once per matched row.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_upd_src (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE part_upd_src: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_upd_src (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT part_upd_src: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE part_upd_tbl SET n = DEFAULT FROM part_upd_src WHERE part_upd_tbl.id = part_upd_src.id`); err != nil {
		t.Fatalf("partitioned UPDATE FROM volatile DEFAULT: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('part_upd_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval after UPDATE FROM: %v", err)
	}
	if cur != 13 {
		t.Fatalf("partitioned UPDATE FROM currval=%d, want 13", cur)
	}
	if err := conn.QueryRowContext(ctx, `SELECT n FROM part_upd_tbl WHERE id = 1`).Scan(&n1); err != nil || n1 != 13 {
		t.Fatalf("part_upd_tbl id=1 after UPDATE FROM: n=%d err=%v, want 13", n1, err)
	}

	// Partitioned UPDATE with volatile DEFAULT on partition key evaluates once during preflight routing.
	var sv2 int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('part_pk_s', 0)`).Scan(&sv2); err != nil {
		t.Fatalf("setval part_pk_s: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_pk_tbl (id INT NOT NULL DEFAULT nextval('part_pk_s'), v TEXT) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_pk_tbl: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_pk_c1 PARTITION OF part_pk_tbl FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE part_pk_c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_pk_tbl (id, v) VALUES (50, 'a')`); err != nil {
		t.Fatalf("INSERT part_pk_tbl: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE part_pk_tbl SET id = DEFAULT WHERE v = 'a'`); err != nil {
		t.Fatalf("partitioned UPDATE volatile DEFAULT on partition key: %v", err)
	}
	var gotID int64
	if err := conn.QueryRowContext(ctx, `SELECT id FROM part_pk_tbl WHERE v = 'a'`).Scan(&gotID); err != nil {
		t.Fatalf("SELECT part_pk_tbl: %v", err)
	}
	if gotID != 1 {
		t.Fatalf("part_pk_tbl id=%d, want 1 (single evaluation)", gotID)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('part_pk_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval part_pk_s: %v", err)
	}
	if cur != 1 {
		t.Fatalf("partitioned UPDATE on partition key double-evaluated sequence: currval=%d, want 1", cur)
	}
}

func TestColumnDefaultsVolatileBinaryOperatorsAndAlterFailClosed(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('bool_seq_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	const ddl = `CREATE TABLE vol_bool_ops (
		id INT PRIMARY KEY,
		rand_cmp BOOLEAN NOT NULL DEFAULT (random() < random()),
		seq_cmp BOOLEAN NOT NULL DEFAULT (nextval('bool_seq_s') > nextval('bool_seq_s')),
		seq_plus INT NOT NULL DEFAULT (nextval('bool_seq_s') + 1)
	);`
	if _, err := conn.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE vol_bool_ops: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO vol_bool_ops (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT vol_bool_ops: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE vol_bool_ops SET rand_cmp = DEFAULT, seq_cmp = DEFAULT, seq_plus = DEFAULT WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE vol_bool_ops SET DEFAULT: %v", err)
	}
	var randCmp, seqCmp bool
	var seqPlus int64
	if err := conn.QueryRowContext(ctx, `SELECT rand_cmp, seq_cmp, seq_plus FROM vol_bool_ops WHERE id = 1`).Scan(&randCmp, &seqCmp, &seqPlus); err != nil {
		t.Fatalf("SELECT vol_bool_ops: %v", err)
	}
	if seqCmp {
		t.Fatalf("expected nextval() > nextval() to be false, got true")
	}
	if seqPlus <= 1 {
		t.Fatalf("expected seq_plus > 1, got %d", seqPlus)
	}

	// ALTER TYPE on nextval('s') + 1 -> TEXT must fail closed.
	if _, err := conn.ExecContext(ctx, `ALTER TABLE vol_bool_ops ALTER COLUMN seq_plus TYPE TEXT`); err == nil {
		t.Fatal("expected ALTER TYPE INT -> TEXT on (nextval + 1) default to fail closed")
	} else if !strings.Contains(err.Error(), "DROP DEFAULT") {
		t.Fatalf("expected DROP DEFAULT hint, got: %v", err)
	}
}

func TestColumnDefaultsPartitionKeyVolatileDefaultUpdateRejected(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('pk_vol_s', 8)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE pk_vol_p (id INT NOT NULL DEFAULT nextval('pk_vol_s'), v INT) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE parent: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE pk_vol_c1 PARTITION OF pk_vol_p FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE pk_vol_c2 PARTITION OF pk_vol_p FOR VALUES FROM (10) TO (20)`); err != nil {
		t.Fatalf("CREATE TABLE c2: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO pk_vol_p (id, v) VALUES (1, 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE pk_vol_p SET id = DEFAULT WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE of partition key to volatile DEFAULT within same partition failed: %v", err)
	}
	var gotID, v int64
	if err := conn.QueryRowContext(ctx, `SELECT id, v FROM pk_vol_p WHERE id = 9`).Scan(&gotID, &v); err != nil || gotID != 9 || v != 100 {
		t.Fatalf("expected row at id=9 v=100 (single eval), got id=%d v=%d err=%v", gotID, v, err)
	}
	var cur int64
	if err := conn.QueryRowContext(ctx, `SELECT currval('pk_vol_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval pk_vol_s: %v", err)
	}
	if cur != 9 {
		t.Fatalf("partition key volatile DEFAULT double-evaluated sequence: currval=%d, want 9", cur)
	}
}

func TestColumnDefaultsSharedStatementClockOnUpdateAndPartitions(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('clk_seq_s', 50)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE clk_upd (id INT PRIMARY KEY, stamp TEXT NOT NULL DEFAULT (CURRENT_TIMESTAMP::text || '#' || nextval('clk_seq_s')::text))`); err != nil {
		t.Fatalf("CREATE TABLE clk_upd: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO clk_upd (id, stamp) VALUES (1, 'a'), (2, 'b'), (3, 'c')`); err != nil {
		t.Fatalf("INSERT clk_upd: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE clk_upd SET stamp = DEFAULT`); err != nil {
		t.Fatalf("UPDATE clk_upd: %v", err)
	}
	rows, err := conn.QueryContext(ctx, `SELECT stamp FROM clk_upd ORDER BY id`)
	if err != nil {
		t.Fatalf("SELECT clk_upd: %v", err)
	}
	defer rows.Close()
	var tsPart string
	seqs := map[string]bool{}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		tp, sp, ok := strings.Cut(s, "#")
		if !ok {
			t.Fatalf("unexpected stamp format %q", s)
		}
		if tsPart == "" {
			tsPart = tp
		} else if tp != tsPart {
			t.Fatalf("expected shared statement timestamp across rows, got %q vs %q", tsPart, tp)
		}
		seqs[sp] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(seqs) != 3 {
		t.Fatalf("expected 3 distinct sequence suffixes, got %v", seqs)
	}

	// Partitioned UPDATE shares one NOW() across child partitions.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE clk_part (id INT NOT NULL, ts TIMESTAMPTZ NOT NULL DEFAULT NOW()) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE clk_part: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE clk_part_1 PARTITION OF clk_part FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("CREATE TABLE clk_part_1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE clk_part_2 PARTITION OF clk_part FOR VALUES FROM (10) TO (20)`); err != nil {
		t.Fatalf("CREATE TABLE clk_part_2: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO clk_part (id, ts) VALUES (1, '2020-01-01 00:00:00+00'), (11, '2020-01-01 00:00:00+00')`); err != nil {
		t.Fatalf("INSERT clk_part: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE clk_part SET ts = DEFAULT`); err != nil {
		t.Fatalf("UPDATE clk_part: %v", err)
	}
	var ts1, ts2 string
	if err := conn.QueryRowContext(ctx, `SELECT ts FROM clk_part WHERE id = 1`).Scan(&ts1); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT ts FROM clk_part WHERE id = 11`).Scan(&ts2); err != nil {
		t.Fatal(err)
	}
	if ts1 != ts2 {
		t.Fatalf("expected identical statement timestamp across partitions, got %q vs %q", ts1, ts2)
	}
}

func TestColumnDefaultsTemporalDeclaredDateAndPrecision(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	const ddl = `CREATE TABLE temp_prec (
		id INT PRIMARY KEY,
		d_from_ts DATE NOT NULL DEFAULT CURRENT_TIMESTAMP,
		ts0 TIMESTAMP(0) NOT NULL DEFAULT NOW(),
		tstz0 TIMESTAMPTZ(0) NOT NULL DEFAULT NOW()
	);`
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE temp_prec: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO temp_prec (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT temp_prec: %v", err)
	}
	var dFromTS, ts0, tstz0 string
	if err := db.QueryRowContext(ctx, `SELECT d_from_ts, ts0, tstz0 FROM temp_prec WHERE id = 1`).Scan(&dFromTS, &ts0, &tstz0); err != nil {
		t.Fatalf("SELECT temp_prec: %v", err)
	}
	dateRe := regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)
	if !dateRe.MatchString(dFromTS) {
		t.Fatalf("DATE DEFAULT CURRENT_TIMESTAMP = %q, want YYYY-MM-DD", dFromTS)
	}
	ts0Re := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$`)
	if !ts0Re.MatchString(ts0) {
		t.Fatalf("TIMESTAMP(0) DEFAULT NOW() = %q, want YYYY-MM-DD HH:MM:SS (no fractional seconds)", ts0)
	}
	tstz0Re := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}[+-]\d{2}(:\d{2})?$`)
	if !tstz0Re.MatchString(tstz0) {
		t.Fatalf("TIMESTAMPTZ(0) DEFAULT NOW() = %q, want YYYY-MM-DD HH:MM:SS±TZ (no fractional seconds)", tstz0)
	}
}

func TestColumnDefaultsUUIDPerRowUpdate(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE uuid_upd (id INT PRIMARY KEY, token TEXT NOT NULL DEFAULT gen_random_uuid())`); err != nil {
		t.Fatalf("CREATE TABLE uuid_upd: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO uuid_upd (id) VALUES (1), (2), (3)`); err != nil {
		t.Fatalf("INSERT uuid_upd: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE uuid_upd SET token = DEFAULT`); err != nil {
		t.Fatalf("UPDATE uuid_upd SET DEFAULT: %v", err)
	}
	rows, err := db.QueryContext(ctx, `SELECT token FROM uuid_upd ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	seen := map[string]bool{}
	for rows.Next() {
		var tok string
		if err := rows.Scan(&tok); err != nil {
			t.Fatal(err)
		}
		if tok == "" {
			t.Fatal("empty UUID default")
		}
		if seen[tok] {
			t.Fatalf("duplicate UUID %q assigned across rows by UPDATE SET DEFAULT", tok)
		}
		seen[tok] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 3 {
		t.Fatalf("expected 3 distinct UUIDs, got %d", len(seen))
	}
}

func TestColumnDefaultsUpdateFromAndOnConflictRejected(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `CREATE TABLE uf_dst (id INT PRIMARY KEY, n INT NOT NULL DEFAULT 7)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE uf_src (id INT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO uf_dst (id, n) VALUES (1, 10), (2, 20)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO uf_src (id) VALUES (1)`); err != nil {
		t.Fatal(err)
	}
	// Non-volatile DEFAULT in UPDATE ... FROM.
	if _, err := conn.ExecContext(ctx, `UPDATE uf_dst SET n = DEFAULT FROM uf_src WHERE uf_dst.id = uf_src.id`); err != nil {
		t.Fatalf("UPDATE FROM non-volatile DEFAULT: %v", err)
	}
	var n int64
	if err := conn.QueryRowContext(ctx, `SELECT n FROM uf_dst WHERE id = 1`).Scan(&n); err != nil || n != 7 {
		t.Fatalf("uf_dst id=1 after UPDATE FROM DEFAULT: n=%d err=%v, want 7", n, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT n FROM uf_dst WHERE id = 2`).Scan(&n); err != nil || n != 20 {
		t.Fatalf("uf_dst id=2 should be untouched: n=%d err=%v, want 20", n, err)
	}

	// Non-volatile DEFAULT in ON CONFLICT DO UPDATE.
	if _, err := conn.ExecContext(ctx, `UPDATE uf_dst SET n = 99 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO uf_dst (id, n) VALUES (1, 20) ON CONFLICT (id) DO UPDATE SET n = DEFAULT`); err != nil {
		t.Fatalf("ON CONFLICT DO UPDATE non-volatile DEFAULT: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT n FROM uf_dst WHERE id = 1`).Scan(&n); err != nil || n != 7 {
		t.Fatalf("uf_dst id=1 after ON CONFLICT DO UPDATE DEFAULT: n=%d err=%v, want 7", n, err)
	}

	// Volatile DEFAULT in UPDATE ... FROM and ON CONFLICT DO UPDATE.
	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('uf_vol_s', 100)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE uf_vol (id INT PRIMARY KEY, n INT NOT NULL DEFAULT nextval('uf_vol_s'))`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO uf_vol (id, n) VALUES (1, 1), (2, 2), (3, 3)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE uf_vol_src (id INT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO uf_vol_src (id) VALUES (1), (3)`); err != nil {
		t.Fatal(err)
	}

	// Zero-row match in UPDATE ... FROM must not advance sequence.
	if _, err := conn.ExecContext(ctx, `UPDATE uf_vol SET n = DEFAULT FROM uf_vol_src WHERE uf_vol.id = uf_vol_src.id AND uf_vol.id = 999`); err != nil {
		t.Fatalf("UPDATE FROM 0-row match: %v", err)
	}
	var cur int64
	if err := conn.QueryRowContext(ctx, `SELECT currval('uf_vol_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval after 0-row match: %v", err)
	}
	if cur != 100 {
		t.Fatalf("0-row UPDATE FROM consumed sequence: currval=%d, want 100", cur)
	}

	// Two-row match advances sequence exactly twice (101, 102).
	if _, err := conn.ExecContext(ctx, `UPDATE uf_vol SET n = DEFAULT FROM uf_vol_src WHERE uf_vol.id = uf_vol_src.id`); err != nil {
		t.Fatalf("UPDATE FROM volatile DEFAULT: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('uf_vol_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval after 2-row UPDATE FROM: %v", err)
	}
	if cur != 102 {
		t.Fatalf("2-row UPDATE FROM currval=%d, want 102", cur)
	}
	var n1, n2, n3 int64
	if err := conn.QueryRowContext(ctx, `SELECT n FROM uf_vol WHERE id = 1`).Scan(&n1); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT n FROM uf_vol WHERE id = 2`).Scan(&n2); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT n FROM uf_vol WHERE id = 3`).Scan(&n3); err != nil {
		t.Fatal(err)
	}
	if n2 != 2 {
		t.Fatalf("unmatched row id=2 changed: n=%d, want 2", n2)
	}
	if !((n1 == 101 && n3 == 102) || (n1 == 102 && n3 == 101)) {
		t.Fatalf("matched rows got n1=%d n3=%d, want {101,102}", n1, n3)
	}

	// UPDATE ... FROM ... RETURNING with volatile DEFAULT returns exact stored value.
	var retID, retN int64
	if err := conn.QueryRowContext(ctx, `UPDATE uf_vol SET n = DEFAULT FROM uf_vol_src WHERE uf_vol.id = uf_vol_src.id AND uf_vol.id = 1 RETURNING uf_vol.id, uf_vol.n`).Scan(&retID, &retN); err != nil {
		t.Fatalf("UPDATE FROM RETURNING volatile DEFAULT: %v", err)
	}
	if retID != 1 || retN != 103 {
		t.Fatalf("UPDATE FROM RETURNING got (%d, %d), want (1, 103)", retID, retN)
	}
	if err := conn.QueryRowContext(ctx, `SELECT n FROM uf_vol WHERE id = 1`).Scan(&n1); err != nil || n1 != retN {
		t.Fatalf("stored n=%d != returned n=%d (err=%v)", n1, retN, err)
	}

	// ON CONFLICT DO UPDATE with no conflict must not advance sequence.
	if _, err := conn.ExecContext(ctx, `INSERT INTO uf_vol (id, n) VALUES (10, 10) ON CONFLICT (id) DO UPDATE SET n = DEFAULT`); err != nil {
		t.Fatalf("ON CONFLICT non-conflicting insert: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('uf_vol_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval after non-conflicting insert: %v", err)
	}
	if cur != 103 {
		t.Fatalf("non-conflicting ON CONFLICT insert consumed sequence: currval=%d, want 103", cur)
	}

	// ON CONFLICT DO UPDATE on conflict advances sequence exactly once.
	if _, err := conn.ExecContext(ctx, `INSERT INTO uf_vol (id, n) VALUES (10, 999) ON CONFLICT (id) DO UPDATE SET n = DEFAULT`); err != nil {
		t.Fatalf("ON CONFLICT volatile DO UPDATE: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('uf_vol_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval after conflicting ON CONFLICT DO UPDATE: %v", err)
	}
	if cur != 104 {
		t.Fatalf("conflicting ON CONFLICT DO UPDATE currval=%d, want 104", cur)
	}
	if err := conn.QueryRowContext(ctx, `SELECT n FROM uf_vol WHERE id = 10`).Scan(&n); err != nil || n != 104 {
		t.Fatalf("uf_vol id=10 after ON CONFLICT DO UPDATE DEFAULT: n=%d err=%v, want 104", n, err)
	}
}

func TestColumnDefaultsUnaryNullPredicateRejected(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	for _, tc := range []struct {
		name string
		ddl  string
	}{
		{"is_null", `CREATE TABLE unary_is_null (b BOOLEAN DEFAULT (NULL IS NULL))`},
		{"is_not_null", `CREATE TABLE unary_is_not_null (b BOOLEAN DEFAULT (NULL IS NOT NULL))`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := db.ExecContext(ctx, tc.ddl); err != nil {
				t.Fatalf("unexpected error for %s: %v", tc.ddl, err)
			}
			tbl := "unary_is_null"
			want := true
			if tc.name == "is_not_null" {
				tbl = "unary_is_not_null"
				want = false
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO `+tbl+` DEFAULT VALUES`); err != nil {
				t.Fatalf("insert default into %s failed: %v", tbl, err)
			}
			var got bool
			if err := db.QueryRowContext(ctx, `SELECT b FROM `+tbl).Scan(&got); err != nil {
				t.Fatalf("select from %s failed: %v", tbl, err)
			}
			if got != want {
				t.Fatalf("%s: got %v, want %v", tbl, got, want)
			}
		})
	}
}

func TestColumnDefaultsQuotedDefaultIdentNotKeyword(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE quoted_def (id INT PRIMARY KEY, n INT DEFAULT 8)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO quoted_def (id, n) VALUES (1, "DEFAULT")`); err == nil {
		t.Fatal(`expected INSERT with quoted "DEFAULT" to fail instead of using column DEFAULT`)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO quoted_def (id, n) VALUES (1, 10)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE quoted_def SET n = "DEFAULT" WHERE id = 1`); err == nil {
		t.Fatal(`expected UPDATE with quoted "DEFAULT" to fail instead of using column DEFAULT`)
	}
	var n int64
	if err := db.QueryRowContext(ctx, `SELECT n FROM quoted_def WHERE id = 1`).Scan(&n); err != nil || n != 10 {
		t.Fatalf("row should remain unchanged at n=10, got n=%d err=%v", n, err)
	}
}

func TestColumnDefaultsJSONBUpdateSetDefault(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	const ddl = `CREATE TABLE jsonb_defs (
		id INT PRIMARY KEY,
		j_str JSONB NOT NULL DEFAULT '"hello"',
		j_numstr JSONB NOT NULL DEFAULT '"123"',
		j_obj JSONB NOT NULL DEFAULT '{"a":1}',
		j_null JSONB DEFAULT 'null'
	);`
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE jsonb_defs: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO jsonb_defs (id, j_str, j_numstr, j_obj, j_null) VALUES (1, '"x"', '"0"', '{}', '{"k":1}')`); err != nil {
		t.Fatalf("INSERT jsonb_defs: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE jsonb_defs SET j_str = DEFAULT, j_numstr = DEFAULT, j_obj = DEFAULT, j_null = DEFAULT WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE jsonb_defs SET DEFAULT: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO jsonb_defs (id) VALUES (2)`); err != nil {
		t.Fatalf("INSERT jsonb_defs omitted: %v", err)
	}
	var jStr, jNumStr any
	var jObj string
	var jNull stdsql.NullString
	var insStr, insNumStr any
	var insObj string
	var insNull stdsql.NullString
	if err := db.QueryRowContext(ctx, `SELECT j_str, j_numstr, j_obj, j_null FROM jsonb_defs WHERE id = 1`).Scan(&jStr, &jNumStr, &jObj, &jNull); err != nil {
		t.Fatalf("SELECT jsonb_defs updated: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT j_str, j_numstr, j_obj, j_null FROM jsonb_defs WHERE id = 2`).Scan(&insStr, &insNumStr, &insObj, &insNull); err != nil {
		t.Fatalf("SELECT jsonb_defs inserted: %v", err)
	}
	if s, ok := jStr.(string); !ok || s != "hello" {
		t.Fatalf("j_str = %#v (%T), want string %q", jStr, jStr, "hello")
	}
	if s, ok := jNumStr.(string); !ok || s != "123" {
		t.Fatalf("j_numstr = %#v (%T), want string %q", jNumStr, jNumStr, "123")
	}
	if jObj != `{"a":1}` {
		t.Fatalf("j_obj = %q, want %q", jObj, `{"a":1}`)
	}
	if jStr != insStr || jNumStr != insNumStr || jObj != insObj || jNull != insNull {
		t.Fatalf("UPDATE SET DEFAULT (%#v,%#v,%q,%+v) != INSERT omitted (%#v,%#v,%q,%+v)", jStr, jNumStr, jObj, jNull, insStr, insNumStr, insObj, insNull)
	}
	if jNull.Valid {
		t.Fatalf("j_null = %+v, want NULL", jNull)
	}
}

func TestColumnDefaultsUpdateReturningVolatileRejected(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('ret_vol_s', 20)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE ret_vol (id INT PRIMARY KEY, n INT NOT NULL DEFAULT nextval('ret_vol_s'), g INT GENERATED ALWAYS AS (n * 2) STORED NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE ret_vol: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO ret_vol (id, n) VALUES (1, 5)`); err != nil {
		t.Fatalf("INSERT ret_vol: %v", err)
	}
	// Zero-row match must not advance sequence.
	rows, err := conn.QueryContext(ctx, `UPDATE ret_vol SET n = DEFAULT WHERE id = 999 RETURNING id, n, g`)
	if err != nil {
		t.Fatalf("UPDATE RETURNING 0-row: %v", err)
	}
	if rows.Next() {
		t.Fatal("expected 0 rows from non-matching UPDATE RETURNING")
	}
	rows.Close()
	var cur int64
	if err := conn.QueryRowContext(ctx, `SELECT currval('ret_vol_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval after 0-row: %v", err)
	}
	if cur != 20 {
		t.Fatalf("0-row UPDATE RETURNING consumed sequence: currval=%d, want 20", cur)
	}

	// Single-row match evaluates volatile default once and returns exact persisted values.
	var retID, retN, retG int64
	if err := conn.QueryRowContext(ctx, `UPDATE ret_vol SET n = DEFAULT WHERE id = 1 RETURNING id, n, g`).Scan(&retID, &retN, &retG); err != nil {
		t.Fatalf("UPDATE RETURNING volatile DEFAULT: %v", err)
	}
	if retID != 1 || retN != 21 || retG != 42 {
		t.Fatalf("UPDATE RETURNING got (%d, %d, %d), want (1, 21, 42)", retID, retN, retG)
	}
	var storedN, storedG int64
	if err := conn.QueryRowContext(ctx, `SELECT n, g FROM ret_vol WHERE id = 1`).Scan(&storedN, &storedG); err != nil {
		t.Fatalf("SELECT ret_vol: %v", err)
	}
	if storedN != retN || storedG != retG {
		t.Fatalf("stored (%d, %d) != returned (%d, %d)", storedN, storedG, retN, retG)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('ret_vol_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval: %v", err)
	}
	if cur != 21 {
		t.Fatalf("UPDATE RETURNING volatile DEFAULT currval=%d, want 21", cur)
	}
}

func TestColumnDefaultsPartitionTimezoneDateBoundary(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	now := time.Now().UTC()
	utcDate := now.Format("2006-01-02")
	tzName := "Pacific/Honolulu"
	loc, err := time.LoadLocation(tzName)
	if err != nil {
		t.Fatal(err)
	}
	if now.In(loc).Format("2006-01-02") == utcDate {
		tzName = "Pacific/Kiritimati"
		loc, err = time.LoadLocation(tzName)
		if err != nil {
			t.Fatal(err)
		}
	}
	tzDate := now.In(loc).Format("2006-01-02")
	if tzDate == utcDate {
		t.Fatalf("expected %s date %q to differ from UTC date %q", tzName, tzDate, utcDate)
	}

	if _, err := db.ExecContext(ctx, `CREATE TABLE part_tz_p (d TEXT NOT NULL DEFAULT CURRENT_DATE, v INT) PARTITION BY LIST (d)`); err != nil {
		t.Fatalf("CREATE TABLE part_tz_p: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_tz_c PARTITION OF part_tz_p FOR VALUES IN ('`+utcDate+`')`); err != nil {
		t.Fatalf("CREATE TABLE part_tz_c: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_tz_p (d, v) VALUES ('`+utcDate+`', 1)`); err != nil {
		t.Fatalf("INSERT part_tz_p: %v", err)
	}

	zoneCtx := tdbsql.WithSessionParamLookup(ctx, func(key string) (string, bool) {
		return tzName, key == "timezone"
	})
	if _, err := db.ExecContext(zoneCtx, `UPDATE part_tz_p SET d = DEFAULT WHERE v = 1`); err == nil {
		t.Fatalf("expected UPDATE with session tz %s (date %s) into LIST partition (%s) to fail preflight", tzName, tzDate, utcDate)
	}
	var gotDate string
	if err := db.QueryRowContext(ctx, `SELECT d FROM part_tz_p WHERE v = 1`).Scan(&gotDate); err != nil {
		t.Fatalf("SELECT part_tz_p: %v", err)
	}
	if gotDate != utcDate {
		t.Fatalf("row date mutated to %q despite failed preflight, want %q", gotDate, utcDate)
	}
}

func TestColumnDefaultsPartitionedUpdateParentSchemaWins(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('att_vol_s', 99)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE ps_parent (id INT NOT NULL, v INT DEFAULT 7) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE ps_parent: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE ps_c_diff (id INT NOT NULL, v INT DEFAULT 8)`); err != nil {
		t.Fatalf("CREATE TABLE ps_c_diff: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE ps_c_none (id INT NOT NULL, v INT)`); err != nil {
		t.Fatalf("CREATE TABLE ps_c_none: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE ps_c_vol (id INT NOT NULL, v INT DEFAULT nextval('att_vol_s'))`); err != nil {
		t.Fatalf("CREATE TABLE ps_c_vol: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `ALTER TABLE ps_parent ATTACH PARTITION ps_c_diff FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("ATTACH ps_c_diff: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `ALTER TABLE ps_parent ATTACH PARTITION ps_c_none FOR VALUES FROM (10) TO (20)`); err != nil {
		t.Fatalf("ATTACH ps_c_none: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `ALTER TABLE ps_parent ATTACH PARTITION ps_c_vol FOR VALUES FROM (20) TO (30)`); err != nil {
		t.Fatalf("ATTACH ps_c_vol: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO ps_parent (id, v) VALUES (1, 100), (11, 200), (21, 300)`); err != nil {
		t.Fatalf("INSERT ps_parent: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE ps_parent SET v = DEFAULT`); err != nil {
		t.Fatalf("UPDATE ps_parent SET v = DEFAULT: %v", err)
	}
	for _, id := range []int{1, 11, 21} {
		var v int64
		if err := conn.QueryRowContext(ctx, `SELECT v FROM ps_parent WHERE id = $1`, id).Scan(&v); err != nil {
			t.Fatalf("SELECT id=%d: %v", id, err)
		}
		if v != 7 {
			t.Fatalf("id=%d got v=%d, want parent default 7", id, v)
		}
	}
	var cur int64
	if err := conn.QueryRowContext(ctx, `SELECT currval('att_vol_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval: %v", err)
	}
	if cur != 99 {
		t.Fatalf("child volatile default ran despite parent default: currval=%d, want 99", cur)
	}
}

func TestColumnDefaultsNestedTemporalJSONBVolatileAndDivPow(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 1. Nested temporal expressions allowed when root result matches column type.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE nested_temp (id INT PRIMARY KEY, eq_date BOOLEAN NOT NULL DEFAULT (CURRENT_DATE = CURRENT_DATE), eq_now BOOLEAN NOT NULL DEFAULT (NOW() = NOW()))`); err != nil {
		t.Fatalf("CREATE TABLE nested_temp: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO nested_temp (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT nested_temp: %v", err)
	}
	var eqDate, eqNow bool
	if err := conn.QueryRowContext(ctx, `SELECT eq_date, eq_now FROM nested_temp WHERE id = 1`).Scan(&eqDate, &eqNow); err != nil {
		t.Fatalf("SELECT nested_temp: %v", err)
	}
	if !eqDate || !eqNow {
		t.Fatalf("nested temporal defaults got (%v, %v), want (true, true)", eqDate, eqNow)
	}
	// Standalone incompatible temporal default remains rejected.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE bad_int_now (id INT PRIMARY KEY, x INT DEFAULT NOW())`); err == nil {
		t.Fatal("expected INT DEFAULT NOW() to remain rejected")
	}

	// 2. JSONB volatile default works on both INSERT and UPDATE SET DEFAULT.
	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('jsonb_seq_s', 30)`).Scan(&sv); err != nil {
		t.Fatalf("setval jsonb_seq_s: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE jsonb_vol (id INT PRIMARY KEY, j JSONB NOT NULL DEFAULT nextval('jsonb_seq_s'))`); err != nil {
		t.Fatalf("CREATE TABLE jsonb_vol: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO jsonb_vol (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT jsonb_vol: %v", err)
	}
	var gotJ string
	if err := conn.QueryRowContext(ctx, `SELECT j FROM jsonb_vol WHERE id = 1`).Scan(&gotJ); err != nil {
		t.Fatalf("SELECT jsonb_vol insert: %v", err)
	}
	if gotJ != "31" {
		t.Fatalf("INSERT jsonb_vol got %q, want %q", gotJ, "31")
	}
	if _, err := conn.ExecContext(ctx, `UPDATE jsonb_vol SET j = DEFAULT WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE jsonb_vol SET DEFAULT: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT j FROM jsonb_vol WHERE id = 1`).Scan(&gotJ); err != nil {
		t.Fatalf("SELECT jsonb_vol update: %v", err)
	}
	if gotJ != "32" {
		t.Fatalf("UPDATE jsonb_vol got %q, want %q", gotJ, "32")
	}

	// 3. OpDiv and OpPow infer RowColFloat64; ALTER TYPE to BIGINT rejects without advancing sequence.
	if err := conn.QueryRowContext(ctx, `SELECT setval('div_seq_s', 50)`).Scan(&sv); err != nil {
		t.Fatalf("setval div_seq_s: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE div_vol (id INT PRIMARY KEY, d DOUBLE PRECISION DEFAULT (nextval('div_seq_s') / 2))`); err != nil {
		t.Fatalf("CREATE TABLE div_vol: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `ALTER TABLE div_vol ALTER COLUMN d TYPE BIGINT`); err == nil {
		t.Fatal("expected ALTER TYPE DOUBLE PRECISION -> BIGINT on (nextval / 2) to fail")
	} else if !strings.Contains(err.Error(), "DROP DEFAULT") {
		t.Fatalf("expected DROP DEFAULT hint, got: %v", err)
	}
	var cur int64
	if err := conn.QueryRowContext(ctx, `SELECT currval('div_seq_s')`).Scan(&cur); err != nil {
		t.Fatalf("currval div_seq_s: %v", err)
	}
	if cur != 50 {
		t.Fatalf("failed ALTER TYPE BIGINT advanced sequence: currval=%d, want 50", cur)
	}
}

func TestColumnDefaultsShowCreateCurrentDateTimestampAndUnknownFunc(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	// 1. SHOW CREATE TABLE preserves DEFAULT clause.
	if _, err := db.ExecContext(ctx, `CREATE TABLE show_def (id INT PRIMARY KEY, n INT NOT NULL DEFAULT 7, tag TEXT DEFAULT 'general')`); err != nil {
		t.Fatalf("CREATE TABLE show_def: %v", err)
	}
	var showTbl, showDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE show_def`).Scan(&showTbl, &showDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE show_def: %v", err)
	}
	if !strings.Contains(showDDL, "DEFAULT 7") || !strings.Contains(showDDL, "DEFAULT 'general'") {
		t.Fatalf("SHOW CREATE TABLE missing DEFAULT clauses: %s", showDDL)
	}

	// 2. CURRENT_DATE on TIMESTAMP / TIMESTAMPTZ coerces to session-local midnight.
	zoneCtx := tdbsql.WithSessionParamLookup(ctx, func(key string) (string, bool) {
		return "America/New_York", key == "timezone"
	})
	if _, err := db.ExecContext(ctx, `CREATE TABLE curdate_ts (id INT PRIMARY KEY, d DATE NOT NULL DEFAULT CURRENT_DATE, ts TIMESTAMP NOT NULL DEFAULT CURRENT_DATE, tstz TIMESTAMPTZ NOT NULL DEFAULT CURRENT_DATE)`); err != nil {
		t.Fatalf("CREATE TABLE curdate_ts: %v", err)
	}
	if _, err := db.ExecContext(zoneCtx, `INSERT INTO curdate_ts (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT curdate_ts: %v", err)
	}
	var d, ts, tstz string
	if err := db.QueryRowContext(ctx, `SELECT d, ts, tstz FROM curdate_ts WHERE id = 1`).Scan(&d, &ts, &tstz); err != nil {
		t.Fatalf("SELECT curdate_ts: %v", err)
	}
	if wantTS := d + " 00:00:00"; ts != wantTS {
		t.Fatalf("TIMESTAMP DEFAULT CURRENT_DATE = %q, want %q", ts, wantTS)
	}
	tstzRe := regexp.MustCompile(`^` + regexp.QuoteMeta(d) + ` 00:00:00[+-]\d{2}(:\d{2})?$`)
	if !tstzRe.MatchString(tstz) {
		t.Fatalf("TIMESTAMPTZ DEFAULT CURRENT_DATE = %q, want midnight with timezone offset for %s", tstz, d)
	}

	// 3. Unknown function in DEFAULT rejected at CREATE TABLE time.
	if _, err := db.ExecContext(ctx, `CREATE TABLE bad_fn_def (id INT PRIMARY KEY, v TEXT DEFAULT unknown_fn())`); err == nil {
		t.Fatal("expected unknown_fn() in DEFAULT to be rejected at CREATE TABLE time")
	} else if !strings.Contains(err.Error(), "DEFAULT") {
		t.Fatalf("expected DEFAULT-labeled error for unknown_fn(), got: %v", err)
	}
}

func TestColumnDefaultsNestedIntrinsicTemporalAndVolatileArity(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	// 1. Nested NOW() and CURRENT_DATE retain intrinsic types inside CASE on a DATE column.
	if _, err := db.ExecContext(ctx, `CREATE TABLE nested_intrinsic (id INT PRIMARY KEY, d DATE NOT NULL DEFAULT CASE WHEN NOW()::TEXT = CURRENT_DATE::TEXT THEN '2000-01-01' ELSE '2001-01-01' END)`); err != nil {
		t.Fatalf("CREATE TABLE nested_intrinsic: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO nested_intrinsic (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT nested_intrinsic: %v", err)
	}
	var gotDate string
	if err := db.QueryRowContext(ctx, `SELECT d FROM nested_intrinsic WHERE id = 1`).Scan(&gotDate); err != nil {
		t.Fatalf("SELECT nested_intrinsic: %v", err)
	}
	if gotDate != "2001-01-01" {
		t.Fatalf("nested NOW() vs CURRENT_DATE CASE got %q, want '2001-01-01'", gotDate)
	}

	// 2. Malformed volatile function arity rejected at CREATE TABLE time.
	for _, tc := range []struct {
		name string
		ddl  string
	}{
		{"nextval_0_args", `CREATE TABLE bad_nv0 (id INT PRIMARY KEY, v INT DEFAULT nextval())`},
		{"setval_0_args", `CREATE TABLE bad_sv0 (id INT PRIMARY KEY, v INT DEFAULT setval())`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := db.ExecContext(ctx, tc.ddl)
			if err == nil {
				t.Fatalf("expected %s to be rejected at CREATE TABLE time", tc.ddl)
			}
			if !strings.Contains(err.Error(), "DEFAULT") {
				t.Fatalf("expected DEFAULT-labeled error for %s, got: %v", tc.name, err)
			}
		})
	}
}

func TestColumnDefaultsLiteralMismatchCommentAndTxReturning(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	// 1. Incompatible literals rejected at CREATE TABLE time.
	for _, tc := range []struct {
		name string
		ddl  string
	}{
		{"int_bool", `CREATE TABLE bad_lit_bool (id INT PRIMARY KEY, n INT DEFAULT TRUE)`},
		{"int_str", `CREATE TABLE bad_lit_str (id INT PRIMARY KEY, n INT DEFAULT 'bad')`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := db.ExecContext(ctx, tc.ddl); err == nil {
				t.Fatalf("expected %s to fail at CREATE TABLE time", tc.ddl)
			} else if !strings.Contains(err.Error(), "DEFAULT") {
				t.Fatalf("expected DEFAULT-labeled error, got: %v", err)
			}
		})
	}

	// 2. Trailing line comment stripped from persisted DefaultExpr; SHOW CREATE TABLE stays valid.
	if _, err := db.ExecContext(ctx, "CREATE TABLE comment_def (n INT DEFAULT 1 -- note\n NOT NULL, t TEXT DEFAULT '--keep')"); err != nil {
		t.Fatalf("CREATE TABLE comment_def: %v", err)
	}
	var tbl, showDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE comment_def`).Scan(&tbl, &showDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE comment_def: %v", err)
	}
	if strings.Contains(showDDL, "-- note") {
		t.Fatalf("SHOW CREATE TABLE leaked line comment: %s", showDDL)
	}
	if !strings.Contains(showDDL, "DEFAULT 1") || !strings.Contains(showDDL, "DEFAULT '--keep'") {
		t.Fatalf("SHOW CREATE TABLE missing expected defaults: %s", showDDL)
	}
	replayDDL := strings.Replace(showDDL, "CREATE TABLE comment_def ", "CREATE TABLE comment_def_replay ", 1)
	if _, err := db.ExecContext(ctx, replayDDL); err != nil {
		t.Fatalf("replay SHOW CREATE TABLE %q failed: %v", replayDDL, err)
	}

	// 3. Transactional partitioned UPDATE ... SET DEFAULT RETURNING uses parent default.
	if _, err := db.ExecContext(ctx, `CREATE TABLE p_tx_ret (id INT NOT NULL, v INT DEFAULT 7) PARTITION BY RANGE (id)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE p_tx_ret_c (id INT NOT NULL, v INT DEFAULT 8)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE p_tx_ret ATTACH PARTITION p_tx_ret_c FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO p_tx_ret (id, v) VALUES (1, 100)`); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var retV int64
	if err := tx.QueryRowContext(ctx, `UPDATE p_tx_ret SET v = DEFAULT WHERE id = 1 RETURNING v`).Scan(&retV); err != nil {
		tx.Rollback()
		t.Fatalf("tx partitioned UPDATE RETURNING: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if retV != 7 {
		t.Fatalf("tx partitioned UPDATE RETURNING got %d, want parent default 7", retV)
	}
}

func TestColumnDefaultsCommentTokensDollarQuoteAndReplay(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// 1. Block comment token separation (10-/**/-2 == 12) and dollar-quoted string preservation ($$a/*b*/c$$),
	//    persisted across database reopen.
	db1 := colDefOpenDB(t, dir)
	const ddl = `CREATE TABLE tok_def (
		id INT PRIMARY KEY,
		n INT NOT NULL DEFAULT 10-/**/-2,
		s TEXT NOT NULL DEFAULT $$a/*b*/c$$
	);`
	if _, err := db1.ExecContext(ctx, ddl); err != nil {
		db1.Close()
		t.Fatalf("CREATE TABLE tok_def: %v", err)
	}
	if _, err := db1.ExecContext(ctx, `INSERT INTO tok_def (id) VALUES (1)`); err != nil {
		db1.Close()
		t.Fatalf("INSERT tok_def 1: %v", err)
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("close db1: %v", err)
	}

	db2 := colDefOpenDB(t, dir)
	defer db2.Close()
	if _, err := db2.ExecContext(ctx, `INSERT INTO tok_def (id) VALUES (2)`); err != nil {
		t.Fatalf("INSERT tok_def 2 after reopen: %v", err)
	}
	for _, id := range []int{1, 2} {
		var n int64
		var s string
		if err := db2.QueryRowContext(ctx, `SELECT n, s FROM tok_def WHERE id = $1`, id).Scan(&n, &s); err != nil {
			t.Fatalf("SELECT id=%d: %v", id, err)
		}
		if n != 12 {
			t.Fatalf("id=%d n = %d, want 12 (10-/**/-2 must not collapse to 10--2)", id, n)
		}
		if s != "a/*b*/c" {
			t.Fatalf("id=%d s = %q, want %q", id, s, "a/*b*/c")
		}
	}

	// 2. Compound temporal defaults coerce final result to destination column type and precision
	//    on both INSERT and UPDATE SET DEFAULT.
	const compDDL = `CREATE TABLE comp_temp_coerce (
		id INT PRIMARY KEY,
		d_now DATE NOT NULL DEFAULT COALESCE(NOW(), NOW()),
		d_cd DATE NOT NULL DEFAULT COALESCE(CURRENT_DATE, CURRENT_DATE),
		ts_cd TIMESTAMP NOT NULL DEFAULT COALESCE(CURRENT_DATE, CURRENT_DATE),
		ts0_now TIMESTAMP(0) NOT NULL DEFAULT COALESCE(NOW(), NOW()),
		tstz0_ct TIMESTAMPTZ(0) NOT NULL DEFAULT COALESCE(CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
	);`
	if _, err := db2.ExecContext(ctx, compDDL); err != nil {
		t.Fatalf("CREATE TABLE comp_temp_coerce: %v", err)
	}
	if _, err := db2.ExecContext(ctx, `INSERT INTO comp_temp_coerce (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT comp_temp_coerce: %v", err)
	}
	dateRe := regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)
	tsMidnightRe := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} 00:00:00$`)
	ts0Re := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$`)
	tstz0Re := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}[+-]\d{2}(:\d{2})?$`)
	checkCompRow := func(label string) {
		t.Helper()
		var dNow, dCD, tsCD, ts0Now, tstz0CT string
		if err := db2.QueryRowContext(ctx, `SELECT d_now, d_cd, ts_cd, ts0_now, tstz0_ct FROM comp_temp_coerce WHERE id = 1`).Scan(&dNow, &dCD, &tsCD, &ts0Now, &tstz0CT); err != nil {
			t.Fatalf("%s SELECT: %v", label, err)
		}
		if !dateRe.MatchString(dNow) {
			t.Fatalf("%s d_now = %q, want YYYY-MM-DD", label, dNow)
		}
		if !dateRe.MatchString(dCD) {
			t.Fatalf("%s d_cd = %q, want YYYY-MM-DD", label, dCD)
		}
		if !tsMidnightRe.MatchString(tsCD) {
			t.Fatalf("%s ts_cd = %q, want YYYY-MM-DD 00:00:00", label, tsCD)
		}
		if !ts0Re.MatchString(ts0Now) {
			t.Fatalf("%s ts0_now = %q, want YYYY-MM-DD HH:MM:SS", label, ts0Now)
		}
		if !tstz0Re.MatchString(tstz0CT) {
			t.Fatalf("%s tstz0_ct = %q, want YYYY-MM-DD HH:MM:SS±TZ", label, tstz0CT)
		}
	}
	checkCompRow("INSERT")
	if _, err := db2.ExecContext(ctx, `UPDATE comp_temp_coerce SET d_now = DEFAULT, d_cd = DEFAULT, ts_cd = DEFAULT, ts0_now = DEFAULT, tstz0_ct = DEFAULT WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE comp_temp_coerce SET DEFAULT: %v", err)
	}
	checkCompRow("UPDATE")

	// 3. SHOW CREATE TABLE preserves declared temporal types and precision across replay.
	const srcDDL = `CREATE TABLE show_temp_src (
		id INT PRIMARY KEY,
		d_col DATE NOT NULL DEFAULT NOW(),
		ts_col TIMESTAMP NOT NULL DEFAULT CURRENT_DATE,
		ts0_col TIMESTAMP(0) NOT NULL DEFAULT NOW(),
		tstz0_col TIMESTAMPTZ(0) NOT NULL DEFAULT NOW()
	);`
	if _, err := db2.ExecContext(ctx, srcDDL); err != nil {
		t.Fatalf("CREATE TABLE show_temp_src: %v", err)
	}
	var tbl, showDDL string
	if err := db2.QueryRowContext(ctx, `SHOW CREATE TABLE show_temp_src`).Scan(&tbl, &showDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE show_temp_src: %v", err)
	}
	for _, want := range []string{"DATE NOT NULL DEFAULT NOW()", "TIMESTAMP NOT NULL DEFAULT CURRENT_DATE", "TIMESTAMP(0) NOT NULL DEFAULT NOW()", "TIMESTAMPTZ(0) NOT NULL DEFAULT NOW()"} {
		if !strings.Contains(showDDL, want) {
			t.Fatalf("SHOW CREATE TABLE %q missing %q", showDDL, want)
		}
	}
	replayDDL := strings.Replace(showDDL, "CREATE TABLE show_temp_src ", "CREATE TABLE show_temp_dst ", 1)
	if _, err := db2.ExecContext(ctx, replayDDL); err != nil {
		t.Fatalf("replay %q failed: %v", replayDDL, err)
	}
	if _, err := db2.ExecContext(ctx, `INSERT INTO show_temp_dst (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT show_temp_dst: %v", err)
	}
	var dCol, tsCol, ts0Col, tstz0Col string
	if err := db2.QueryRowContext(ctx, `SELECT d_col, ts_col, ts0_col, tstz0_col FROM show_temp_dst WHERE id = 1`).Scan(&dCol, &tsCol, &ts0Col, &tstz0Col); err != nil {
		t.Fatalf("SELECT show_temp_dst: %v", err)
	}
	if !dateRe.MatchString(dCol) {
		t.Fatalf("replayed d_col = %q, want YYYY-MM-DD", dCol)
	}
	if !tsMidnightRe.MatchString(tsCol) {
		t.Fatalf("replayed ts_col = %q, want YYYY-MM-DD 00:00:00", tsCol)
	}
	if !ts0Re.MatchString(ts0Col) {
		t.Fatalf("replayed ts0_col = %q, want YYYY-MM-DD HH:MM:SS", ts0Col)
	}
	if !tstz0Re.MatchString(tstz0Col) {
		t.Fatalf("replayed tstz0_col = %q, want YYYY-MM-DD HH:MM:SS±TZ", tstz0Col)
	}
}

func TestColumnDefaultsDSTWallClockInvalidTemporalCompoundTypeAndZeroMatchNotNull(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	// 1. Naive TIMESTAMP preserves wall-clock time during America/New_York DST gap.
	nyCtx := tdbsql.WithSessionParamLookup(ctx, func(key string) (string, bool) {
		return "America/New_York", key == "timezone"
	})
	if _, err := db.ExecContext(ctx, `CREATE TABLE dst_ts (id INT PRIMARY KEY, ts TIMESTAMP NOT NULL DEFAULT '2024-03-10 02:30:00')`); err != nil {
		t.Fatalf("CREATE TABLE dst_ts: %v", err)
	}
	if _, err := db.ExecContext(nyCtx, `INSERT INTO dst_ts (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT dst_ts: %v", err)
	}
	var gotTS string
	if err := db.QueryRowContext(ctx, `SELECT ts FROM dst_ts WHERE id = 1`).Scan(&gotTS); err != nil {
		t.Fatalf("SELECT dst_ts: %v", err)
	}
	if gotTS != "2024-03-10 02:30:00" {
		t.Fatalf("DST wall-clock shifted: got %q, want %q", gotTS, "2024-03-10 02:30:00")
	}
	if _, err := db.ExecContext(nyCtx, `UPDATE dst_ts SET ts = DEFAULT WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE dst_ts SET DEFAULT: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT ts FROM dst_ts WHERE id = 1`).Scan(&gotTS); err != nil {
		t.Fatalf("SELECT dst_ts after update: %v", err)
	}
	if gotTS != "2024-03-10 02:30:00" {
		t.Fatalf("DST wall-clock shifted after UPDATE: got %q, want %q", gotTS, "2024-03-10 02:30:00")
	}

	// 2. Malformed temporal default rejected at CREATE TABLE time.
	for _, ddl := range []string{
		`CREATE TABLE bad_date_def (id INT PRIMARY KEY, d DATE DEFAULT 'bad')`,
		`CREATE TABLE bad_ts_def (id INT PRIMARY KEY, ts TIMESTAMP DEFAULT 'not-a-timestamp')`,
	} {
		if _, err := db.ExecContext(ctx, ddl); err == nil {
			t.Fatalf("expected %s to fail at CREATE TABLE time", ddl)
		} else if !strings.Contains(err.Error(), "DEFAULT") {
			t.Fatalf("expected DEFAULT-labeled error for %s, got: %v", ddl, err)
		}
	}

	// 3. Incompatible deterministic compound default rejected at CREATE TABLE time.
	if _, err := db.ExecContext(ctx, `CREATE TABLE bad_compound_type (id INT PRIMARY KEY, n INT DEFAULT (TRUE AND FALSE))`); err == nil {
		t.Fatal("expected INT DEFAULT (TRUE AND FALSE) to fail at CREATE TABLE time")
	} else if !strings.Contains(err.Error(), "DEFAULT") {
		t.Fatalf("expected DEFAULT-labeled error, got: %v", err)
	}

	// 4. Zero-match UPDATE ... SET n = DEFAULT on NOT NULL DEFAULT NULL succeeds with 0 rows affected;
	//    matching UPDATE still rejects with NOT NULL error.
	if _, err := db.ExecContext(ctx, `CREATE TABLE nn_null_upd (id INT PRIMARY KEY, n INT NOT NULL DEFAULT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE nn_null_upd: %v", err)
	}
	res, err := db.ExecContext(ctx, `UPDATE nn_null_upd SET n = DEFAULT WHERE id = 1`)
	if err != nil {
		t.Fatalf("zero-match point UPDATE on NOT NULL DEFAULT NULL failed: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("expected 0 rows affected, got %d", n)
	}
	res, err = db.ExecContext(ctx, `UPDATE nn_null_upd SET n = DEFAULT WHERE id > 0`)
	if err != nil {
		t.Fatalf("zero-match scan UPDATE on NOT NULL DEFAULT NULL failed: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("expected 0 rows affected, got %d", n)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO nn_null_upd (id, n) VALUES (1, 42)`); err != nil {
		t.Fatalf("INSERT nn_null_upd: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE nn_null_upd SET n = DEFAULT WHERE id = 1`); err == nil {
		t.Fatal("expected matching UPDATE on NOT NULL DEFAULT NULL to fail")
	} else if !strings.Contains(err.Error(), "NOT NULL") {
		t.Fatalf("expected NOT NULL error, got: %v", err)
	}

	// 5. Partitioned UPDATE ... FROM rejects parent column DEFAULT even when child has no default.
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_upd_from_parent (id INT PRIMARY KEY, v INT DEFAULT 7) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_upd_from_parent: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_upd_from_child (id INT PRIMARY KEY, v INT)`); err != nil {
		t.Fatalf("CREATE TABLE part_upd_from_child: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE part_upd_from_parent ATTACH PARTITION part_upd_from_child FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("ATTACH PARTITION part_upd_from_child: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_upd_from_src (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE part_upd_from_src: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_upd_from_parent (id, v) VALUES (1, 10)`); err != nil {
		t.Fatalf("INSERT part_upd_from_parent: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_upd_from_src (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT part_upd_from_src: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE part_upd_from_parent SET v = DEFAULT FROM part_upd_from_src WHERE part_upd_from_parent.id = part_upd_from_src.id`); err != nil {
		t.Fatalf("partitioned UPDATE ... FROM with parent DEFAULT failed: %v", err)
	}
	var gotV int64
	if err := db.QueryRowContext(ctx, `SELECT v FROM part_upd_from_parent WHERE id = 1`).Scan(&gotV); err != nil {
		t.Fatalf("SELECT part_upd_from_parent: %v", err)
	}
	if gotV != 7 {
		t.Fatalf("partitioned UPDATE ... FROM with parent DEFAULT: got v=%d, want 7", gotV)
	}
}

func TestColumnDefaultsCurrentDatabaseAndVolatileTypeCheck(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	// 1. current_database() default reflects WithDatabaseName on INSERT and UPDATE SET DEFAULT.
	appCtx := tdbsql.WithDatabaseName(ctx, "appdb")
	if _, err := db.ExecContext(appCtx, `CREATE TABLE curdb_def (id INT PRIMARY KEY, dbname TEXT NOT NULL DEFAULT current_database())`); err != nil {
		t.Fatalf("CREATE TABLE curdb_def: %v", err)
	}
	if _, err := db.ExecContext(appCtx, `INSERT INTO curdb_def (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT curdb_def omitted: %v", err)
	}
	if _, err := db.ExecContext(appCtx, `INSERT INTO curdb_def (id, dbname) VALUES (2, DEFAULT)`); err != nil {
		t.Fatalf("INSERT curdb_def explicit DEFAULT: %v", err)
	}
	if _, err := db.ExecContext(appCtx, `UPDATE curdb_def SET dbname = 'other' WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE curdb_def literal: %v", err)
	}
	if _, err := db.ExecContext(appCtx, `UPDATE curdb_def SET dbname = DEFAULT WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE curdb_def DEFAULT: %v", err)
	}
	for _, id := range []int{1, 2} {
		var gotDB string
		if err := db.QueryRowContext(appCtx, `SELECT dbname FROM curdb_def WHERE id = $1`, id).Scan(&gotDB); err != nil {
			t.Fatalf("SELECT curdb_def id=%d: %v", id, err)
		}
		if gotDB != "appdb" {
			t.Fatalf("curdb_def id=%d got %q, want %q", id, gotDB, "appdb")
		}
	}

	// 2. Incompatible volatile defaults rejected statically at CREATE TABLE without executing them.
	for _, ddl := range []string{
		`CREATE TABLE bad_vol_uuid (id INT PRIMARY KEY, v INT DEFAULT gen_random_uuid())`,
		`CREATE TABLE bad_vol_seq (id INT PRIMARY KEY, b BOOLEAN DEFAULT nextval('ddl_vol_seq'))`,
	} {
		if _, err := db.ExecContext(ctx, ddl); err == nil {
			t.Fatalf("expected %s to fail at CREATE TABLE time", ddl)
		} else if !strings.Contains(err.Error(), "incompatible") {
			t.Fatalf("expected incompatible error for %s, got: %v", ddl, err)
		}
	}
}

func TestColumnDefaultsPartitionedAndReturningNullDefaultAndAtthasdef(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	// 1. Partitioned UPDATE on NOT NULL DEFAULT NULL: zero-match succeeds, matching fails NOT NULL.
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_nn_null (id INT PRIMARY KEY, n INT NOT NULL DEFAULT NULL) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_nn_null: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_nn_null_p1 PARTITION OF part_nn_null FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE part_nn_null_p1: %v", err)
	}
	res, err := db.ExecContext(ctx, `UPDATE part_nn_null SET n = DEFAULT WHERE id = 3`)
	if err != nil {
		t.Fatalf("zero-match partitioned UPDATE on NOT NULL DEFAULT NULL failed: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("expected 0 rows affected, got %d", n)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_nn_null (id, n) VALUES (3, 11)`); err != nil {
		t.Fatalf("INSERT part_nn_null: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE part_nn_null SET n = DEFAULT WHERE id = 3`); err == nil {
		t.Fatal("expected matching partitioned UPDATE on NOT NULL DEFAULT NULL to fail")
	} else if !strings.Contains(err.Error(), "NOT NULL") {
		t.Fatalf("expected NOT NULL error, got: %v", err)
	}

	// 2. UPDATE ... RETURNING on NOT NULL DEFAULT NULL: zero-match succeeds, matching fails NOT NULL.
	if _, err := db.ExecContext(ctx, `CREATE TABLE nn_ret (id INT PRIMARY KEY, n INT NOT NULL DEFAULT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE nn_ret: %v", err)
	}
	rows, err := db.QueryContext(ctx, `UPDATE nn_ret SET n = DEFAULT WHERE id = 3 RETURNING n`)
	if err != nil {
		t.Fatalf("zero-match UPDATE ... RETURNING on NOT NULL DEFAULT NULL failed: %v", err)
	}
	if rows.Next() {
		rows.Close()
		t.Fatal("expected 0 returned rows")
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close rows: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO nn_ret (id, n) VALUES (3, 22)`); err != nil {
		t.Fatalf("INSERT nn_ret: %v", err)
	}
	if _, err := db.QueryContext(ctx, `UPDATE nn_ret SET n = DEFAULT WHERE id = 3 RETURNING n`); err == nil {
		t.Fatal("expected matching UPDATE ... RETURNING on NOT NULL DEFAULT NULL to fail")
	} else if !strings.Contains(err.Error(), "NOT NULL") {
		t.Fatalf("expected NOT NULL error, got: %v", err)
	}

	// 3. pg_attribute.atthasdef matches information_schema.columns.column_default across CREATE and DROP DEFAULT.
	if _, err := db.ExecContext(ctx, `CREATE TABLE attr_def_chk (id INT PRIMARY KEY, v INT DEFAULT 7, plain INT)`); err != nil {
		t.Fatalf("CREATE TABLE attr_def_chk: %v", err)
	}
	var hasDefV, hasDefPlain bool
	if err := db.QueryRowContext(ctx, `SELECT a.atthasdef FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid WHERE c.relname = 'attr_def_chk' AND a.attname = 'v'`).Scan(&hasDefV); err != nil {
		t.Fatalf("query atthasdef v: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT a.atthasdef FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid WHERE c.relname = 'attr_def_chk' AND a.attname = 'plain'`).Scan(&hasDefPlain); err != nil {
		t.Fatalf("query atthasdef plain: %v", err)
	}
	if !hasDefV || hasDefPlain {
		t.Fatalf("unexpected atthasdef before DROP DEFAULT: v=%v plain=%v", hasDefV, hasDefPlain)
	}
	var colDef stdsql.NullString
	if err := db.QueryRowContext(ctx, `SELECT column_default FROM information_schema.columns WHERE table_name = 'attr_def_chk' AND column_name = 'v'`).Scan(&colDef); err != nil {
		t.Fatalf("query column_default v: %v", err)
	}
	if !colDef.Valid || colDef.String != "7" {
		t.Fatalf("unexpected column_default before DROP DEFAULT: %+v", colDef)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE attr_def_chk ALTER COLUMN v DROP DEFAULT`); err != nil {
		t.Fatalf("DROP DEFAULT: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT a.atthasdef FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid WHERE c.relname = 'attr_def_chk' AND a.attname = 'v'`).Scan(&hasDefV); err != nil {
		t.Fatalf("query atthasdef v after DROP DEFAULT: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT column_default FROM information_schema.columns WHERE table_name = 'attr_def_chk' AND column_name = 'v'`).Scan(&colDef); err != nil {
		t.Fatalf("query column_default v after DROP DEFAULT: %v", err)
	}
	if hasDefV || colDef.Valid {
		t.Fatalf("expected atthasdef=false and column_default=NULL after DROP DEFAULT, got atthasdef=%v column_default=%+v", hasDefV, colDef)
	}
}

func TestColumnDefaultsEnumAndDomainCastDefault(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TYPE mood AS ENUM ('happy', 'sad')`); err != nil {
		t.Fatalf("CREATE TYPE mood: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE mood_tbl (id INT PRIMARY KEY, m mood NOT NULL DEFAULT 'happy'::mood)`); err != nil {
		t.Fatalf("CREATE TABLE mood_tbl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO mood_tbl (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT mood_tbl: %v", err)
	}
	var m string
	if err := db.QueryRowContext(ctx, `SELECT m FROM mood_tbl WHERE id = 1`).Scan(&m); err != nil {
		t.Fatalf("SELECT mood_tbl: %v", err)
	}
	if m != "happy" {
		t.Fatalf("mood default = %q, want 'happy'", m)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE mood_bad (id INT PRIMARY KEY, m mood NOT NULL DEFAULT 'angry'::mood)`); err == nil {
		t.Fatal("expected invalid enum cast default to fail")
	}

	if _, err := db.ExecContext(ctx, `CREATE DOMAIN pos_score AS INT CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN pos_score: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE score_tbl (id INT PRIMARY KEY, s pos_score NOT NULL DEFAULT 5::pos_score)`); err != nil {
		t.Fatalf("CREATE TABLE score_tbl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO score_tbl (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT score_tbl: %v", err)
	}
	var s int64
	if err := db.QueryRowContext(ctx, `SELECT s FROM score_tbl WHERE id = 1`).Scan(&s); err != nil {
		t.Fatalf("SELECT score_tbl: %v", err)
	}
	if s != 5 {
		t.Fatalf("domain default = %d, want 5", s)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE score_bad (id INT PRIMARY KEY, s pos_score NOT NULL DEFAULT (-1)::pos_score)`); err == nil {
		t.Fatal("expected invalid domain cast default to fail")
	}
}

func TestColumnDefaultsVolatileUpdateChunkAtomicity(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr, tdbsql.WithDMLChunkSize(1)))
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('vol_chunk_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	const ddl = `CREATE TABLE vol_chunk_tbl (
		id INT PRIMARY KEY,
		v INT NOT NULL DEFAULT CASE WHEN nextval('vol_chunk_s') = 2 THEN NULL ELSE 1 END
	);`
	if _, err := conn.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE vol_chunk_tbl: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO vol_chunk_tbl (id, v) VALUES (1, 10), (2, 20)`); err != nil {
		t.Fatalf("INSERT vol_chunk_tbl: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE vol_chunk_tbl SET v = DEFAULT`); err == nil {
		t.Fatal("expected UPDATE with volatile default failing on second chunk to return an error")
	} else if !strings.Contains(err.Error(), "NOT NULL") {
		t.Fatalf("expected NOT NULL error, got: %v", err)
	}
	var v1, v2 int64
	if err := conn.QueryRowContext(ctx, `SELECT v FROM vol_chunk_tbl WHERE id = 1`).Scan(&v1); err != nil {
		t.Fatalf("SELECT id=1: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT v FROM vol_chunk_tbl WHERE id = 2`).Scan(&v2); err != nil {
		t.Fatalf("SELECT id=2: %v", err)
	}
	if v1 != 10 || v2 != 20 {
		t.Fatalf("partial update leaked: got (v1=%d, v2=%d), want original (10, 20)", v1, v2)
	}
}

func TestColumnDefaultsVolatileUpdateUniqueConflictAtomicity(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr, tdbsql.WithDMLChunkSize(1)))
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('vol_uniq_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	const ddl = `CREATE TABLE vol_uniq_tbl (
		id INT PRIMARY KEY,
		n INT NOT NULL DEFAULT CASE WHEN nextval('vol_uniq_s') > 0 THEN 7 ELSE 9 END
	);`
	if _, err := conn.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE vol_uniq_tbl: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE UNIQUE INDEX vol_uniq_tbl_n_idx ON vol_uniq_tbl (n)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO vol_uniq_tbl (id, n) VALUES (1, 10), (2, 20)`); err != nil {
		t.Fatalf("INSERT vol_uniq_tbl: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE vol_uniq_tbl SET n = DEFAULT`); err == nil {
		t.Fatal("expected UPDATE with volatile default causing unique conflict to return an error")
	} else if !strings.Contains(strings.ToLower(err.Error()), "unique") {
		t.Fatalf("expected unique constraint error, got: %v", err)
	}
	var n1, n2 int64
	if err := conn.QueryRowContext(ctx, `SELECT n FROM vol_uniq_tbl WHERE id = 1`).Scan(&n1); err != nil {
		t.Fatalf("SELECT id=1: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT n FROM vol_uniq_tbl WHERE id = 2`).Scan(&n2); err != nil {
		t.Fatalf("SELECT id=2: %v", err)
	}
	if n1 != 10 || n2 != 20 {
		t.Fatalf("partial update leaked: got (n1=%d, n2=%d), want original (10, 20)", n1, n2)
	}

	// Same atomicity check for volatile UPDATE ... RETURNING.
	var retN int64
	if err := conn.QueryRowContext(ctx, `UPDATE vol_uniq_tbl SET n = DEFAULT RETURNING n`).Scan(&retN); err == nil {
		t.Fatal("expected UPDATE ... RETURNING with volatile default causing unique conflict to return an error")
	} else if !strings.Contains(strings.ToLower(err.Error()), "unique") {
		t.Fatalf("expected unique constraint error on UPDATE RETURNING, got: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT n FROM vol_uniq_tbl WHERE id = 1`).Scan(&n1); err != nil {
		t.Fatalf("SELECT id=1 after RETURNING: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT n FROM vol_uniq_tbl WHERE id = 2`).Scan(&n2); err != nil {
		t.Fatalf("SELECT id=2 after RETURNING: %v", err)
	}
	if n1 != 10 || n2 != 20 {
		t.Fatalf("partial update leaked after UPDATE RETURNING: got (n1=%d, n2=%d), want original (10, 20)", n1, n2)
	}

	// Same atomicity check for autocommit UPDATE ... FROM with volatile default.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE vol_uniq_src (id INT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO vol_uniq_src (id) VALUES (1), (2)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE vol_uniq_tbl SET n = DEFAULT FROM vol_uniq_src WHERE vol_uniq_tbl.id = vol_uniq_src.id`); err == nil {
		t.Fatal("expected UPDATE ... FROM with volatile default causing unique conflict to return an error")
	} else if !strings.Contains(strings.ToLower(err.Error()), "unique") {
		t.Fatalf("expected unique constraint error on UPDATE FROM, got: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT n FROM vol_uniq_tbl WHERE id = 1`).Scan(&n1); err != nil {
		t.Fatalf("SELECT id=1 after UPDATE FROM: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT n FROM vol_uniq_tbl WHERE id = 2`).Scan(&n2); err != nil {
		t.Fatalf("SELECT id=2 after UPDATE FROM: %v", err)
	}
	if n1 != 10 || n2 != 20 {
		t.Fatalf("partial update leaked after UPDATE FROM: got (n1=%d, n2=%d), want original (10, 20)", n1, n2)
	}
}

func TestColumnDefaultsTimestampLiteralPreservesWallClock(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	const ddl = `CREATE TABLE ts_wallclock (
		id INT PRIMARY KEY,
		ts_lit TIMESTAMP NOT NULL DEFAULT '2024-01-01 12:00:00+02',
		ts_tz_expr TIMESTAMP NOT NULL DEFAULT '2024-01-01 12:00:00+02'::timestamptz
	);`
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE ts_wallclock: %v", err)
	}

	utcCtx := tdbsql.WithSessionParamLookup(ctx, func(key string) (string, bool) {
		return "UTC", key == "timezone"
	})
	nyCtx := tdbsql.WithSessionParamLookup(ctx, func(key string) (string, bool) {
		return "America/New_York", key == "timezone"
	})

	if _, err := db.ExecContext(utcCtx, `INSERT INTO ts_wallclock (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT utc: %v", err)
	}
	if _, err := db.ExecContext(nyCtx, `INSERT INTO ts_wallclock (id) VALUES (2)`); err != nil {
		t.Fatalf("INSERT ny: %v", err)
	}

	var lit1, lit2, tz1, tz2 string
	if err := db.QueryRowContext(ctx, `SELECT ts_lit, ts_tz_expr FROM ts_wallclock WHERE id = 1`).Scan(&lit1, &tz1); err != nil {
		t.Fatalf("SELECT id=1: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT ts_lit, ts_tz_expr FROM ts_wallclock WHERE id = 2`).Scan(&lit2, &tz2); err != nil {
		t.Fatalf("SELECT id=2: %v", err)
	}
	if lit1 != "2024-01-01 12:00:00" || lit2 != "2024-01-01 12:00:00" {
		t.Fatalf("TIMESTAMP literal default shifted by session tz: utc=%q ny=%q, want both '2024-01-01 12:00:00'", lit1, lit2)
	}
	if tz1 != "2024-01-01 10:00:00" || tz2 != "2024-01-01 05:00:00" {
		t.Fatalf("TIMESTAMPTZ-cast default did not convert to session tz: utc=%q ny=%q, want '2024-01-01 10:00:00' and '2024-01-01 05:00:00'", tz1, tz2)
	}
}

func TestColumnDefaultsUUIDVolatileTemporalRejected(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	for _, colType := range []string{"DATE", "TIMESTAMP", "TIMESTAMPTZ", "JSON", "JSONB"} {
		ddl := `CREATE TABLE uuid_bad_` + strings.ToLower(colType) + ` (id INT PRIMARY KEY, d ` + colType + ` DEFAULT gen_random_uuid())`
		if _, err := db.ExecContext(ctx, ddl); err == nil {
			t.Fatalf("expected CREATE TABLE with %s DEFAULT gen_random_uuid() to fail", colType)
		}
	}

	if _, err := db.ExecContext(ctx, `CREATE TABLE uuid_alter_tbl (id INT PRIMARY KEY, s TEXT DEFAULT gen_random_uuid())`); err != nil {
		t.Fatalf("CREATE TABLE uuid_alter_tbl: %v", err)
	}
	for _, colType := range []string{"DATE", "TIMESTAMP", "TIMESTAMPTZ"} {
		if _, err := db.ExecContext(ctx, `ALTER TABLE uuid_alter_tbl ALTER COLUMN s TYPE `+colType); err == nil {
			t.Fatalf("expected ALTER TABLE ... TYPE %s on gen_random_uuid() default to fail", colType)
		} else if !strings.Contains(err.Error(), "DROP DEFAULT") {
			t.Fatalf("expected DROP DEFAULT hint for ALTER TYPE %s, got: %v", colType, err)
		}
	}
	for _, colType := range []string{"JSON", "JSONB"} {
		stmt := `ALTER TABLE uuid_alter_tbl ALTER COLUMN s TYPE ` + colType + ` USING to_jsonb(s)`
		if _, err := db.ExecContext(ctx, stmt); err == nil {
			t.Fatalf("expected %s on gen_random_uuid() default to fail", stmt)
		} else if !strings.Contains(err.Error(), "DROP DEFAULT") {
			t.Fatalf("expected DROP DEFAULT hint for ALTER TYPE %s, got: %v", colType, err)
		}
	}
}

func TestColumnDefaultsExplicitDefaultEvalOrder(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `CREATE TABLE a (id INT PRIMARY KEY DEFAULT nextval('aseq'), k INT)`); err != nil {
		t.Fatalf("CREATE TABLE a: %v", err)
	}

	// Fresh sequence: explicit DEFAULT must run before currval('aseq').
	var id, k int64
	if err := conn.QueryRowContext(ctx, `INSERT INTO a (id, k) VALUES (DEFAULT, currval('aseq')) RETURNING id, k`).Scan(&id, &k); err != nil {
		t.Fatalf("INSERT (DEFAULT, currval) on fresh sequence: %v", err)
	}
	if id != 1 || k != 1 {
		t.Fatalf("row 1: got (%d, %d), want (1, 1)", id, k)
	}

	if err := conn.QueryRowContext(ctx, `INSERT INTO a (id, k) VALUES (nextval('aseq'), currval('aseq')) RETURNING id, k`).Scan(&id, &k); err != nil {
		t.Fatalf("INSERT (nextval, currval): %v", err)
	}
	if id != 2 || k != 2 {
		t.Fatalf("row 2: got (%d, %d), want (2, 2)", id, k)
	}

	if err := conn.QueryRowContext(ctx, `INSERT INTO a (id, k) VALUES (DEFAULT, currval('aseq')) RETURNING id, k`).Scan(&id, &k); err != nil {
		t.Fatalf("INSERT (DEFAULT, currval) #2: %v", err)
	}
	if id != 3 || k != 3 {
		t.Fatalf("row 3: got (%d, %d), want (3, 3)", id, k)
	}

	// Reverse column order: currval runs before explicit DEFAULT nextval.
	if err := conn.QueryRowContext(ctx, `INSERT INTO a (k, id) VALUES (currval('aseq'), DEFAULT) RETURNING id, k`).Scan(&id, &k); err != nil {
		t.Fatalf("INSERT (currval, DEFAULT): %v", err)
	}
	if id != 4 || k != 3 {
		t.Fatalf("row 4: got (%d, %d), want (4, 3)", id, k)
	}
}

func TestColumnDefaultsUpdateReturningVolatileInTx(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE g_tx (id INT PRIMARY KEY, n INT DEFAULT nextval('tx_ret_seq'), g INT GENERATED ALWAYS AS (n * 2) STORED)`); err != nil {
		t.Fatalf("CREATE TABLE g_tx: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO g_tx (id, n) VALUES (1, 100)`); err != nil {
		t.Fatalf("INSERT g_tx: %v", err)
	}

	// Explicit transaction path.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	// Zero-row match in tx must not advance sequence.
	rows, err := tx.QueryContext(ctx, `UPDATE g_tx SET n = DEFAULT WHERE id = 999 RETURNING n, g`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("explicit tx UPDATE RETURNING 0-row: %v", err)
	}
	if rows.Next() {
		rows.Close()
		_ = tx.Rollback()
		t.Fatal("expected 0 rows for non-matching explicit tx UPDATE RETURNING")
	}
	rows.Close()

	var gotN, gotG int64
	if err := tx.QueryRowContext(ctx, `UPDATE g_tx SET n = DEFAULT WHERE id = 1 RETURNING n, g`).Scan(&gotN, &gotG); err != nil {
		_ = tx.Rollback()
		t.Fatalf("explicit tx UPDATE RETURNING volatile default: %v", err)
	}
	if gotN != 1 || gotG != 2 {
		_ = tx.Rollback()
		t.Fatalf("explicit tx UPDATE RETURNING got (%d, %d), want (1, 2)", gotN, gotG)
	}
	var storedN, storedG int64
	if err := tx.QueryRowContext(ctx, `SELECT n, g FROM g_tx WHERE id = 1`).Scan(&storedN, &storedG); err != nil {
		_ = tx.Rollback()
		t.Fatalf("SELECT g_tx in tx: %v", err)
	}
	if storedN != gotN || storedG != gotG {
		_ = tx.Rollback()
		t.Fatalf("explicit tx stored (%d, %d) != returned (%d, %d)", storedN, storedG, gotN, gotG)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	// Sequence advanced exactly once; rolled-back row remains 100.
	var nextVal int64
	if err := db.QueryRowContext(ctx, `SELECT nextval('tx_ret_seq')`).Scan(&nextVal); err != nil {
		t.Fatalf("SELECT nextval after explicit tx rollback: %v", err)
	}
	if nextVal != 2 {
		t.Fatalf("explicit tx UPDATE RETURNING sequence mismatch: got nextval=%d, want 2", nextVal)
	}
	if err := db.QueryRowContext(ctx, `SELECT n FROM g_tx WHERE id = 1`).Scan(&gotN); err != nil {
		t.Fatalf("SELECT g_tx: %v", err)
	}
	if gotN != 100 {
		t.Fatalf("explicit tx rollback did not restore row: got n=%d, want 100", gotN)
	}

	// Implicit constraint transaction path (CHECK constraint forces in-tx execution).
	if _, err := db.ExecContext(ctx, `CREATE TABLE g_check (id INT PRIMARY KEY, n INT DEFAULT nextval('tx_ret_seq'), CHECK (n > 0))`); err != nil {
		t.Fatalf("CREATE TABLE g_check: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO g_check (id, n) VALUES (1, 200)`); err != nil {
		t.Fatalf("INSERT g_check: %v", err)
	}
	if err := db.QueryRowContext(ctx, `UPDATE g_check SET n = DEFAULT WHERE id = 1 RETURNING n`).Scan(&gotN); err != nil {
		t.Fatalf("implicit constraint tx UPDATE RETURNING volatile default: %v", err)
	}
	if gotN != 3 {
		t.Fatalf("implicit constraint tx UPDATE RETURNING got n=%d, want 3", gotN)
	}
	if err := db.QueryRowContext(ctx, `SELECT nextval('tx_ret_seq')`).Scan(&nextVal); err != nil {
		t.Fatalf("SELECT nextval after implicit constraint tx: %v", err)
	}
	if nextVal != 4 {
		t.Fatalf("implicit constraint tx sequence mismatch: got nextval=%d, want 4", nextVal)
	}
	if err := db.QueryRowContext(ctx, `SELECT n FROM g_check WHERE id = 1`).Scan(&gotN); err != nil {
		t.Fatalf("SELECT g_check: %v", err)
	}
	if gotN != 3 {
		t.Fatalf("implicit constraint tx stored n=%d, want 3", gotN)
	}
}

func TestColumnDefaultsAlterNotNullDefaultNullTypeChange(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	// Autocommit path.
	if _, err := db.ExecContext(ctx, `CREATE TABLE b_auto (id INT PRIMARY KEY, n INT NOT NULL DEFAULT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE b_auto: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE b_auto ALTER COLUMN n TYPE DOUBLE PRECISION`); err != nil {
		t.Fatalf("autocommit ALTER TABLE b_auto TYPE DOUBLE PRECISION: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO b_auto (id, n) VALUES (1, DEFAULT)`); err == nil {
		t.Fatal("expected INSERT DEFAULT NULL into NOT NULL column b_auto to fail")
	} else if !strings.Contains(err.Error(), "NOT NULL") {
		t.Fatalf("expected NOT NULL error for b_auto, got: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO b_auto (id, n) VALUES (1, 1.5)`); err != nil {
		t.Fatalf("INSERT valid double into b_auto: %v", err)
	}

	// Transactional path.
	if _, err := db.ExecContext(ctx, `CREATE TABLE b_tx (id INT PRIMARY KEY, n INT NOT NULL DEFAULT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE b_tx: %v", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE b_tx ALTER COLUMN n TYPE DOUBLE PRECISION`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("transactional ALTER TABLE b_tx TYPE DOUBLE PRECISION: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO b_tx (id, n) VALUES (1, DEFAULT)`); err == nil {
		t.Fatal("expected INSERT DEFAULT NULL into NOT NULL column b_tx to fail")
	} else if !strings.Contains(err.Error(), "NOT NULL") {
		t.Fatalf("expected NOT NULL error for b_tx, got: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO b_tx (id, n) VALUES (1, 2.5)`); err != nil {
		t.Fatalf("INSERT valid double into b_tx: %v", err)
	}
}

func TestColumnDefaultsPartitionUserTypeDefaults(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	// Enum user-type bindings must propagate to PARTITION OF children and be
	// validated on direct child INSERT and parent UPDATE SET col = DEFAULT.
	if _, err := db.ExecContext(ctx, `CREATE TYPE part_mood AS ENUM ('ok', 'bad')`); err != nil {
		t.Fatalf("CREATE TYPE part_mood: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_enum_p (id INT PRIMARY KEY, m part_mood DEFAULT 'other') PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_enum_p: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_enum_c1 PARTITION OF part_enum_p FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("CREATE TABLE part_enum_c1: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_enum_p (id) VALUES (1)`); err == nil {
		t.Fatal("expected parent INSERT with invalid enum default to fail")
	} else if !strings.Contains(err.Error(), "enum") {
		t.Fatalf("expected enum error on parent INSERT, got: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_enum_c1 (id) VALUES (2)`); err == nil {
		t.Fatal("expected direct child INSERT with invalid enum default to fail")
	} else if !strings.Contains(err.Error(), "enum") {
		t.Fatalf("expected enum error on direct child INSERT, got: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_enum_c1 (id, m) VALUES (3, 'ok')`); err != nil {
		t.Fatalf("INSERT valid enum into child: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE part_enum_p SET m = DEFAULT WHERE id = 3`); err == nil {
		t.Fatal("expected parent UPDATE SET m = DEFAULT with invalid enum default to fail")
	} else if !strings.Contains(err.Error(), "enum") {
		t.Fatalf("expected enum error on parent UPDATE SET DEFAULT, got: %v", err)
	}
	var gotMood string
	if err := db.QueryRowContext(ctx, `SELECT m FROM part_enum_p WHERE id = 3`).Scan(&gotMood); err != nil {
		t.Fatalf("SELECT part_enum_p: %v", err)
	}
	if gotMood != "ok" {
		t.Fatalf("expected m='ok' after failed UPDATE, got %q", gotMood)
	}

	// Domain user-type bindings must propagate to PARTITION OF children and be
	// validated on direct child INSERT and parent UPDATE SET col = DEFAULT.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN part_pos_int AS INT CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN part_pos_int: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_dom_p (id INT PRIMARY KEY, d part_pos_int DEFAULT -1) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_dom_p: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_dom_c1 PARTITION OF part_dom_p FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("CREATE TABLE part_dom_c1: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_dom_p (id) VALUES (1)`); err == nil {
		t.Fatal("expected parent INSERT with invalid domain default to fail")
	} else if !strings.Contains(err.Error(), "domain") {
		t.Fatalf("expected domain error on parent INSERT, got: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_dom_c1 (id) VALUES (2)`); err == nil {
		t.Fatal("expected direct child INSERT with invalid domain default to fail")
	} else if !strings.Contains(err.Error(), "domain") {
		t.Fatalf("expected domain error on direct child INSERT, got: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_dom_c1 (id, d) VALUES (3, 5)`); err != nil {
		t.Fatalf("INSERT valid domain into child: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE part_dom_p SET d = DEFAULT WHERE id = 3`); err == nil {
		t.Fatal("expected parent UPDATE SET d = DEFAULT with invalid domain default to fail")
	} else if !strings.Contains(err.Error(), "domain") {
		t.Fatalf("expected domain error on parent UPDATE SET DEFAULT, got: %v", err)
	}
	var gotDom int
	if err := db.QueryRowContext(ctx, `SELECT d FROM part_dom_p WHERE id = 3`).Scan(&gotDom); err != nil {
		t.Fatalf("SELECT part_dom_p: %v", err)
	}
	if gotDom != 5 {
		t.Fatalf("expected d=5 after failed UPDATE, got %d", gotDom)
	}
}

func TestColumnDefaultsNullIDDefaultConsistency(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE id_def_null (_id TEXT DEFAULT NULL, v INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE id_def_null: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO id_def_null (v) VALUES (1)`); err != nil {
		t.Fatalf("INSERT omitted _id with DEFAULT NULL: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO id_def_null (_id, v) VALUES (DEFAULT, 2)`); err != nil {
		t.Fatalf("INSERT explicit DEFAULT _id with DEFAULT NULL: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO id_def_null (_id, v) VALUES (NULL, 3)`); err == nil {
		t.Fatal("expected INSERT explicit NULL _id to fail")
	}

	var id1, id2 string
	if err := db.QueryRowContext(ctx, `SELECT _id FROM id_def_null WHERE v = 1`).Scan(&id1); err != nil {
		t.Fatalf("SELECT v=1: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT _id FROM id_def_null WHERE v = 2`).Scan(&id2); err != nil {
		t.Fatalf("SELECT v=2: %v", err)
	}
	if id1 == "" || id2 == "" {
		t.Fatalf("expected generated non-empty _id values, got id1=%q id2=%q", id1, id2)
	}
	if id1 == id2 {
		t.Fatalf("expected distinct generated _id values, got %q", id1)
	}

	if _, err := db.ExecContext(ctx, `CREATE TABLE id_def_str (_id TEXT DEFAULT 'fixed-id', v INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE id_def_str: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO id_def_str (_id, v) VALUES (DEFAULT, 1)`); err != nil {
		t.Fatalf("INSERT explicit DEFAULT _id with non-null default: %v", err)
	}
	var gotID string
	if err := db.QueryRowContext(ctx, `SELECT _id FROM id_def_str WHERE v = 1`).Scan(&gotID); err != nil {
		t.Fatalf("SELECT id_def_str: %v", err)
	}
	if gotID != "fixed-id" {
		t.Fatalf("expected _id='fixed-id', got %q", gotID)
	}
}

func TestColumnDefaultsExecInsertSharedStatementTimestamp(t *testing.T) {
	ctx := context.Background()
	rawDB, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	defer rawDB.Close()
	mgr := collections.NewCollectionManager(rawDB)
	defer mgr.Close()

	createStmt, err := tdbsql.Parse(`CREATE TABLE exec_ins_ts (id INT PRIMARY KEY, explicit_ts TIMESTAMP, default_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP) ENGINE = row`)
	if err != nil {
		t.Fatalf("Parse CREATE: %v", err)
	}
	if err := tdbsql.ExecCreateTable(ctx, mgr, createStmt.(*tdbsql.CreateTableStmt)); err != nil {
		t.Fatalf("ExecCreateTable: %v", err)
	}

	// Repeat several times to catch clock ticks between explicit CURRENT_TIMESTAMP
	// and default evaluation when ExecInsert is called directly without the driver.
	for i := 1; i <= 50; i++ {
		stmt, err := tdbsql.Parse(`INSERT INTO exec_ins_ts (id, explicit_ts) VALUES ($1, CURRENT_TIMESTAMP)`)
		if err != nil {
			t.Fatalf("Parse INSERT: %v", err)
		}
		if _, err := tdbsql.ExecInsert(ctx, mgr, stmt.(*tdbsql.InsertStmt), []tdbsql.ParamValue{{Val: query.Int64Value(int64(i))}}, collections.DocumentFormatJSON); err != nil {
			t.Fatalf("ExecInsert iter %d: %v", i, err)
		}
	}

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()
	rows, err := db.QueryContext(ctx, `SELECT id, explicit_ts, default_ts FROM exec_ins_ts ORDER BY id`)
	if err != nil {
		t.Fatalf("SELECT exec_ins_ts: %v", err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var id int
		var explicitTS, defaultTS string
		if err := rows.Scan(&id, &explicitTS, &defaultTS); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		count++
		if explicitTS == "" || defaultTS == "" {
			t.Fatalf("row %d: empty timestamp explicit=%q default=%q", id, explicitTS, defaultTS)
		}
		if explicitTS != defaultTS {
			t.Fatalf("row %d: explicit CURRENT_TIMESTAMP (%q) != default CURRENT_TIMESTAMP (%q)", id, explicitTS, defaultTS)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	if count != 50 {
		t.Fatalf("expected 50 rows, got %d", count)
	}
}

func TestColumnDefaultsVolatileTypeInferenceRejectsIncompatible(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	cases := []struct {
		name string
		ddl  string
	}{
		{
			name: "current_database_int",
			ddl:  `CREATE TABLE bad_vol_curdb (id INT PRIMARY KEY, n INT DEFAULT current_database())`,
		},
		{
			name: "current_schema_int",
			ddl:  `CREATE TABLE bad_vol_curschema (id INT PRIMARY KEY, n INT DEFAULT current_schema())`,
		},
		{
			name: "compound_concat_current_database_int",
			ddl:  `CREATE TABLE bad_vol_concat_curdb (id INT PRIMARY KEY, n INT DEFAULT (current_database() || '_x'))`,
		},
		{
			name: "compound_case_mixed_types",
			ddl:  `CREATE TABLE bad_vol_case_mixed (id INT PRIMARY KEY, n INT DEFAULT CASE WHEN random() > 0.5 THEN 'x' ELSE 1 END)`,
		},
		{
			name: "compound_unknown_volatile_func",
			ddl:  `CREATE TABLE bad_vol_compound (id INT PRIMARY KEY, n INT DEFAULT coalesce(current_database(), 'x'))`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := db.ExecContext(ctx, tc.ddl); err == nil {
				t.Fatalf("expected %s to fail", tc.ddl)
			}
		})
	}
}

func TestColumnDefaultsNullDefaultIDBeforeGeneratedCol(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE g_def_id (_id TEXT DEFAULT NULL, tag TEXT GENERATED ALWAYS AS ('id:' || _id) STORED, v INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE g_def_id: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO g_def_id (v) VALUES (1)`); err != nil {
		t.Fatalf("INSERT omitted _id: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO g_def_id (_id, v) VALUES (DEFAULT, 2)`); err != nil {
		t.Fatalf("INSERT explicit DEFAULT _id: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO g_def_id (_id, v) VALUES (NULL, 3)`); err == nil {
		t.Fatalf("expected INSERT explicit NULL _id to fail")
	}

	for _, v := range []int{1, 2} {
		var id, tag string
		if err := db.QueryRowContext(ctx, `SELECT _id, tag FROM g_def_id WHERE v = $1`, v).Scan(&id, &tag); err != nil {
			t.Fatalf("SELECT v=%d: %v", v, err)
		}
		if id == "" {
			t.Fatalf("v=%d: expected non-empty generated _id", v)
		}
		if want := "id:" + id; tag != want {
			t.Fatalf("v=%d: expected generated tag %q, got %q", v, want, tag)
		}
	}

	if _, err := db.ExecContext(ctx, `CREATE TABLE g_def_vals (_id TEXT DEFAULT NULL, tag TEXT GENERATED ALWAYS AS ('id:' || _id) STORED) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE g_def_vals: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO g_def_vals DEFAULT VALUES`); err != nil {
		t.Fatalf("INSERT DEFAULT VALUES: %v", err)
	}
	var id, tag string
	if err := db.QueryRowContext(ctx, `SELECT _id, tag FROM g_def_vals`).Scan(&id, &tag); err != nil {
		t.Fatalf("SELECT g_def_vals: %v", err)
	}
	if id == "" {
		t.Fatalf("DEFAULT VALUES: expected non-empty generated _id")
	}
	if want := "id:" + id; tag != want {
		t.Fatalf("DEFAULT VALUES: expected generated tag %q, got %q", want, tag)
	}
}

func TestColumnDefaultsNestedTemporalCasts(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE def_nested_temporal (
		id INT PRIMARY KEY,
		ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP::date,
		txt TEXT DEFAULT NOW()::date::text,
		ts_lit TIMESTAMP DEFAULT '2026-01-02 23:30:00+02'::date::timestamp
	) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE def_nested_temporal: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO def_nested_temporal (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	var ts, txt, tsLit string
	if err := db.QueryRowContext(ctx, `SELECT ts, txt, ts_lit FROM def_nested_temporal WHERE id = 1`).Scan(&ts, &txt, &tsLit); err != nil {
		t.Fatalf("SELECT: %v", err)
	}
	if len(txt) != 10 {
		t.Fatalf("expected YYYY-MM-DD for NOW()::date::text, got %q", txt)
	}
	if wantTS := txt + " 00:00:00"; ts != wantTS {
		t.Fatalf("expected midnight timestamp %q for CURRENT_TIMESTAMP::date, got %q", wantTS, ts)
	}
	if tsLit != "2026-01-02 00:00:00" {
		t.Fatalf("expected '2026-01-02 00:00:00' for literal::date::timestamp, got %q", tsLit)
	}
}

func TestColumnDefaultsVolatileTextRejectedOnTemporalColumns(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	createCases := []struct {
		name string
		ddl  string
	}{
		{"version_date", `CREATE TABLE bad_vt_1 (id INT PRIMARY KEY, d DATE DEFAULT version())`},
		{"version_timestamp", `CREATE TABLE bad_vt_2 (id INT PRIMARY KEY, d TIMESTAMP DEFAULT version())`},
		{"version_timestamptz", `CREATE TABLE bad_vt_3 (id INT PRIMARY KEY, d TIMESTAMPTZ DEFAULT version())`},
		{"current_database_date", `CREATE TABLE bad_vt_4 (id INT PRIMARY KEY, d DATE DEFAULT current_database())`},
		{"current_database_timestamp", `CREATE TABLE bad_vt_5 (id INT PRIMARY KEY, d TIMESTAMP DEFAULT current_database())`},
		{"current_database_timestamptz", `CREATE TABLE bad_vt_6 (id INT PRIMARY KEY, d TIMESTAMPTZ DEFAULT current_database())`},
		{"uuid_text_date", `CREATE TABLE bad_vt_7 (id INT PRIMARY KEY, d DATE DEFAULT gen_random_uuid()::text)`},
		{"uuid_text_timestamp", `CREATE TABLE bad_vt_8 (id INT PRIMARY KEY, d TIMESTAMP DEFAULT gen_random_uuid()::text)`},
		{"uuid_text_timestamptz", `CREATE TABLE bad_vt_9 (id INT PRIMARY KEY, d TIMESTAMPTZ DEFAULT gen_random_uuid()::text)`},
	}
	for _, tc := range createCases {
		t.Run("create_"+tc.name, func(t *testing.T) {
			if _, err := db.ExecContext(ctx, tc.ddl); err == nil {
				t.Fatalf("expected %s to fail", tc.ddl)
			}
		})
	}

	alterCases := []struct {
		name       string
		table      string
		defExpr    string
		targetType string
	}{
		{"version_to_date", "alt_vt_1", "version()", "DATE"},
		{"current_database_to_timestamp", "alt_vt_2", "current_database()", "TIMESTAMP"},
		{"uuid_text_to_timestamptz", "alt_vt_3", "gen_random_uuid()::text", "TIMESTAMPTZ"},
	}
	for _, tc := range alterCases {
		t.Run("alter_"+tc.name, func(t *testing.T) {
			if _, err := db.ExecContext(ctx, "CREATE TABLE "+tc.table+" (id INT PRIMARY KEY, c TEXT DEFAULT "+tc.defExpr+") ENGINE = row"); err != nil {
				t.Fatalf("CREATE TABLE %s: %v", tc.table, err)
			}
			if _, err := db.ExecContext(ctx, "ALTER TABLE "+tc.table+" ALTER COLUMN c TYPE "+tc.targetType); err == nil {
				t.Fatalf("expected ALTER COLUMN TYPE %s on %s default to fail", tc.targetType, tc.defExpr)
			}
		})
	}
}

func TestColumnDefaultsTimestampWithTimeZonePrecisionCast(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE def_tstz_prec (
		id INT PRIMARY KEY,
		a TIMESTAMPTZ DEFAULT '2024-01-01 12:00:00+02'::timestamp(3) with time zone,
		b TIMESTAMPTZ DEFAULT '2024-01-01 12:00:00+02'::timestamptz(3)
	) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE def_tstz_prec: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO def_tstz_prec (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT def_tstz_prec: %v", err)
	}
	var a, b string
	if err := db.QueryRowContext(ctx, `SELECT a, b FROM def_tstz_prec WHERE id = 1`).Scan(&a, &b); err != nil {
		t.Fatalf("SELECT def_tstz_prec: %v", err)
	}
	if a != b {
		t.Fatalf("timestamp(3) with time zone default (%q) != timestamptz(3) default (%q)", a, b)
	}
	if !strings.HasPrefix(a, "2024-01-01 10:00:00") {
		t.Fatalf("expected UTC-converted 2024-01-01 10:00:00..., got %q", a)
	}
}

func TestColumnDefaultsVolatileTextRejectedOnJSONB(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	for _, tc := range []struct {
		name string
		ddl  string
	}{
		{"version_jsonb", `CREATE TABLE bad_vj_1 (id INT PRIMARY KEY, n JSONB DEFAULT version()) ENGINE = row`},
		{"current_database_jsonb", `CREATE TABLE bad_vj_2 (id INT PRIMARY KEY, n JSONB DEFAULT current_database()) ENGINE = row`},
		{"version_json", `CREATE TABLE bad_vj_3 (id INT PRIMARY KEY, n JSON DEFAULT version()) ENGINE = row`},
		{"current_database_json", `CREATE TABLE bad_vj_4 (id INT PRIMARY KEY, n JSON DEFAULT current_database()) ENGINE = row`},
	} {
		t.Run("create_"+tc.name, func(t *testing.T) {
			if _, err := db.ExecContext(ctx, tc.ddl); err == nil {
				t.Fatalf("expected %s to fail", tc.ddl)
			}
		})
	}

	for _, tc := range []struct {
		name    string
		table   string
		defExpr string
	}{
		{"version_to_jsonb", "alt_vj_1", "version()"},
		{"current_database_to_jsonb", "alt_vj_2", "current_database()"},
	} {
		t.Run("alter_"+tc.name, func(t *testing.T) {
			if _, err := db.ExecContext(ctx, "CREATE TABLE "+tc.table+" (id INT PRIMARY KEY, c TEXT DEFAULT "+tc.defExpr+") ENGINE = row"); err != nil {
				t.Fatalf("CREATE TABLE %s: %v", tc.table, err)
			}
			if _, err := db.ExecContext(ctx, "ALTER TABLE "+tc.table+" ALTER COLUMN c TYPE JSONB"); err == nil {
				t.Fatalf("expected ALTER COLUMN TYPE JSONB on %s default to fail", tc.defExpr)
			}
		})
	}
}

func TestColumnDefaultsNestedInvalidCastInVolatileDefault(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	var sv int64
	if err := db.QueryRowContext(ctx, `SELECT setval('s4', 10)`).Scan(&sv); err != nil {
		t.Fatalf("SELECT setval('s4', 10): %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE bad_nested_cast (id INT PRIMARY KEY, v TEXT DEFAULT (nextval('s4')::nosuchtype)::text) ENGINE = row`); err == nil {
		t.Fatalf("expected CREATE TABLE with nested invalid cast to fail")
	}
	var got int64
	if err := db.QueryRowContext(ctx, `SELECT nextval('s4')`).Scan(&got); err != nil {
		t.Fatalf("SELECT nextval('s4'): %v", err)
	}
	if got != 11 {
		t.Fatalf("expected sequence s4 to remain untouched (nextval=11), got %d", got)
	}
}

func TestColumnDefaultsUDTCastDeps(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// 1. Default cast on TEXT column is tracked separately from column type bindings,
	// persists across reopen, blocks DROP TYPE RESTRICT (2BP01), and clears on DROP DEFAULT.
	db := colDefOpenDB(t, dir)
	if _, err := db.ExecContext(ctx, `CREATE TYPE mood AS ENUM ('good', 'bad')`); err != nil {
		db.Close()
		t.Fatalf("CREATE TYPE mood: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE t_mood_def (id INT PRIMARY KEY, v TEXT DEFAULT 'good'::mood) ENGINE = row`); err != nil {
		db.Close()
		t.Fatalf("CREATE TABLE t_mood_def: %v", err)
	}
	// Column v is still TEXT, not bound to mood as a column type.
	if _, err := db.ExecContext(ctx, `INSERT INTO t_mood_def (id, v) VALUES (1, 'anything')`); err != nil {
		db.Close()
		t.Fatalf("INSERT non-enum text into TEXT column with enum default cast: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO t_mood_def (id) VALUES (2)`); err != nil {
		db.Close()
		t.Fatalf("INSERT default row into t_mood_def: %v", err)
	}
	var gotV string
	if err := db.QueryRowContext(ctx, `SELECT v FROM t_mood_def WHERE id = 2`).Scan(&gotV); err != nil {
		db.Close()
		t.Fatalf("SELECT default row: %v", err)
	}
	if gotV != "good" {
		db.Close()
		t.Fatalf("default v = %q, want %q", gotV, "good")
	}
	_, err := db.ExecContext(ctx, `DROP TYPE mood`)
	colDefAssertSQLState(t, err, "2BP01")
	_, err = db.ExecContext(ctx, `DROP TYPE mood RESTRICT`)
	colDefAssertSQLState(t, err, "2BP01")
	if err := db.Close(); err != nil {
		t.Fatalf("close db before reopen: %v", err)
	}

	db = colDefOpenDB(t, dir)
	defer db.Close()
	_, err = db.ExecContext(ctx, `DROP TYPE mood RESTRICT`)
	colDefAssertSQLState(t, err, "2BP01")

	if _, err := db.ExecContext(ctx, `ALTER TABLE t_mood_def ALTER COLUMN v DROP DEFAULT`); err != nil {
		t.Fatalf("ALTER TABLE DROP DEFAULT: %v", err)
	}
	if _, err := db.ExecContext(ctx, `DROP TYPE mood RESTRICT`); err != nil {
		t.Fatalf("DROP TYPE mood RESTRICT after DROP DEFAULT: %v", err)
	}

	// 2. DROP TYPE CASCADE drops the default on a TEXT column while keeping the column,
	// and drops a column whose own type is the dropped enum.
	if _, err := db.ExecContext(ctx, `CREATE TYPE mood2 AS ENUM ('good', 'bad')`); err != nil {
		t.Fatalf("CREATE TYPE mood2: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE t_mood_mixed (id INT PRIMARY KEY, m mood2 DEFAULT 'good'::mood2, v TEXT DEFAULT 'good'::mood2) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE t_mood_mixed: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE t_mood_mixed ALTER COLUMN m DROP DEFAULT`); err != nil {
		t.Fatalf("ALTER TABLE m DROP DEFAULT: %v", err)
	}
	// Column m still has column type mood2, and v still has default referencing mood2.
	_, err = db.ExecContext(ctx, `DROP TYPE mood2 RESTRICT`)
	colDefAssertSQLState(t, err, "2BP01")
	if _, err := db.ExecContext(ctx, `DROP TYPE mood2 CASCADE`); err != nil {
		t.Fatalf("DROP TYPE mood2 CASCADE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO t_mood_mixed (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT after CASCADE: %v", err)
	}
	var vNull stdsql.NullString
	if err := db.QueryRowContext(ctx, `SELECT v FROM t_mood_mixed WHERE id = 1`).Scan(&vNull); err != nil {
		t.Fatalf("SELECT v after CASCADE: %v", err)
	}
	if vNull.Valid {
		t.Fatalf("expected v to be NULL after DROP TYPE CASCADE dropped its default, got %q", vNull.String)
	}

	// 3. Nested cast, transactional CREATE TABLE + ALTER DROP DEFAULT, and domain default cast.
	if _, err := db.ExecContext(ctx, `CREATE TYPE mood3 AS ENUM ('ok', 'err')`); err != nil {
		t.Fatalf("CREATE TYPE mood3: %v", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx create: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `CREATE TABLE t_mood_tx (id INT PRIMARY KEY, v TEXT DEFAULT ('ok'::mood3)::text) ENGINE = row`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("CREATE TABLE t_mood_tx in tx: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit create: %v", err)
	}
	_, err = db.ExecContext(ctx, `DROP TYPE mood3 RESTRICT`)
	colDefAssertSQLState(t, err, "2BP01")

	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx alter: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE t_mood_tx ALTER COLUMN v DROP DEFAULT`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ALTER DROP DEFAULT in tx: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit alter: %v", err)
	}
	if _, err := db.ExecContext(ctx, `DROP TYPE mood3 RESTRICT`); err != nil {
		t.Fatalf("DROP TYPE mood3 RESTRICT after tx DROP DEFAULT: %v", err)
	}

	// 4. Domain cast default blocks DROP DOMAIN RESTRICT and clears on DROP TABLE.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN pos_i AS INT CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN pos_i: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE t_dom_def (id INT PRIMARY KEY, v INT DEFAULT 5::pos_i) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE t_dom_def: %v", err)
	}
	_, err = db.ExecContext(ctx, `DROP DOMAIN pos_i RESTRICT`)
	colDefAssertSQLState(t, err, "2BP01")
	// LIKE INCLUDING DEFAULTS copies the default cast dependency.
	if _, err := db.ExecContext(ctx, `CREATE TABLE t_dom_like (LIKE t_dom_def INCLUDING DEFAULTS) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE t_dom_like: %v", err)
	}
	if _, err := db.ExecContext(ctx, `DROP TABLE t_dom_def`); err != nil {
		t.Fatalf("DROP TABLE t_dom_def: %v", err)
	}
	_, err = db.ExecContext(ctx, `DROP DOMAIN pos_i RESTRICT`)
	colDefAssertSQLState(t, err, "2BP01")
	if _, err := db.ExecContext(ctx, `DROP TABLE t_dom_like`); err != nil {
		t.Fatalf("DROP TABLE t_dom_like: %v", err)
	}
	if _, err := db.ExecContext(ctx, `DROP DOMAIN pos_i RESTRICT`); err != nil {
		t.Fatalf("DROP DOMAIN pos_i RESTRICT after dropping tables: %v", err)
	}
}

func TestColumnDefaultsTemporalDomains(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	dateRe := regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)
	tsNoTZRe := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,6})?$`)
	ts3NoTZRe := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,3})?$`)
	tsMidnightNoTZRe := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} 00:00:00$`)
	tsWithTZRe := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,6})?([+-]\d{2}(:\d{2})?|Z)$`)

	stmts := []string{
		`CREATE DOMAIN mydate AS DATE`,
		`CREATE DOMAIN mydate2 AS mydate`,
		`CREATE DOMAIN myts AS TIMESTAMP`,
		`CREATE DOMAIN myts3 AS TIMESTAMP(3)`,
		`CREATE DOMAIN mytstz AS TIMESTAMPTZ`,
		`CREATE TABLE dom_temporal (
			id INT PRIMARY KEY,
			d_now mydate DEFAULT NOW(),
			d_ct mydate DEFAULT CURRENT_TIMESTAMP,
			d_chain mydate2 DEFAULT NOW(),
			ts_now myts DEFAULT NOW(),
			ts_cd myts DEFAULT CURRENT_DATE,
			ts3_now myts3 DEFAULT NOW(),
			tstz_now mytstz DEFAULT NOW()
		) ENGINE = row`,
	}
	for _, s := range stmts {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}

	// Incompatible volatile default must be rejected because domain resolves to DATE.
	if _, err := db.ExecContext(ctx, `CREATE TABLE bad_dom_temporal (id INT PRIMARY KEY, d mydate DEFAULT gen_random_uuid()::text) ENGINE = row`); err == nil {
		t.Fatal("expected incompatible volatile default on DATE domain to fail")
	}

	checkRow := func(id int, phase string) {
		t.Helper()
		var dNow, dCT, dChain, tsNow, tsCD, ts3Now, tstzNow string
		if err := db.QueryRowContext(ctx, `SELECT d_now, d_ct, d_chain, ts_now, ts_cd, ts3_now, tstz_now FROM dom_temporal WHERE id = $1`, id).
			Scan(&dNow, &dCT, &dChain, &tsNow, &tsCD, &ts3Now, &tstzNow); err != nil {
			t.Fatalf("%s SELECT id=%d: %v", phase, id, err)
		}
		if !dateRe.MatchString(dNow) {
			t.Fatalf("%s d_now = %q, want DATE YYYY-MM-DD", phase, dNow)
		}
		if !dateRe.MatchString(dCT) {
			t.Fatalf("%s d_ct = %q, want DATE YYYY-MM-DD", phase, dCT)
		}
		if !dateRe.MatchString(dChain) {
			t.Fatalf("%s d_chain = %q, want DATE YYYY-MM-DD", phase, dChain)
		}
		if !tsNoTZRe.MatchString(tsNow) {
			t.Fatalf("%s ts_now = %q, want TIMESTAMP without TZ", phase, tsNow)
		}
		if !tsMidnightNoTZRe.MatchString(tsCD) {
			t.Fatalf("%s ts_cd = %q, want midnight TIMESTAMP without TZ", phase, tsCD)
		}
		if !ts3NoTZRe.MatchString(ts3Now) {
			t.Fatalf("%s ts3_now = %q, want TIMESTAMP(3) without TZ", phase, ts3Now)
		}
		if !tsWithTZRe.MatchString(tstzNow) {
			t.Fatalf("%s tstz_now = %q, want TIMESTAMPTZ with TZ offset", phase, tstzNow)
		}
	}

	// INSERT omitted columns.
	if _, err := db.ExecContext(ctx, `INSERT INTO dom_temporal (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT omitted defaults: %v", err)
	}
	checkRow(1, "insert-omitted")

	// INSERT explicit DEFAULT keyword.
	if _, err := db.ExecContext(ctx, `INSERT INTO dom_temporal (id, d_now, d_ct, d_chain, ts_now, ts_cd, ts3_now, tstz_now) VALUES (2, DEFAULT, DEFAULT, DEFAULT, DEFAULT, DEFAULT, DEFAULT, DEFAULT)`); err != nil {
		t.Fatalf("INSERT explicit DEFAULT: %v", err)
	}
	checkRow(2, "insert-explicit-default")

	// Overwrite with sentinel values, then UPDATE ... SET ... = DEFAULT.
	if _, err := db.ExecContext(ctx, `UPDATE dom_temporal SET d_now = '1999-01-01', d_ct = '1999-01-01', d_chain = '1999-01-01', ts_now = '1999-01-01 01:02:03', ts_cd = '1999-01-01 01:02:03', ts3_now = '1999-01-01 01:02:03', tstz_now = '1999-01-01 01:02:03+00' WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE sentinels: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE dom_temporal SET d_now = DEFAULT, d_ct = DEFAULT, d_chain = DEFAULT, ts_now = DEFAULT, ts_cd = DEFAULT, ts3_now = DEFAULT, tstz_now = DEFAULT WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE = DEFAULT: %v", err)
	}
	checkRow(1, "update-default")
}

func TestColumnDefaultsTemporalDomainsPartitionedUpdate(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	dateRe := regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)
	tsNoTZRe := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,6})?$`)
	ts3NoTZRe := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,3})?$`)
	tsMidnightNoTZRe := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} 00:00:00$`)
	tsWithTZRe := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,6})?([+-]\d{2}(:\d{2})?|Z)$`)

	stmts := []string{
		`CREATE DOMAIN p_mydate AS DATE`,
		`CREATE DOMAIN p_mydate2 AS p_mydate`,
		`CREATE DOMAIN p_myts AS TIMESTAMP`,
		`CREATE DOMAIN p_myts3 AS TIMESTAMP(3)`,
		`CREATE DOMAIN p_mytstz AS TIMESTAMPTZ`,
		`CREATE TABLE p_dom_temporal (
			id INT NOT NULL,
			d_now p_mydate DEFAULT NOW(),
			d_ct p_mydate DEFAULT CURRENT_TIMESTAMP,
			d_chain p_mydate2 DEFAULT NOW(),
			ts_now p_myts DEFAULT NOW(),
			ts_cd p_myts DEFAULT CURRENT_DATE,
			ts3_now p_myts3 DEFAULT NOW(),
			tstz_now p_mytstz DEFAULT NOW()
		) PARTITION BY RANGE (id)`,
		`CREATE TABLE p_dom_temporal_c (
			id INT NOT NULL,
			d_now p_mydate DEFAULT '1998-01-01',
			d_ct p_mydate DEFAULT '1998-01-01',
			d_chain p_mydate2 DEFAULT '1998-01-01',
			ts_now p_myts DEFAULT '1998-01-01 00:00:00',
			ts_cd p_myts DEFAULT '1998-01-01 00:00:00',
			ts3_now p_myts3 DEFAULT '1998-01-01 00:00:00',
			tstz_now p_mytstz DEFAULT '1998-01-01 00:00:00+00'
		)`,
		`ALTER TABLE p_dom_temporal ATTACH PARTITION p_dom_temporal_c FOR VALUES FROM (1) TO (10)`,
		`INSERT INTO p_dom_temporal (id, d_now, d_ct, d_chain, ts_now, ts_cd, ts3_now, tstz_now)
			VALUES (1, '1999-01-01', '1999-01-01', '1999-01-01', '1999-01-01 01:02:03', '1999-01-01 01:02:03', '1999-01-01 01:02:03', '1999-01-01 01:02:03+00')`,
		`INSERT INTO p_dom_temporal (id, d_now, d_ct, d_chain, ts_now, ts_cd, ts3_now, tstz_now)
			VALUES (2, '1999-01-01', '1999-01-01', '1999-01-01', '1999-01-01 01:02:03', '1999-01-01 01:02:03', '1999-01-01 01:02:03', '1999-01-01 01:02:03+00')`,
	}
	for _, s := range stmts {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}

	assertRow := func(phase, dNow, dCT, dChain, tsNow, tsCD, ts3Now, tstzNow string) {
		t.Helper()
		for name, val := range map[string]string{
			"d_now":   dNow,
			"d_ct":    dCT,
			"d_chain": dChain,
		} {
			if !dateRe.MatchString(val) || val == "1998-01-01" || val == "1999-01-01" {
				t.Fatalf("%s %s = %q, want resolved parent DATE YYYY-MM-DD", phase, name, val)
			}
		}
		if !tsNoTZRe.MatchString(tsNow) || strings.HasPrefix(tsNow, "1998-") || strings.HasPrefix(tsNow, "1999-") {
			t.Fatalf("%s ts_now = %q, want resolved parent TIMESTAMP without TZ", phase, tsNow)
		}
		if !tsMidnightNoTZRe.MatchString(tsCD) || strings.HasPrefix(tsCD, "1998-") || strings.HasPrefix(tsCD, "1999-") {
			t.Fatalf("%s ts_cd = %q, want resolved parent midnight TIMESTAMP without TZ", phase, tsCD)
		}
		if !ts3NoTZRe.MatchString(ts3Now) || strings.HasPrefix(ts3Now, "1998-") || strings.HasPrefix(ts3Now, "1999-") {
			t.Fatalf("%s ts3_now = %q, want resolved parent TIMESTAMP(3) without TZ", phase, ts3Now)
		}
		if !tsWithTZRe.MatchString(tstzNow) || strings.HasPrefix(tstzNow, "1998-") || strings.HasPrefix(tstzNow, "1999-") {
			t.Fatalf("%s tstz_now = %q, want resolved parent TIMESTAMPTZ with TZ offset", phase, tstzNow)
		}
	}

	// Non-transactional partitioned UPDATE ... SET col = DEFAULT.
	if _, err := db.ExecContext(ctx, `UPDATE p_dom_temporal SET d_now = DEFAULT, d_ct = DEFAULT, d_chain = DEFAULT, ts_now = DEFAULT, ts_cd = DEFAULT, ts3_now = DEFAULT, tstz_now = DEFAULT WHERE id = 1`); err != nil {
		t.Fatalf("partitioned UPDATE = DEFAULT: %v", err)
	}
	var dNow, dCT, dChain, tsNow, tsCD, ts3Now, tstzNow string
	if err := db.QueryRowContext(ctx, `SELECT d_now, d_ct, d_chain, ts_now, ts_cd, ts3_now, tstz_now FROM p_dom_temporal WHERE id = 1`).
		Scan(&dNow, &dCT, &dChain, &tsNow, &tsCD, &ts3Now, &tstzNow); err != nil {
		t.Fatalf("SELECT id=1: %v", err)
	}
	assertRow("update-default", dNow, dCT, dChain, tsNow, tsCD, ts3Now, tstzNow)

	// Transactional partitioned UPDATE ... SET col = DEFAULT ... RETURNING.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if err := tx.QueryRowContext(ctx, `UPDATE p_dom_temporal SET d_now = DEFAULT, d_ct = DEFAULT, d_chain = DEFAULT, ts_now = DEFAULT, ts_cd = DEFAULT, ts3_now = DEFAULT, tstz_now = DEFAULT WHERE id = 2 RETURNING d_now, d_ct, d_chain, ts_now, ts_cd, ts3_now, tstz_now`).
		Scan(&dNow, &dCT, &dChain, &tsNow, &tsCD, &ts3Now, &tstzNow); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx partitioned UPDATE = DEFAULT RETURNING: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	assertRow("tx-update-default-returning", dNow, dCT, dChain, tsNow, tsCD, ts3Now, tstzNow)
}

func TestColumnDefaultsPartitionedVolatileKeyCheckAndPKRekey(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 1. CHECK constraint must still be enforced when a partitioned UPDATE touches
	// the partition key with a volatile DEFAULT (explicit tx + RETURNING).
	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('part_chk_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval part_chk_s: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_chk (id INT NOT NULL DEFAULT nextval('part_chk_s'), bal INT NOT NULL, CHECK (bal >= 0)) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_chk: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_chk_c1 PARTITION OF part_chk FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE part_chk_c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_chk (id, bal) VALUES (50, 10)`); err != nil {
		t.Fatalf("INSERT part_chk: %v", err)
	}

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE part_chk SET id = DEFAULT, bal = -5 WHERE id = 50`); err == nil {
		_ = tx.Rollback()
		t.Fatal("expected CHECK violation on partitioned UPDATE with volatile DEFAULT on partition key")
	}
	_ = tx.Rollback()

	var gotID, gotBal int64
	if err := conn.QueryRowContext(ctx, `SELECT id, bal FROM part_chk WHERE id = 50`).Scan(&gotID, &gotBal); err != nil || gotID != 50 || gotBal != 10 {
		t.Fatalf("row should remain untouched at (50, 10), got (%d, %d) err=%v", gotID, gotBal, err)
	}

	tx, err = conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var retID, retBal int64
	if err := tx.QueryRowContext(ctx, `UPDATE part_chk SET id = DEFAULT, bal = -5 WHERE id = 50 RETURNING id, bal`).Scan(&retID, &retBal); err == nil {
		_ = tx.Rollback()
		t.Fatal("expected CHECK violation on partitioned UPDATE RETURNING with volatile DEFAULT on partition key")
	}
	_ = tx.Rollback()

	if err := conn.QueryRowContext(ctx, `SELECT id, bal FROM part_chk WHERE id = 50`).Scan(&gotID, &gotBal); err != nil || gotID != 50 || gotBal != 10 {
		t.Fatalf("row should remain untouched at (50, 10) after RETURNING failure, got (%d, %d) err=%v", gotID, gotBal, err)
	}

	// 2. Partition key that is also PRIMARY KEY must be re-keyed properly on both
	// non-RETURNING and RETURNING transactional updates (single nextval evaluation).
	if err := conn.QueryRowContext(ctx, `SELECT setval('part_pkrekey_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval part_pkrekey_s: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_pkrekey (id INT PRIMARY KEY DEFAULT nextval('part_pkrekey_s'), v TEXT) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_pkrekey: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_pkrekey_c1 PARTITION OF part_pkrekey FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE part_pkrekey_c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_pkrekey (id, v) VALUES (50, 'a')`); err != nil {
		t.Fatalf("INSERT part_pkrekey: %v", err)
	}

	tx, err = conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE part_pkrekey SET id = DEFAULT WHERE id = 50`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx UPDATE PK+partition key to volatile DEFAULT: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	var gotV string
	if err := conn.QueryRowContext(ctx, `SELECT v FROM part_pkrekey WHERE id = 50`).Scan(&gotV); !errors.Is(err, stdsql.ErrNoRows) {
		t.Fatalf("old PK id=50 should not exist after re-key, got v=%q err=%v", gotV, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT id, v FROM part_pkrekey WHERE id = 1`).Scan(&gotID, &gotV); err != nil || gotID != 1 || gotV != "a" {
		t.Fatalf("new PK id=1 lookup failed: id=%d v=%q err=%v", gotID, gotV, err)
	}

	tx, err = conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var rID int64
	var rV string
	if err := tx.QueryRowContext(ctx, `UPDATE part_pkrekey SET id = DEFAULT WHERE id = 1 RETURNING id, v`).Scan(&rID, &rV); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx UPDATE RETURNING PK+partition key to volatile DEFAULT: %v", err)
	}
	if rID != 2 || rV != "a" {
		_ = tx.Rollback()
		t.Fatalf("RETURNING got (%d, %q), want (2, \"a\")", rID, rV)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit RETURNING: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT v FROM part_pkrekey WHERE id = 1`).Scan(&gotV); !errors.Is(err, stdsql.ErrNoRows) {
		t.Fatalf("old PK id=1 should not exist after RETURNING re-key, got v=%q err=%v", gotV, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT id, v FROM part_pkrekey WHERE id = 2`).Scan(&gotID, &gotV); err != nil || gotID != 2 || gotV != "a" {
		t.Fatalf("new PK id=2 lookup failed: id=%d v=%q err=%v", gotID, gotV, err)
	}
	var cur int64
	if err := conn.QueryRowContext(ctx, `SELECT currval('part_pkrekey_s')`).Scan(&cur); err != nil || cur != 2 {
		t.Fatalf("currval part_pkrekey_s = %d (err=%v), want 2", cur, err)
	}
}

func TestColumnDefaultsPartitionedAttachedChildVolatileParentDefault(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('part_parent_vol_s', 100)`).Scan(&sv); err != nil {
		t.Fatalf("setval part_parent_vol_s: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT setval('part_child_other_s', 900)`).Scan(&sv); err != nil {
		t.Fatalf("setval part_child_other_s: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_parent_vol (id INT PRIMARY KEY, v INT NOT NULL DEFAULT nextval('part_parent_vol_s')) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_parent_vol: %v", err)
	}
	// Attached child 1 has NO default on v.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_parent_vol_c1 (id INT PRIMARY KEY, v INT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE part_parent_vol_c1: %v", err)
	}
	// Attached child 2 has a DIFFERENT volatile default on v.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_parent_vol_c2 (id INT PRIMARY KEY, v INT NOT NULL DEFAULT nextval('part_child_other_s'))`); err != nil {
		t.Fatalf("CREATE TABLE part_parent_vol_c2: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `ALTER TABLE part_parent_vol ATTACH PARTITION part_parent_vol_c1 FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("ATTACH c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `ALTER TABLE part_parent_vol ATTACH PARTITION part_parent_vol_c2 FOR VALUES FROM (10) TO (20)`); err != nil {
		t.Fatalf("ATTACH c2: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_parent_vol (id, v) VALUES (1, 1), (11, 2)`); err != nil {
		t.Fatalf("INSERT part_parent_vol: %v", err)
	}

	// Plain UPDATE parent SET v = DEFAULT must use parent's volatile sequence on both children.
	if _, err := conn.ExecContext(ctx, `UPDATE part_parent_vol SET v = DEFAULT`); err != nil {
		t.Fatalf("UPDATE parent SET v = DEFAULT: %v", err)
	}
	var v1, v11 int64
	if err := conn.QueryRowContext(ctx, `SELECT v FROM part_parent_vol WHERE id = 1`).Scan(&v1); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT v FROM part_parent_vol WHERE id = 11`).Scan(&v11); err != nil {
		t.Fatal(err)
	}
	if !((v1 == 101 && v11 == 102) || (v1 == 102 && v11 == 101)) {
		t.Fatalf("expected parent sequence values {101,102}, got v1=%d v11=%d", v1, v11)
	}

	// UPDATE ... FROM must also use parent's volatile sequence on attached children.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_parent_vol_src (id INT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_parent_vol_src (id) VALUES (1), (11)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE part_parent_vol SET v = DEFAULT FROM part_parent_vol_src WHERE part_parent_vol.id = part_parent_vol_src.id`); err != nil {
		t.Fatalf("UPDATE parent SET v = DEFAULT FROM: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT v FROM part_parent_vol WHERE id = 1`).Scan(&v1); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT v FROM part_parent_vol WHERE id = 11`).Scan(&v11); err != nil {
		t.Fatal(err)
	}
	if !((v1 == 103 && v11 == 104) || (v1 == 104 && v11 == 103)) {
		t.Fatalf("UPDATE FROM expected parent sequence values {103,104}, got v1=%d v11=%d", v1, v11)
	}
	var cur int64
	if err := conn.QueryRowContext(ctx, `SELECT currval('part_parent_vol_s')`).Scan(&cur); err != nil || cur != 104 {
		t.Fatalf("parent seq currval=%d (err=%v), want 104", cur, err)
	}
}

func TestColumnDefaultsPartitionedUpdateFromReturningAndPKShift(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 1. Captured partitioned UPDATE ... FROM ... RETURNING preserves FROM columns.
	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('part_ufr_s', 10)`).Scan(&sv); err != nil {
		t.Fatalf("setval part_ufr_s: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_ufr (id INT NOT NULL, k INT NOT NULL DEFAULT nextval('part_ufr_s'), v TEXT) PARTITION BY RANGE (k)`); err != nil {
		t.Fatalf("CREATE TABLE part_ufr: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_ufr_c1 PARTITION OF part_ufr FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE part_ufr_c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_ufr_src (id INT PRIMARY KEY, note TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE part_ufr_src: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_ufr (id, k, v) VALUES (50, 50, 'x')`); err != nil {
		t.Fatalf("INSERT part_ufr: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_ufr_src (id, note) VALUES (50, 'from-note')`); err != nil {
		t.Fatalf("INSERT part_ufr_src: %v", err)
	}

	var retK int64
	var retNote string
	if err := conn.QueryRowContext(ctx, `UPDATE part_ufr SET k = DEFAULT FROM part_ufr_src s WHERE part_ufr.id = s.id RETURNING part_ufr.k, s.note`).Scan(&retK, &retNote); err != nil {
		t.Fatalf("UPDATE FROM RETURNING volatile partition key: %v", err)
	}
	if retK != 11 || retNote != "from-note" {
		t.Fatalf("UPDATE FROM RETURNING got (k=%d, note=%q), want (11, \"from-note\")", retK, retNote)
	}

	// Same inside an explicit transaction.
	if _, err := conn.ExecContext(ctx, `UPDATE part_ufr_src SET note = 'tx-note' WHERE id = 50`); err != nil {
		t.Fatal(err)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRowContext(ctx, `UPDATE part_ufr SET k = DEFAULT FROM part_ufr_src s WHERE part_ufr.id = s.id RETURNING part_ufr.k, s.note`).Scan(&retK, &retNote); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx UPDATE FROM RETURNING volatile partition key: %v", err)
	}
	if retK != 12 || retNote != "tx-note" {
		_ = tx.Rollback()
		t.Fatalf("tx UPDATE FROM RETURNING got (k=%d, note=%q), want (12, \"tx-note\")", retK, retNote)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// 2. Statement-wide PK shift (1 -> 2, 2 -> 3) within one partition.
	if err := conn.QueryRowContext(ctx, `SELECT setval('part_shift_s', 1)`).Scan(&sv); err != nil {
		t.Fatalf("setval part_shift_s: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_shift (id INT PRIMARY KEY DEFAULT nextval('part_shift_s'), tag TEXT) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_shift: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_shift_c1 PARTITION OF part_shift FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE part_shift_c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_shift (id, tag) VALUES (1, 'a'), (2, 'b')`); err != nil {
		t.Fatalf("INSERT part_shift: %v", err)
	}
	tx, err = conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE part_shift SET id = DEFAULT`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("statement-wide PK shift 1->2, 2->3 failed: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var cur int64
	if err := conn.QueryRowContext(ctx, `SELECT currval('part_shift_s')`).Scan(&cur); err != nil || cur != 3 {
		t.Fatalf("part_shift_s currval=%d (err=%v), want 3", cur, err)
	}
	var oldTag string
	if err := conn.QueryRowContext(ctx, `SELECT tag FROM part_shift WHERE id = 1`).Scan(&oldTag); !errors.Is(err, stdsql.ErrNoRows) {
		t.Fatalf("old PK id=1 should be gone after shift, got tag=%q err=%v", oldTag, err)
	}
	var cnt int64
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM part_shift WHERE id IN (2, 3)`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("expected 2 shifted rows at ids {2,3}, got cnt=%d err=%v", cnt, err)
	}
}

func TestColumnDefaultsOnConflictSharedStatementClock(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE oc_clk (id INT PRIMARY KEY, v TEXT, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`); err != nil {
		t.Fatalf("CREATE TABLE oc_clk: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO oc_clk (id, v) VALUES (1, 'old1'), (2, 'old2')`); err != nil {
		t.Fatalf("INSERT oc_clk: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO oc_clk (id, v) VALUES (1, 'new1'), (2, 'new2') ON CONFLICT (id) DO UPDATE SET updated_at = DEFAULT`); err != nil {
		t.Fatalf("ON CONFLICT DO UPDATE SET updated_at = DEFAULT: %v", err)
	}
	var t1, t2 string
	if err := db.QueryRowContext(ctx, `SELECT updated_at::text FROM oc_clk WHERE id = 1`).Scan(&t1); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT updated_at::text FROM oc_clk WHERE id = 2`).Scan(&t2); err != nil {
		t.Fatal(err)
	}
	if t1 == "" || t1 != t2 {
		t.Fatalf("expected identical NOW() timestamp across conflicting rows in one statement, got t1=%q t2=%q", t1, t2)
	}
}

func TestColumnDefaultsPartitionedUpdateFromAbsentParentDefault(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE part_nodef_p (id INT PRIMARY KEY, v INT) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE parent: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_nodef_c (id INT PRIMARY KEY, v INT DEFAULT 42)`); err != nil {
		t.Fatalf("CREATE TABLE child: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE part_nodef_p ATTACH PARTITION part_nodef_c FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("ATTACH PARTITION: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_nodef_s (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE src: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_nodef_p (id, v) VALUES (1, 10)`); err != nil {
		t.Fatalf("INSERT parent: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_nodef_s (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT src: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE part_nodef_p SET v = DEFAULT FROM part_nodef_s WHERE part_nodef_p.id = part_nodef_s.id`); err != nil {
		t.Fatalf("UPDATE FROM DEFAULT with absent parent default: %v", err)
	}
	var gotV stdsql.NullInt64
	if err := db.QueryRowContext(ctx, `SELECT v FROM part_nodef_p WHERE id = 1`).Scan(&gotV); err != nil {
		t.Fatalf("SELECT parent: %v", err)
	}
	if gotV.Valid {
		t.Fatalf("expected NULL from absent parent default (not child default 42), got %d", gotV.Int64)
	}
}

func TestColumnDefaultsPartitionedDirectExecUpdateCrossPartitionAtomicity(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()

	var sv int64
	if err := db.QueryRowContext(ctx, `SELECT setval('part_atom_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_atom (id INT NOT NULL, v INT NOT NULL DEFAULT CASE WHEN nextval('part_atom_s') > 0 THEN 1 ELSE 2 END) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE parent: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_atom_c1 PARTITION OF part_atom FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_atom_c2 PARTITION OF part_atom FOR VALUES FROM (10) TO (20)`); err != nil {
		t.Fatalf("CREATE TABLE c2: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX part_atom_c2_v_idx ON part_atom_c2 (v)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_atom (id, v) VALUES (1, 10), (11, 20), (12, 30)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// Autocommit UPDATE across 2 partitions must roll back child 1 when child 2 fails unique index.
	if _, err := db.ExecContext(ctx, `UPDATE part_atom SET v = DEFAULT`); err == nil {
		t.Fatal("expected UPDATE across partitions with unique conflict to fail")
	} else if !strings.Contains(strings.ToLower(err.Error()), "unique") {
		t.Fatalf("expected unique constraint error, got: %v", err)
	}
	var v1, v11, v12 int64
	if err := db.QueryRowContext(ctx, `SELECT v FROM part_atom WHERE id = 1`).Scan(&v1); err != nil {
		t.Fatalf("SELECT id=1: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT v FROM part_atom WHERE id = 11`).Scan(&v11); err != nil {
		t.Fatalf("SELECT id=11: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT v FROM part_atom WHERE id = 12`).Scan(&v12); err != nil {
		t.Fatalf("SELECT id=12: %v", err)
	}
	if v1 != 10 || v11 != 20 || v12 != 30 {
		t.Fatalf("cross-partition partial update leaked: got (v1=%d, v11=%d, v12=%d), want (10, 20, 30)", v1, v11, v12)
	}
}

func TestColumnDefaultsPartitionedVolatileKeyTriggerContextIsolation(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()

	var sv int64
	if err := db.QueryRowContext(ctx, `SELECT setval('part_trg_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_trg (id INT NOT NULL DEFAULT nextval('part_trg_s'), v INT NOT NULL) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_trg: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_trg_c1 PARTITION OF part_trg FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE part_trg_c1: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_trg_audit (id INT NOT NULL, val INT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE part_trg_audit: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE FUNCTION part_trg_fn() RETURNS TRIGGER AS $$ UPDATE part_trg_audit SET val = 99 WHERE id = 1; $$ LANGUAGE SQL`); err != nil {
		t.Fatalf("CREATE FUNCTION: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TRIGGER part_trg_after AFTER UPDATE ON part_trg FOR EACH ROW EXECUTE FUNCTION part_trg_fn()`); err != nil {
		t.Fatalf("CREATE TRIGGER: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_trg (id, v) VALUES (50, 7)`); err != nil {
		t.Fatalf("INSERT part_trg: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_trg_audit (id, val) VALUES (1, 10)`); err != nil {
		t.Fatalf("INSERT part_trg_audit: %v", err)
	}

	if _, err := db.ExecContext(ctx, `UPDATE part_trg SET id = DEFAULT WHERE id = 50`); err != nil {
		t.Fatalf("UPDATE with AFTER UPDATE trigger failed: %v", err)
	}
	var gotID, gotAudit int64
	if err := db.QueryRowContext(ctx, `SELECT id FROM part_trg WHERE v = 7`).Scan(&gotID); err != nil || gotID != 1 {
		t.Fatalf("parent row id=%d (err=%v), want 1", gotID, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT val FROM part_trg_audit WHERE id = 1`).Scan(&gotAudit); err != nil || gotAudit != 99 {
		t.Fatalf("audit row val=%d (err=%v), want 99", gotAudit, err)
	}
}

func TestColumnDefaultsPartitionedDirectExecUpdateCheckAndConstFromAtomicity(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()

	// 1. Direct ExecUpdate with volatile DEFAULT + CHECK violation across 2 partitions
	// must enforce CHECK and leave both partitions unchanged.
	var sv int64
	if err := db.QueryRowContext(ctx, `SELECT setval('part_chk2_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_chk2 (id INT NOT NULL, v INT NOT NULL DEFAULT nextval('part_chk2_s'), bal INT NOT NULL, CHECK (bal >= 0)) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_chk2: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_chk2_c1 PARTITION OF part_chk2 FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_chk2_c2 PARTITION OF part_chk2 FOR VALUES FROM (10) TO (20)`); err != nil {
		t.Fatalf("CREATE TABLE c2: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_chk2 (id, v, bal) VALUES (1, 100, 10), (11, 200, 20)`); err != nil {
		t.Fatalf("INSERT part_chk2: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE part_chk2 SET v = DEFAULT, bal = -5`); err == nil {
		t.Fatal("expected CHECK violation on cross-partition volatile DEFAULT UPDATE")
	}
	var v1, v11, b1, b11 int64
	if err := db.QueryRowContext(ctx, `SELECT v, bal FROM part_chk2 WHERE id = 1`).Scan(&v1, &b1); err != nil || v1 != 100 || b1 != 10 {
		t.Fatalf("part_chk2 id=1 mutated: got (%d, %d) err=%v, want (100, 10)", v1, b1, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT v, bal FROM part_chk2 WHERE id = 11`).Scan(&v11, &b11); err != nil || v11 != 200 || b11 != 20 {
		t.Fatalf("part_chk2 id=11 mutated: got (%d, %d) err=%v, want (200, 20)", v11, b11, err)
	}

	// 2. Direct ExecUpdate with constant parent DEFAULT in UPDATE ... FROM across
	// 2 partitions must roll back child 1 when child 2 hits a UNIQUE conflict.
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_cfrom (id INT NOT NULL, v INT NOT NULL DEFAULT 7) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_cfrom: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_cfrom_c1 PARTITION OF part_cfrom FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_cfrom_c2 PARTITION OF part_cfrom FOR VALUES FROM (10) TO (20)`); err != nil {
		t.Fatalf("CREATE TABLE c2: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX part_cfrom_c2_v_idx ON part_cfrom_c2 (v)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_cfrom_src (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE src: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_cfrom (id, v) VALUES (1, 10), (11, 20), (12, 30)`); err != nil {
		t.Fatalf("INSERT part_cfrom: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_cfrom_src (id) VALUES (1), (11), (12)`); err != nil {
		t.Fatalf("INSERT part_cfrom_src: %v", err)
	}
	parsed, err := tdbsql.Parse(`UPDATE part_cfrom SET v = DEFAULT FROM part_cfrom_src WHERE part_cfrom.id = part_cfrom_src.id`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	updStmt := parsed.(*tdbsql.UpdateStmt)
	if _, _, err := tdbsql.ExecUpdate(ctx, mgr, updStmt, nil, query.QueryOptions{}, 1); err == nil {
		t.Fatal("expected direct ExecUpdate UPDATE ... FROM with const default unique conflict to fail")
	} else if !strings.Contains(strings.ToLower(err.Error()), "unique") {
		t.Fatalf("expected unique constraint error, got: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT v FROM part_cfrom WHERE id = 1`).Scan(&v1); err != nil || v1 != 10 {
		t.Fatalf("child 1 mutated on rollback: v1=%d err=%v, want 10", v1, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT v FROM part_cfrom WHERE id = 11`).Scan(&v11); err != nil || v11 != 20 {
		t.Fatalf("child 2 row 11 mutated on rollback: v11=%d err=%v, want 20", v11, err)
	}
}

func TestColumnDefaultsPartitionedTempTxDeferredFKDDLBarrierAndChildTriggers(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()

	// 1. INITIALLY DEFERRED FK violation must be rejected on commit for multi-partition DEFAULT UPDATE.
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_dfk_ref (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE ref: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_dfk_ref (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT ref: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_dfk_p (id INT NOT NULL, ref_id INT NOT NULL DEFAULT 999 REFERENCES part_dfk_ref(id) DEFERRABLE INITIALLY DEFERRED) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_dfk_p: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_dfk_c1 PARTITION OF part_dfk_p FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_dfk_c2 PARTITION OF part_dfk_p FOR VALUES FROM (10) TO (20)`); err != nil {
		t.Fatalf("CREATE TABLE c2: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_dfk_p (id, ref_id) VALUES (1, 1), (11, 1)`); err != nil {
		t.Fatalf("INSERT part_dfk_p: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE part_dfk_p SET ref_id = DEFAULT`); err == nil {
		t.Fatal("expected deferred FK violation on multi-partition DEFAULT UPDATE commit")
	}
	var r1, r11 int64
	if err := db.QueryRowContext(ctx, `SELECT ref_id FROM part_dfk_p WHERE id = 1`).Scan(&r1); err != nil || r1 != 1 {
		t.Fatalf("part_dfk_p id=1 mutated: ref_id=%d err=%v, want 1", r1, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT ref_id FROM part_dfk_p WHERE id = 11`).Scan(&r11); err != nil || r11 != 1 {
		t.Fatalf("part_dfk_p id=11 mutated: ref_id=%d err=%v, want 1", r11, err)
	}

	// 2. Subsequent CREATE TABLE after multi-partition DEFAULT UPDATE ... RETURNING
	// (both failure and success paths) must NOT deadlock on txDDLUnlock.
	rows, err := db.QueryContext(ctx, `UPDATE part_dfk_p SET ref_id = DEFAULT RETURNING id, ref_id`)
	if err == nil {
		rows.Close()
		t.Fatal("expected deferred FK violation on multi-partition DEFAULT UPDATE RETURNING")
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_ddl_after_fail (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE after failed RETURNING deadlocked/failed: %v", err)
	}

	// 3. AFTER UPDATE trigger on affected child partitions fires for each updated row.
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_ctrg (id INT NOT NULL, v INT NOT NULL DEFAULT 7) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_ctrg: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_ctrg_c1 PARTITION OF part_ctrg FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_ctrg_c2 PARTITION OF part_ctrg FOR VALUES FROM (10) TO (20)`); err != nil {
		t.Fatalf("CREATE TABLE c2: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_ctrg_log (msg TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE log: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE FUNCTION part_ctrg_fn() RETURNS TRIGGER AS $$ INSERT INTO part_ctrg_log (msg) VALUES ('hit'); $$ LANGUAGE SQL`); err != nil {
		t.Fatalf("CREATE FUNCTION: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TRIGGER part_ctrg_t1 AFTER UPDATE ON part_ctrg_c1 FOR EACH ROW EXECUTE FUNCTION part_ctrg_fn()`); err != nil {
		t.Fatalf("CREATE TRIGGER c1: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TRIGGER part_ctrg_t2 AFTER UPDATE ON part_ctrg_c2 FOR EACH ROW EXECUTE FUNCTION part_ctrg_fn()`); err != nil {
		t.Fatalf("CREATE TRIGGER c2: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_ctrg (id, v) VALUES (1, 10), (11, 20)`); err != nil {
		t.Fatalf("INSERT part_ctrg: %v", err)
	}
	parsed, err := tdbsql.Parse(`UPDATE part_ctrg SET v = DEFAULT`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	updStmt := parsed.(*tdbsql.UpdateStmt)
	if _, _, err := tdbsql.ExecUpdate(ctx, mgr, updStmt, nil, query.QueryOptions{}, 1); err != nil {
		t.Fatalf("direct ExecUpdate with child triggers failed: %v", err)
	}
	var hitCount int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM part_ctrg_log`).Scan(&hitCount); err != nil || hitCount != 2 {
		t.Fatalf("child trigger hitCount=%d (err=%v), want 2", hitCount, err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_ddl_after_ok (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE after successful multi-partition DEFAULT UPDATE deadlocked/failed: %v", err)
	}
}

func TestColumnDefaultsUpdateReturningVolatileDomainIncCheck(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('dom_inc_vol_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE DOMAIN pos_bal AS INT CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE dom_inc_vol (id INT PRIMARY KEY, v INT NOT NULL DEFAULT nextval('dom_inc_vol_s'), bal pos_bal NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO dom_inc_vol (id, v, bal) VALUES (1, 10, 1), (2, 20, 1)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	var gotBal int64
	if err := conn.QueryRowContext(ctx, `UPDATE dom_inc_vol SET v = DEFAULT, bal = bal - 1 WHERE id = 1 RETURNING bal`).Scan(&gotBal); err == nil {
		t.Fatal("expected domain CHECK violation on single-row UPDATE RETURNING with volatile DEFAULT")
	}
	if err := conn.QueryRowContext(ctx, `SELECT bal FROM dom_inc_vol WHERE id = 1`).Scan(&gotBal); err != nil || gotBal != 1 {
		t.Fatalf("row id=1 mutated: bal=%d err=%v, want 1", gotBal, err)
	}

	rows, err := conn.QueryContext(ctx, `UPDATE dom_inc_vol SET v = DEFAULT, bal = bal - 1 RETURNING bal`)
	if err == nil {
		rows.Close()
		t.Fatal("expected domain CHECK violation on multi-row UPDATE RETURNING with volatile DEFAULT")
	}
	if err := conn.QueryRowContext(ctx, `SELECT bal FROM dom_inc_vol WHERE id = 2`).Scan(&gotBal); err != nil || gotBal != 1 {
		t.Fatalf("row id=2 mutated: bal=%d err=%v, want 1", gotBal, err)
	}
}

func TestColumnDefaultsPartitionedDirectExecUpdateSingleChildCheckAndBeforeTriggerCount(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()

	// 1. Direct tdbsql.ExecUpdate on a single pruned partition with random() DEFAULT
	// and CHECK (bal >= 0) must enforce CHECK and leave bal unchanged.
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_sc_chk (id INT NOT NULL, v DOUBLE PRECISION NOT NULL DEFAULT random(), bal INT NOT NULL, CHECK (bal >= 0)) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_sc_chk: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_sc_chk_c1 PARTITION OF part_sc_chk FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_sc_chk_c2 PARTITION OF part_sc_chk FOR VALUES FROM (10) TO (20)`); err != nil {
		t.Fatalf("CREATE TABLE c2: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_sc_chk (id, bal) VALUES (1, 10), (11, 20)`); err != nil {
		t.Fatalf("INSERT part_sc_chk: %v", err)
	}
	parsed, err := tdbsql.Parse(`UPDATE part_sc_chk SET v = DEFAULT, bal = -5 WHERE id = 1`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	updStmt := parsed.(*tdbsql.UpdateStmt)
	if _, _, err := tdbsql.ExecUpdate(ctx, mgr, updStmt, nil, query.QueryOptions{}, 1); err == nil {
		t.Fatal("expected CHECK violation on direct single-child partitioned DEFAULT ExecUpdate")
	}
	var gotBal int64
	if err := db.QueryRowContext(ctx, `SELECT bal FROM part_sc_chk WHERE id = 1`).Scan(&gotBal); err != nil || gotBal != 10 {
		t.Fatalf("part_sc_chk id=1 mutated: bal=%d err=%v, want 10", gotBal, err)
	}

	// 2. Child BEFORE UPDATE trigger fires exact matched row count (0 for 0 matches, 3 for 3 matches).
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_bc (id INT NOT NULL, v INT NOT NULL DEFAULT 5) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_bc: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_bc_c1 PARTITION OF part_bc FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE part_bc_log (msg TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE log: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE FUNCTION part_bc_fn() RETURNS TRIGGER AS $$ INSERT INTO part_bc_log (msg) VALUES ('b'); $$ LANGUAGE SQL`); err != nil {
		t.Fatalf("CREATE FUNCTION: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TRIGGER part_bc_t1 BEFORE UPDATE ON part_bc_c1 FOR EACH ROW EXECUTE FUNCTION part_bc_fn()`); err != nil {
		t.Fatalf("CREATE TRIGGER: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO part_bc (id, v) VALUES (1, 1), (2, 2), (3, 3)`); err != nil {
		t.Fatalf("INSERT part_bc: %v", err)
	}

	// 0 matches -> 0 trigger fires.
	parsed0, err := tdbsql.Parse(`UPDATE part_bc SET v = DEFAULT WHERE id = 9`)
	if err != nil {
		t.Fatalf("Parse 0-match: %v", err)
	}
	if _, _, err := tdbsql.ExecUpdate(ctx, mgr, parsed0.(*tdbsql.UpdateStmt), nil, query.QueryOptions{}, 1); err != nil {
		t.Fatalf("ExecUpdate 0-match: %v", err)
	}
	var cnt int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM part_bc_log`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("0-match BEFORE trigger count=%d (err=%v), want 0", cnt, err)
	}

	// 3 matches -> 3 trigger fires.
	parsed3, err := tdbsql.Parse(`UPDATE part_bc SET v = DEFAULT`)
	if err != nil {
		t.Fatalf("Parse 3-match: %v", err)
	}
	if _, _, err := tdbsql.ExecUpdate(ctx, mgr, parsed3.(*tdbsql.UpdateStmt), nil, query.QueryOptions{}, 1); err != nil {
		t.Fatalf("ExecUpdate 3-match: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM part_bc_log`).Scan(&cnt); err != nil || cnt != 3 {
		t.Fatalf("3-match BEFORE trigger count=%d (err=%v), want 3", cnt, err)
	}
}

func TestColumnDefaultsPartitionedDomainIncAndZeroMatchNoReeval(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 1. Direct tdbsql.ExecUpdate on partitioned table with domain CHECK (VALUE > 0)
	// and SET v = DEFAULT, bal = bal - 1 must fail and leave bal unchanged.
	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('part_dominc_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE DOMAIN part_pos_bal AS INT CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_dominc (id INT NOT NULL, v INT NOT NULL DEFAULT 1, bal part_pos_bal NOT NULL) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_dominc_c1 PARTITION OF part_dominc FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_dominc (id, v, bal) VALUES (1, 10, 1)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	parsed, err := tdbsql.Parse(`UPDATE part_dominc SET v = DEFAULT, bal = bal - 1 WHERE id = 1`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if _, _, err := tdbsql.ExecUpdate(ctx, mgr, parsed.(*tdbsql.UpdateStmt), nil, query.QueryOptions{}, 1); err == nil {
		t.Fatal("expected domain CHECK violation on direct partitioned DEFAULT ExecUpdate")
	}
	var gotBal int64
	if err := conn.QueryRowContext(ctx, `SELECT bal FROM part_dominc WHERE id = 1`).Scan(&gotBal); err != nil || gotBal != 1 {
		t.Fatalf("part_dominc bal=%d (err=%v), want 1", gotBal, err)
	}

	// 2. Zero-row preflight with volatile predicate in UPDATE ... FROM ... RETURNING
	// must NOT re-evaluate the predicate a second time in the child executor.
	if err := conn.QueryRowContext(ctx, `SELECT setval('part_cond_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval part_cond_s: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT setval('part_cond_pk_s', 10)`).Scan(&sv); err != nil {
		t.Fatalf("setval part_cond_pk_s: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_cond (id INT NOT NULL DEFAULT nextval('part_cond_pk_s'), v INT NOT NULL) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_cond: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_cond_c1 PARTITION OF part_cond FOR VALUES FROM (10) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_cond_src (v INT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE src: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_cond (id, v) VALUES (50, 7)`); err != nil {
		t.Fatalf("INSERT part_cond: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_cond_src (v) VALUES (7)`); err != nil {
		t.Fatalf("INSERT part_cond_src: %v", err)
	}
	rows, err := conn.QueryContext(ctx, `UPDATE part_cond SET id = DEFAULT FROM part_cond_src WHERE part_cond.v = part_cond_src.v AND nextval('part_cond_s') = 2 RETURNING part_cond.id`)
	if err != nil {
		t.Fatalf("UPDATE FROM volatile predicate RETURNING: %v", err)
	}
	if rows.Next() {
		rows.Close()
		t.Fatal("expected 0 rows from volatile predicate matching 0 rows on first evaluation")
	}
	rows.Close()
	var gotID, condCur int64
	if err := conn.QueryRowContext(ctx, `SELECT id FROM part_cond WHERE v = 7`).Scan(&gotID); err != nil || gotID != 50 {
		t.Fatalf("part_cond id=%d (err=%v), want 50 (untouched)", gotID, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('part_cond_s')`).Scan(&condCur); err != nil || condCur != 1 {
		t.Fatalf("volatile predicate re-evaluated: currval('part_cond_s')=%d (err=%v), want 1", condCur, err)
	}
}

func TestColumnDefaultsTxVisibleDomainIncAndParameterizedBeforeTrigger(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('tx_dominc_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE DOMAIN tx_pos_bal AS INT CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE tx_dominc (id INT PRIMARY KEY, v INT NOT NULL DEFAULT nextval('tx_dominc_s'), bal tx_pos_bal NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO tx_dominc (id, v, bal) VALUES (1, 10, 1), (2, 20, 2)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// 1. Explicit tx UPDATE ... RETURNING with singleOps domain CHECK violation must fail.
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var gotBal int64
	if err := tx.QueryRowContext(ctx, `UPDATE tx_dominc SET v = DEFAULT, bal = bal - 1 WHERE id = 1 RETURNING bal`).Scan(&gotBal); err == nil {
		_ = tx.Rollback()
		t.Fatal("expected domain CHECK violation on explicit tx UPDATE RETURNING")
	}
	_ = tx.Rollback()
	if err := conn.QueryRowContext(ctx, `SELECT bal FROM tx_dominc WHERE id = 1`).Scan(&gotBal); err != nil || gotBal != 1 {
		t.Fatalf("id=1 bal=%d (err=%v), want 1", gotBal, err)
	}

	// 2. Same tx: committed bal=1 -> update bal=2 -> update bal=bal-1 must succeed (bal=1).
	tx, err = conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tx_dominc SET bal = 2 WHERE id = 1`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE bal=2: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tx_dominc SET v = DEFAULT, bal = bal - 1 WHERE id = 1`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("expected tx-visible bal=2-1=1 to succeed: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT bal FROM tx_dominc WHERE id = 1`).Scan(&gotBal); err != nil || gotBal != 1 {
		t.Fatalf("id=1 post-commit bal=%d (err=%v), want 1", gotBal, err)
	}

	// 3. Same tx: committed bal=2 -> update bal=1 -> update bal=bal-1 must fail (bal stays 1).
	tx, err = conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tx_dominc SET bal = 1 WHERE id = 1`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE bal=1 on id=1: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tx_dominc SET bal = 1 WHERE id = 2`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE bal=1 on id=2: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE tx_dominc SET v = DEFAULT, bal = bal - 1 WHERE id = 2`); err == nil {
		_ = tx.Rollback()
		t.Fatal("expected tx-visible bal=1-1=0 to fail domain CHECK")
	}
	_ = tx.Rollback()
	if err := conn.QueryRowContext(ctx, `SELECT bal FROM tx_dominc WHERE id = 2`).Scan(&gotBal); err != nil || gotBal != 2 {
		t.Fatalf("id=2 after rollback bal=%d (err=%v), want 2", gotBal, err)
	}

	// 4. Parameterized UPDATE parent SET v = DEFAULT WHERE id = $1 with child BEFORE UPDATE trigger.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_param_trg (id INT NOT NULL, v INT NOT NULL DEFAULT 5) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_param_trg: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_param_trg_c1 PARTITION OF part_param_trg FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_param_trg_log (msg TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE log: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION part_param_trg_fn() RETURNS TRIGGER AS $$ INSERT INTO part_param_trg_log (msg) VALUES ('p'); $$ LANGUAGE SQL`); err != nil {
		t.Fatalf("CREATE FUNCTION: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER part_param_trg_t1 BEFORE UPDATE ON part_param_trg_c1 FOR EACH ROW EXECUTE FUNCTION part_param_trg_fn()`); err != nil {
		t.Fatalf("CREATE TRIGGER: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_param_trg (id, v) VALUES (1, 1), (2, 2)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	parsed, err := tdbsql.Parse(`UPDATE part_param_trg SET v = DEFAULT WHERE id = $1`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	params := []tdbsql.ParamValue{{Val: query.Int64Value(2)}}
	if _, _, err := tdbsql.ExecUpdate(ctx, mgr, parsed.(*tdbsql.UpdateStmt), params, query.QueryOptions{}, 1); err != nil {
		t.Fatalf("parameterized ExecUpdate failed: %v", err)
	}
	var cnt int64
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM part_param_trg_log`).Scan(&cnt); err != nil || cnt != 1 {
		t.Fatalf("parameterized BEFORE trigger count=%d (err=%v), want 1", cnt, err)
	}
}

func TestColumnDefaultsDomainIncNoopAndVolatileNonDefaultPreflight(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 1. No-op UPDATE t SET bal = bal + 0 RETURNING bal on a numeric domain column
	// must succeed without crashing on empty patched template-v1 document.
	if _, err := conn.ExecContext(ctx, `CREATE DOMAIN noop_pos_bal AS INT CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE noop_dom (id INT PRIMARY KEY, bal noop_pos_bal NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO noop_dom (id, bal) VALUES (1, 5)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var gotBal int64
	if err := tx.QueryRowContext(ctx, `UPDATE noop_dom SET bal = bal + 0 WHERE id = 1 RETURNING bal`).Scan(&gotBal); err != nil {
		_ = tx.Rollback()
		t.Fatalf("no-op UPDATE bal+0 RETURNING failed: %v", err)
	}
	if gotBal != 5 {
		_ = tx.Rollback()
		t.Fatalf("no-op UPDATE bal+0 RETURNING got %d, want 5", gotBal)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// 2. Partitioned UPDATE ... FROM with volatile non-DEFAULT expression on partition key
	// must evaluate nextval('move_s') exactly once during preflight routing.
	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('move_s', 98)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_move_vol (k INT NOT NULL, v INT NOT NULL DEFAULT 7) PARTITION BY RANGE (k)`); err != nil {
		t.Fatalf("CREATE TABLE part_move_vol: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_move_vol_c1 PARTITION OF part_move_vol FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_move_vol_src (k INT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE src: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_move_vol (k, v) VALUES (50, 1)`); err != nil {
		t.Fatalf("INSERT part_move_vol: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_move_vol_src (k) VALUES (50)`); err != nil {
		t.Fatalf("INSERT part_move_vol_src: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE part_move_vol SET k = nextval('move_s'), v = DEFAULT FROM part_move_vol_src WHERE part_move_vol.k = part_move_vol_src.k`); err != nil {
		t.Fatalf("UPDATE FROM volatile non-DEFAULT on partition key failed: %v", err)
	}
	var gotK, gotV, cur int64
	if err := conn.QueryRowContext(ctx, `SELECT k, v FROM part_move_vol`).Scan(&gotK, &gotV); err != nil {
		t.Fatalf("SELECT part_move_vol: %v", err)
	}
	if gotK != 99 || gotV != 7 {
		t.Fatalf("expected (k=99, v=7) from single eval, got (k=%d, v=%d)", gotK, gotV)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('move_s')`).Scan(&cur); err != nil || cur != 99 {
		t.Fatalf("move_s double-evaluated: currval=%d (err=%v), want 99", cur, err)
	}
}

func TestColumnDefaultsVolatileWhereAndPreflightedDomainInc(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 1. Constant cross-partition DEFAULT + volatile WHERE predicate must evaluate
	// the WHERE predicate exactly once.
	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('cond2_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval cond2_s: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_cond2 (k INT NOT NULL, v INT NOT NULL DEFAULT 7) PARTITION BY RANGE (k)`); err != nil {
		t.Fatalf("CREATE TABLE part_cond2: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_cond2_c1 PARTITION OF part_cond2 FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_cond2 (k, v) VALUES (50, 1)`); err != nil {
		t.Fatalf("INSERT part_cond2: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE part_cond2 SET k = 51, v = DEFAULT WHERE nextval('cond2_s') = 2`); err != nil {
		t.Fatalf("UPDATE with volatile WHERE: %v", err)
	}
	var gotK, gotV, cur int64
	if err := conn.QueryRowContext(ctx, `SELECT k, v FROM part_cond2`).Scan(&gotK, &gotV); err != nil || gotK != 50 || gotV != 1 {
		t.Fatalf("expected row untouched at (50, 1), got (%d, %d) err=%v", gotK, gotV, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('cond2_s')`).Scan(&cur); err != nil || cur != 1 {
		t.Fatalf("volatile WHERE re-evaluated: currval('cond2_s')=%d (err=%v), want 1", cur, err)
	}

	// 2. Preflighted partitioned UPDATE with volatile non-DEFAULT on partition key
	// and domain CHECK (VALUE > 0) inc op must reject violation and leave bal=1.
	if err := conn.QueryRowContext(ctx, `SELECT setval('dom_preflight_s', 50)`).Scan(&sv); err != nil {
		t.Fatalf("setval dom_preflight_s: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE DOMAIN pf_pos_bal AS INT CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_pf_dom (k INT NOT NULL, bal pf_pos_bal NOT NULL) PARTITION BY RANGE (k)`); err != nil {
		t.Fatalf("CREATE TABLE part_pf_dom: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_pf_dom_c1 PARTITION OF part_pf_dom FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_pf_dom (k, bal) VALUES (10, 1)`); err != nil {
		t.Fatalf("INSERT part_pf_dom: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE part_pf_dom SET k = nextval('dom_preflight_s'), bal = bal - 1`); err == nil {
		t.Fatal("expected domain CHECK violation on preflighted partitioned UPDATE")
	}
	var gotBal int64
	if err := conn.QueryRowContext(ctx, `SELECT bal FROM part_pf_dom WHERE k = 10`).Scan(&gotBal); err != nil || gotBal != 1 {
		t.Fatalf("expected row untouched with bal=1, got bal=%d err=%v", gotBal, err)
	}

	// 3. Partitioned UPDATE ... FROM with volatile derived FROM subquery must
	// evaluate the subquery exactly once during preflight routing.
	if err := conn.QueryRowContext(ctx, `SELECT setval('from_subq_s', 98)`).Scan(&sv); err != nil {
		t.Fatalf("setval from_subq_s: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_subq (k INT NOT NULL, v INT NOT NULL DEFAULT 7) PARTITION BY RANGE (k)`); err != nil {
		t.Fatalf("CREATE TABLE part_subq: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_subq_c1 PARTITION OF part_subq FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_subq (k, v) VALUES (50, 1)`); err != nil {
		t.Fatalf("INSERT part_subq: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE part_subq SET k = s.n, v = DEFAULT FROM (SELECT nextval('from_subq_s') AS n) s`); err != nil {
		t.Fatalf("UPDATE FROM volatile derived subquery failed: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT k, v FROM part_subq`).Scan(&gotK, &gotV); err != nil || gotK != 99 || gotV != 7 {
		t.Fatalf("expected (k=99, v=7) from single eval, got (k=%d, v=%d) err=%v", gotK, gotV, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('from_subq_s')`).Scan(&cur); err != nil || cur != 99 {
		t.Fatalf("from_subq_s double-evaluated: currval=%d (err=%v), want 99", cur, err)
	}
}

func TestColumnDefaultsPartitionedReturningAndVolatileFromTriggers(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 1. Autocommit and explicit tx UPDATE parent SET v = DEFAULT ... RETURNING
	// must fire child BEFORE UPDATE and AFTER UPDATE triggers.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_rtrg (id INT NOT NULL, v INT NOT NULL DEFAULT 7) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_rtrg: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_rtrg_c1 PARTITION OF part_rtrg FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_rtrg_log (phase TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE log: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION part_rtrg_b() RETURNS TRIGGER AS $$ INSERT INTO part_rtrg_log (phase) VALUES ('before'); $$ LANGUAGE SQL`); err != nil {
		t.Fatalf("CREATE FUNCTION before: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION part_rtrg_a() RETURNS TRIGGER AS $$ INSERT INTO part_rtrg_log (phase) VALUES ('after'); $$ LANGUAGE SQL`); err != nil {
		t.Fatalf("CREATE FUNCTION after: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER part_rtrg_tb BEFORE UPDATE ON part_rtrg_c1 FOR EACH ROW EXECUTE FUNCTION part_rtrg_b()`); err != nil {
		t.Fatalf("CREATE TRIGGER before: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER part_rtrg_ta AFTER UPDATE ON part_rtrg_c1 FOR EACH ROW EXECUTE FUNCTION part_rtrg_a()`); err != nil {
		t.Fatalf("CREATE TRIGGER after: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_rtrg (id, v) VALUES (1, 10), (2, 20)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// Autocommit RETURNING.
	rows, err := conn.QueryContext(ctx, `UPDATE part_rtrg SET v = DEFAULT WHERE id = 1 RETURNING v`)
	if err != nil {
		t.Fatalf("autocommit UPDATE RETURNING: %v", err)
	}
	if !rows.Next() {
		rows.Close()
		t.Fatal("expected 1 row from autocommit UPDATE RETURNING")
	}
	rows.Close()
	var bCnt, aCnt int64
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM part_rtrg_log WHERE phase = 'before'`).Scan(&bCnt); err != nil || bCnt != 1 {
		t.Fatalf("autocommit before trigger count=%d (err=%v), want 1", bCnt, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM part_rtrg_log WHERE phase = 'after'`).Scan(&aCnt); err != nil || aCnt != 1 {
		t.Fatalf("autocommit after trigger count=%d (err=%v), want 1", aCnt, err)
	}

	// Explicit tx RETURNING.
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	rows, err = tx.QueryContext(ctx, `UPDATE part_rtrg SET v = DEFAULT WHERE id = 2 RETURNING v`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx UPDATE RETURNING: %v", err)
	}
	if !rows.Next() {
		rows.Close()
		_ = tx.Rollback()
		t.Fatal("expected 1 row from tx UPDATE RETURNING")
	}
	rows.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM part_rtrg_log WHERE phase = 'before'`).Scan(&bCnt); err != nil || bCnt != 2 {
		t.Fatalf("tx before trigger count=%d (err=%v), want 2", bCnt, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM part_rtrg_log WHERE phase = 'after'`).Scan(&aCnt); err != nil || aCnt != 2 {
		t.Fatalf("tx after trigger count=%d (err=%v), want 2", aCnt, err)
	}

	// 2. Non-key DEFAULT + volatile UPDATE ... FROM predicate + child FOR EACH ROW
	// BEFORE UPDATE trigger must evaluate the predicate exactly once.
	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('trg_cond_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval trg_cond_s: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_tcond_src (id INT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE src: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_tcond_src (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT src: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE part_rtrg SET v = DEFAULT FROM part_tcond_src WHERE part_rtrg.id = part_tcond_src.id AND nextval('trg_cond_s') = 2`); err != nil {
		t.Fatalf("UPDATE FROM volatile predicate with child BEFORE trigger: %v", err)
	}
	var cur int64
	if err := conn.QueryRowContext(ctx, `SELECT currval('trg_cond_s')`).Scan(&cur); err != nil || cur != 1 {
		t.Fatalf("volatile predicate double-evaluated with child BEFORE trigger: currval=%d (err=%v), want 1", cur, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM part_rtrg_log WHERE phase = 'before'`).Scan(&bCnt); err != nil || bCnt != 2 {
		t.Fatalf("0-match volatile UPDATE FROM fired BEFORE trigger: count=%d (err=%v), want 2", bCnt, err)
	}
}

func TestColumnDefaultsPointMissingBeforeTriggerAndOrdinaryTxFromTrigger(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 1. Missing point-target PK on partitioned table with child BEFORE UPDATE trigger
	// and volatile DEFAULT must affect 0 rows, fire 0 triggers, and not advance sequence.
	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('part_miss_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval part_miss_s: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_miss (id INT PRIMARY KEY, v INT NOT NULL DEFAULT nextval('part_miss_s'), w DOUBLE PRECISION) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE part_miss: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_miss_c1 PARTITION OF part_miss FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_miss_log (msg TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE log: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION part_miss_fn() RETURNS TRIGGER AS $$ INSERT INTO part_miss_log (msg) VALUES ('m'); $$ LANGUAGE SQL`); err != nil {
		t.Fatalf("CREATE FUNCTION: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER part_miss_t1 BEFORE UPDATE ON part_miss_c1 FOR EACH ROW EXECUTE FUNCTION part_miss_fn()`); err != nil {
		t.Fatalf("CREATE TRIGGER: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_miss (id, v, w) VALUES (10, 5, 0.5)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	res, err := conn.ExecContext(ctx, `UPDATE part_miss SET v = DEFAULT, w = random() WHERE id = 11`)
	if err != nil {
		t.Fatalf("UPDATE missing PK: %v", err)
	}
	affected, _ := res.RowsAffected()
	if affected != 0 {
		t.Fatalf("affected=%d, want 0", affected)
	}
	var cnt, cur int64
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM part_miss_log`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("missing PK fired BEFORE trigger: count=%d (err=%v), want 0", cnt, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('part_miss_s')`).Scan(&cur); err != nil || cur != 0 {
		t.Fatalf("missing PK advanced sequence: currval=%d (err=%v), want 0", cur, err)
	}

	// 2. Ordinary transactional UPDATE ... FROM with volatile predicate and
	// FOR EACH ROW BEFORE UPDATE trigger must evaluate the predicate exactly once.
	if err := conn.QueryRowContext(ctx, `SELECT setval('cond_tx_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval cond_tx_s: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE ord_tx_t (id INT PRIMARY KEY, v INT NOT NULL DEFAULT 9)`); err != nil {
		t.Fatalf("CREATE TABLE ord_tx_t: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE ord_tx_s (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE ord_tx_s: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE ord_tx_log (msg TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE ord_tx_log: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION ord_tx_fn() RETURNS TRIGGER AS $$ INSERT INTO ord_tx_log (msg) VALUES ('o'); $$ LANGUAGE SQL`); err != nil {
		t.Fatalf("CREATE FUNCTION ord_tx_fn: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER ord_tx_t1 BEFORE UPDATE ON ord_tx_t FOR EACH ROW EXECUTE FUNCTION ord_tx_fn()`); err != nil {
		t.Fatalf("CREATE TRIGGER ord_tx_t1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO ord_tx_t (id, v) VALUES (1, 1)`); err != nil {
		t.Fatalf("INSERT ord_tx_t: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO ord_tx_s (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT ord_tx_s: %v", err)
	}

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE ord_tx_t SET v = DEFAULT FROM ord_tx_s WHERE ord_tx_t.id = ord_tx_s.id AND nextval('cond_tx_s') = 2`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ordinary tx UPDATE FROM volatile predicate: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('cond_tx_s')`).Scan(&cur); err != nil || cur != 1 {
		t.Fatalf("ordinary tx volatile predicate re-evaluated: currval=%d (err=%v), want 1", cur, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM ord_tx_log`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("ordinary tx 0-match fired BEFORE trigger: count=%d (err=%v), want 0", cnt, err)
	}
}

func TestColumnDefaultsPartitionedZeroMatchStatementTrigger(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_stmt_trg (id INT NOT NULL, v INT NOT NULL DEFAULT 7) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE parent: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_stmt_trg_c1 PARTITION OF part_stmt_trg FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_stmt_trg_src (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE src: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE part_stmt_trg_log (msg TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE log: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION part_stmt_trg_fn() RETURNS TRIGGER AS $$ INSERT INTO part_stmt_trg_log (msg) VALUES ('stmt'); $$ LANGUAGE SQL`); err != nil {
		t.Fatalf("CREATE FUNCTION: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER part_stmt_trg_after AFTER UPDATE ON part_stmt_trg_c1 FOR EACH STATEMENT EXECUTE FUNCTION part_stmt_trg_fn()`); err != nil {
		t.Fatalf("CREATE TRIGGER: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_stmt_trg (id, v) VALUES (10, 1)`); err != nil {
		t.Fatalf("INSERT parent: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO part_stmt_trg_src (id) VALUES (99)`); err != nil {
		t.Fatalf("INSERT src: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE part_stmt_trg SET id = id, v = DEFAULT FROM part_stmt_trg_src WHERE part_stmt_trg.id = part_stmt_trg_src.id`); err != nil {
		t.Fatalf("0-match UPDATE FROM with statement trigger: %v", err)
	}
	var cnt int64
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM part_stmt_trg_log`).Scan(&cnt); err != nil || cnt != 1 {
		t.Fatalf("expected 0-match FOR EACH STATEMENT AFTER UPDATE trigger to fire once, got %d (err=%v)", cnt, err)
	}
}

func TestColumnDefaultsFinalBeforeTriggerEdgeCases(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 1. Ordinary non-FROM UPDATE (Exec and RETURNING) with volatile WHERE predicate
	// and FOR EACH ROW BEFORE UPDATE trigger evaluates predicate once.
	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('ord_nofrom_s', 0)`).Scan(&sv); err != nil {
		t.Fatalf("setval: %v", err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE ord_nf (id INT PRIMARY KEY, v INT NOT NULL DEFAULT 9)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE ord_nf_log (msg TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION ord_nf_fn() RETURNS TRIGGER AS $$ INSERT INTO ord_nf_log (msg) VALUES ('n'); $$ LANGUAGE SQL`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER ord_nf_t1 BEFORE UPDATE ON ord_nf FOR EACH ROW EXECUTE FUNCTION ord_nf_fn()`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO ord_nf (id, v) VALUES (1, 1)`); err != nil {
		t.Fatal(err)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE ord_nf SET v = DEFAULT WHERE nextval('ord_nofrom_s') = 2`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("non-FROM Exec volatile WHERE: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var cur, cnt int64
	if err := conn.QueryRowContext(ctx, `SELECT currval('ord_nofrom_s')`).Scan(&cur); err != nil || cur != 1 {
		t.Fatalf("non-FROM Exec re-evaluated WHERE: currval=%d (err=%v), want 1", cur, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT setval('ord_nofrom_s', 0)`).Scan(&sv); err != nil {
		t.Fatal(err)
	}
	tx, err = conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := tx.QueryContext(ctx, `UPDATE ord_nf SET v = DEFAULT WHERE nextval('ord_nofrom_s') = 2 RETURNING v`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("non-FROM RETURNING volatile WHERE: %v", err)
	}
	rows.Close()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('ord_nofrom_s')`).Scan(&cur); err != nil || cur != 1 {
		t.Fatalf("non-FROM RETURNING re-evaluated WHERE: currval=%d (err=%v), want 1", cur, err)
	}

	// 2. Parent-level FOR EACH ROW BEFORE UPDATE trigger with volatile UPDATE ... FROM predicate.
	if err := conn.QueryRowContext(ctx, `SELECT setval('p_trg_cond_s', 0)`).Scan(&sv); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE p_btrg (id INT NOT NULL, v INT NOT NULL DEFAULT 7) PARTITION BY RANGE (id)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE p_btrg_c1 PARTITION OF p_btrg FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE p_btrg_src (id INT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE p_btrg_log (msg TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION p_btrg_fn() RETURNS TRIGGER AS $$ INSERT INTO p_btrg_log (msg) VALUES ('p'); $$ LANGUAGE SQL`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER p_btrg_t1 BEFORE UPDATE ON p_btrg FOR EACH ROW EXECUTE FUNCTION p_btrg_fn()`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO p_btrg (id, v) VALUES (10, 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO p_btrg_src (id) VALUES (10)`); err != nil {
		t.Fatal(err)
	}
	tx, err = conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE p_btrg SET v = DEFAULT FROM p_btrg_src WHERE p_btrg.id = p_btrg_src.id AND nextval('p_trg_cond_s') = 2`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("parent BEFORE trigger UPDATE FROM volatile WHERE: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT currval('p_trg_cond_s')`).Scan(&cur); err != nil || cur != 1 {
		t.Fatalf("parent BEFORE trigger re-evaluated WHERE: currval=%d (err=%v), want 1", cur, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM p_btrg_log`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("parent BEFORE trigger fired on 0-match: count=%d (err=%v), want 0", cnt, err)
	}

	// 3. Child BEFORE UPDATE trigger mutating partition key out of bounds must fail cleanly.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE p_oob (k INT NOT NULL, v INT NOT NULL DEFAULT 7) PARTITION BY RANGE (k)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE p_oob_c1 PARTITION OF p_oob FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION p_oob_fn() RETURNS TRIGGER AS $$ UPDATE p_oob_c1 SET k = 999 WHERE k = 10; $$ LANGUAGE SQL`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER p_oob_t1 BEFORE UPDATE ON p_oob_c1 FOR EACH ROW EXECUTE FUNCTION p_oob_fn()`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO p_oob (k, v) VALUES (10, 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE p_oob SET v = DEFAULT WHERE k = 10`); err == nil {
		t.Fatal("expected out-of-bounds partition key mutation in BEFORE UPDATE trigger to fail")
	}
	var gotK int64
	if err := conn.QueryRowContext(ctx, `SELECT k FROM p_oob`).Scan(&gotK); err != nil || gotK != 10 {
		t.Fatalf("expected row rolled back to k=10, got k=%d err=%v", gotK, err)
	}
}

func TestColumnDefaultsPostTriggerBoundsAndOnConflictUntargetedUnique(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 1. Partition [1,10) with k=4, BEFORE UPDATE OF v trigger setting k=9,
	// UPDATE pt SET k=k+1, v=DEFAULT -> final k=10 violates [1,10) and must roll back.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE pt_inc_oob (k INT NOT NULL, v INT NOT NULL DEFAULT 7) PARTITION BY RANGE (k)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE pt_inc_oob_c1 PARTITION OF pt_inc_oob FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION pt_inc_oob_fn() RETURNS TRIGGER AS $$ UPDATE pt_inc_oob_c1 SET k = 9 WHERE k = 4; $$ LANGUAGE SQL`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER pt_inc_oob_t1 BEFORE UPDATE OF v ON pt_inc_oob_c1 FOR EACH ROW EXECUTE FUNCTION pt_inc_oob_fn()`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO pt_inc_oob (k, v) VALUES (4, 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE pt_inc_oob SET k = k + 1, v = DEFAULT`); err == nil {
		t.Fatal("expected post-update k=10 out-of-bounds error (Exec)")
	}
	var gotK int64
	if err := conn.QueryRowContext(ctx, `SELECT k FROM pt_inc_oob`).Scan(&gotK); err != nil || gotK != 4 {
		t.Fatalf("Exec expected rollback to k=4, got k=%d err=%v", gotK, err)
	}
	rows, err := conn.QueryContext(ctx, `UPDATE pt_inc_oob SET k = k + 1, v = DEFAULT RETURNING k`)
	if err == nil {
		rows.Close()
		t.Fatal("expected post-update k=10 out-of-bounds error (RETURNING)")
	}
	if err := conn.QueryRowContext(ctx, `SELECT k FROM pt_inc_oob`).Scan(&gotK); err != nil || gotK != 4 {
		t.Fatalf("RETURNING expected rollback to k=4, got k=%d err=%v", gotK, err)
	}

	// 2. ON CONFLICT DO UPDATE hitting a unique violation on a DIFFERENT unique index
	// than the conflict arbiter must NOT retry (so volatile nextval does not advance twice).
	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('oc_untarget_s', 0)`).Scan(&sv); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE oc_untarget (id INT PRIMARY KEY, u INT NOT NULL, n INT NOT NULL DEFAULT nextval('oc_untarget_s'))`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE UNIQUE INDEX oc_untarget_u_idx ON oc_untarget (u)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE UNIQUE INDEX oc_untarget_n_idx ON oc_untarget (n)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO oc_untarget (id, u, n) VALUES (1, 10, 1), (2, 20, 20)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO oc_untarget (id, u, n) VALUES (3, 20, 99) ON CONFLICT (u) DO UPDATE SET n = DEFAULT`); err == nil {
		t.Fatal("expected unique violation on untargeted index oc_untarget_n_idx")
	} else if !strings.Contains(strings.ToLower(err.Error()), "unique") {
		t.Fatalf("expected unique error, got: %v", err)
	}
	var cur, n2 int64
	if err := conn.QueryRowContext(ctx, `SELECT currval('oc_untarget_s')`).Scan(&cur); err != nil || cur != 1 {
		t.Fatalf("ON CONFLICT retried untargeted unique violation: currval=%d (err=%v), want 1", cur, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT n FROM oc_untarget WHERE id = 2`).Scan(&n2); err != nil || n2 != 20 {
		t.Fatalf("row id=2 mutated: n=%d (err=%v), want 20", n2, err)
	}
}

func TestColumnDefaultsParentBeforeTriggerBoundsAndOnConflictSameIndexUnique(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 1. Parent BEFORE UPDATE OF v trigger mutating k=9 before captured k=k+1
	// must reject k=10 out of [1,10) and roll back to k=4 (Exec and RETURNING).
	if _, err := conn.ExecContext(ctx, `CREATE TABLE pt_poob (k INT NOT NULL, v INT NOT NULL DEFAULT 7) PARTITION BY RANGE (k)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE pt_poob_c1 PARTITION OF pt_poob FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION pt_poob_fn() RETURNS TRIGGER AS $$ UPDATE pt_poob_c1 SET k = 9 WHERE k = 4; $$ LANGUAGE SQL`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER pt_poob_t1 BEFORE UPDATE OF v ON pt_poob FOR EACH ROW EXECUTE FUNCTION pt_poob_fn()`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO pt_poob (k, v) VALUES (4, 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE pt_poob SET k = k + 1, v = DEFAULT WHERE random() < 2`); err == nil {
		t.Fatal("expected parent trigger post-update k=10 out-of-bounds error (Exec)")
	}
	var gotK int64
	if err := conn.QueryRowContext(ctx, `SELECT k FROM pt_poob`).Scan(&gotK); err != nil || gotK != 4 {
		t.Fatalf("Exec expected rollback to k=4, got k=%d err=%v", gotK, err)
	}
	rows, err := conn.QueryContext(ctx, `UPDATE pt_poob SET k = k + 1, v = DEFAULT WHERE random() < 2 RETURNING k`)
	if err == nil {
		rows.Close()
		t.Fatal("expected parent trigger post-update k=10 out-of-bounds error (RETURNING)")
	}
	if err := conn.QueryRowContext(ctx, `SELECT k FROM pt_poob`).Scan(&gotK); err != nil || gotK != 4 {
		t.Fatalf("RETURNING expected rollback to k=4, got k=%d err=%v", gotK, err)
	}

	// 2. ON CONFLICT (u) DO UPDATE SET u = DEFAULT colliding on the SAME unique
	// index u must NOT retry (so volatile nextval does not advance twice).
	var sv int64
	if err := conn.QueryRowContext(ctx, `SELECT setval('rr_s', 0)`).Scan(&sv); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE rr (id INT PRIMARY KEY, u INT NOT NULL DEFAULT nextval('rr_s'))`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE UNIQUE INDEX rr_u_idx ON rr (u)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO rr (id, u) VALUES (1, 1), (2, 10)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO rr (id, u) VALUES (3, 10) ON CONFLICT (u) DO UPDATE SET u = DEFAULT`); err == nil {
		t.Fatal("expected unique violation on DO UPDATE SET u = DEFAULT")
	} else if !strings.Contains(strings.ToLower(err.Error()), "unique") {
		t.Fatalf("expected unique error, got: %v", err)
	}
	var cur, u2 int64
	if err := conn.QueryRowContext(ctx, `SELECT currval('rr_s')`).Scan(&cur); err != nil || cur != 1 {
		t.Fatalf("ON CONFLICT retried DO UPDATE unique violation: currval=%d (err=%v), want 1", cur, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT u FROM rr WHERE id = 2`).Scan(&u2); err != nil || u2 != 10 {
		t.Fatalf("row id=2 mutated: u=%d (err=%v), want 10", u2, err)
	}

	// 3. Child AFTER UPDATE OF v trigger setting k = 99 on [1,10) partition must be rejected and rolled back.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE pt_aoob (k INT NOT NULL, v INT NOT NULL DEFAULT 7) PARTITION BY RANGE (k)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE pt_aoob_c1 PARTITION OF pt_aoob FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION pt_aoob_fn() RETURNS TRIGGER AS $$ UPDATE pt_aoob_c1 SET k = 99 WHERE k = 4; $$ LANGUAGE SQL`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER pt_aoob_t1 AFTER UPDATE OF v ON pt_aoob_c1 FOR EACH ROW EXECUTE FUNCTION pt_aoob_fn()`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO pt_aoob (k, v) VALUES (4, 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE pt_aoob SET v = DEFAULT WHERE k = 4`); err == nil {
		t.Fatal("expected AFTER UPDATE trigger out-of-bounds error")
	}
	if err := conn.QueryRowContext(ctx, `SELECT k FROM pt_aoob`).Scan(&gotK); err != nil || gotK != 4 {
		t.Fatalf("AFTER UPDATE trigger expected rollback to k=4, got k=%d err=%v", gotK, err)
	}

	// 4. Parent AFTER UPDATE OF v trigger setting k = 99 on [1,10) partition must be rejected and rolled back.
	if _, err := conn.ExecContext(ctx, `CREATE TABLE pt_paoob (k INT NOT NULL, v INT NOT NULL DEFAULT 7) PARTITION BY RANGE (k)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE pt_paoob_c1 PARTITION OF pt_paoob FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION pt_paoob_fn() RETURNS TRIGGER AS $$ UPDATE pt_paoob_c1 SET k = 99 WHERE k = 4; $$ LANGUAGE SQL`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER pt_paoob_t1 AFTER UPDATE OF v ON pt_paoob FOR EACH ROW EXECUTE FUNCTION pt_paoob_fn()`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO pt_paoob (k, v) VALUES (4, 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `UPDATE pt_paoob SET v = DEFAULT WHERE k = 4`); err == nil {
		t.Fatal("expected parent AFTER UPDATE trigger out-of-bounds error")
	}
	if err := conn.QueryRowContext(ctx, `SELECT k FROM pt_paoob`).Scan(&gotK); err != nil || gotK != 4 {
		t.Fatalf("parent AFTER UPDATE trigger expected rollback to k=4, got k=%d err=%v", gotK, err)
	}
}

func TestColumnDefaultsStmtBeforeTriggerSeesSrcMutationInUpdateFrom(t *testing.T) {
	ctx := context.Background()
	db := colDefOpenDB(t, t.TempDir())
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `CREATE TABLE stmt_src_t (id INT PRIMARY KEY, v INT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE stmt_src_s (id INT PRIMARY KEY, v INT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE stmt_src_log (msg TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION stmt_src_mut() RETURNS TRIGGER AS $$ UPDATE stmt_src_s SET v = 99 WHERE id = 1; $$ LANGUAGE SQL`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION stmt_src_row() RETURNS TRIGGER AS $$ INSERT INTO stmt_src_log (msg) VALUES ('r'); $$ LANGUAGE SQL`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER stmt_src_tb_stmt BEFORE UPDATE ON stmt_src_t FOR EACH STATEMENT EXECUTE FUNCTION stmt_src_mut()`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER stmt_src_tb_row BEFORE UPDATE ON stmt_src_t FOR EACH ROW EXECUTE FUNCTION stmt_src_row()`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO stmt_src_t (id, v) VALUES (1, 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO stmt_src_s (id, v) VALUES (1, 10)`); err != nil {
		t.Fatal(err)
	}

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE stmt_src_t SET v = stmt_src_s.v FROM stmt_src_s WHERE stmt_src_t.id = stmt_src_s.id`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE FROM with stmt+row BEFORE triggers: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var gotV, logCnt int64
	if err := conn.QueryRowContext(ctx, `SELECT v FROM stmt_src_t WHERE id = 1`).Scan(&gotV); err != nil || gotV != 99 {
		t.Fatalf("expected UPDATE FROM to observe statement trigger mutation src.v=99, got %d (err=%v)", gotV, err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM stmt_src_log`).Scan(&logCnt); err != nil || logCnt != 1 {
		t.Fatalf("expected row BEFORE trigger to fire once, got %d (err=%v)", logCnt, err)
	}

	// Ordinary non-FROM non-volatile UPDATE in explicit tx with statement-level
	// BEFORE UPDATE counter trigger must fire exactly once (not twice).
	if _, err := conn.ExecContext(ctx, `CREATE TABLE stmt_once_t (id INT PRIMARY KEY, v INT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE stmt_once_log (msg TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE FUNCTION stmt_once_fn() RETURNS TRIGGER AS $$ INSERT INTO stmt_once_log (msg) VALUES ('s'); $$ LANGUAGE SQL`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `CREATE TRIGGER stmt_once_tb BEFORE UPDATE ON stmt_once_t FOR EACH STATEMENT EXECUTE FUNCTION stmt_once_fn()`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `INSERT INTO stmt_once_t (id, v) VALUES (1, 0), (2, 0)`); err != nil {
		t.Fatal(err)
	}
	tx, err = conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE stmt_once_t SET v = 1`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE stmt_once_t: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM stmt_once_log`).Scan(&logCnt); err != nil || logCnt != 1 {
		t.Fatalf("expected statement BEFORE UPDATE trigger to fire once, got %d (err=%v)", logCnt, err)
	}
}
