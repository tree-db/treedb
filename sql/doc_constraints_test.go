package sql_test

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func openDocConstraintsWALManager(t *testing.T, dir string) (*collections.CollectionManager, func()) {
	t.Helper()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open WAL owner: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	return mgr, func() {
		_ = mgr.Close()
		_ = owner.Close()
	}
}

func assertSQLState(t *testing.T, err error, wantCode, label string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected SQLSTATE %s, got nil", label, wantCode)
	}
	var sqlErr *tdbsql.SQLStateError
	if !errors.As(err, &sqlErr) || sqlErr.Code != wantCode {
		t.Fatalf("%s: err=%v (%T), want SQLSTATE %s", label, err, err, wantCode)
	}
}

func docFormatMatrix() []struct {
	name    string
	withOpt string
	format  collections.DocumentFormat
} {
	return []struct {
		name    string
		withOpt string
		format  collections.DocumentFormat
	}{
		{name: "template_v1", withOpt: "", format: collections.DocumentFormatTemplateV1},
		{name: "json", withOpt: " WITH (document_format = 'json')", format: collections.DocumentFormatJSON},
		{name: "bson", withOpt: " WITH (document_format = 'bson')", format: collections.DocumentFormatBSON},
	}
}

func TestDocConstraintsMatrix(t *testing.T) {
	for _, tc := range docFormatMatrix() {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			mgr, cleanup := openDocConstraintsWALManager(t, dir)
			db := tdbsql.OpenDB(mgr)

			createStmt := fmt.Sprintf(`CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL DEFAULT 0, label TEXT NOT NULL DEFAULT 'std', note TEXT) ENGINE = document%s`, tc.withOpt)
			if _, err := db.ExecContext(ctx, createStmt); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("CREATE TABLE accounts: %v", err)
			}
			col, err := mgr.OpenCollection("accounts")
			if err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("OpenCollection: %v", err)
			}
			if got := col.StorageLayoutSummary().DocumentFormat; got != tc.format {
				_ = db.Close()
				cleanup()
				t.Fatalf("format = %q, want %q", got, tc.format)
			}

			// 1. DEFAULT on omitted column & explicit DEFAULT.
			if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id) VALUES (1)`); err != nil {
				t.Fatalf("INSERT default omitted: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance, label) VALUES (2, DEFAULT, DEFAULT)`); err != nil {
				t.Fatalf("INSERT explicit DEFAULT: %v", err)
			}
			var b1, b2 int64
			var l1, l2 string
			var n1 stdsql.NullString
			if err := db.QueryRowContext(ctx, `SELECT balance, label, note FROM accounts WHERE id = 1`).Scan(&b1, &l1, &n1); err != nil {
				t.Fatalf("SELECT id=1: %v", err)
			}
			if b1 != 0 || l1 != "std" || n1.Valid {
				t.Fatalf("row 1 = (%d, %q, %v), want (0, \"std\", NULL)", b1, l1, n1)
			}
			if err := db.QueryRowContext(ctx, `SELECT balance, label FROM accounts WHERE id = 2`).Scan(&b2, &l2); err != nil {
				t.Fatalf("SELECT id=2: %v", err)
			}
			if b2 != 0 || l2 != "std" {
				t.Fatalf("row 2 = (%d, %q), want (0, \"std\")", b2, l2)
			}

			// 2. Duplicate PK returns collections.ErrDocumentExists.
			if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 999)`); !errors.Is(err, collections.ErrDocumentExists) {
				t.Fatalf("duplicate PK autocommit: got %v, want ErrDocumentExists", err)
			}
			// Duplicate PK inside tx.
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx dup: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 999)`); !errors.Is(err, collections.ErrDocumentExists) {
				_ = tx.Rollback()
				t.Fatalf("duplicate PK in tx: got %v, want ErrDocumentExists", err)
			}
			_ = tx.Rollback()

			// 3. PK NULL, omitted PK, NOT NULL omitted/explicit NULL.
			_, err = db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (NULL, 10)`)
			assertSQLState(t, err, "23502", "NULL PK")
			_, err = db.ExecContext(ctx, `INSERT INTO accounts (balance) VALUES (10)`)
			assertSQLState(t, err, "23502", "omitted PK")
			_, err = db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (3, NULL)`)
			assertSQLState(t, err, "23502", "explicit NULL on NOT NULL")
			_, err = db.ExecContext(ctx, `INSERT INTO accounts (id, label) VALUES (3, NULL)`)
			assertSQLState(t, err, "23502", "explicit NULL on NOT NULL text")

			// 4. NOT NULL on UPDATE, UPDATE ... FROM (VALUES ...), and DEFAULT on UPDATE.
			_, err = db.ExecContext(ctx, `UPDATE accounts SET balance = NULL WHERE id = 1`)
			assertSQLState(t, err, "23502", "UPDATE SET NOT NULL = NULL")
			_, err = db.ExecContext(ctx, `UPDATE accounts AS a SET balance = v.b FROM (VALUES (1, CAST(NULL AS BIGINT))) AS v(id, b) WHERE a.id = v.id`)
			assertSQLState(t, err, "23502", "UPDATE FROM VALUES NULL")
			if _, err := db.ExecContext(ctx, `UPDATE accounts SET balance = 500, label = 'vip' WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE set values: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE accounts SET balance = DEFAULT, label = DEFAULT WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE SET DEFAULT: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT balance, label FROM accounts WHERE id = 1`).Scan(&b1, &l1); err != nil {
				t.Fatalf("SELECT after DEFAULT update: %v", err)
			}
			if b1 != 0 || l1 != "std" {
				t.Fatalf("row 1 after UPDATE DEFAULT = (%d, %q), want (0, \"std\")", b1, l1)
			}
			// UPDATE ... FROM ... SET DEFAULT.
			if _, err := db.ExecContext(ctx, `UPDATE accounts SET label = 'tmp' WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE label tmp: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE accounts AS a SET label = DEFAULT FROM (VALUES (1)) AS v(id) WHERE a.id = v.id`); err != nil {
				t.Fatalf("UPDATE FROM SET DEFAULT: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT label FROM accounts WHERE id = 1`).Scan(&l1); err != nil || l1 != "std" {
				t.Fatalf("label after UPDATE FROM DEFAULT = %q err=%v, want \"std\"", l1, err)
			}

			// 5. PK UPDATE guard across autocommit, tx, and RETURNING.
			if _, err := db.ExecContext(ctx, `UPDATE accounts SET id = 99 WHERE id = 1`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				t.Fatalf("UPDATE PK autocommit: got %v, want ErrUnsupportedSQL", err)
			}
			if _, err := db.QueryContext(ctx, `UPDATE accounts SET id = 99 WHERE id = 1 RETURNING id`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				t.Fatalf("UPDATE PK RETURNING autocommit: got %v, want ErrUnsupportedSQL", err)
			}
			tx, err = db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx pk guard: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `UPDATE accounts SET id = 99 WHERE id = 1`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				_ = tx.Rollback()
				t.Fatalf("UPDATE PK in tx: got %v, want ErrUnsupportedSQL", err)
			}
			_ = tx.Rollback()
			tx, err = db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx pk guard ret: %v", err)
			}
			if _, err := tx.QueryContext(ctx, `UPDATE accounts SET id = 99 WHERE id = 1 RETURNING id`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				_ = tx.Rollback()
				t.Fatalf("UPDATE PK RETURNING in tx: got %v, want ErrUnsupportedSQL", err)
			}
			_ = tx.Rollback()

			// 6. RETURNING (INSERT & UPDATE, autocommit & tx).
			var retID, retBal int64
			if err := db.QueryRowContext(ctx, `INSERT INTO accounts (id, balance) VALUES (10, 42) RETURNING id, balance`).Scan(&retID, &retBal); err != nil {
				t.Fatalf("INSERT RETURNING autocommit: %v", err)
			}
			if retID != 10 || retBal != 42 {
				t.Fatalf("INSERT RETURNING = (%d, %d), want (10, 42)", retID, retBal)
			}
			if err := db.QueryRowContext(ctx, `UPDATE accounts SET balance = balance + 8 WHERE id = 10 RETURNING id, balance`).Scan(&retID, &retBal); err != nil {
				t.Fatalf("UPDATE RETURNING autocommit: %v", err)
			}
			if retID != 10 || retBal != 50 {
				t.Fatalf("UPDATE RETURNING = (%d, %d), want (10, 50)", retID, retBal)
			}
			tx, err = db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx ret: %v", err)
			}
			if err := tx.QueryRowContext(ctx, `INSERT INTO accounts (id) VALUES (11) RETURNING id, balance`).Scan(&retID, &retBal); err != nil {
				_ = tx.Rollback()
				t.Fatalf("INSERT RETURNING in tx: %v", err)
			}
			if retID != 11 || retBal != 0 {
				_ = tx.Rollback()
				t.Fatalf("INSERT RETURNING in tx = (%d, %d), want (11, 0)", retID, retBal)
			}
			if err := tx.QueryRowContext(ctx, `UPDATE accounts SET balance = 77 WHERE id = 11 RETURNING id, balance`).Scan(&retID, &retBal); err != nil {
				_ = tx.Rollback()
				t.Fatalf("UPDATE RETURNING in tx: %v", err)
			}
			if retID != 11 || retBal != 77 {
				_ = tx.Rollback()
				t.Fatalf("UPDATE RETURNING in tx = (%d, %d), want (11, 77)", retID, retBal)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("Commit ret: %v", err)
			}

			// 7. ON CONFLICT (pk) DO NOTHING / DO UPDATE SET col = DEFAULT / NOT NULL / PK guard.
			res, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (10, 999) ON CONFLICT (id) DO NOTHING`)
			if err != nil {
				t.Fatalf("ON CONFLICT DO NOTHING: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 0 {
				t.Fatalf("ON CONFLICT DO NOTHING rows=%d, want 0", n)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance, label) VALUES (10, 123, 'new') ON CONFLICT (id) DO UPDATE SET balance = EXCLUDED.balance, label = DEFAULT`); err != nil {
				t.Fatalf("ON CONFLICT DO UPDATE DEFAULT: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT balance, label FROM accounts WHERE id = 10`).Scan(&b1, &l1); err != nil || b1 != 123 || l1 != "std" {
				t.Fatalf("after ON CONFLICT DO UPDATE = (%d, %q) err=%v, want (123, \"std\")", b1, l1, err)
			}
			_, err = db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (10, 1) ON CONFLICT (id) DO UPDATE SET balance = NULL`)
			assertSQLState(t, err, "23502", "ON CONFLICT DO UPDATE NULL")
			if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (10, 1) ON CONFLICT (id) DO UPDATE SET id = 999`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				t.Fatalf("ON CONFLICT DO UPDATE PK change: got %v, want ErrUnsupportedSQL", err)
			}

			// 8. INSERT ... SELECT.
			if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) SELECT 20, 200`); err != nil {
				t.Fatalf("INSERT SELECT: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT balance, label FROM accounts WHERE id = 20`).Scan(&b1, &l1); err != nil || b1 != 200 || l1 != "std" {
				t.Fatalf("after INSERT SELECT = (%d, %q) err=%v, want (200, \"std\")", b1, l1, err)
			}

			// 9. Raw doc / _doc bypass rejected on all 5 insert paths.
			if _, err := db.ExecContext(ctx, `INSERT INTO accounts (doc) VALUES ('{"id":999,"balance":1}')`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				t.Fatalf("raw doc autocommit: got %v, want ErrUnsupportedSQL", err)
			}
			if _, err := db.QueryContext(ctx, `INSERT INTO accounts (_doc) VALUES ('{"id":999,"balance":1}') RETURNING _id`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				t.Fatalf("raw _doc RETURNING autocommit: got %v, want ErrUnsupportedSQL", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO accounts (doc) VALUES ('{"id":999,"balance":1}') ON CONFLICT (id) DO NOTHING`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				t.Fatalf("raw doc ON CONFLICT: got %v, want ErrUnsupportedSQL", err)
			}
			tx, err = db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx raw doc: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO accounts (doc) VALUES ('{"id":999,"balance":1}')`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				_ = tx.Rollback()
				t.Fatalf("raw doc in tx: got %v, want ErrUnsupportedSQL", err)
			}
			_ = tx.Rollback()
			tx, err = db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx raw doc ret: %v", err)
			}
			if _, err := tx.QueryContext(ctx, `INSERT INTO accounts (_doc) VALUES ('{"id":999,"balance":1}') RETURNING _id`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				_ = tx.Rollback()
				t.Fatalf("raw _doc RETURNING in tx: got %v, want ErrUnsupportedSQL", err)
			}
			_ = tx.Rollback()

			// 10. Declared column named `doc` IS allowed.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE doc_col_tbl (id BIGINT PRIMARY KEY, doc TEXT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE doc_col_tbl: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO doc_col_tbl (id, doc) VALUES (1, 'payload')`); err != nil {
				t.Fatalf("INSERT declared doc col: %v", err)
			}
			var gotDoc string
			if err := db.QueryRowContext(ctx, `SELECT doc FROM doc_col_tbl WHERE id = 1`).Scan(&gotDoc); err != nil || gotDoc != "payload" {
				t.Fatalf("SELECT declared doc col = %q err=%v, want \"payload\"", gotDoc, err)
			}

			// 11. Large int64 precision (beyond float64 2^53).
			bigVal := int64(math.MaxInt64 - 10)
			if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES ($1, $2)`, int64(30), bigVal); err != nil {
				t.Fatalf("INSERT big int64: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE accounts SET balance = balance + 5 WHERE id = 30`); err != nil {
				t.Fatalf("UPDATE big int64 +5: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 30`).Scan(&b1); err != nil || b1 != bigVal+5 {
				t.Fatalf("big int64 balance = %d err=%v, want %d", b1, err, bigVal+5)
			}

			// 12. BIGSERIAL rollback cleanup for staged-created table in tx.
			tx, err = db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx staged serial: %v", err)
			}
			if _, err := tx.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE staged_s (id BIGSERIAL PRIMARY KEY, v TEXT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				_ = tx.Rollback()
				t.Fatalf("CREATE staged_s: %v", err)
			}
			var sid int64
			if err := tx.QueryRowContext(ctx, `INSERT INTO staged_s (v) VALUES ('a') RETURNING id`).Scan(&sid); err != nil || sid != 1 {
				_ = tx.Rollback()
				t.Fatalf("staged_s first id=%d err=%v, want 1", sid, err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatalf("Rollback staged_s: %v", err)
			}
			// Recreating staged_s starts cleanly at 1 again.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE staged_s (id BIGSERIAL PRIMARY KEY, v TEXT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("reCREATE staged_s: %v", err)
			}
			if err := db.QueryRowContext(ctx, `INSERT INTO staged_s (v) VALUES ('b') RETURNING id`).Scan(&sid); err != nil || sid != 1 {
				t.Fatalf("recreated staged_s id=%d err=%v, want 1", sid, err)
			}

			// 13. Review regressions:
			// (a) JSON 'null' on NOT NULL JSON column (insert, update, ON CONFLICT).
			// (b) JSON numeric values stay numeric in BSON on UPDATE (not strings).
			// (c) Float64 int coercion & BYTEA empty/base64 handling on UPDATE/INSERT.
			// (d) Deferred DEFAULT yielding NULL / JSON 'null' preserves SQLSTATE 23502.
			// (e) ON CONFLICT DO UPDATE SET col = DEFAULT with no default on NOT NULL -> 23502.
			// (f) Empty non-NULL BYTEA preserves non-NULL empty bytes.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE review_tbl (id BIGINT PRIMARY KEY, payload JSON NOT NULL, score DOUBLE PRECISION NOT NULL, raw BYTEA NOT NULL, tag TEXT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE review_tbl: %v", err)
			}
			_, err = db.ExecContext(ctx, `INSERT INTO review_tbl (id, payload, score, raw, tag) VALUES (1, 'null', 1.5, '', 'ok')`)
			assertSQLState(t, err, "23502", "JSON 'null' on NOT NULL INSERT")

			if _, err := db.ExecContext(ctx, `INSERT INTO review_tbl (id, payload, score, raw, tag) VALUES (1, '{"n":1}', 2, '', 'init')`); err != nil {
				t.Fatalf("INSERT review_tbl valid empty bytea: %v", err)
			}
			var gotRaw []byte
			var rawNotNull bool
			var gotScore float64
			var gotPayload string
			if err := db.QueryRowContext(ctx, `SELECT payload, score, raw, raw IS NOT NULL FROM review_tbl WHERE id = 1`).Scan(&gotPayload, &gotScore, &gotRaw, &rawNotNull); err != nil {
				t.Fatalf("SELECT review_tbl id=1: %v", err)
			}
			if !rawNotNull || len(gotRaw) != 0 {
				t.Fatalf("empty BYTEA got rawNotNull=%v len=%d (%#v), want NOT NULL empty", rawNotNull, len(gotRaw), gotRaw)
			}
			if tc.format == collections.DocumentFormatBSON {
				rCol, oErr := mgr.OpenCollection("review_tbl")
				if oErr != nil {
					t.Fatalf("OpenCollection review_tbl: %v", oErr)
				}
				pkBytes, eErr := collections.EncodeRowPrimaryKeyID(collections.RowColumnDef{Name: "id", Type: collections.RowColInt64, PrimaryKey: true}, collections.RowInt64(1))
				if eErr != nil {
					t.Fatalf("EncodeRowPrimaryKeyID: %v", eErr)
				}
				docBytes, found, gErr := rCol.GetInto(pkBytes, nil)
				if gErr != nil || !found {
					t.Fatalf("raw GetInto review_tbl empty: found=%v err=%v", found, gErr)
				}
				var m map[string]any
				if err := bson.Unmarshal(docBytes, &m); err != nil {
					t.Fatalf("bson.Unmarshal empty: %v", err)
				}
				if binVal, isBin := m["raw"].(bson.Binary); !isBin || len(binVal.Data) != 0 {
					t.Fatalf("empty raw BSON = %T (%#v), want empty bson.Binary", m["raw"], m["raw"])
				}
			}
			if gotScore != 2 {
				t.Fatalf("score = %v, want 2", gotScore)
			}

			// UPDATE JSON 'null' on NOT NULL -> 23502.
			_, err = db.ExecContext(ctx, `UPDATE review_tbl SET payload = 'null' WHERE id = 1`)
			assertSQLState(t, err, "23502", "UPDATE JSON 'null' on NOT NULL")

			// UPDATE JSON with numeric field + Float64 with int + BYTEA with base64.
			if _, err := db.ExecContext(ctx, `UPDATE review_tbl SET payload = '{"n":42,"arr":[1,2]}', score = 7, raw = 'AQID' WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE review_tbl typed coercion: %v", err)
			}
			if tc.format == collections.DocumentFormatBSON {
				rCol, oErr := mgr.OpenCollection("review_tbl")
				if oErr != nil {
					t.Fatalf("OpenCollection review_tbl: %v", oErr)
				}
				pkBytes, eErr := collections.EncodeRowPrimaryKeyID(collections.RowColumnDef{Name: "id", Type: collections.RowColInt64, PrimaryKey: true}, collections.RowInt64(1))
				if eErr != nil {
					t.Fatalf("EncodeRowPrimaryKeyID: %v", eErr)
				}
				docBytes, found, gErr := rCol.GetInto(pkBytes, nil)
				if gErr != nil || !found {
					t.Fatalf("raw Get review_tbl: found=%v err=%v", found, gErr)
				}
				var m map[string]any
				if err := bson.Unmarshal(docBytes, &m); err != nil {
					t.Fatalf("bson.Unmarshal: %v", err)
				}
				pm, ok := m["payload"].(bson.D)
				if !ok {
					t.Fatalf("payload BSON type = %T (%v), want bson.D", m["payload"], m["payload"])
				}
				var nVal any
				for _, elem := range pm {
					if elem.Key == "n" {
						nVal = elem.Value
					}
				}
				if _, isInt64 := nVal.(int64); !isInt64 {
					t.Fatalf("payload.n BSON type = %T (%v), want int64", nVal, nVal)
				}
				if _, isFloat64 := m["score"].(float64); !isFloat64 {
					t.Fatalf("score BSON type = %T (%v), want float64", m["score"], m["score"])
				}
				binVal, isBin := m["raw"].(bson.Binary)
				if !isBin || string(binVal.Data) != "\x01\x02\x03" {
					t.Fatalf("raw BSON = %T (%#v), want Binary{1,2,3}", m["raw"], m["raw"])
				}
			}

			// UPDATE empty BYTEA via base64 '' keeps non-NULL empty bytes.
			if _, err := db.ExecContext(ctx, `UPDATE review_tbl SET raw = '' WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE review_tbl empty raw: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT raw, raw IS NOT NULL FROM review_tbl WHERE id = 1`).Scan(&gotRaw, &rawNotNull); err != nil || !rawNotNull || len(gotRaw) != 0 {
				t.Fatalf("SELECT empty raw after UPDATE = rawNotNull=%v len=%d (%#v) err=%v, want NOT NULL empty", rawNotNull, len(gotRaw), gotRaw, err)
			}

			// ON CONFLICT DO UPDATE SET tag = DEFAULT when tag is NOT NULL with no default -> 23502.
			_, err = db.ExecContext(ctx, `INSERT INTO review_tbl (id, payload, score, raw, tag) VALUES (1, '{"n":1}', 1, '', 'x') ON CONFLICT (id) DO UPDATE SET tag = DEFAULT`)
			assertSQLState(t, err, "23502", "ON CONFLICT DO UPDATE SET NOT NULL no-default = DEFAULT")

			// Deferred DEFAULT evaluating to NULL / JSON 'null' preserves 23502 on UPDATE and ON CONFLICT.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE def_null_tbl (id BIGINT PRIMARY KEY, bad_t TEXT NOT NULL DEFAULT NULL, bad_j JSON NOT NULL DEFAULT 'null') ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE def_null_tbl: %v", err)
			}
			_, err = db.ExecContext(ctx, `INSERT INTO def_null_tbl (id, bad_j) VALUES (1, '{}')`)
			assertSQLState(t, err, "23502", "INSERT omitted bad_t DEFAULT NULL")
			_, err = db.ExecContext(ctx, `INSERT INTO def_null_tbl (id, bad_t) VALUES (1, 'ok')`)
			assertSQLState(t, err, "23502", "INSERT omitted bad_j DEFAULT 'null'")
			if _, err := db.ExecContext(ctx, `INSERT INTO def_null_tbl (id, bad_t, bad_j) VALUES (1, 'ok', '{}')`); err != nil {
				t.Fatalf("INSERT def_null_tbl valid: %v", err)
			}
			_, err = db.ExecContext(ctx, `UPDATE def_null_tbl SET bad_t = DEFAULT WHERE id = 1`)
			assertSQLState(t, err, "23502", "UPDATE bad_t = DEFAULT NULL")
			_, err = db.ExecContext(ctx, `UPDATE def_null_tbl SET bad_j = DEFAULT WHERE id = 1`)
			assertSQLState(t, err, "23502", "UPDATE bad_j = DEFAULT 'null'")
			_, err = db.ExecContext(ctx, `INSERT INTO def_null_tbl (id, bad_t, bad_j) VALUES (1, 'x', '{}') ON CONFLICT (id) DO UPDATE SET bad_t = DEFAULT`)
			assertSQLState(t, err, "23502", "ON CONFLICT DO UPDATE bad_t = DEFAULT NULL")
			_, err = db.ExecContext(ctx, `INSERT INTO def_null_tbl (id, bad_t, bad_j) VALUES (1, 'x', '{}') ON CONFLICT (id) DO UPDATE SET bad_j = DEFAULT`)
			assertSQLState(t, err, "23502", "ON CONFLICT DO UPDATE bad_j = DEFAULT 'null'")

			_ = db.Close()
			cleanup()
		})
	}
}

func TestDocConstraintsTBPerfEndToEnd(t *testing.T) {
	for _, tc := range docFormatMatrix() {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			mgr, cleanup := openDocConstraintsWALManager(t, dir)
			db := tdbsql.OpenDB(mgr)

			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL DEFAULT 0) ENGINE = document%s`, tc.withOpt)); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("CREATE accounts: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE transfers (id BIGSERIAL PRIMARY KEY, source_id BIGINT NOT NULL, dest_id BIGINT NOT NULL, amount BIGINT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("CREATE transfers: %v", err)
			}

			// Seed 4 accounts with 1000 each (total = 4000).
			if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 1000), (2, 1000), (3, 1000), (4, 1000)`); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("seed accounts: %v", err)
			}

			// Transfer transaction with SELECT ... FOR UPDATE, UPDATE, UPDATE ... FROM (VALUES ...), multi-row INSERT transfers.
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("BeginTx: %v", err)
			}
			var bal1, bal2 int64
			if err := tx.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1 FOR UPDATE`).Scan(&bal1); err != nil {
				_ = tx.Rollback()
				_ = db.Close()
				cleanup()
				t.Fatalf("SELECT FOR UPDATE 1: %v", err)
			}
			if err := tx.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 2 FOR UPDATE`).Scan(&bal2); err != nil {
				_ = tx.Rollback()
				_ = db.Close()
				cleanup()
				t.Fatalf("SELECT FOR UPDATE 2: %v", err)
			}
			if bal1 != 1000 || bal2 != 1000 {
				_ = tx.Rollback()
				_ = db.Close()
				cleanup()
				t.Fatalf("initial balances = (%d, %d), want (1000, 1000)", bal1, bal2)
			}
			if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance - 150 WHERE id = 1`); err != nil {
				_ = tx.Rollback()
				_ = db.Close()
				cleanup()
				t.Fatalf("debit 1: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance + 150 WHERE id = 2`); err != nil {
				_ = tx.Rollback()
				_ = db.Close()
				cleanup()
				t.Fatalf("credit 2: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `UPDATE accounts AS a SET balance = a.balance + v.delta FROM (VALUES (3, -250), (4, 250)) AS v(id, delta) WHERE a.id = v.id`); err != nil {
				_ = tx.Rollback()
				_ = db.Close()
				cleanup()
				t.Fatalf("UPDATE FROM VALUES: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO transfers (source_id, dest_id, amount) VALUES (1, 2, 150), (3, 4, 250)`); err != nil {
				_ = tx.Rollback()
				_ = db.Close()
				cleanup()
				t.Fatalf("multi-row INSERT transfers: %v", err)
			}
			if err := tx.Commit(); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("Commit: %v", err)
			}

			// Explicit transfer ID advances BIGSERIAL sequence.
			if _, err := db.ExecContext(ctx, `INSERT INTO transfers (id, source_id, dest_id, amount) VALUES (10, 2, 1, 50)`); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("explicit transfer id=10: %v", err)
			}

			if err := db.Close(); err != nil {
				cleanup()
				t.Fatalf("db.Close: %v", err)
			}
			cleanup()

			// Reopen and verify balance conservation & BIGSERIAL persistence.
			mgr2, cleanup2 := openDocConstraintsWALManager(t, dir)
			defer cleanup2()
			db2 := tdbsql.OpenDB(mgr2)
			defer func() { _ = db2.Close() }()

			var sumBal int64
			if err := db2.QueryRowContext(ctx, `SELECT SUM(balance) FROM accounts`).Scan(&sumBal); err != nil {
				t.Fatalf("SUM(balance): %v", err)
			}
			if sumBal != 4000 {
				t.Fatalf("SUM(balance) after reopen = %d, want 4000", sumBal)
			}
			var nextTID int64
			if err := db2.QueryRowContext(ctx, `INSERT INTO transfers (source_id, dest_id, amount) VALUES (4, 3, 25) RETURNING id`).Scan(&nextTID); err != nil {
				t.Fatalf("INSERT transfer after reopen: %v", err)
			}
			if nextTID <= 10 {
				t.Fatalf("BIGSERIAL after reopen = %d, want > 10", nextTID)
			}
			var xferCount int64
			if err := db2.QueryRowContext(ctx, `SELECT COUNT(*) FROM transfers`).Scan(&xferCount); err != nil || xferCount != 4 {
				t.Fatalf("transfer count = %d err=%v, want 4", xferCount, err)
			}
		})
	}
}

func TestDocConstraintsWithUnique(t *testing.T) {
	for _, tc := range docFormatMatrix() {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			mgr, cleanup := openDocConstraintsWALManager(t, dir)
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			createSQL := fmt.Sprintf(`CREATE TABLE users_dc (id BIGSERIAL PRIMARY KEY, email TEXT NOT NULL UNIQUE, note TEXT NOT NULL DEFAULT 'new') ENGINE = document%s`, tc.withOpt)
			if _, err := db.ExecContext(ctx, createSQL); err != nil {
				t.Fatalf("CREATE users_dc: %v", err)
			}
			var id1, id2 int64
			if err := db.QueryRowContext(ctx, `INSERT INTO users_dc (email) VALUES ('a@example.com') RETURNING id`).Scan(&id1); err != nil {
				t.Fatalf("INSERT a: %v", err)
			}
			if err := db.QueryRowContext(ctx, `INSERT INTO users_dc (email, note) VALUES ('b@example.com', 'orig') RETURNING id`).Scan(&id2); err != nil {
				t.Fatalf("INSERT b: %v", err)
			}
			if id1 == id2 {
				t.Fatalf("BIGSERIAL ids collided: id1=%d id2=%d", id1, id2)
			}

			// ON CONFLICT (unique_col) DO NOTHING.
			res, err := db.ExecContext(ctx, `INSERT INTO users_dc (email, note) VALUES ('a@example.com', 'ignored') ON CONFLICT (email) DO NOTHING`)
			if err != nil {
				t.Fatalf("ON CONFLICT (email) DO NOTHING: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 0 {
				t.Fatalf("ON CONFLICT (email) DO NOTHING rows=%d, want 0", n)
			}

			// ON CONFLICT (unique_col) DO UPDATE.
			if _, err := db.ExecContext(ctx, `INSERT INTO users_dc (email, note) VALUES ('a@example.com', 'updated') ON CONFLICT (email) DO UPDATE SET note = EXCLUDED.note`); err != nil {
				t.Fatalf("ON CONFLICT (email) DO UPDATE: %v", err)
			}
			var gotID int64
			var gotNote string
			if err := db.QueryRowContext(ctx, `SELECT id, note FROM users_dc WHERE email = 'a@example.com'`).Scan(&gotID, &gotNote); err != nil || gotID != id1 || gotNote != "updated" {
				t.Fatalf("after ON CONFLICT (email) DO UPDATE = (%d, %q) err=%v, want (%d, \"updated\")", gotID, gotNote, err, id1)
			}

			// UPDATE colliding on unique_col returns ErrUniqueIndexConflict.
			if _, err := db.ExecContext(ctx, `UPDATE users_dc SET email = 'b@example.com' WHERE id = $1`, id1); !errors.Is(err, collections.ErrUniqueIndexConflict) {
				t.Fatalf("UPDATE unique collision: got %v, want ErrUniqueIndexConflict", err)
			}

			// ON CONFLICT (pk) DO UPDATE SET unique_col = <existing_dup> returns ErrUniqueIndexConflict.
			if _, err := db.ExecContext(ctx, `INSERT INTO users_dc (id, email, note) VALUES ($1, 'c@example.com', 'tmp') ON CONFLICT (id) DO UPDATE SET email = 'b@example.com'`, id1); !errors.Is(err, collections.ErrUniqueIndexConflict) {
				t.Fatalf("ON CONFLICT (pk) DO UPDATE unique collision: got %v, want ErrUniqueIndexConflict", err)
			}

			// Verify row a remained intact after both failed conflicts.
			var gotEmail string
			if err := db.QueryRowContext(ctx, `SELECT email, note FROM users_dc WHERE id = $1`, id1).Scan(&gotEmail, &gotNote); err != nil || gotEmail != "a@example.com" || gotNote != "updated" {
				t.Fatalf("row %d after failed conflicts = (%q, %q) err=%v, want (\"a@example.com\", \"updated\")", id1, gotEmail, gotNote, err)
			}
		})
	}
}

func TestDocConstraintsVolatileUpdateDefaultPerRow(t *testing.T) {
	for _, tc := range docFormatMatrix() {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mgr, cleanup := openDocConstraintsWALManager(t, t.TempDir())
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			seqName := fmt.Sprintf("upd_def_seq_%s", tc.name)
			createSQL := fmt.Sprintf(`CREATE TABLE vol_upd (id BIGINT PRIMARY KEY, seq_val BIGINT NOT NULL DEFAULT nextval('%s')) ENGINE = document%s`, seqName, tc.withOpt)
			if _, err := db.ExecContext(ctx, createSQL); err != nil {
				t.Fatalf("CREATE vol_upd: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO vol_upd (id, seq_val) VALUES (1, 100), (2, 100), (3, 100)`); err != nil {
				t.Fatalf("seed vol_upd: %v", err)
			}

			// Autocommit UPDATE across multiple rows (via ExecUpdate) must evaluate nextval() per row.
			res, err := db.ExecContext(ctx, `UPDATE vol_upd SET seq_val = DEFAULT`)
			if err != nil {
				t.Fatalf("UPDATE DEFAULT: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 3 {
				t.Fatalf("UPDATE DEFAULT rows=%d, want 3", n)
			}
			checkDistinctSeq := func(label string, wantStart, wantEnd int64) {
				t.Helper()
				rows, err := db.QueryContext(ctx, `SELECT seq_val FROM vol_upd ORDER BY seq_val`)
				if err != nil {
					t.Fatalf("%s SELECT: %v", label, err)
				}
				defer func() { _ = rows.Close() }()
				var got []int64
				for rows.Next() {
					var v int64
					if err := rows.Scan(&v); err != nil {
						t.Fatalf("%s Scan: %v", label, err)
					}
					got = append(got, v)
				}
				if err := rows.Err(); err != nil {
					t.Fatalf("%s rows.Err: %v", label, err)
				}
				if len(got) != 3 || got[0] != wantStart || got[1] != wantStart+1 || got[2] != wantEnd {
					t.Fatalf("%s seq_vals = %v, want [%d %d %d]", label, got, wantStart, wantStart+1, wantEnd)
				}
			}
			checkDistinctSeq("ExecUpdate", 1, 3)

			// UPDATE ... RETURNING path across multiple rows must also advance per row.
			retRows, err := db.QueryContext(ctx, `UPDATE vol_upd SET seq_val = DEFAULT RETURNING seq_val`)
			if err != nil {
				t.Fatalf("UPDATE RETURNING: %v", err)
			}
			var retVals []int64
			for retRows.Next() {
				var v int64
				if err := retRows.Scan(&v); err != nil {
					_ = retRows.Close()
					t.Fatalf("UPDATE RETURNING Scan: %v", err)
				}
				retVals = append(retVals, v)
			}
			_ = retRows.Close()
			if len(retVals) != 3 {
				t.Fatalf("UPDATE RETURNING count = %d, want 3", len(retVals))
			}
			checkDistinctSeq("UPDATE RETURNING", 4, 6)
		})
	}
}

func TestDocConstraintsNestedInsertValidation(t *testing.T) {
	for _, tc := range docFormatMatrix() {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mgr, cleanup := openDocConstraintsWALManager(t, t.TempDir())
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			createSQL := fmt.Sprintf(`CREATE TABLE nested_dc (id BIGINT PRIMARY KEY, label TEXT, meta JSON NOT NULL) ENGINE = document%s`, tc.withOpt)
			if _, err := db.ExecContext(ctx, createSQL); err != nil {
				t.Fatalf("CREATE nested_dc: %v", err)
			}

			// Nested path beneath non-JSON constrained column fails closed (matches UPDATE).
			if _, err := db.ExecContext(ctx, `INSERT INTO nested_dc (id, label.x, meta) VALUES (1, 2, '{}')`); err == nil {
				t.Fatalf("expected error for nested path beneath TEXT column label")
			}
			// Nested path beneath PRIMARY KEY column fails closed.
			if _, err := db.ExecContext(ctx, `INSERT INTO nested_dc (id.x, meta) VALUES (1, '{}')`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				t.Fatalf("nested path beneath PK: got %v, want ErrUnsupportedSQL", err)
			}
			// Mixing direct JSON column and nested path beneath it fails closed.
			if _, err := db.ExecContext(ctx, `INSERT INTO nested_dc (id, meta, meta.x) VALUES (1, '{}', 'ok')`); !errors.Is(err, tdbsql.ErrSyntax) {
				t.Fatalf("both meta and meta.x: got %v, want ErrSyntax", err)
			}

			// Nested paths beneath JSON NOT NULL column populate object cleanly.
			if _, err := db.ExecContext(ctx, `INSERT INTO nested_dc (id, meta.x, meta.y) VALUES (1, 'ok', 42)`); err != nil {
				t.Fatalf("INSERT nested JSON NOT NULL: %v", err)
			}
			var gotX string
			var gotY int64
			if err := db.QueryRowContext(ctx, `SELECT meta.x, meta.y FROM nested_dc WHERE id = 1`).Scan(&gotX, &gotY); err != nil {
				t.Fatalf("SELECT meta.x, meta.y: %v", err)
			}
			if gotX != "ok" || gotY != 42 {
				t.Fatalf("meta = (%q, %d), want (\"ok\", 42)", gotX, gotY)
			}

			// Mismatched value count is rejected by parser; omitted NOT NULL JSON fails with 23502.
			if _, err := db.ExecContext(ctx, `INSERT INTO nested_dc (id, meta.x) VALUES (2)`); !errors.Is(err, tdbsql.ErrSyntax) {
				t.Fatalf("mismatched nested column count: got %v, want ErrSyntax", err)
			}
			_, err := db.ExecContext(ctx, `INSERT INTO nested_dc (id) VALUES (3)`)
			assertSQLState(t, err, "23502", "omitted NOT NULL JSON")
		})
	}
}

func TestDocConstraintsAutoreviewRegressions(t *testing.T) {
	for _, tc := range docFormatMatrix() {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mgr, cleanup := openDocConstraintsWALManager(t, t.TempDir())
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			// 1. Nullable domain with no default on NOT NULL column -> SQLSTATE 23502.
			if _, err := db.ExecContext(ctx, `CREATE DOMAIN opt_txt AS TEXT`); err != nil {
				t.Fatalf("CREATE DOMAIN opt_txt: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE dom_nn (id BIGINT PRIMARY KEY, v opt_txt NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE dom_nn: %v", err)
			}
			_, err := db.ExecContext(ctx, `INSERT INTO dom_nn (id) VALUES (1)`)
			assertSQLState(t, err, "23502", "omitted NOT NULL over nullable domain with no default")
			_, err = db.ExecContext(ctx, `INSERT INTO dom_nn (id, v) VALUES (1, DEFAULT)`)
			assertSQLState(t, err, "23502", "explicit DEFAULT NOT NULL over nullable domain with no default")

			// 2. Missing-row point UPDATE ... SET seq = DEFAULT must not consume nextval.
			seqName := fmt.Sprintf("miss_upd_seq_%s", tc.name)
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE miss_upd (id BIGINT PRIMARY KEY, s BIGINT NOT NULL DEFAULT nextval('%s')) ENGINE = document%s`, seqName, tc.withOpt)); err != nil {
				t.Fatalf("CREATE miss_upd: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE miss_upd SET s = DEFAULT WHERE _id = 'nonexistent'`); err != nil {
				t.Fatalf("UPDATE missing _id: %v", err)
			}
			var firstSeq int64
			if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT nextval('%s')`, seqName)).Scan(&firstSeq); err != nil {
				t.Fatalf("SELECT nextval: %v", err)
			}
			if firstSeq != 1 {
				t.Fatalf("missing-row UPDATE consumed sequence: nextval = %d, want 1", firstSeq)
			}

			// 3. SMALLINT / INTEGER range bounds -> SQLSTATE 22003 across INSERT, UPDATE, UPDATE...FROM, inc, ON CONFLICT.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE int_bounds (id BIGINT PRIMARY KEY, s SMALLINT NOT NULL, i INTEGER NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE int_bounds: %v", err)
			}
			_, err = db.ExecContext(ctx, `INSERT INTO int_bounds (id, s, i) VALUES (1, 32768, 1)`)
			assertSQLState(t, err, "22003", "INSERT SMALLINT 32768")
			_, err = db.ExecContext(ctx, `INSERT INTO int_bounds (id, s, i) VALUES (1, 1, 2147483648)`)
			assertSQLState(t, err, "22003", "INSERT INTEGER 2147483648")
			if _, err := db.ExecContext(ctx, `INSERT INTO int_bounds (id, s, i) VALUES (1, 32767, 2147483647)`); err != nil {
				t.Fatalf("INSERT int_bounds max valid: %v", err)
			}
			_, err = db.ExecContext(ctx, `UPDATE int_bounds SET s = 32768 WHERE id = 1`)
			assertSQLState(t, err, "22003", "UPDATE SMALLINT 32768")
			_, err = db.ExecContext(ctx, `UPDATE int_bounds SET i = 2147483648 WHERE id = 1`)
			assertSQLState(t, err, "22003", "UPDATE INTEGER 2147483648")
			_, err = db.ExecContext(ctx, `UPDATE int_bounds AS b SET s = v.s FROM (VALUES (1, 32768)) AS v(id, s) WHERE b.id = v.id`)
			assertSQLState(t, err, "22003", "UPDATE FROM SMALLINT 32768")
			_, err = db.ExecContext(ctx, `UPDATE int_bounds SET s = s + 1 WHERE id = 1`)
			assertSQLState(t, err, "22003", "UPDATE SMALLINT inc overflow")
			_, err = db.ExecContext(ctx, `INSERT INTO int_bounds (id, s, i) VALUES (1, 1, 1) ON CONFLICT (id) DO UPDATE SET i = 2147483648`)
			assertSQLState(t, err, "22003", "ON CONFLICT DO UPDATE INTEGER 2147483648")

			// 4. BEFORE UPDATE row trigger + SET v = NULL on NOT NULL doc column in tx and tx RETURNING -> 23502.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE trig_nn (id BIGINT PRIMARY KEY, v BIGINT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE trig_nn: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO trig_nn (id, v) VALUES (1, 10)`); err != nil {
				t.Fatalf("INSERT trig_nn: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE FUNCTION trig_nn_fn() RETURNS TRIGGER AS $$ SELECT 1; $$ LANGUAGE SQL`); err != nil {
				t.Fatalf("CREATE FUNCTION trig_nn_fn: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE TRIGGER trig_nn_bu BEFORE UPDATE ON trig_nn FOR EACH ROW EXECUTE FUNCTION trig_nn_fn()`); err != nil {
				t.Fatalf("CREATE TRIGGER trig_nn_bu: %v", err)
			}
			txT, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx trig_nn: %v", err)
			}
			_, err = txT.ExecContext(ctx, `UPDATE trig_nn SET v = NULL WHERE id = 1`)
			_ = txT.Rollback()
			assertSQLState(t, err, "23502", "tx UPDATE with BEFORE trigger setting NOT NULL to NULL")

			txTR, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx trig_nn ret: %v", err)
			}
			_, err = txTR.QueryContext(ctx, `UPDATE trig_nn SET v = NULL WHERE id = 1 RETURNING id`)
			_ = txTR.Rollback()
			assertSQLState(t, err, "23502", "tx UPDATE RETURNING with BEFORE trigger setting NOT NULL to NULL")

			// 5. Inherited domain DEFAULT 7 on UPDATE, UPDATE ... FROM, and ON CONFLICT ... DO UPDATE SET v = DEFAULT.
			if _, err := db.ExecContext(ctx, `CREATE DOMAIN seven_int AS BIGINT DEFAULT 7`); err != nil {
				t.Fatalf("CREATE DOMAIN seven_int: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE dom_def (id BIGINT PRIMARY KEY, v seven_int NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE dom_def: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO dom_def (id, v) VALUES (1, 100)`); err != nil {
				t.Fatalf("INSERT dom_def: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE dom_def SET v = DEFAULT WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE dom_def DEFAULT: %v", err)
			}
			var dv int64
			if err := db.QueryRowContext(ctx, `SELECT v FROM dom_def WHERE id = 1`).Scan(&dv); err != nil || dv != 7 {
				t.Fatalf("after UPDATE domain DEFAULT v=%d err=%v, want 7", dv, err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE dom_def SET v = 50 WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE dom_def 50: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE dom_def AS d SET v = DEFAULT FROM (VALUES (1)) AS s(id) WHERE d.id = s.id`); err != nil {
				t.Fatalf("UPDATE FROM dom_def DEFAULT: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT v FROM dom_def WHERE id = 1`).Scan(&dv); err != nil || dv != 7 {
				t.Fatalf("after UPDATE FROM domain DEFAULT v=%d err=%v, want 7", dv, err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE dom_def SET v = 99 WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE dom_def 99: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO dom_def (id, v) VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET v = DEFAULT`); err != nil {
				t.Fatalf("ON CONFLICT DO UPDATE domain DEFAULT: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT v FROM dom_def WHERE id = 1`).Scan(&dv); err != nil || dv != 7 {
				t.Fatalf("after ON CONFLICT domain DEFAULT v=%d err=%v, want 7", dv, err)
			}

			// 6. Autocommit ALTER TABLE ADD COLUMN ... NOT NULL on empty and populated RLS-enabled doc tables.
			_, err = mgr.CreateCollection(&collections.CollectionMeta{
				Name: "rls_doc_alt",
				Options: collections.CollectionOptions{
					Engine:         collections.EngineDocument,
					DocumentFormat: tc.format,
				},
			})
			if err != nil {
				t.Fatalf("CreateCollection rls_doc_alt: %v", err)
			}
			rlsCol, err := mgr.OpenCollection("rls_doc_alt")
			if err != nil {
				t.Fatalf("OpenCollection rls_doc_alt: %v", err)
			}
			rlsCol.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
			bypassCtx := collections.WithPrincipal(ctx, collections.Principal{SubjectID: "admin", AllowBypass: true})
			if _, err := db.ExecContext(bypassCtx, `ALTER TABLE rls_doc_alt ADD COLUMN req_a TEXT NOT NULL`); err != nil {
				t.Fatalf("ALTER empty RLS doc table with AllowBypass: %v", err)
			}
			rlsCol, err = mgr.OpenCollection("rls_doc_alt")
			if err != nil {
				t.Fatalf("reOpenCollection rls_doc_alt: %v", err)
			}
			rlsCol.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
			if _, err := rlsCol.InsertContext(bypassCtx, []byte("r1"), mustEncodeDocForFormat(t, tc.format, `{"_id":"r1","tenant_id":"t1","req_a":"ok"}`)); err != nil {
				t.Fatalf("InsertContext rls_doc_alt: %v", err)
			}
			if _, err := db.ExecContext(bypassCtx, `ALTER TABLE rls_doc_alt ADD COLUMN req_b TEXT NOT NULL`); err == nil || !strings.Contains(err.Error(), "non-empty") {
				t.Fatalf("ALTER populated RLS doc table NOT NULL: got %v, want non-empty error", err)
			}
		})
	}
}

func TestDocConstraintsDomainEnumUpsertAndTxInc(t *testing.T) {
	for _, tc := range docFormatMatrix() {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mgr, cleanup := openDocConstraintsWALManager(t, t.TempDir())
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			if _, err := db.ExecContext(ctx, `CREATE DOMAIN positive AS BIGINT CHECK (VALUE > 0)`); err != nil {
				t.Fatalf("CREATE DOMAIN positive: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE TYPE mood AS ENUM ('ok', 'bad')`); err != nil {
				t.Fatalf("CREATE TYPE mood: %v", err)
			}
			createSQL := fmt.Sprintf(`CREATE TABLE dom_enum_tbl (id BIGINT PRIMARY KEY, v positive NOT NULL, m mood NOT NULL) ENGINE = document%s`, tc.withOpt)
			if _, err := db.ExecContext(ctx, createSQL); err != nil {
				t.Fatalf("CREATE dom_enum_tbl: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO dom_enum_tbl (id, v, m) VALUES (1, 1, 'ok')`); err != nil {
				t.Fatalf("seed dom_enum_tbl: %v", err)
			}

			// 1. ON CONFLICT DO UPDATE rejects domain CHECK violation (literal & arithmetic).
			if _, err := db.ExecContext(ctx, `INSERT INTO dom_enum_tbl (id, v, m) VALUES (1, 1, 'ok') ON CONFLICT (id) DO UPDATE SET v = -1`); err == nil {
				t.Fatalf("expected domain check error on ON CONFLICT DO UPDATE SET v = -1")
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO dom_enum_tbl (id, v, m) VALUES (1, 1, 'ok') ON CONFLICT (id) DO UPDATE SET v = v - 2`); err == nil {
				t.Fatalf("expected domain check error on ON CONFLICT DO UPDATE SET v = v - 2")
			}
			// 2. ON CONFLICT DO UPDATE rejects invalid enum label.
			if _, err := db.ExecContext(ctx, `INSERT INTO dom_enum_tbl (id, v, m) VALUES (1, 1, 'ok') ON CONFLICT (id) DO UPDATE SET m = 'nope'`); err == nil {
				t.Fatalf("expected enum error on ON CONFLICT DO UPDATE SET m = 'nope'")
			}
			// 3. Valid ON CONFLICT DO UPDATE succeeds.
			if _, err := db.ExecContext(ctx, `INSERT INTO dom_enum_tbl (id, v, m) VALUES (1, 1, 'ok') ON CONFLICT (id) DO UPDATE SET v = 5, m = 'bad'`); err != nil {
				t.Fatalf("valid ON CONFLICT DO UPDATE: %v", err)
			}
			var gotV int64
			var gotM string
			if err := db.QueryRowContext(ctx, `SELECT v, m FROM dom_enum_tbl WHERE id = 1`).Scan(&gotV, &gotM); err != nil || gotV != 5 || gotM != "bad" {
				t.Fatalf("after valid upsert = (%d, %q) err=%v, want (5, \"bad\")", gotV, gotM, err)
			}

			// Reset v to 1 for increment checks.
			if _, err := db.ExecContext(ctx, `UPDATE dom_enum_tbl SET v = 1 WHERE id = 1`); err != nil {
				t.Fatalf("reset v=1: %v", err)
			}
			// 4. Autocommit UPDATE domain inc violation.
			if _, err := db.ExecContext(ctx, `UPDATE dom_enum_tbl SET v = v - 2 WHERE id = 1`); err == nil {
				t.Fatalf("expected domain check error on autocommit UPDATE v = v - 2")
			}
			// 5. Transactional UPDATE domain inc violation.
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `UPDATE dom_enum_tbl SET v = v - 2 WHERE id = 1`); err == nil {
				_ = tx.Rollback()
				t.Fatalf("expected domain check error on tx UPDATE v = v - 2")
			}
			_ = tx.Rollback()
			// 6. Transactional UPDATE ... RETURNING domain inc violation.
			txR, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx returning: %v", err)
			}
			if _, err := txR.QueryContext(ctx, `UPDATE dom_enum_tbl SET v = v - 2 WHERE id = 1 RETURNING v`); err == nil {
				_ = txR.Rollback()
				t.Fatalf("expected domain check error on tx UPDATE RETURNING v = v - 2")
			}
			_ = txR.Rollback()

			// 7. Valid transactional increment succeeds and persists.
			txOK, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx valid: %v", err)
			}
			if _, err := txOK.ExecContext(ctx, `UPDATE dom_enum_tbl SET v = v + 4 WHERE id = 1`); err != nil {
				_ = txOK.Rollback()
				t.Fatalf("valid tx UPDATE v = v + 4: %v", err)
			}
			if err := txOK.Commit(); err != nil {
				t.Fatalf("Commit valid tx: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT v FROM dom_enum_tbl WHERE id = 1`).Scan(&gotV); err != nil || gotV != 5 {
				t.Fatalf("after valid tx inc v=%d err=%v, want 5", gotV, err)
			}

			// 8. Unsigned increment overflowing signed BIGINT (v = 0 + 9223372036854775808 -> 22003).
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE big_ovf (id BIGINT PRIMARY KEY, v BIGINT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE big_ovf: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO big_ovf (id, v) VALUES (1, 0)`); err != nil {
				t.Fatalf("INSERT big_ovf: %v", err)
			}
			_, err = db.ExecContext(ctx, `UPDATE big_ovf SET v = v + 9223372036854775808 WHERE id = 1`)
			assertSQLState(t, err, "22003", "UPDATE BIGINT unsigned inc overflow")

			// 9. Nested INSERT beneath JSONB domain runs domain CHECK on assembled object.
			if _, err := db.ExecContext(ctx, `CREATE DOMAIN bad_json AS JSONB CHECK (false)`); err != nil {
				t.Fatalf("CREATE DOMAIN bad_json: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE DOMAIN ok_json AS JSONB CHECK (VALUE IS NOT NULL)`); err != nil {
				t.Fatalf("CREATE DOMAIN ok_json: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE nested_dom_bad (id BIGINT PRIMARY KEY, payload bad_json NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE nested_dom_bad: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO nested_dom_bad (id, payload.x) VALUES (1, 2)`); err == nil {
				t.Fatalf("expected domain CHECK (false) failure on nested INSERT into bad_json")
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE nested_dom_ok (id BIGINT PRIMARY KEY, payload ok_json NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE nested_dom_ok: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO nested_dom_ok (id, payload.x) VALUES (1, 2)`); err != nil {
				t.Fatalf("valid nested INSERT into ok_json: %v", err)
			}

			// 10. Nested UPDATE / ON CONFLICT DO UPDATE beneath JSONB domain fails closed (0A000) without mutating row.
			if _, err := db.ExecContext(ctx, `CREATE DOMAIN only_null AS JSONB CHECK (VALUE IS NULL)`); err != nil {
				t.Fatalf("CREATE DOMAIN only_null: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE nested_upd_dom (id BIGINT PRIMARY KEY, payload only_null) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE nested_upd_dom: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO nested_upd_dom (id, payload) VALUES (1, NULL)`); err != nil {
				t.Fatalf("INSERT nested_upd_dom NULL: %v", err)
			}
			_, err = db.ExecContext(ctx, `UPDATE nested_upd_dom SET payload.x = 1 WHERE id = 1`)
			assertSQLState(t, err, "0A000", "nested UPDATE on domain-constrained JSON")
			_, err = db.ExecContext(ctx, `UPDATE nested_upd_dom AS n SET payload.x = v.x FROM (VALUES (1, 1)) AS v(id, x) WHERE n.id = v.id`)
			assertSQLState(t, err, "0A000", "nested UPDATE FROM on domain-constrained JSON")
			_, err = db.ExecContext(ctx, `INSERT INTO nested_upd_dom (id, payload) VALUES (1, NULL) ON CONFLICT (id) DO UPDATE SET payload.x = 1`)
			assertSQLState(t, err, "0A000", "nested ON CONFLICT DO UPDATE on domain-constrained JSON")
			var isNull bool
			if err := db.QueryRowContext(ctx, `SELECT payload IS NULL FROM nested_upd_dom WHERE id = 1`).Scan(&isNull); err != nil || !isNull {
				t.Fatalf("payload mutated after rejected nested UPDATE: isNull=%v err=%v", isNull, err)
			}
		})
	}
}

func TestDocConstraintsReviewBatch(t *testing.T) {
	for _, tc := range docFormatMatrix() {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mgr, cleanup := openDocConstraintsWALManager(t, t.TempDir())
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			// #2: Point UPDATE WHERE _id = '8000000000000001' enforces domain check on tx increment,
			// plus autocommit RETURNING and non-RETURNING (point + scan) domain increments.
			if _, err := db.ExecContext(ctx, `CREATE DOMAIN pos_b AS BIGINT CHECK (VALUE > 0)`); err != nil {
				t.Fatalf("CREATE DOMAIN pos_b: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE dom_pt (id BIGINT PRIMARY KEY, v pos_b NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE dom_pt: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO dom_pt (id, v) VALUES (1, 1)`); err != nil {
				t.Fatalf("INSERT dom_pt: %v", err)
			}
			txPt, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx dom_pt: %v", err)
			}
			if _, err := txPt.ExecContext(ctx, `UPDATE dom_pt SET v = v - 2 WHERE _id = '8000000000000001'`); err == nil {
				_ = txPt.Rollback()
				t.Fatalf("expected domain check error on point UPDATE WHERE _id = '8000000000000001'")
			}
			_ = txPt.Rollback()
			for _, q := range []string{
				`UPDATE dom_pt SET v = v - 2 WHERE _id = '8000000000000001'`,
				`UPDATE dom_pt SET v = v - 2 WHERE id = 1`,
			} {
				if _, uErr := db.ExecContext(ctx, q); uErr == nil {
					t.Fatalf("expected domain check error on autocommit %s", q)
				}
			}
			for _, q := range []string{
				`UPDATE dom_pt SET v = v - 2 WHERE _id = '8000000000000001' RETURNING v`,
				`UPDATE dom_pt SET v = v - 2 WHERE id = 1 RETURNING v`,
			} {
				var retV int64
				if rErr := db.QueryRowContext(ctx, q).Scan(&retV); rErr == nil {
					t.Fatalf("expected domain check error on autocommit %s, got v=%d", q, retV)
				}
			}
			var gotDomV int64
			if err := db.QueryRowContext(ctx, `SELECT v FROM dom_pt WHERE id = 1`).Scan(&gotDomV); err != nil || gotDomV != 1 {
				t.Fatalf("dom_pt.v after rejected increments = %d err=%v, want 1", gotDomV, err)
			}

			// #3: INSERT 9223372036854775808 into BIGINT -> SQLSTATE 22003.
			_, err = db.ExecContext(ctx, `INSERT INTO dom_pt (id, v) VALUES (2, 9223372036854775808)`)
			assertSQLState(t, err, "22003", "INSERT BIGINT overflow")

			// #3b: UBIGINT increment underflow (0 - 1) and overflow (MaxUint64 + 1) -> SQLSTATE 22003.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE ub_inc (id BIGINT PRIMARY KEY, v UBIGINT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE ub_inc: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO ub_inc (id, v) VALUES (1, 0), (2, 18446744073709551615)`); err != nil {
				t.Fatalf("INSERT ub_inc: %v", err)
			}
			_, err = db.ExecContext(ctx, `UPDATE ub_inc SET v = v - 1 WHERE id = 1`)
			assertSQLState(t, err, "22003", "UBIGINT underflow")
			var gotU0 uint64
			if err := db.QueryRowContext(ctx, `SELECT v FROM ub_inc WHERE id = 1`).Scan(&gotU0); err != nil || gotU0 != 0 {
				t.Fatalf("ub_inc(1).v after underflow = %d err=%v, want 0", gotU0, err)
			}
			_, err = db.ExecContext(ctx, `UPDATE ub_inc SET v = v + 1 WHERE id = 2`)
			assertSQLState(t, err, "22003", "UBIGINT overflow")
			var gotUMax uint64
			if err := db.QueryRowContext(ctx, `SELECT v FROM ub_inc WHERE id = 2`).Scan(&gotUMax); err != nil || gotUMax != math.MaxUint64 {
				t.Fatalf("ub_inc(2).v after overflow = %d err=%v, want %d", gotUMax, err, uint64(math.MaxUint64))
			}

			// #4 + #5 + #6: BYTEA hex literal on UPDATE, EXCLUDED/existing BYTEA octet_length, direct JSON copy precision & scalar strings.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE bin_json (id BIGINT PRIMARY KEY, b BYTEA NOT NULL, j JSON NOT NULL, n_excl BIGINT NOT NULL DEFAULT 0, n_old BIGINT NOT NULL DEFAULT 0) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE bin_json: %v", err)
			}
			readBinJSON := func(pk int64) (rawB []byte, rawJ string) {
				t.Helper()
				rCol, rErr := mgr.OpenCollectionShared("bin_json")
				if rErr != nil {
					t.Fatalf("OpenCollectionShared bin_json: %v", rErr)
				}
				pkBytes, pErr := collections.EncodeRowPrimaryKeyID(collections.RowColumnDef{Name: "id", Type: collections.RowColInt64}, collections.RowInt64(pk))
				if pErr != nil {
					t.Fatalf("EncodeRowPrimaryKeyID: %v", pErr)
				}
				doc, found, gErr := rCol.GetInto(pkBytes, nil)
				if gErr != nil || !found {
					t.Fatalf("GetInto bin_json(%d): found=%v err=%v", pk, found, gErr)
				}
				switch tc.format {
				case collections.DocumentFormatBSON:
					var m map[string]any
					if uErr := bson.Unmarshal(doc, &m); uErr != nil {
						t.Fatalf("bson.Unmarshal: %v", uErr)
					}
					if bin, ok := m["b"].(bson.Binary); ok {
						rawB = bin.Data
					}
					jb, mErr := json.Marshal(m["j"])
					if mErr != nil {
						t.Fatalf("json.Marshal bson j: %v", mErr)
					}
					rawJ = string(jb)
				default:
					rawDoc := doc
					if tc.format == collections.DocumentFormatTemplateV1 {
						mat, mErr := rCol.NewStoredDocumentJSONMaterializer()
						if mErr != nil {
							t.Fatalf("NewStoredDocumentJSONMaterializer: %v", mErr)
						}
						defer func() { _ = mat.Close() }()
						rawDoc, mErr = mat.MaterializeJSONInto(nil, doc)
						if mErr != nil {
							t.Fatalf("MaterializeJSONInto: %v", mErr)
						}
					}
					var obj map[string]json.RawMessage
					if uErr := json.Unmarshal(rawDoc, &obj); uErr != nil {
						t.Fatalf("json.Unmarshal: %v", uErr)
					}
					var b64 string
					if uErr := json.Unmarshal(obj["b"], &b64); uErr != nil {
						t.Fatalf("unmarshal b base64: %v", uErr)
					}
					var dErr error
					rawB, dErr = base64.StdEncoding.DecodeString(b64)
					if dErr != nil {
						t.Fatalf("decode b base64: %v", dErr)
					}
					rawJ = strings.TrimSpace(string(obj["j"]))
				}
				return rawB, rawJ
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO bin_json (id, b, j) VALUES (1, '\x0102', '"hello"')`); err != nil {
				t.Fatalf("INSERT bin_json: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE bin_json SET b = '\x030405' WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE hex bytea: %v", err)
			}
			if gotB, _ := readBinJSON(1); !bytes.Equal(gotB, []byte{0x03, 0x04, 0x05}) {
				t.Fatalf("raw b after UPDATE = %x, want 030405", gotB)
			}
			if tc.format != collections.DocumentFormatJSON {
				var gotLen int64
				if err := db.QueryRowContext(ctx, `SELECT octet_length(b) FROM bin_json WHERE id = 1`).Scan(&gotLen); err != nil || gotLen != 3 {
					t.Fatalf("octet_length(b) after UPDATE = %d err=%v, want 3", gotLen, err)
				}
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO bin_json (id, b, j) VALUES (1, '\x0a0b', '"42"') ON CONFLICT (id) DO UPDATE SET b = EXCLUDED.b, j = EXCLUDED.j, n_excl = octet_length(EXCLUDED.b), n_old = octet_length(bin_json.b)`); err != nil {
				t.Fatalf("ON CONFLICT DO UPDATE bytea+json string: %v", err)
			}
			var gotExcl, gotOld int64
			if err := db.QueryRowContext(ctx, `SELECT n_excl, n_old FROM bin_json WHERE id = 1`).Scan(&gotExcl, &gotOld); err != nil || gotExcl != 2 || gotOld != 3 {
				t.Fatalf("ON CONFLICT octet_length = (excl=%d, old=%d) err=%v, want (2, 3)", gotExcl, gotOld, err)
			}
			if gotB, gotRawJ := readBinJSON(1); !bytes.Equal(gotB, []byte{0x0a, 0x0b}) || gotRawJ != `"42"` {
				t.Fatalf("after ON CONFLICT = (b=%x, rawJ=%s), want (0a0b, \"42\")", gotB, gotRawJ)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO bin_json (id, b, j) VALUES (1, '\x0a0b', '"hello"') ON CONFLICT (id) DO UPDATE SET j = EXCLUDED.j`); err != nil {
				t.Fatalf("ON CONFLICT DO UPDATE json hello: %v", err)
			}
			if _, gotRawJ := readBinJSON(1); gotRawJ != `"hello"` {
				t.Fatalf("after ON CONFLICT hello rawJ=%s, want \"hello\"", gotRawJ)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO bin_json (id, b, j) VALUES (1, '\x0a0b', '{"a":1,"arr":[{"k":"v"}]}') ON CONFLICT (id) DO UPDATE SET j = EXCLUDED.j`); err != nil {
				t.Fatalf("ON CONFLICT DO UPDATE json nested object: %v", err)
			}
			if _, gotRawJ := readBinJSON(1); gotRawJ != `{"a":1,"arr":[{"k":"v"}]}` {
				var gotObj map[string]any
				if uErr := json.Unmarshal([]byte(gotRawJ), &gotObj); uErr != nil {
					t.Fatalf("after ON CONFLICT nested object rawJ=%s (unmarshal err=%v), want object {\"a\":1,\"arr\":[{\"k\":\"v\"}]}", gotRawJ, uErr)
				}
				arr, ok := gotObj["arr"].([]any)
				if !ok || len(arr) != 1 {
					t.Fatalf("after ON CONFLICT nested object rawJ=%s, unexpected arr", gotRawJ)
				}
				elem, ok := arr[0].(map[string]any)
				if !ok || elem["k"] != "v" {
					t.Fatalf("after ON CONFLICT nested object rawJ=%s, unexpected arr[0]", gotRawJ)
				}
			}
			if tc.format != collections.DocumentFormatBSON {
				if _, err := db.ExecContext(ctx, `INSERT INTO bin_json (id, b, j) VALUES (1, '\x0a0b', '1.00000000000000001') ON CONFLICT (id) DO UPDATE SET j = EXCLUDED.j`); err != nil {
					t.Fatalf("ON CONFLICT DO UPDATE lossless json num: %v", err)
				}
				if _, gotRawJ := readBinJSON(1); gotRawJ != `1.00000000000000001` {
					t.Fatalf("lossless json num = %s, want 1.00000000000000001", gotRawJ)
				}
			}
			// UPDATE ... FROM direct JSON column copy preserves quoted scalar string.
			if _, err := db.ExecContext(ctx, `INSERT INTO bin_json (id, b, j) VALUES (2, '\x01', '"42"')`); err != nil {
				t.Fatalf("INSERT bin_json 2: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE bin_json AS t SET j = s.j FROM bin_json AS s WHERE t.id = 1 AND s.id = 2`); err != nil {
				t.Fatalf("UPDATE FROM direct json copy: %v", err)
			}
			if _, gotRawJ := readBinJSON(1); gotRawJ != `"42"` {
				t.Fatalf("after UPDATE FROM direct json copy rawJ=%s, want \"42\"", gotRawJ)
			}

			// #7: Non-key BIGSERIAL column with SET s = DEFAULT (matched & missing row).
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE ser_def (id BIGINT PRIMARY KEY, s BIGSERIAL NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE ser_def: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO ser_def (id) VALUES (1)`); err != nil {
				t.Fatalf("INSERT ser_def 1: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE ser_def SET s = DEFAULT WHERE id = 999`); err != nil {
				t.Fatalf("UPDATE ser_def missing: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE ser_def SET s = DEFAULT WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE ser_def matched: %v", err)
			}
			var gotS int64
			if err := db.QueryRowContext(ctx, `SELECT s FROM ser_def WHERE id = 1`).Scan(&gotS); err != nil || gotS != 2 {
				t.Fatalf("ser_def.s after missing+matched DEFAULT update = %d err=%v, want 2", gotS, err)
			}

			// #8: Zero-row UPDATE ... SET x = NULL succeeds (0 rows), matched fails 23502.
			if _, err := db.ExecContext(ctx, `UPDATE dom_pt SET v = NULL WHERE false`); err != nil {
				t.Fatalf("zero-row UPDATE false SET NOT NULL = NULL: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE dom_pt SET v = NULL WHERE _id = 'nonexistent'`); err != nil {
				t.Fatalf("missing point UPDATE SET NOT NULL = NULL: %v", err)
			}
			_, err = db.ExecContext(ctx, `UPDATE dom_pt SET v = NULL WHERE id = 1`)
			assertSQLState(t, err, "23502", "matched UPDATE SET NOT NULL = NULL")

			// #9: Atomicity across chunks with WithDMLChunkSize(1).
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE chunk_atom (id BIGINT PRIMARY KEY, s SMALLINT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE chunk_atom: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO chunk_atom (id, s) VALUES (1, 10), (2, 32767)`); err != nil {
				t.Fatalf("seed chunk_atom: %v", err)
			}
			parsedU, err := tdbsql.Parse(`UPDATE chunk_atom SET s = s + 1`)
			if err != nil {
				t.Fatalf("Parse chunk_atom: %v", err)
			}
			if _, _, err := tdbsql.ExecUpdate(ctx, mgr, parsedU.(*tdbsql.UpdateStmt), nil, query.QueryOptions{}, 1); err == nil {
				t.Fatalf("expected SMALLINT overflow on row 2 in chunked UPDATE")
			}
			var s1 int64
			if err := db.QueryRowContext(ctx, `SELECT s FROM chunk_atom WHERE id = 1`).Scan(&s1); err != nil || s1 != 10 {
				t.Fatalf("row 1 mutated despite row 2 failure: s=%d err=%v, want 10", s1, err)
			}

			// #10: Concurrent 24-goroutine SMALLINT s = s + 1 from 32760 never exceeds 32767.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE conc_s (id BIGINT PRIMARY KEY, s SMALLINT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE conc_s: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO conc_s (id, s) VALUES (1, 32760)`); err != nil {
				t.Fatalf("seed conc_s: %v", err)
			}
			var (
				wg       sync.WaitGroup
				mu       sync.Mutex
				okCount  int
				ovfErrs  int
				otherErr []string
			)
			for g := 0; g < 24; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					var uErr error
					for retry := 0; retry < 64; retry++ {
						_, uErr = db.ExecContext(ctx, `UPDATE conc_s SET s = s + 1 WHERE id = 1`)
						if uErr == nil || !strings.Contains(strings.ToLower(uErr.Error()), "concurrent modification") {
							break
						}
					}
					mu.Lock()
					if uErr == nil {
						okCount++
					} else if strings.Contains(strings.ToLower(uErr.Error()), "out of range") || strings.Contains(uErr.Error(), "22003") {
						ovfErrs++
					} else if len(otherErr) < 3 {
						otherErr = append(otherErr, uErr.Error())
					}
					mu.Unlock()
				}()
			}
			wg.Wait()
			var finalS int64
			if err := db.QueryRowContext(ctx, `SELECT s FROM conc_s WHERE id = 1`).Scan(&finalS); err != nil {
				t.Fatalf("SELECT conc_s: %v", err)
			}
			if finalS != 32767 || okCount != 7 || ovfErrs != 17 || len(otherErr) != 0 {
				t.Fatalf("concurrent SMALLINT: finalS=%d okCount=%d ovfErrs=%d other=%v, want finalS=32767 okCount=7 ovfErrs=17 other=[]", finalS, okCount, ovfErrs, otherErr)
			}

			// #11: Quoted ON CONFLICT ("ID") resolves case-sensitively.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE case_oc (id BIGINT PRIMARY KEY, "ID" BIGINT NOT NULL UNIQUE, v TEXT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE case_oc: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO case_oc (id, "ID", v) VALUES (1, 100, 'first')`); err != nil {
				t.Fatalf("INSERT case_oc 1: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO case_oc (id, "ID", v) VALUES (2, 100, 'dup') ON CONFLICT ("ID") DO UPDATE SET v = EXCLUDED.v`); err != nil {
				t.Fatalf("ON CONFLICT quoted \"ID\": %v", err)
			}
			var gotV string
			if err := db.QueryRowContext(ctx, `SELECT v FROM case_oc WHERE id = 1`).Scan(&gotV); err != nil || gotV != "dup" {
				t.Fatalf("after ON CONFLICT (\"ID\") row 1 v=%q err=%v, want \"dup\"", gotV, err)
			}
		})
	}
}

func mustEncodeDocForFormat(t *testing.T, format collections.DocumentFormat, rawJSON string) []byte {
	t.Helper()
	switch format {
	case collections.DocumentFormatBSON:
		var m map[string]any
		if err := json.Unmarshal([]byte(rawJSON), &m); err != nil {
			t.Fatalf("json.Unmarshal: %v", err)
		}
		b, err := bson.Marshal(m)
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		return b
	case collections.DocumentFormatTemplateV1:
		var enc collections.TemplateV1Encoder
		b, err := enc.EncodeDocumentJSON([]byte(rawJSON))
		if err != nil {
			t.Fatalf("EncodeDocumentJSON: %v", err)
		}
		return b
	default:
		return []byte(rawJSON)
	}
}

func TestDocConstraintsReviewRound2(t *testing.T) {
	for _, tc := range docFormatMatrix() {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mgr, cleanup := openDocConstraintsWALManager(t, t.TempDir())
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			// #1: execUpdateReturning atomicity across chunks with WithDMLChunkSize(1).
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE ret_atom (id BIGINT PRIMARY KEY, s SMALLINT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE ret_atom: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO ret_atom (id, s) VALUES (1, 10), (2, 32767)`); err != nil {
				t.Fatalf("seed ret_atom: %v", err)
			}
			chunkDB := stdsql.OpenDB(tdbsql.NewConnector(mgr, tdbsql.WithDMLChunkSize(1)))
			defer func() { _ = chunkDB.Close() }()
			if rows, rErr := chunkDB.QueryContext(ctx, `UPDATE ret_atom SET s = s + 1 RETURNING id`); rErr == nil {
				_ = rows.Close()
				t.Fatalf("expected SMALLINT overflow on row 2 in chunked UPDATE RETURNING")
			}
			var s1 int64
			if err := db.QueryRowContext(ctx, `SELECT s FROM ret_atom WHERE id = 1`).Scan(&s1); err != nil || s1 != 10 {
				t.Fatalf("ret_atom row 1 mutated: s=%d err=%v, want 10", s1, err)
			}

			// #2: UBIGINT math.MaxInt64 + 1 and back across all 3 formats.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE ub_mid (id BIGINT PRIMARY KEY, v UBIGINT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE ub_mid: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO ub_mid (id, v) VALUES (1, 9223372036854775807)`); err != nil {
				t.Fatalf("INSERT ub_mid: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE ub_mid SET v = v + 1 WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE ub_mid + 1: %v", err)
			}
			var gotU uint64
			if err := db.QueryRowContext(ctx, `SELECT v FROM ub_mid WHERE id = 1`).Scan(&gotU); err != nil || gotU != uint64(math.MaxInt64)+1 {
				t.Fatalf("ub_mid after +1 = %d err=%v, want %d", gotU, err, uint64(math.MaxInt64)+1)
			}
			if _, err := db.ExecContext(ctx, `UPDATE ub_mid SET v = v - 1 WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE ub_mid - 1: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT v FROM ub_mid WHERE id = 1`).Scan(&gotU); err != nil || gotU != uint64(math.MaxInt64) {
				t.Fatalf("ub_mid after -1 = %d err=%v, want %d", gotU, err, uint64(math.MaxInt64))
			}

			// #3: Non-boolean ON CONFLICT WHERE predicate rejected before arbiter selection.
			_, err := db.ExecContext(ctx, `INSERT INTO ub_mid (id, v) VALUES (2, 1) ON CONFLICT (id) WHERE 42 DO NOTHING`)
			assertSQLState(t, err, "42804", "non-boolean ON CONFLICT WHERE")

			// #4: Quoted "A" PK + lowercase a UNIQUE target disambiguation.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE case_arb ("A" BIGINT PRIMARY KEY, a BIGINT UNIQUE, tag TEXT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE case_arb: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO case_arb ("A", a, tag) VALUES (1, 100, 'init')`); err != nil {
				t.Fatalf("seed case_arb: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO case_arb ("A", a, tag) VALUES (2, 100, 'dup-a') ON CONFLICT (a) DO NOTHING`); err != nil {
				t.Fatalf("ON CONFLICT (a) DO NOTHING: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO case_arb ("A", a, tag) VALUES (1, 200, 'dup-A') ON CONFLICT ("A") DO NOTHING`); err != nil {
				t.Fatalf("ON CONFLICT (\"A\") DO NOTHING: %v", err)
			}
			var cnt int64
			if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM case_arb`).Scan(&cnt); err != nil || cnt != 1 {
				t.Fatalf("case_arb count = %d err=%v, want 1", cnt, err)
			}

			// #5 + #6 + #7: BSON float preservation, resolved EXCLUDED.PAYLOAD, and TEXT source not raw-copied.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE oc_json (id BIGINT PRIMARY KEY, payload JSON NOT NULL, note TEXT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE oc_json: %v", err)
			}
			readPayload := func(pk int64) string {
				t.Helper()
				rCol, rErr := mgr.OpenCollectionShared("oc_json")
				if rErr != nil {
					t.Fatalf("OpenCollectionShared oc_json: %v", rErr)
				}
				pkBytes, _ := collections.EncodeRowPrimaryKeyID(collections.RowColumnDef{Name: "id", Type: collections.RowColInt64}, collections.RowInt64(pk))
				doc, found, gErr := rCol.GetInto(pkBytes, nil)
				if gErr != nil || !found {
					t.Fatalf("GetInto oc_json(%d): found=%v err=%v", pk, found, gErr)
				}
				if tc.format == collections.DocumentFormatBSON {
					var docD bson.D
					if uErr := bson.Unmarshal(doc, &docD); uErr != nil {
						t.Fatalf("bson.Unmarshal: %v", uErr)
					}
					for _, e := range docD {
						if e.Key == "payload" {
							b, _ := json.Marshal(e.Value)
							return string(b)
						}
					}
					return ""
				}
				raw := doc
				if tc.format == collections.DocumentFormatTemplateV1 {
					mat, mErr := rCol.NewStoredDocumentJSONMaterializer()
					if mErr != nil {
						t.Fatalf("materializer: %v", mErr)
					}
					defer func() { _ = mat.Close() }()
					raw, mErr = mat.MaterializeJSONInto(nil, doc)
					if mErr != nil {
						t.Fatalf("MaterializeJSONInto: %v", mErr)
					}
				}
				var obj map[string]json.RawMessage
				if uErr := json.Unmarshal(raw, &obj); uErr != nil {
					t.Fatalf("json.Unmarshal: %v", uErr)
				}
				return strings.TrimSpace(string(obj["payload"]))
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO oc_json (id, payload, note) VALUES (1, '{}', '{"a":1}')`); err != nil {
				t.Fatalf("seed oc_json: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO oc_json (id, payload, note) VALUES (1, '"42"', 'x') ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.PAYLOAD`); err != nil {
				t.Fatalf("ON CONFLICT EXCLUDED.PAYLOAD: %v", err)
			}
			if got := readPayload(1); got != `"42"` {
				t.Fatalf("EXCLUDED.PAYLOAD got %s, want \"42\"", got)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO oc_json (id, payload, note) VALUES (1, '{}', '{"a":1}') ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.note`); err != nil {
				t.Fatalf("ON CONFLICT EXCLUDED.note valid JSON text: %v", err)
			}
			if got := readPayload(1); got != `{"a":1}` {
				t.Fatalf("EXCLUDED.note got %s, want {\"a\":1}", got)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO oc_json (id, payload, note) VALUES (1, '{}', 'not json') ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.note`); err == nil {
				t.Fatalf("expected error assigning invalid JSON TEXT EXCLUDED.note to JSON column")
			}
			if tc.format == collections.DocumentFormatBSON {
				if _, err := db.ExecContext(ctx, `INSERT INTO oc_json (id, payload, note) VALUES (1, '{"d":1.0,"big":1e19,"arr":[1.0,1e19]}', 'x') ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload`); err != nil {
					t.Fatalf("ON CONFLICT BSON float64: %v", err)
				}
				rCol, _ := mgr.OpenCollectionShared("oc_json")
				pkB, _ := collections.EncodeRowPrimaryKeyID(collections.RowColumnDef{Name: "id", Type: collections.RowColInt64}, collections.RowInt64(1))
				doc, _, _ := rCol.GetInto(pkB, nil)
				var docD bson.D
				if err := bson.Unmarshal(doc, &docD); err != nil {
					t.Fatalf("bson.Unmarshal float64: %v", err)
				}
				foundD := false
				for _, e := range docD {
					if e.Key != "payload" {
						continue
					}
					sub, ok := e.Value.(bson.D)
					if !ok {
						t.Fatalf("payload not bson.D: %T", e.Value)
					}
					for _, se := range sub {
						if se.Key == "d" {
							if f, ok := se.Value.(float64); !ok || f != 1.0 {
								t.Fatalf("payload.d = %T(%v), want float64(1.0)", se.Value, se.Value)
							}
							foundD = true
						}
						if se.Key == "big" {
							if f, ok := se.Value.(float64); !ok || f != 1e19 {
								t.Fatalf("payload.big = %T(%v), want float64(1e19)", se.Value, se.Value)
							}
						}
					}
				}
				if !foundD {
					t.Fatalf("payload.d missing after BSON ON CONFLICT round-trip")
				}
			}

			// #8 + #9: BSON unique fallback atomicity on UPDATE and UPDATE RETURNING.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE u_atom (id BIGINT PRIMARY KEY, u TEXT UNIQUE NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE u_atom: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO u_atom (id, u) VALUES (1, 'a'), (2, 'b'), (3, 'c')`); err != nil {
				t.Fatalf("seed u_atom: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE u_atom SET u = 'c' WHERE id IN (1, 2)`); err == nil {
				t.Fatalf("expected unique conflict on multi-row UPDATE u='c'")
			}
			var u1 string
			if err := db.QueryRowContext(ctx, `SELECT u FROM u_atom WHERE id = 1`).Scan(&u1); err != nil || u1 != "a" {
				t.Fatalf("u_atom(1).u mutated after failed UPDATE: %q err=%v, want \"a\"", u1, err)
			}
			var retID int64
			if err := db.QueryRowContext(ctx, `UPDATE u_atom SET u = 'c' WHERE id IN (1, 2) RETURNING id`).Scan(&retID); err == nil {
				t.Fatalf("expected unique conflict on multi-row UPDATE RETURNING u='c'")
			}
			if err := db.QueryRowContext(ctx, `SELECT u FROM u_atom WHERE id = 1`).Scan(&u1); err != nil || u1 != "a" {
				t.Fatalf("u_atom(1).u mutated after failed UPDATE RETURNING: %q err=%v, want \"a\"", u1, err)
			}

			// #10: Same-tx CREATE TABLE with non-key BIGSERIAL + UPDATE SET s = DEFAULT [RETURNING s].
			txS, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx same-tx serial: %v", err)
			}
			if _, err := txS.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE tx_ser (id BIGINT PRIMARY KEY, s BIGSERIAL NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				_ = txS.Rollback()
				t.Fatalf("tx CREATE tx_ser: %v", err)
			}
			if _, err := txS.ExecContext(ctx, `INSERT INTO tx_ser (id) VALUES (1)`); err != nil {
				_ = txS.Rollback()
				t.Fatalf("tx INSERT tx_ser: %v", err)
			}
			if _, err := txS.ExecContext(ctx, `UPDATE tx_ser SET s = DEFAULT WHERE id = 1`); err != nil {
				_ = txS.Rollback()
				t.Fatalf("tx UPDATE tx_ser SET s = DEFAULT: %v", err)
			}
			var txSerVal int64
			if err := txS.QueryRowContext(ctx, `UPDATE tx_ser SET s = DEFAULT WHERE id = 1 RETURNING s`).Scan(&txSerVal); err != nil || txSerVal != 3 {
				_ = txS.Rollback()
				t.Fatalf("tx UPDATE tx_ser RETURNING s = %d err=%v, want 3", txSerVal, err)
			}
			if err := txS.Commit(); err != nil {
				t.Fatalf("tx Commit tx_ser: %v", err)
			}

			// #11: Unquoted SET BALANCE = NULL resolves to balance INTEGER NOT NULL -> 23502.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE fold_upd (id BIGINT PRIMARY KEY, balance INTEGER NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE fold_upd: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO fold_upd (id, balance) VALUES (1, 10)`); err != nil {
				t.Fatalf("seed fold_upd: %v", err)
			}
			_, err = db.ExecContext(ctx, `UPDATE fold_upd SET BALANCE = NULL WHERE id = 1`)
			assertSQLState(t, err, "23502", "unquoted SET BALANCE = NULL")
			_, err = db.ExecContext(ctx, `INSERT INTO fold_upd (id, balance) VALUES (1, 20) ON CONFLICT (id) DO UPDATE SET BALANCE = NULL`)
			assertSQLState(t, err, "23502", "unquoted ON CONFLICT SET BALANCE = NULL")

			// #12 (PRRT_kwDOWSOVKs7J0QtA): Unquoted INSERT column folding (BALANCE -> balance, PAYLOAD.x -> payload.x).
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE ins_fold (id BIGINT PRIMARY KEY, balance INTEGER NOT NULL DEFAULT 7, payload JSON NOT NULL DEFAULT '{}') ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE ins_fold: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO ins_fold (id, BALANCE, PAYLOAD.x) VALUES (1, 100, 2)`); err != nil {
				t.Fatalf("INSERT ins_fold BALANCE/PAYLOAD.x: %v", err)
			}
			var gotBal, gotPX int64
			if err := db.QueryRowContext(ctx, `SELECT balance, (payload->>'x')::bigint FROM ins_fold WHERE id = 1`).Scan(&gotBal, &gotPX); err != nil || gotBal != 100 || gotPX != 2 {
				t.Fatalf("ins_fold = (balance=%d, payload.x=%d) err=%v, want (100, 2)", gotBal, gotPX, err)
			}

			// #13 (PRRT_kwDOWSOVKs7J0QtF): ON CONFLICT DO UPDATE SET BALANCE = DEFAULT.
			if _, err := db.ExecContext(ctx, `INSERT INTO ins_fold (id, balance) VALUES (1, 50) ON CONFLICT (id) DO UPDATE SET BALANCE = DEFAULT`); err != nil {
				t.Fatalf("ON CONFLICT SET BALANCE = DEFAULT: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT balance FROM ins_fold WHERE id = 1`).Scan(&gotBal); err != nil || gotBal != 7 {
				t.Fatalf("ins_fold.balance after ON CONFLICT BALANCE=DEFAULT = %d err=%v, want 7", gotBal, err)
			}

			// #14 (PRRT_kwDOWSOVKs7J0QtC): UPDATE t SET a = "A" + 1 must NOT miscompile as a = a + 1.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE inc_case (id BIGINT PRIMARY KEY, a BIGINT NOT NULL, "A" BIGINT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE inc_case: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO inc_case (id, a, "A") VALUES (1, 1, 100)`); err != nil {
				t.Fatalf("seed inc_case: %v", err)
			}
			if _, uErr := db.ExecContext(ctx, `UPDATE inc_case SET a = "A" + 1 WHERE id = 1`); uErr == nil {
				var gotA int64
				if err := db.QueryRowContext(ctx, `SELECT a FROM inc_case WHERE id = 1`).Scan(&gotA); err != nil || gotA != 101 {
					t.Fatalf("inc_case.a after SET a = \"A\" + 1 = %d err=%v, want 101 (must not miscompile as a+1)", gotA, err)
				}
			}

			// #15 (PRRT_kwDOWSOVKs7J0QtK): COALESCE(EXCLUDED.payload, payload) preserves JSON string scalars.
			if _, err := db.ExecContext(ctx, `INSERT INTO oc_json (id, payload, note) VALUES (1, '"123"', 'x') ON CONFLICT (id) DO UPDATE SET payload = COALESCE(EXCLUDED.payload, payload)`); err != nil {
				t.Fatalf("ON CONFLICT COALESCE payload 123: %v", err)
			}
			if got := readPayload(1); got != `"123"` {
				t.Fatalf("COALESCE payload \"123\" got %s, want \"123\"", got)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO oc_json (id, payload, note) VALUES (1, '"hello"', 'x') ON CONFLICT (id) DO UPDATE SET payload = COALESCE(EXCLUDED.payload, payload)`); err != nil {
				t.Fatalf("ON CONFLICT COALESCE payload hello: %v", err)
			}
			if got := readPayload(1); got != `"hello"` {
				t.Fatalf("COALESCE payload \"hello\" got %s, want \"hello\"", got)
			}

			// #16 (PRRT_kwDOWSOVKs7J0V37): UPDATE ... FROM COALESCE(src.payload, dst.payload) preserves JSON string scalars.
			if _, err := db.ExecContext(ctx, `INSERT INTO oc_json (id, payload, note) VALUES (2, '"123"', 'x'), (3, '"hello"', 'x')`); err != nil {
				t.Fatalf("seed oc_json 2/3: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE oc_json AS dst SET payload = COALESCE(src.payload, dst.payload) FROM oc_json AS src WHERE dst.id = 1 AND src.id = 2`); err != nil {
				t.Fatalf("UPDATE FROM COALESCE 123: %v", err)
			}
			if got := readPayload(1); got != `"123"` {
				t.Fatalf("UPDATE FROM COALESCE \"123\" got %s, want \"123\"", got)
			}
			if _, err := db.ExecContext(ctx, `UPDATE oc_json AS dst SET payload = COALESCE(src.payload, dst.payload) FROM oc_json AS src WHERE dst.id = 1 AND src.id = 3`); err != nil {
				t.Fatalf("UPDATE FROM COALESCE hello: %v", err)
			}
			if got := readPayload(1); got != `"hello"` {
				t.Fatalf("UPDATE FROM COALESCE \"hello\" got %s, want \"hello\"", got)
			}

			// #17 (PRRT_kwDOWSOVKs7J0V3-): UPDATE SET PAYLOAD."x" = 1 resolves top-level PAYLOAD -> payload.
			if _, err := db.ExecContext(ctx, `UPDATE ins_fold SET PAYLOAD."x" = 9 WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE PAYLOAD.\"x\" = 9: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT (payload->>'x')::bigint FROM ins_fold WHERE id = 1`).Scan(&gotPX); err != nil || gotPX != 9 {
				t.Fatalf("ins_fold payload.x after PAYLOAD.\"x\"=9 = %d err=%v, want 9", gotPX, err)
			}

			// #18 (PRRT_kwDOWSOVKs7J0gNw): Unquoted A folds to lowercase a even when quoted "A" also exists.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE fold_both (id BIGINT PRIMARY KEY, a BIGINT NOT NULL DEFAULT 1, "A" BIGINT NOT NULL DEFAULT 2) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE fold_both: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO fold_both (id, A) VALUES (1, 7)`); err != nil {
				t.Fatalf("INSERT fold_both (id, A): %v", err)
			}
			var gotLowerA, gotUpperA int64
			if err := db.QueryRowContext(ctx, `SELECT a, "A" FROM fold_both WHERE id = 1`).Scan(&gotLowerA, &gotUpperA); err != nil || gotLowerA != 7 || gotUpperA != 2 {
				t.Fatalf("fold_both after INSERT A=7 = (a=%d, A=%d) err=%v, want (7, 2)", gotLowerA, gotUpperA, err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE fold_both SET A = 9 WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE fold_both SET A=9: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT a, "A" FROM fold_both WHERE id = 1`).Scan(&gotLowerA, &gotUpperA); err != nil || gotLowerA != 9 || gotUpperA != 2 {
				t.Fatalf("fold_both after UPDATE A=9 = (a=%d, A=%d) err=%v, want (9, 2)", gotLowerA, gotUpperA, err)
			}

			// #19 (PRRT_kwDOWSOVKs7J0gN4): Concurrent UBIGINT increments across math.MaxInt64 lose zero updates.
			if tc.format == collections.DocumentFormatTemplateV1 {
				if _, err := db.ExecContext(ctx, `UPDATE ub_mid SET v = 9223372036854775807 WHERE id = 1`); err != nil {
					t.Fatalf("reset ub_mid: %v", err)
				}
				const nWorkers = 8
				var wg sync.WaitGroup
				errCh := make(chan error, nWorkers)
				for g := 0; g < nWorkers; g++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						var uErr error
						for retry := 0; retry < 64; retry++ {
							_, uErr = db.ExecContext(ctx, `UPDATE ub_mid SET v = v + 1 WHERE id = 1`)
							if uErr == nil || !strings.Contains(strings.ToLower(uErr.Error()), "concurrent modification") {
								break
							}
						}
						if uErr != nil {
							errCh <- uErr
						}
					}()
				}
				wg.Wait()
				close(errCh)
				for wErr := range errCh {
					t.Fatalf("concurrent UBIGINT inc worker error: %v", wErr)
				}
				wantU := uint64(math.MaxInt64) + nWorkers
				if err := db.QueryRowContext(ctx, `SELECT v FROM ub_mid WHERE id = 1`).Scan(&gotU); err != nil || gotU != wantU {
					t.Fatalf("ub_mid after %d concurrent +1 = %d err=%v, want %d", nWorkers, gotU, err, wantU)
				}
			}

			// #20 (PRRT_kwDOWSOVKs7J0oIr): Positional INSERT preserves quoted column case (ordinary, tx, RETURNING, ON CONFLICT).
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE pos_case (id BIGINT PRIMARY KEY, a BIGINT NOT NULL DEFAULT 1, "A" BIGINT NOT NULL DEFAULT 2) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE pos_case: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO pos_case VALUES (1, 7, 8)`); err != nil {
				t.Fatalf("positional INSERT ordinary: %v", err)
			}
			var pa, pA int64
			if err := db.QueryRowContext(ctx, `SELECT a, "A" FROM pos_case WHERE id = 1`).Scan(&pa, &pA); err != nil || pa != 7 || pA != 8 {
				t.Fatalf("pos_case(1) = (%d, %d) err=%v, want (7, 8)", pa, pA, err)
			}
			txPos, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx pos_case: %v", err)
			}
			if _, err := txPos.ExecContext(ctx, `INSERT INTO pos_case VALUES (2, 17, 18)`); err != nil {
				_ = txPos.Rollback()
				t.Fatalf("positional INSERT in tx: %v", err)
			}
			if err := txPos.Commit(); err != nil {
				t.Fatalf("Commit pos_case: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT a, "A" FROM pos_case WHERE id = 2`).Scan(&pa, &pA); err != nil || pa != 17 || pA != 18 {
				t.Fatalf("pos_case(2) = (%d, %d) err=%v, want (17, 18)", pa, pA, err)
			}
			if err := db.QueryRowContext(ctx, `INSERT INTO pos_case VALUES (3, 27, 28) RETURNING a, "A"`).Scan(&pa, &pA); err != nil || pa != 27 || pA != 28 {
				t.Fatalf("positional INSERT RETURNING = (%d, %d) err=%v, want (27, 28)", pa, pA, err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO pos_case VALUES (4, 37, 38) ON CONFLICT (id) DO NOTHING`); err != nil {
				t.Fatalf("positional INSERT ON CONFLICT: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT a, "A" FROM pos_case WHERE id = 4`).Scan(&pa, &pA); err != nil || pa != 37 || pA != 38 {
				t.Fatalf("pos_case(4) = (%d, %d) err=%v, want (37, 38)", pa, pA, err)
			}

			// #21 (PRRT_kwDOWSOVKs7J0oIv): template-v1 UBIGINT inc alongside missing/NULL sibling inc leaves sibling missing/NULL.
			if tc.format == collections.DocumentFormatTemplateV1 {
				if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE ub_sib (id BIGINT PRIMARY KEY, u UBIGINT NOT NULL, s BIGINT) ENGINE = document%s`, tc.withOpt)); err != nil {
					t.Fatalf("CREATE ub_sib: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO ub_sib (id, u) VALUES (1, 9223372036854775807)`); err != nil {
					t.Fatalf("INSERT ub_sib(1): %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO ub_sib (id, u, s) VALUES (2, 9223372036854775807, NULL)`); err != nil {
					t.Fatalf("INSERT ub_sib(2): %v", err)
				}
				if _, err := db.ExecContext(ctx, `UPDATE ub_sib SET u = u + 1, s = s + 1`); err != nil {
					t.Fatalf("UPDATE ub_sib: %v", err)
				}
				for _, id := range []int64{1, 2} {
					var (
						uVal uint64
						sVal stdsql.NullInt64
					)
					if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT u, s FROM ub_sib WHERE id = %d`, id)).Scan(&uVal, &sVal); err != nil {
						t.Fatalf("SELECT ub_sib(%d): %v", id, err)
					}
					if uVal != uint64(math.MaxInt64)+1 || sVal.Valid {
						t.Fatalf("ub_sib(%d) = (u=%d, s=%+v), want (u=%d, s=NULL/missing)", id, uVal, sVal, uint64(math.MaxInt64)+1)
					}
				}
			}

			// #22 (PRRT_kwDOWSOVKs7J0xK2): CAST('{"x":1}' AS JSONB) stores object {"x":1}, never double-quoted string.
			if _, err := db.ExecContext(ctx, `INSERT INTO oc_json (id, payload, note) VALUES (1, '{}', 'x') ON CONFLICT (id) DO UPDATE SET payload = CAST('{"x":1}' AS JSONB)`); err != nil {
				t.Fatalf("ON CONFLICT CAST JSONB: %v", err)
			}
			if got := readPayload(1); got != `{"x":1}` {
				t.Fatalf("ON CONFLICT CAST JSONB got %s, want {\"x\":1}", got)
			}
			if _, err := db.ExecContext(ctx, `UPDATE oc_json AS dst SET payload = CAST('{"x":2}' AS JSONB) FROM oc_json AS src WHERE dst.id = 1 AND src.id = 2`); err != nil {
				t.Fatalf("UPDATE FROM CAST JSONB: %v", err)
			}
			if got := readPayload(1); got != `{"x":2}` {
				t.Fatalf("UPDATE FROM CAST JSONB got %s, want {\"x\":2}", got)
			}

			// #23 (PRRT_kwDOWSOVKs7J0xK4): UPDATE SET PAYLOAD."x" = PAYLOAD."x" + 1 increments payload.x.
			if _, err := db.ExecContext(ctx, `UPDATE ins_fold SET PAYLOAD."x" = PAYLOAD."x" + 1 WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE PAYLOAD.\"x\" = PAYLOAD.\"x\" + 1: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT (payload->>'x')::bigint FROM ins_fold WHERE id = 1`).Scan(&gotPX); err != nil || gotPX != 10 {
				t.Fatalf("ins_fold payload.x after PAYLOAD.\"x\"+1 = %d err=%v, want 10", gotPX, err)
			}

			// #24 (PRRT_kwDOWSOVKs7J065O [P1]): exact-match domain check on tx increment for quoted "A" vs a.
			if _, err := db.ExecContext(ctx, `CREATE DOMAIN pos_case_d AS BIGINT CHECK (VALUE > 0)`); err != nil {
				t.Fatalf("CREATE DOMAIN pos_case_d: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE dom_case (id BIGINT PRIMARY KEY, a BIGINT NOT NULL, "A" pos_case_d NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE dom_case: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO dom_case (id, a, "A") VALUES (1, 1, 1)`); err != nil {
				t.Fatalf("seed dom_case: %v", err)
			}
			txDC, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx dom_case: %v", err)
			}
			if _, err := txDC.ExecContext(ctx, `UPDATE dom_case SET "A" = "A" - 2 WHERE id = 1`); err == nil {
				_ = txDC.Rollback()
				t.Fatalf("expected domain check error on tx UPDATE \"A\" = \"A\" - 2")
			}
			_ = txDC.Rollback()
			txDC2, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx dom_case returning: %v", err)
			}
			var gotRetA int64
			if err := txDC2.QueryRowContext(ctx, `UPDATE dom_case SET "A" = "A" - 2 WHERE id = 1 RETURNING "A"`).Scan(&gotRetA); err == nil {
				_ = txDC2.Rollback()
				t.Fatalf("expected domain check error on tx UPDATE \"A\" = \"A\" - 2 RETURNING \"A\"")
			}
			_ = txDC2.Rollback()
			var checkA int64
			if err := db.QueryRowContext(ctx, `SELECT "A" FROM dom_case WHERE id = 1`).Scan(&checkA); err != nil || checkA != 1 {
				t.Fatalf("dom_case.\"A\" after rejected tx increments = %d err=%v, want 1", checkA, err)
			}

			// #25 (PRRT_kwDOWSOVKs7J03gt + PRRT_kwDOWSOVKs7J03gv): unquoted mixed-case FoldName column + ON CONFLICT.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE fold_phys (id BIGINT PRIMARY KEY, Email TEXT UNIQUE NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE fold_phys: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO fold_phys (id, email) VALUES (1, 'a@b')`); err != nil {
				t.Fatalf("INSERT fold_phys email: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE fold_phys SET email = 'c@d' WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE fold_phys email: %v", err)
			}
			var gotEmail string
			if err := db.QueryRowContext(ctx, `SELECT "Email" FROM fold_phys WHERE id = 1`).Scan(&gotEmail); err != nil || gotEmail != "c@d" {
				t.Fatalf("fold_phys.Email = %q err=%v, want c@d", gotEmail, err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO fold_phys (id, email) VALUES (2, 'c@d') ON CONFLICT (email) DO NOTHING`); err != nil {
				t.Fatalf("ON CONFLICT (email) on physical Email UNIQUE: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM fold_phys`).Scan(&cnt); err != nil || cnt != 1 {
				t.Fatalf("fold_phys count after ON CONFLICT (email) = %d err=%v, want 1", cnt, err)
			}

			// #26 (PRRT_kwDOWSOVKs7J03gx): duplicate resolved INSERT paths rejected; distinct siblings allowed.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE dup_ins (id BIGINT PRIMARY KEY, amount BIGINT, payload JSON) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE dup_ins: %v", err)
			}
			_, err = db.ExecContext(ctx, `INSERT INTO dup_ins (id, Amount, amount) VALUES (1, 1, 2)`)
			assertSQLState(t, err, "42701", "duplicate resolved top-level INSERT column")
			_, err = db.ExecContext(ctx, `INSERT INTO dup_ins (id, payload.x, PAYLOAD.x) VALUES (1, 1, 2)`)
			assertSQLState(t, err, "42701", "duplicate resolved nested INSERT path")
			if _, err := db.ExecContext(ctx, `INSERT INTO dup_ins (id, payload.x, payload.y) VALUES (1, 1, 2)`); err != nil {
				t.Fatalf("distinct sibling nested INSERT paths failed: %v", err)
			}

			// #27 (PRRT_kwDOWSOVKs7J03g3): non-boolean cast in ON CONFLICT WHERE rejected with 42804.
			_, err = db.ExecContext(ctx, `INSERT INTO ub_mid (id, v) VALUES (3, 1) ON CONFLICT (id) WHERE 42::bigint DO NOTHING`)
			assertSQLState(t, err, "42804", "non-boolean cast in ON CONFLICT WHERE")

			// #28 (addendum): quoted excluded."A" preserved in ON CONFLICT DO UPDATE expression.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE oc_qexpr (id BIGINT PRIMARY KEY, a BIGINT NOT NULL, "A" BIGINT NOT NULL, copied BIGINT NOT NULL DEFAULT 0) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE oc_qexpr: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO oc_qexpr (id, a, "A") VALUES (1, 1, 2)`); err != nil {
				t.Fatalf("seed oc_qexpr: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO oc_qexpr (id, a, "A") VALUES (1, 10, 99) ON CONFLICT (id) DO UPDATE SET copied = excluded."A"`); err != nil {
				t.Fatalf("ON CONFLICT excluded.\"A\": %v", err)
			}
			var gotCopied int64
			if err := db.QueryRowContext(ctx, `SELECT copied FROM oc_qexpr WHERE id = 1`).Scan(&gotCopied); err != nil || gotCopied != 99 {
				t.Fatalf("oc_qexpr.copied = %d err=%v, want 99 (from excluded.\"A\", not excluded.a)", gotCopied, err)
			}

			// #29 (PRRT_kwDOWSOVKs7J1Bg2): ENGINE = row ON CONFLICT honors RowColumnDef.FoldName.
			if tc.format == collections.DocumentFormatTemplateV1 {
				if _, err := db.ExecContext(ctx, `CREATE TABLE row_up (ID BIGINT PRIMARY KEY, Email TEXT UNIQUE) ENGINE = row`); err != nil {
					t.Fatalf("CREATE row_up: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO row_up (ID, Email) VALUES (1, 'a') ON CONFLICT (ID) DO NOTHING`); err != nil {
					t.Fatalf("row_up ON CONFLICT (ID): %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO row_up (ID, Email) VALUES (2, 'a') ON CONFLICT (Email) DO NOTHING`); err != nil {
					t.Fatalf("row_up ON CONFLICT (Email): %v", err)
				}
				var rc int64
				if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM row_up`).Scan(&rc); err != nil || rc != 1 {
					t.Fatalf("row_up count = %d err=%v, want 1", rc, err)
				}
			}

			// #30 (PRRT_kwDOWSOVKs7J1Bg8): Updatable view preserves quoted base column names on UPDATE & INSERT.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE doc_ab (id BIGINT PRIMARY KEY, a BIGINT NOT NULL DEFAULT 1, "A" BIGINT NOT NULL DEFAULT 2) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE doc_ab: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE VIEW v_ab AS SELECT id, "A" AS upper_a FROM doc_ab`); err != nil {
				t.Fatalf("CREATE VIEW v_ab: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO doc_ab (id, a, "A") VALUES (1, 10, 20)`); err != nil {
				t.Fatalf("seed doc_ab: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE v_ab SET upper_a = 7 WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE v_ab SET upper_a = 7: %v", err)
			}
			var va, vA int64
			if err := db.QueryRowContext(ctx, `SELECT a, "A" FROM doc_ab WHERE id = 1`).Scan(&va, &vA); err != nil || va != 10 || vA != 7 {
				t.Fatalf("doc_ab(1) after view UPDATE = (a=%d, A=%d) err=%v, want (10, 7)", va, vA, err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO v_ab (id, upper_a) VALUES (2, 8)`); err != nil {
				t.Fatalf("INSERT v_ab (id, upper_a): %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT a, "A" FROM doc_ab WHERE id = 2`).Scan(&va, &vA); err != nil || va != 1 || vA != 8 {
				t.Fatalf("doc_ab(2) after view INSERT = (a=%d, A=%d) err=%v, want (1, 8)", va, vA, err)
			}

			// #31 (PRRT_kwDOWSOVKs7J1Imk [P1]): Concurrent autocommit domain increments never violate CHECK (VALUE >= 0).
			if _, err := db.ExecContext(ctx, `CREATE DOMAIN nonneg_d AS BIGINT CHECK (VALUE >= 0)`); err != nil {
				t.Fatalf("CREATE DOMAIN nonneg_d: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE dom_conc (id BIGINT PRIMARY KEY, v nonneg_d NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE dom_conc: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO dom_conc (id, v) VALUES (1, 1)`); err != nil {
				t.Fatalf("seed dom_conc: %v", err)
			}
			{
				const nWorkers = 8
				var wg sync.WaitGroup
				for g := 0; g < nWorkers; g++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						var ret int64
						for retry := 0; retry < 32; retry++ {
							rErr := db.QueryRowContext(ctx, `UPDATE dom_conc SET v = v - 1 WHERE id = 1 RETURNING v`).Scan(&ret)
							if rErr == nil || !strings.Contains(strings.ToLower(rErr.Error()), "concurrent modification") {
								break
							}
						}
					}()
				}
				wg.Wait()
				var finalV int64
				if err := db.QueryRowContext(ctx, `SELECT v FROM dom_conc WHERE id = 1`).Scan(&finalV); err != nil || finalV < 0 {
					t.Fatalf("dom_conc.v after concurrent RETURNING decrements = %d err=%v, want >= 0", finalV, err)
				}
			}

			// #32 (PRRT_kwDOWSOVKs7J1Imm [P2]): SELECT * view preserves unquoted identifier folding (A -> a).
			if _, err := db.ExecContext(ctx, `CREATE VIEW v_star AS SELECT * FROM doc_ab`); err != nil {
				t.Fatalf("CREATE VIEW v_star: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE v_star SET A = 77 WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE v_star SET A = 77: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT a, "A" FROM doc_ab WHERE id = 1`).Scan(&va, &vA); err != nil || va != 77 || vA != 7 {
				t.Fatalf("doc_ab(1) after v_star UPDATE A=77 = (a=%d, A=%d) err=%v, want (77, 7)", va, vA, err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE doc_star_u (id BIGINT PRIMARY KEY, a BIGINT UNIQUE, "A" BIGINT NOT NULL DEFAULT 5) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE doc_star_u: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE VIEW v_star_u AS SELECT * FROM doc_star_u`); err != nil {
				t.Fatalf("CREATE VIEW v_star_u: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO doc_star_u (id, a, "A") VALUES (1, 100, 200)`); err != nil {
				t.Fatalf("seed doc_star_u: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO v_star_u (id, a, "A") VALUES (2, 100, 300) ON CONFLICT (A) DO NOTHING`); err != nil {
				t.Fatalf("v_star_u ON CONFLICT (A) DO NOTHING: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM doc_star_u`).Scan(&cnt); err != nil || cnt != 1 {
				t.Fatalf("doc_star_u count after v_star_u ON CONFLICT (A) = %d err=%v, want 1", cnt, err)
			}

			// #33 (PRRT_kwDOWSOVKs7J1PgI): BIGINT 9223372036854775807 + 1 returns SQLSTATE 22003 across all 3 formats.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE big_ovf (id BIGINT PRIMARY KEY, v BIGINT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE big_ovf: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO big_ovf (id, v) VALUES (1, 9223372036854775807)`); err != nil {
				t.Fatalf("INSERT big_ovf: %v", err)
			}
			_, err = db.ExecContext(ctx, `UPDATE big_ovf SET v = v + 1 WHERE id = 1`)
			assertSQLState(t, err, "22003", "BIGINT increment overflow")

			// #34 (PRRT_kwDOWSOVKs7J1PgT): View over physical mixed-case FoldName column resolves email -> Email.
			if _, err := db.ExecContext(ctx, `CREATE VIEW v_fold_phys AS SELECT id, email FROM fold_phys`); err != nil {
				t.Fatalf("CREATE VIEW v_fold_phys: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE v_fold_phys SET email = 'v@w' WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE v_fold_phys SET email: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT "Email" FROM fold_phys WHERE id = 1`).Scan(&gotEmail); err != nil || gotEmail != "v@w" {
				t.Fatalf("fold_phys.Email after view UPDATE = %q err=%v, want v@w", gotEmail, err)
			}

			// #35 (PRRT_kwDOWSOVKs7J1VcB): EXCLUDED.upper_a in ON CONFLICT DO UPDATE over view preserves quoted "A".
			if _, err := db.ExecContext(ctx, `INSERT INTO v_ab (id, upper_a) VALUES (1, 99) ON CONFLICT (id) DO UPDATE SET upper_a = EXCLUDED.upper_a`); err != nil {
				t.Fatalf("v_ab ON CONFLICT EXCLUDED.upper_a: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT a, "A" FROM doc_ab WHERE id = 1`).Scan(&va, &vA); err != nil || va != 77 || vA != 99 {
				t.Fatalf("doc_ab(1) after v_ab ON CONFLICT EXCLUDED.upper_a = (a=%d, A=%d) err=%v, want (77, 99)", va, vA, err)
			}

			// #36 (PRRT_kwDOWSOVKs7J1Vb9): Schema-less ENGINE = document ON CONFLICT (A) matches case-insensitively.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE doc_schemaless (A BIGINT UNIQUE) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE doc_schemaless: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO doc_schemaless (A) VALUES (1) ON CONFLICT (A) DO NOTHING`); err != nil {
				t.Fatalf("doc_schemaless ON CONFLICT (A) insert 1: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO doc_schemaless (A) VALUES (1) ON CONFLICT (A) DO NOTHING`); err != nil {
				t.Fatalf("doc_schemaless ON CONFLICT (A) dup: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM doc_schemaless`).Scan(&cnt); err != nil || cnt != 1 {
				t.Fatalf("doc_schemaless count = %d err=%v, want 1", cnt, err)
			}

			// #37 (PRRT_kwDOWSOVKs7J1PgE): Direct public UpdateTemplateV1Patch does not enforce SQL DocumentConstraints.
			if tc.format == collections.DocumentFormatTemplateV1 {
				if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE pub_patch (id BIGINT PRIMARY KEY, s SMALLINT NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
					t.Fatalf("CREATE pub_patch: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO pub_patch (id, s) VALUES (1, 32767)`); err != nil {
					t.Fatalf("seed pub_patch: %v", err)
				}
				_, err = db.ExecContext(ctx, `UPDATE pub_patch SET s = s + 1 WHERE id = 1`)
				assertSQLState(t, err, "22003", "SQL UPDATE SMALLINT overflow")
				pCol, pErr := mgr.OpenCollectionShared("pub_patch")
				if pErr != nil {
					t.Fatalf("OpenCollectionShared pub_patch: %v", pErr)
				}
				pkB, _ := collections.EncodeRowPrimaryKeyID(collections.RowColumnDef{Name: "id", Type: collections.RowColInt64}, collections.RowInt64(1))
				if _, _, _, uErr := pCol.UpdateTemplateV1Patch(pkB, []collections.TemplateV1FieldPatch{collections.PatchIncInt64("s", 1)}); uErr != nil {
					t.Fatalf("public UpdateTemplateV1Patch should not enforce SQL DocumentConstraints: %v", uErr)
				}
			}

			// #38 (PRRT_kwDOWSOVKs7J1PgO): BEFORE UPDATE row trigger + UPDATE FROM serial DEFAULT in tx.
			if tc.format == collections.DocumentFormatTemplateV1 {
				if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE trig_ser (id BIGINT PRIMARY KEY, s BIGSERIAL NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
					t.Fatalf("CREATE trig_ser: %v", err)
				}
				if _, err := db.ExecContext(ctx, `CREATE TABLE trig_log (msg TEXT NOT NULL)`); err != nil {
					t.Fatalf("CREATE trig_log: %v", err)
				}
				if _, err := db.ExecContext(ctx, `CREATE TABLE trig_src (id BIGINT PRIMARY KEY) ENGINE = document`); err != nil {
					t.Fatalf("CREATE trig_src: %v", err)
				}
				if _, err := db.ExecContext(ctx, `CREATE FUNCTION trig_noop() RETURNS TRIGGER AS $$ INSERT INTO trig_log (msg) VALUES ('b'); $$ LANGUAGE SQL`); err != nil {
					t.Fatalf("CREATE FUNCTION trig_noop: %v", err)
				}
				if _, err := db.ExecContext(ctx, `CREATE TRIGGER trg_ser BEFORE UPDATE ON trig_ser FOR EACH ROW EXECUTE FUNCTION trig_noop()`); err != nil {
					t.Fatalf("CREATE TRIGGER: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO trig_ser (id) VALUES (1)`); err != nil {
					t.Fatalf("INSERT trig_ser: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO trig_src (id) VALUES (1)`); err != nil {
					t.Fatalf("INSERT trig_src: %v", err)
				}
				txTrig, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx trig serial: %v", err)
				}
				if _, err := txTrig.ExecContext(ctx, `UPDATE trig_ser AS t SET s = DEFAULT FROM trig_src AS src WHERE t.id = src.id`); err != nil {
					_ = txTrig.Rollback()
					t.Fatalf("tx UPDATE FROM serial DEFAULT with BEFORE UPDATE trigger: %v", err)
				}
				var tsVal int64
				if err := txTrig.QueryRowContext(ctx, `SELECT s FROM trig_ser WHERE id = 1`).Scan(&tsVal); err != nil || tsVal != 2 {
					_ = txTrig.Rollback()
					t.Fatalf("trig_ser.s = %d err=%v, want 2", tsVal, err)
				}
				if err := txTrig.Commit(); err != nil {
					t.Fatalf("tx Commit trig_ser: %v", err)
				}
			}

			// #39 (PRRT_kwDOWSOVKs7J1nSL [P1]): Concurrent domain inc + volatile DEFAULT never violates CHECK (VALUE >= 0).
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE dom_vol_conc (id BIGINT PRIMARY KEY, v nonneg_d NOT NULL, s BIGINT NOT NULL DEFAULT nextval('dom_vol_seq_%s')) ENGINE = document%s`, tc.name, tc.withOpt)); err != nil {
				t.Fatalf("CREATE dom_vol_conc: %v", err)
			}
			for _, returning := range []bool{false, true} {
				if _, err := db.ExecContext(ctx, `DELETE FROM dom_vol_conc WHERE id = 1`); err != nil {
					t.Fatalf("DELETE dom_vol_conc: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO dom_vol_conc (id, v) VALUES (1, 1)`); err != nil {
					t.Fatalf("seed dom_vol_conc: %v", err)
				}
				const nWorkers = 8
				var wg sync.WaitGroup
				for g := 0; g < nWorkers; g++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for retry := 0; retry < 32; retry++ {
							var uErr error
							if returning {
								var ret int64
								uErr = db.QueryRowContext(ctx, `UPDATE dom_vol_conc SET v = v - 1, s = DEFAULT WHERE id = 1 RETURNING v`).Scan(&ret)
							} else {
								_, uErr = db.ExecContext(ctx, `UPDATE dom_vol_conc SET v = v - 1, s = DEFAULT WHERE id = 1`)
							}
							if uErr == nil || !strings.Contains(strings.ToLower(uErr.Error()), "concurrent modification") {
								break
							}
						}
					}()
				}
				wg.Wait()
				var finalV int64
				if err := db.QueryRowContext(ctx, `SELECT v FROM dom_vol_conc WHERE id = 1`).Scan(&finalV); err != nil || finalV < 0 {
					t.Fatalf("dom_vol_conc.v (returning=%v) after concurrent volatile DEFAULT decrements = %d err=%v, want >= 0", returning, finalV, err)
				}
			}

			// #40 (PRRT_kwDOWSOVKs7J1q0Q): INSERT ... SELECT preserves JSON string values ("hello", "123") while raw text literals still parse as JSON.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE json_sel_src (id BIGINT PRIMARY KEY, payload JSONB) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE json_sel_src: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE json_sel_dst (id BIGINT PRIMARY KEY, payload JSONB) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE json_sel_dst: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_src (id, payload) VALUES (1, '"hello"'), (2, '"123"'), (3, NULL)`); err != nil {
				t.Fatalf("seed json_sel_src: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT id, payload FROM json_sel_src`); err != nil {
				t.Fatalf("INSERT ... SELECT json_sel_dst: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT id + 10, payload FROM json_sel_src ORDER BY id`); err != nil {
				t.Fatalf("INSERT ... SELECT ORDER BY json_sel_dst: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT 20, '{"a":1}'`); err != nil {
				t.Fatalf("INSERT ... SELECT raw JSON text literal: %v", err)
			}
			readDstPayload := func(pk int64) (string, bool) {
				t.Helper()
				rCol, rErr := mgr.OpenCollectionShared("json_sel_dst")
				if rErr != nil {
					t.Fatalf("OpenCollectionShared json_sel_dst: %v", rErr)
				}
				pkBytes, _ := collections.EncodeRowPrimaryKeyID(collections.RowColumnDef{Name: "id", Type: collections.RowColInt64}, collections.RowInt64(pk))
				doc, found, gErr := rCol.GetInto(pkBytes, nil)
				if gErr != nil || !found {
					t.Fatalf("GetInto json_sel_dst(%d): found=%v err=%v", pk, found, gErr)
				}
				if tc.format == collections.DocumentFormatBSON {
					var docD bson.D
					if uErr := bson.Unmarshal(doc, &docD); uErr != nil {
						t.Fatalf("bson.Unmarshal: %v", uErr)
					}
					for _, e := range docD {
						if e.Key == "payload" {
							if e.Value == nil {
								return "", false
							}
							b, _ := json.Marshal(e.Value)
							return string(b), true
						}
					}
					return "", false
				}
				raw := doc
				if tc.format == collections.DocumentFormatTemplateV1 {
					mat, mErr := rCol.NewStoredDocumentJSONMaterializer()
					if mErr != nil {
						t.Fatalf("materializer: %v", mErr)
					}
					defer func() { _ = mat.Close() }()
					j, jErr := mat.MaterializeJSONInto(nil, doc)
					if jErr != nil {
						t.Fatalf("MaterializeJSONInto: %v", jErr)
					}
					raw = j
				}
				var m map[string]json.RawMessage
				if uErr := json.Unmarshal(raw, &m); uErr != nil {
					t.Fatalf("json.Unmarshal: %v", uErr)
				}
				v, ok := m["payload"]
				if !ok || bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
					return "", false
				}
				return strings.ReplaceAll(string(v), " ", ""), true
			}
			for _, check := range []struct {
				id   int64
				want string
			}{
				{1, `"hello"`},
				{2, `"123"`},
				{11, `"hello"`},
				{12, `"123"`},
				{20, `{"a":1}`},
			} {
				got, ok := readDstPayload(check.id)
				if !ok || got != check.want {
					t.Fatalf("json_sel_dst(%d).payload = (%q, ok=%v), want %s", check.id, got, ok, check.want)
				}
			}
			if got, ok := readDstPayload(3); ok {
				t.Fatalf("json_sel_dst(3).payload = %q, want NULL", got)
			}

			// #41 (PRRT_kwDOWSOVKs7J1q0X): Reject empty non-NULL vectors on document INSERT while allowing SQL NULL.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE empty_vec (id BIGINT PRIMARY KEY, v VECTOR(2)) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE empty_vec: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO empty_vec (id, v) VALUES (1, [])`); err == nil {
				t.Fatalf("expected error inserting empty array literal into VECTOR column")
			}
			if stmt, pErr := tdbsql.Parse(`INSERT INTO empty_vec (id, v) VALUES (2, $1)`); pErr != nil {
				t.Fatalf("Parse empty_vec param insert: %v", pErr)
			} else if _, err := tdbsql.ExecInsert(ctx, mgr, stmt.(*tdbsql.InsertStmt), []tdbsql.ParamValue{{IsVec: true, Vec: []float32{}}}, tc.format); err == nil {
				t.Fatalf("expected error inserting empty float32 slice param into VECTOR column")
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO empty_vec (id, v) VALUES (3, NULL)`); err != nil {
				t.Fatalf("expected NULL vector insert to succeed, got: %v", err)
			}

			// #42 (PRRT_kwDOWSOVKs7J1q0e): Reject overlapping nested INSERT targets in both orders; allow siblings.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE nested_dup (id BIGINT PRIMARY KEY, j JSONB) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE nested_dup: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO nested_dup (id, j.a, j.a.b) VALUES (1, 2, 3)`); err == nil {
				t.Fatalf("expected error for overlapping nested INSERT targets (j.a, j.a.b)")
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO nested_dup (id, j.a.b, j.a) VALUES (2, 3, 2)`); err == nil {
				t.Fatalf("expected error for overlapping nested INSERT targets (j.a.b, j.a)")
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO nested_dup (id, j.a, j.b) VALUES (3, 1, 2)`); err != nil {
				t.Fatalf("expected sibling nested INSERT targets (j.a, j.b) to succeed: %v", err)
			}

			// #43 (Codex P2 on bcfd7f75): Reject non-finite float increment results (1e308 + 1e308 -> 22003).
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE flt_ovf (id BIGINT PRIMARY KEY, v DOUBLE PRECISION NOT NULL) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE flt_ovf: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO flt_ovf (id, v) VALUES (1, 1e308)`); err != nil {
				t.Fatalf("seed flt_ovf: %v", err)
			}
			_, err = db.ExecContext(ctx, `UPDATE flt_ovf SET v = v + 1e308 WHERE id = 1`)
			assertSQLState(t, err, "22003", "float64 increment overflow")
			var gotFlt float64
			if err := db.QueryRowContext(ctx, `SELECT v FROM flt_ovf WHERE id = 1`).Scan(&gotFlt); err != nil || gotFlt != 1e308 || math.IsInf(gotFlt, 0) {
				t.Fatalf("flt_ovf.v after failed overflow = %v err=%v, want 1e308", gotFlt, err)
			}

			// #44 (Codex P2 PRRT_kwDOWSOVKs7J19MX): Preserve JSON scalar types when copying nested upsert / UPDATE FROM paths.
			for _, tc44 := range []struct {
				sql  string
				want string
			}{
				{`INSERT INTO oc_json (id, payload, note) VALUES (1, '{"x":"123"}', 'x') ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload.x`, `"123"`},
				{`INSERT INTO oc_json (id, payload, note) VALUES (1, '{"x":"hello"}', 'x') ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload.x`, `"hello"`},
				{`INSERT INTO oc_json (id, payload, note) VALUES (1, '{"x":123}', 'x') ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload.x`, `123`},
				{`INSERT INTO oc_json (id, payload, note) VALUES (1, '{"x":{"k":"v"}}', 'x') ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload.x`, `{"k":"v"}`},
				{`INSERT INTO oc_json (id, payload, note) VALUES (1, '{"a":{"b":"123"}}', 'x') ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload.a.b`, `"123"`},
				{`INSERT INTO oc_json (id, payload, note) VALUES (1, '{"a":{"b":"hello"}}', 'x') ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload.a.b`, `"hello"`},
				{`INSERT INTO oc_json (id, payload, note) VALUES (1, '{"x":"123"}', 'x') ON CONFLICT (id) DO UPDATE SET payload = COALESCE(EXCLUDED.payload.x, payload)`, `"123"`},
			} {
				if _, err := db.ExecContext(ctx, tc44.sql); err != nil {
					t.Fatalf("nested upsert %s: %v", tc44.sql, err)
				}
				if got := readPayload(1); got != tc44.want {
					t.Fatalf("nested upsert %s got %s, want %s", tc44.sql, got, tc44.want)
				}
			}
			// Also verify sibling UPDATE ... FROM nested path (src.payload.x).
			if _, err := db.ExecContext(ctx, `INSERT INTO oc_json (id, payload, note) VALUES (40, '{"x":"123"}', 'x')`); err != nil {
				t.Fatalf("seed oc_json 40: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE oc_json AS dst SET payload = src.payload.x FROM oc_json AS src WHERE dst.id = 1 AND src.id = 40`); err != nil {
				t.Fatalf("UPDATE FROM src.payload.x: %v", err)
			}
			if got := readPayload(1); got != `"123"` {
				t.Fatalf("UPDATE FROM src.payload.x got %s, want \"123\"", got)
			}

			// #45 (Codex P2 PRRT_kwDOWSOVKs7J2Ilj): Preserve JSON provenance for computed INSERT ... SELECT projections (COALESCE over view) without double-encoding CAST(... AS JSONB).
			if _, err := db.ExecContext(ctx, `CREATE VIEW json_sel_src_v AS SELECT id, payload FROM json_sel_src`); err != nil {
				t.Fatalf("CREATE VIEW json_sel_src_v: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT id + 30, COALESCE(payload, payload) FROM json_sel_src_v`); err != nil {
				t.Fatalf("INSERT ... SELECT COALESCE from view: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT id + 40, COALESCE(payload, payload) FROM json_sel_src`); err != nil {
				t.Fatalf("INSERT ... SELECT COALESCE from table: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT 50, CAST('{"a":1}' AS JSONB)`); err != nil {
				t.Fatalf("INSERT ... SELECT CAST JSONB: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE VIEW json_cast_v AS SELECT 51 AS id, CAST('{"a":1}' AS JSONB) AS payload`); err != nil {
				t.Fatalf("CREATE VIEW json_cast_v: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT id, payload FROM json_cast_v`); err != nil {
				t.Fatalf("INSERT ... SELECT from CAST view: %v", err)
			}
			for _, check := range []struct {
				id   int64
				want string
			}{
				{31, `"hello"`},
				{32, `"123"`},
				{41, `"hello"`},
				{42, `"123"`},
				{50, `{"a":1}`},
				{51, `{"a":1}`},
			} {
				got, ok := readDstPayload(check.id)
				if !ok || got != check.want {
					t.Fatalf("json_sel_dst(%d).payload = (%q, ok=%v), want %s", check.id, got, ok, check.want)
				}
			}

			// #46 (Codex P2 PRRT_kwDOWSOVKs7J2WXB + PRRT_kwDOWSOVKs7J2WXD):
			// (a) UPDATE ... FROM derived CAST(... AS JSONB) must NOT double-encode serialized JSON text.
			if _, err := db.ExecContext(ctx, `UPDATE json_sel_dst AS dst SET payload = s.payload FROM (SELECT CAST('{"x":1}' AS JSONB) AS payload) AS s WHERE dst.id = 50`); err != nil {
				t.Fatalf("UPDATE FROM derived CAST JSONB: %v", err)
			}
			if got, ok := readDstPayload(50); !ok || got != `{"x":1}` {
				t.Fatalf("json_sel_dst(50).payload after UPDATE FROM CAST = (%q, ok=%v), want {\"x\":1}", got, ok)
			}
			// (b) INSERT ... SELECT payload->'x' preserves JSON strings; payload->>'x' remains text extraction.
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_src (id, payload) VALUES (60, '{"x":"123"}'), (61, '{"x":"hello"}')`); err != nil {
				t.Fatalf("seed json_sel_src 60/61: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT id, payload->'x' FROM json_sel_src WHERE id IN (60, 61)`); err != nil {
				t.Fatalf("INSERT ... SELECT payload->'x': %v", err)
			}
			for _, check := range []struct {
				id   int64
				want string
			}{
				{60, `"123"`},
				{61, `"hello"`},
			} {
				if got, ok := readDstPayload(check.id); !ok || got != check.want {
					t.Fatalf("json_sel_dst(%d).payload from ->'x' = (%q, ok=%v), want %s", check.id, got, ok, check.want)
				}
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT 62, payload->>'x' FROM json_sel_src WHERE id = 61`); err == nil {
				t.Fatalf("expected payload->>'x' of \"hello\" to fail raw JSON validation")
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT 63, payload->>'x' FROM json_sel_src WHERE id = 60`); err != nil {
				t.Fatalf("INSERT ... SELECT payload->>'x' of \"123\": %v", err)
			}
			if got, ok := readDstPayload(63); !ok || got != `123` {
				t.Fatalf("json_sel_dst(63).payload from ->>'x' = (%q, ok=%v), want 123", got, ok)
			}
			// (c) Sibling UPDATE ... FROM src.payload->'x' preserves JSON string scalar.
			if _, err := db.ExecContext(ctx, `UPDATE json_sel_dst AS dst SET payload = src.payload->'x' FROM json_sel_src AS src WHERE dst.id = 50 AND src.id = 60`); err != nil {
				t.Fatalf("UPDATE FROM src.payload->'x': %v", err)
			}
			if got, ok := readDstPayload(50); !ok || got != `"123"` {
				t.Fatalf("json_sel_dst(50).payload after UPDATE FROM ->'x' = (%q, ok=%v), want \"123\"", got, ok)
			}

			// #47 (Codex P2 PRRT_kwDOWSOVKs7J2kY9 + PRRT_kwDOWSOVKs7J2kZF):
			// (a) Non-text extraction from CAST(... AS JSONB)->'x' still returns decoded JSON strings ("123", "hello").
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT 70, CAST('{"x":"123"}' AS JSONB)->'x'`); err != nil {
				t.Fatalf("INSERT ... SELECT CAST JSONB ->'x' 123: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT 71, CAST('{"x":"hello"}' AS JSONB)->'x'`); err != nil {
				t.Fatalf("INSERT ... SELECT CAST JSONB ->'x' hello: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT 72, CAST('{"x":"hello"}' AS JSONB)->>'x'`); err == nil {
				t.Fatalf("expected CAST JSONB ->>'x' of \"hello\" to fail raw JSON validation")
			}
			for _, check := range []struct {
				id   int64
				want string
			}{
				{70, `"123"`},
				{71, `"hello"`},
			} {
				if got, ok := readDstPayload(check.id); !ok || got != check.want {
					t.Fatalf("json_sel_dst(%d).payload from CAST->'x' = (%q, ok=%v), want %s", check.id, got, ok, check.want)
				}
			}
			// (b) Multi-row template-v1 update with domain inc + volatile DEFAULT + RETURNING executes cleanly with deduplicated domChecks.
			if _, err := db.ExecContext(ctx, `INSERT INTO dom_vol_conc (id, v) VALUES (10, 5), (11, 6), (12, 7)`); err != nil {
				t.Fatalf("seed dom_vol_conc multi-row: %v", err)
			}
			rows, err := db.QueryContext(ctx, `UPDATE dom_vol_conc SET v = v - 1, s = DEFAULT WHERE id IN (10, 11, 12) RETURNING id, v`)
			if err != nil {
				t.Fatalf("multi-row UPDATE domain inc + volatile DEFAULT RETURNING: %v", err)
			}
			gotMulti := map[int64]int64{}
			for rows.Next() {
				var rid, rv int64
				if err := rows.Scan(&rid, &rv); err != nil {
					_ = rows.Close()
					t.Fatalf("scan multi-row RETURNING: %v", err)
				}
				gotMulti[rid] = rv
			}
			_ = rows.Close()
			if len(gotMulti) != 3 || gotMulti[10] != 4 || gotMulti[11] != 5 || gotMulti[12] != 6 {
				t.Fatalf("multi-row UPDATE RETURNING got %v, want {10:4, 11:5, 12:6}", gotMulti)
			}

			// #48 (Codex P2 PRRT_kwDOWSOVKs7J2tXk + PRRT_kwDOWSOVKs7J2tXp):
			// (a) JSON_EXTRACT returns decoded scalar values and preserves JSON string types.
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT 75, JSON_EXTRACT('{"x":"123"}', '$.x')`); err != nil {
				t.Fatalf("INSERT ... SELECT JSON_EXTRACT 123: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT 76, JSON_EXTRACT('{"x":"hello"}', '$.x')`); err != nil {
				t.Fatalf("INSERT ... SELECT JSON_EXTRACT hello: %v", err)
			}
			for _, check := range []struct {
				id   int64
				want string
			}{
				{75, `"123"`},
				{76, `"hello"`},
			} {
				if got, ok := readDstPayload(check.id); !ok || got != check.want {
					t.Fatalf("json_sel_dst(%d).payload from JSON_EXTRACT = (%q, ok=%v), want %s", check.id, got, ok, check.want)
				}
			}
			// (b) UNION ALL mixing decoded JSONB column and serialized CAST(... AS JSONB) normalizes both cleanly (both branch orders).
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT id + 80, payload FROM json_sel_src WHERE id IN (1, 2) UNION ALL SELECT 83, CAST('{"x":1}' AS JSONB)`); err != nil {
				t.Fatalf("INSERT ... SELECT UNION ALL decoded+CAST: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT 84, CAST('{"x":1}' AS JSONB) UNION ALL SELECT id + 84, payload FROM json_sel_src WHERE id IN (1, 2)`); err != nil {
				t.Fatalf("INSERT ... SELECT UNION ALL CAST+decoded: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT id + 90, payload FROM json_sel_src WHERE id IN (1, 2) UNION ALL SELECT 93, NULL`); err != nil {
				t.Fatalf("INSERT ... SELECT UNION ALL decoded+NULL: %v", err)
			}
			for _, check := range []struct {
				id   int64
				want string
			}{
				{81, `"hello"`},
				{82, `"123"`},
				{83, `{"x":1}`},
				{84, `{"x":1}`},
				{85, `"hello"`},
				{86, `"123"`},
				{91, `"hello"`},
				{92, `"123"`},
			} {
				if got, ok := readDstPayload(check.id); !ok || got != check.want {
					t.Fatalf("json_sel_dst(%d).payload from UNION ALL = (%q, ok=%v), want %s", check.id, got, ok, check.want)
				}
			}
			if got, ok := readDstPayload(93); ok {
				t.Fatalf("json_sel_dst(93).payload from UNION ALL NULL = %q, want NULL", got)
			}
			var uCnt int64
			if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM (SELECT payload FROM json_sel_src WHERE id = 2 UNION SELECT CAST('"123"' AS JSONB)) u`).Scan(&uCnt); err != nil || uCnt != 1 {
				t.Fatalf("UNION distinct decoded+CAST \"123\" count = %d err=%v, want 1", uCnt, err)
			}

			// #49 (Codex P2 PRRT_kwDOWSOVKs7J3AFz + PRRT_kwDOWSOVKs7J3AF5):
			// (a) Mixed decoded/CAST conditionals in ON CONFLICT DO UPDATE (COALESCE, CASE, NULL).
			for _, tc49 := range []struct {
				sql  string
				want string
			}{
				{`INSERT INTO oc_json (id, payload, note) VALUES (1, '"123"', 'x') ON CONFLICT (id) DO UPDATE SET payload = COALESCE(EXCLUDED.payload, CAST('{}' AS JSONB))`, `"123"`},
				{`INSERT INTO oc_json (id, payload, note) VALUES (1, '"hello"', 'x') ON CONFLICT (id) DO UPDATE SET payload = COALESCE(EXCLUDED.payload, CAST('{}' AS JSONB))`, `"hello"`},
				{`INSERT INTO oc_json (id, payload, note) VALUES (1, '"123"', 'x') ON CONFLICT (id) DO UPDATE SET payload = COALESCE(NULL, EXCLUDED.payload, CAST('{}' AS JSONB))`, `"123"`},
				{`INSERT INTO oc_json (id, payload, note) VALUES (1, '"123"', 'x') ON CONFLICT (id) DO UPDATE SET payload = COALESCE(CAST('{}' AS JSONB), EXCLUDED.payload)`, `{}`},
				{`INSERT INTO oc_json (id, payload, note) VALUES (1, '"123"', 'x') ON CONFLICT (id) DO UPDATE SET payload = CASE WHEN EXCLUDED.id > 0 THEN EXCLUDED.payload ELSE CAST('{}' AS JSONB) END`, `"123"`},
				{`INSERT INTO oc_json (id, payload, note) VALUES (1, '"hello"', 'x') ON CONFLICT (id) DO UPDATE SET payload = CASE WHEN EXCLUDED.id > 0 THEN EXCLUDED.payload ELSE CAST('{}' AS JSONB) END`, `"hello"`},
				{`INSERT INTO oc_json (id, payload, note) VALUES (1, '"123"', 'x') ON CONFLICT (id) DO UPDATE SET payload = CASE WHEN EXCLUDED.id < 0 THEN EXCLUDED.payload ELSE CAST('{}' AS JSONB) END`, `{}`},
				{`INSERT INTO oc_json (id, payload, note) VALUES (1, '"123"', 'x') ON CONFLICT (id) DO UPDATE SET payload = COALESCE(EXCLUDED.payload, NULL)`, `"123"`},
			} {
				if _, err := db.ExecContext(ctx, tc49.sql); err != nil {
					t.Fatalf("mixed JSON conditional %s: %v", tc49.sql, err)
				}
				if got := readPayload(1); got != tc49.want {
					t.Fatalf("mixed JSON conditional %s got %s, want %s", tc49.sql, got, tc49.want)
				}
			}
			// (b) Also verify NULL EXCLUDED.payload falls back to CAST('{}' AS JSONB) in nullable table.
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) VALUES (95, '"old"')`); err != nil {
				t.Fatalf("seed json_sel_dst 95: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) VALUES (95, NULL) ON CONFLICT (id) DO UPDATE SET payload = COALESCE(EXCLUDED.payload, CAST('{}' AS JSONB))`); err != nil {
				t.Fatalf("COALESCE(NULL, CAST) on json_sel_dst: %v", err)
			}
			if got, ok := readDstPayload(95); !ok || got != `{}` {
				t.Fatalf("json_sel_dst(95).payload = (%q, ok=%v), want {}", got, ok)
			}
			// (c) 3-branch UNION ALL preserving JSONB metadata across NULL-only middle branch.
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT 100, CAST('{}' AS JSONB) UNION ALL SELECT 101, NULL UNION ALL SELECT id + 101, payload FROM json_sel_src WHERE id IN (1, 2)`); err != nil {
				t.Fatalf("3-branch UNION ALL CAST+NULL+decoded: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT id + 109, payload FROM json_sel_src WHERE id IN (1, 2) UNION ALL SELECT 112, NULL UNION ALL SELECT 113, CAST('{}' AS JSONB)`); err != nil {
				t.Fatalf("3-branch UNION ALL decoded+NULL+CAST: %v", err)
			}
			for _, check := range []struct {
				id   int64
				want string
			}{
				{100, `{}`},
				{102, `"hello"`},
				{103, `"123"`},
				{110, `"hello"`},
				{111, `"123"`},
				{113, `{}`},
			} {
				if got, ok := readDstPayload(check.id); !ok || got != check.want {
					t.Fatalf("json_sel_dst(%d).payload from 3-branch UNION ALL = (%q, ok=%v), want %s", check.id, got, ok, check.want)
				}
			}
			for _, nullID := range []int64{101, 112} {
				if got, ok := readDstPayload(nullID); ok {
					t.Fatalf("json_sel_dst(%d).payload = %q, want NULL", nullID, got)
				}
			}

			// #50 (Codex P2 PRRT_kwDOWSOVKs7J3Vtj + PRRT_kwDOWSOVKs7J3Vtm):
			// (a) Mixed-JSON COALESCE(payload, CAST('{}' AS JSONB)) in INSERT ... SELECT from view and base table.
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT id + 120, COALESCE(payload, CAST('{}' AS JSONB)) FROM json_sel_src_v WHERE id IN (1, 2, 3)`); err != nil {
				t.Fatalf("INSERT ... SELECT mixed COALESCE from view: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT id + 130, COALESCE(payload, CAST('{}' AS JSONB)) FROM json_sel_src WHERE id IN (1, 2, 3)`); err != nil {
				t.Fatalf("INSERT ... SELECT mixed COALESCE from table: %v", err)
			}
			// (b) UPDATE ... FROM with scalar subquery inside mixed-JSON COALESCE.
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) VALUES (141, '"old"'), (142, '"old"'), (143, '"old"')`); err != nil {
				t.Fatalf("seed json_sel_dst 141-143: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE json_sel_dst AS dst SET payload = COALESCE(src.payload, (SELECT CAST('{}' AS JSONB))) FROM json_sel_src AS src WHERE dst.id = src.id + 140 AND src.id IN (1, 2, 3)`); err != nil {
				t.Fatalf("UPDATE FROM mixed COALESCE scalar subquery: %v", err)
			}
			for _, check := range []struct {
				id   int64
				want string
			}{
				{121, `"hello"`},
				{122, `"123"`},
				{123, `{}`},
				{131, `"hello"`},
				{132, `"123"`},
				{133, `{}`},
				{141, `"hello"`},
				{142, `"123"`},
				{143, `{}`},
			} {
				if got, ok := readDstPayload(check.id); !ok || got != check.want {
					t.Fatalf("json_sel_dst(%d).payload = (%q, ok=%v), want %s", check.id, got, ok, check.want)
				}
			}

			// #51 (Codex P2 PRRT_kwDOWSOVKs7J3oNk): Mixed-JSON COALESCE over joined RHS JSONB column.
			if _, err := db.ExecContext(ctx, `CREATE TABLE join_ids (id BIGINT PRIMARY KEY) ENGINE = row`); err != nil {
				t.Fatalf("CREATE join_ids: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE TABLE join_rhs_json (id BIGINT PRIMARY KEY, payload JSONB) ENGINE = row`); err != nil {
				t.Fatalf("CREATE join_rhs_json: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO join_ids (id) VALUES (1), (2), (3)`); err != nil {
				t.Fatalf("seed join_ids: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO join_rhs_json (id, payload) VALUES (1, '"hello"'), (2, '"123"'), (3, NULL)`); err != nil {
				t.Fatalf("seed join_rhs_json: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT l.id + 150, COALESCE(r.payload, CAST('{}' AS JSONB)) FROM join_ids AS l JOIN join_rhs_json AS r ON l.id = r.id`); err != nil {
				t.Fatalf("INSERT ... SELECT JOIN mixed COALESCE: %v", err)
			}
			for _, check := range []struct {
				id   int64
				want string
			}{
				{151, `"hello"`},
				{152, `"123"`},
				{153, `{}`},
			} {
				if got, ok := readDstPayload(check.id); !ok || got != check.want {
					t.Fatalf("json_sel_dst(%d).payload from JOIN = (%q, ok=%v), want %s", check.id, got, ok, check.want)
				}
			}

			// #52 (Codex P2 PRRT_kwDOWSOVKs7J30gh + PRRT_kwDOWSOVKs7J30gl):
			// (a) Direct VALUES with JSON_EXTRACT / -> / mixed COALESCE preserves decoded strings while ordinary literals stay serialized JSON.
			for _, ins := range []string{
				`INSERT INTO json_sel_dst (id, payload) VALUES (170, JSON_EXTRACT('{"x":"123"}', '$.x'))`,
				`INSERT INTO json_sel_dst (id, payload) VALUES (171, JSON_EXTRACT('{"x":"hello"}', '$.x'))`,
				`INSERT INTO json_sel_dst (id, payload) VALUES (172, COALESCE(JSON_EXTRACT('{"x":"hello"}', '$.x'), CAST('{}' AS JSONB)))`,
				`INSERT INTO json_sel_dst (id, payload) VALUES (173, COALESCE(JSON_EXTRACT('{"x":"123"}', '$.x'), CAST('{}' AS JSONB)))`,
				`INSERT INTO json_sel_dst (id, payload) VALUES (174, '{"a":1}')`,
				`INSERT INTO json_sel_dst (id, payload) VALUES (175, '123')`,
			} {
				if _, err := db.ExecContext(ctx, ins); err != nil {
					t.Fatalf("direct VALUES %s: %v", ins, err)
				}
			}
			// (b) Non-FROM UPDATE with JSON_EXTRACT preserves decoded string type.
			if _, err := db.ExecContext(ctx, `UPDATE json_sel_dst SET payload = JSON_EXTRACT('{"x":"123"}', '$.x') WHERE id = 174`); err != nil {
				t.Fatalf("non-FROM UPDATE JSON_EXTRACT: %v", err)
			}
			// (c) Schema-less source table with intrinsically decoded mixed JSON expression in SELECT.
			if _, err := db.ExecContext(ctx, `CREATE TABLE src_noschema (id BIGINT) ENGINE = document`); err != nil {
				t.Fatalf("CREATE src_noschema: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO src_noschema (id) VALUES (180)`); err != nil {
				t.Fatalf("seed src_noschema: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT id, COALESCE(JSON_EXTRACT('{"x":"123"}', '$.x'), CAST('{}' AS JSONB)) FROM src_noschema`); err != nil {
				t.Fatalf("INSERT ... SELECT mixed JSON_EXTRACT from schema-less table 123: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO json_sel_dst (id, payload) SELECT id + 1, COALESCE(JSON_EXTRACT('{"x":"hello"}', '$.x'), CAST('{}' AS JSONB)) FROM src_noschema`); err != nil {
				t.Fatalf("INSERT ... SELECT mixed JSON_EXTRACT from schema-less table hello: %v", err)
			}
			for _, check := range []struct {
				id   int64
				want string
			}{
				{170, `"123"`},
				{171, `"hello"`},
				{172, `"hello"`},
				{173, `"123"`},
				{174, `"123"`},
				{175, `123`},
				{180, `"123"`},
				{181, `"hello"`},
			} {
				if got, ok := readDstPayload(check.id); !ok || got != check.want {
					t.Fatalf("json_sel_dst(%d).payload = (%q, ok=%v), want %s", check.id, got, ok, check.want)
				}
			}

			// #53 (Codex P2 PRRT_kwDOWSOVKs7J4Fq2): Preserve decoded JSON provenance in DEFAULT expressions.
			readColPayload := func(tblName string, pk int64) string {
				t.Helper()
				rCol, rErr := mgr.OpenCollectionShared(tblName)
				if rErr != nil {
					t.Fatalf("OpenCollectionShared %s: %v", tblName, rErr)
				}
				pkBytes, _ := collections.EncodeRowPrimaryKeyID(collections.RowColumnDef{Name: "id", Type: collections.RowColInt64}, collections.RowInt64(pk))
				doc, found, gErr := rCol.GetInto(pkBytes, nil)
				if gErr != nil || !found {
					t.Fatalf("GetInto %s(%d): found=%v err=%v", tblName, pk, found, gErr)
				}
				if tc.format == collections.DocumentFormatBSON {
					var docD bson.D
					if uErr := bson.Unmarshal(doc, &docD); uErr != nil {
						t.Fatalf("bson.Unmarshal: %v", uErr)
					}
					for _, e := range docD {
						if e.Key == "payload" {
							b, _ := json.Marshal(e.Value)
							return string(b)
						}
					}
					return ""
				}
				raw := doc
				if tc.format == collections.DocumentFormatTemplateV1 {
					mat, mErr := rCol.NewStoredDocumentJSONMaterializer()
					if mErr != nil {
						t.Fatalf("materializer: %v", mErr)
					}
					defer func() { _ = mat.Close() }()
					raw, mErr = mat.MaterializeJSONInto(nil, doc)
					if mErr != nil {
						t.Fatalf("MaterializeJSONInto: %v", mErr)
					}
				}
				var obj map[string]json.RawMessage
				if uErr := json.Unmarshal(raw, &obj); uErr != nil {
					t.Fatalf("json.Unmarshal: %v", uErr)
				}
				return strings.ReplaceAll(string(obj["payload"]), " ", "")
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE def_json_ext (id BIGINT PRIMARY KEY, payload JSONB NOT NULL DEFAULT JSON_EXTRACT('{"x":"123"}', '$.x')) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE def_json_ext: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO def_json_ext (id) VALUES (1)`); err != nil {
				t.Fatalf("INSERT omitted default: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO def_json_ext (id, payload) VALUES (2, DEFAULT)`); err != nil {
				t.Fatalf("INSERT explicit DEFAULT: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO def_json_ext (id, payload) VALUES (3, '{"a":1}')`); err != nil {
				t.Fatalf("INSERT literal override: %v", err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE def_json_ext SET payload = DEFAULT WHERE id = 3`); err != nil {
				t.Fatalf("UPDATE SET payload = DEFAULT: %v", err)
			}
			for _, id := range []int64{1, 2, 3} {
				if got := readColPayload("def_json_ext", id); got != `"123"` {
					t.Fatalf("def_json_ext(%d).payload = %s, want \"123\"", id, got)
				}
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE def_json_mix (id BIGINT PRIMARY KEY, payload JSONB NOT NULL DEFAULT COALESCE(JSON_EXTRACT('{"x":"123"}', '$.x'), CAST('{}' AS JSONB))) ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE def_json_mix: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO def_json_mix (id) VALUES (1)`); err != nil {
				t.Fatalf("INSERT def_json_mix: %v", err)
			}
			if got := readColPayload("def_json_mix", 1); got != `"123"` {
				t.Fatalf("def_json_mix(1).payload = %s, want \"123\"", got)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE def_json_lit (id BIGINT PRIMARY KEY, payload JSONB NOT NULL DEFAULT '{"a":1}') ENGINE = document%s`, tc.withOpt)); err != nil {
				t.Fatalf("CREATE def_json_lit: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO def_json_lit (id) VALUES (1)`); err != nil {
				t.Fatalf("INSERT def_json_lit: %v", err)
			}
			if got := readColPayload("def_json_lit", 1); got != `{"a":1}` {
				t.Fatalf("def_json_lit(1).payload = %s, want {\"a\":1}", got)
			}

			// #54 (Codex P2 PRRT_kwDOWSOVKs7J4aXo): Preserve decoded/mixed JSON provenance from VALUES relations.
			for _, ins := range []string{
				`INSERT INTO json_sel_dst (id, payload) SELECT * FROM (VALUES (200, JSON_EXTRACT('{"x":"123"}', '$.x'))) AS s(id, payload)`,
				`INSERT INTO json_sel_dst (id, payload) SELECT * FROM (VALUES (201, JSON_EXTRACT('{"x":"hello"}', '$.x'))) AS s(id, payload)`,
				`INSERT INTO json_sel_dst (id, payload) SELECT * FROM (VALUES (202, JSON_EXTRACT('{"x":"123"}', '$.x')), (203, NULL), (204, CAST('{"a":1}' AS JSONB))) AS s(id, payload)`,
				`INSERT INTO json_sel_dst (id, payload) SELECT * FROM (VALUES (205, COALESCE(JSON_EXTRACT('{"x":"123"}', '$.x'), CAST('{}' AS JSONB)))) AS s(id, payload)`,
				`INSERT INTO json_sel_dst (id, payload) SELECT * FROM (VALUES (206, '{"a":1}')) AS s(id, payload)`,
			} {
				if _, err := db.ExecContext(ctx, ins); err != nil {
					t.Fatalf("VALUES relation %s: %v", ins, err)
				}
			}
			for _, check := range []struct {
				id   int64
				want string
			}{
				{200, `"123"`},
				{201, `"hello"`},
				{202, `"123"`},
				{204, `{"a":1}`},
				{205, `"123"`},
				{206, `{"a":1}`},
			} {
				if got, ok := readDstPayload(check.id); !ok || got != check.want {
					t.Fatalf("json_sel_dst(%d).payload from VALUES rel = (%q, ok=%v), want %s", check.id, got, ok, check.want)
				}
			}
			if got, ok := readDstPayload(203); ok {
				t.Fatalf("json_sel_dst(203).payload from VALUES rel = %q, want NULL", got)
			}

			// #55 (Codex P2 PRRT_kwDOWSOVKs7J4mRW): Normalize decoded JSON alongside ordinary JSON literals in VALUES and UNION ALL.
			for _, ins := range []string{
				`INSERT INTO json_sel_dst (id, payload) SELECT * FROM (VALUES (210, JSON_EXTRACT('{"x":"123"}', '$.x')), (211, '{}')) AS s(id, payload)`,
				`INSERT INTO json_sel_dst (id, payload) SELECT * FROM (VALUES (212, JSON_EXTRACT('{"x":"hello"}', '$.x')), (213, '{}')) AS s(id, payload)`,
				`INSERT INTO json_sel_dst (id, payload) SELECT 214, JSON_EXTRACT('{"x":"123"}', '$.x') UNION ALL SELECT 215, '{}'`,
				`INSERT INTO json_sel_dst (id, payload) SELECT 216, JSON_EXTRACT('{"x":"hello"}', '$.x') UNION ALL SELECT 217, '{}'`,
			} {
				if _, err := db.ExecContext(ctx, ins); err != nil {
					t.Fatalf("mixed literal %s: %v", ins, err)
				}
			}
			for _, check := range []struct {
				id   int64
				want string
			}{
				{210, `"123"`},
				{211, `{}`},
				{212, `"hello"`},
				{213, `{}`},
				{214, `"123"`},
				{215, `{}`},
				{216, `"hello"`},
				{217, `{}`},
			} {
				if got, ok := readDstPayload(check.id); !ok || got != check.want {
					t.Fatalf("json_sel_dst(%d).payload = (%q, ok=%v), want %s", check.id, got, ok, check.want)
				}
			}

			// #56 (Codex P2 PRRT_kwDOWSOVKs7J41Lg): Preserve decoded JSON provenance through scalar subqueries.
			for _, ins := range []string{
				`INSERT INTO json_sel_dst (id, payload) SELECT 220, (SELECT JSON_EXTRACT('{"x":"123"}', '$.x'))`,
				`INSERT INTO json_sel_dst (id, payload) SELECT 221, (SELECT JSON_EXTRACT('{"x":"hello"}', '$.x'))`,
				`INSERT INTO json_sel_dst (id, payload) SELECT 222, COALESCE((SELECT JSON_EXTRACT('{"x":"123"}', '$.x')), CAST('{}' AS JSONB))`,
				`INSERT INTO json_sel_dst (id, payload) SELECT 223, (SELECT payload FROM json_sel_src WHERE id = 2)`,
				`INSERT INTO json_sel_dst (id, payload) SELECT 224, (SELECT payload FROM json_sel_src WHERE id = 1)`,
				`INSERT INTO json_sel_dst (id, payload) SELECT 225, (SELECT CAST('{"a":1}' AS JSONB))`,
			} {
				if _, err := db.ExecContext(ctx, ins); err != nil {
					t.Fatalf("scalar subquery %s: %v", ins, err)
				}
			}
			for _, check := range []struct {
				id   int64
				want string
			}{
				{220, `"123"`},
				{221, `"hello"`},
				{222, `"123"`},
				{223, `"123"`},
				{224, `"hello"`},
				{225, `{"a":1}`},
			} {
				if got, ok := readDstPayload(check.id); !ok || got != check.want {
					t.Fatalf("json_sel_dst(%d).payload from scalar subquery = (%q, ok=%v), want %s", check.id, got, ok, check.want)
				}
			}

			// #57 (Codex P2 PRRT_kwDOWSOVKs7J5F14): Preserve decoded JSON provenance through MIN/MAX aggregates and value-preserving window functions.
			for _, ins := range []string{
				`INSERT INTO json_sel_dst (id, payload) SELECT 230, MIN(payload) FROM json_sel_src_v WHERE id = 2`,
				`INSERT INTO json_sel_dst (id, payload) SELECT 231, MAX(payload) FROM json_sel_src_v WHERE id = 1`,
				`INSERT INTO json_sel_dst (id, payload) SELECT 232, MIN(payload) FROM json_sel_src_v WHERE id IN (1, 2)`,
				`INSERT INTO json_sel_dst (id, payload) SELECT 233, MAX(payload) FROM json_sel_src_v WHERE id IN (1, 2)`,
				`INSERT INTO json_sel_dst (id, payload) SELECT id + 245, FIRST_VALUE(payload) OVER (ORDER BY id) FROM json_sel_src_v WHERE id = 2`,
				`INSERT INTO json_sel_dst (id, payload) SELECT id + 240, LAG(payload) OVER (ORDER BY id) FROM json_sel_src_v WHERE id IN (1, 2)`,
			} {
				if _, err := db.ExecContext(ctx, ins); err != nil {
					t.Fatalf("agg/window JSON %s: %v", ins, err)
				}
			}
			for _, check := range []struct {
				id   int64
				want string
			}{
				{230, `"123"`},
				{231, `"hello"`},
				{232, `"123"`},
				{233, `"hello"`},
				{247, `"123"`},
				{242, `"hello"`},
			} {
				if got, ok := readDstPayload(check.id); !ok || got != check.want {
					t.Fatalf("json_sel_dst(%d).payload from agg/window = (%q, ok=%v), want %s", check.id, got, ok, check.want)
				}
			}
			if got, ok := readDstPayload(241); ok {
				t.Fatalf("json_sel_dst(241).payload from LAG = %q, want NULL", got)
			}

			// #58 (Codex P2 PRRT_kwDOWSOVKs7J5S9i): Normalize mixed JSON arguments in MIN/MAX, GROUP BY keys, and window functions.
			for _, ins := range []string{
				`INSERT INTO json_sel_dst (id, payload) SELECT 250, MIN(COALESCE(payload, CAST('{}' AS JSONB))) FROM json_sel_src_v WHERE id = 2`,
				`INSERT INTO json_sel_dst (id, payload) SELECT 251, MAX(COALESCE(payload, CAST('{}' AS JSONB))) FROM json_sel_src_v WHERE id = 1`,
				`INSERT INTO json_sel_dst (id, payload) SELECT 252, MIN(COALESCE(payload, CAST('{}' AS JSONB))) FROM json_sel_src_v WHERE id = 3`,
				`INSERT INTO json_sel_dst (id, payload) SELECT id + 255, FIRST_VALUE(COALESCE(payload, CAST('{}' AS JSONB))) OVER (ORDER BY id) FROM json_sel_src_v WHERE id = 2`,
				`INSERT INTO json_sel_dst (id, payload) SELECT id + 253, FIRST_VALUE(COALESCE(payload, CAST('{}' AS JSONB))) OVER (ORDER BY id) FROM json_sel_src_v WHERE id = 3`,
				`INSERT INTO json_sel_dst (id, payload) SELECT MIN(id) + 260, COALESCE(payload, CAST('{}' AS JSONB)) FROM json_sel_src_v WHERE id IN (1, 2, 3) GROUP BY COALESCE(payload, CAST('{}' AS JSONB))`,
			} {
				if _, err := db.ExecContext(ctx, ins); err != nil {
					t.Fatalf("mixed agg/window/groupby JSON %s: %v", ins, err)
				}
			}
			for _, check := range []struct {
				id   int64
				want string
			}{
				{250, `"123"`},
				{251, `"hello"`},
				{252, `{}`},
				{256, `{}`},
				{257, `"123"`},
				{261, `"hello"`},
				{262, `"123"`},
				{263, `{}`},
			} {
				if got, ok := readDstPayload(check.id); !ok || got != check.want {
					t.Fatalf("json_sel_dst(%d).payload from mixed agg/window/groupby = (%q, ok=%v), want %s", check.id, got, ok, check.want)
				}
			}

			// #59 (Codex P2 PRRT_kwDOWSOVKs7J5gre): Normalize representation differences between LAG/LEAD value and default arguments.
			for _, ins := range []string{
				`INSERT INTO json_sel_dst (id, payload) SELECT id + 270, LAG(payload, 1, CAST('{}' AS JSONB)) OVER (ORDER BY id) FROM json_sel_src_v WHERE id IN (1, 2)`,
				`INSERT INTO json_sel_dst (id, payload) SELECT id + 280, LEAD(payload, 1, CAST('{}' AS JSONB)) OVER (ORDER BY id) FROM json_sel_src_v WHERE id IN (1, 2)`,
				`INSERT INTO json_sel_dst (id, payload) SELECT id + 290, LAG(CAST('{}' AS JSONB), 1, payload) OVER (ORDER BY id) FROM json_sel_src_v WHERE id IN (1, 2)`,
				`INSERT INTO json_sel_dst (id, payload) SELECT id + 300, LAG(payload, 1, '{}') OVER (ORDER BY id) FROM json_sel_src_v WHERE id IN (1, 2)`,
			} {
				if _, err := db.ExecContext(ctx, ins); err != nil {
					t.Fatalf("LAG/LEAD mixed default %s: %v", ins, err)
				}
			}
			for _, check := range []struct {
				id   int64
				want string
			}{
				{271, `{}`},
				{272, `"hello"`},
				{281, `"123"`},
				{282, `{}`},
				{291, `"hello"`},
				{292, `{}`},
				{301, `{}`},
				{302, `"hello"`},
			} {
				if got, ok := readDstPayload(check.id); !ok || got != check.want {
					t.Fatalf("json_sel_dst(%d).payload from LAG/LEAD mixed default = (%q, ok=%v), want %s", check.id, got, ok, check.want)
				}
			}
		})
	}
}
