package sql_test

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	tdbsql "treedb.dev/sql"
)

func openDocAlterTestDB(t *testing.T, legacy bool) (*collections.CollectionManager, *stdsql.DB, func()) {
	t.Helper()
	mgr, db, _, cleanup := openDocAlterTestDBWithBackend(t, legacy)
	return mgr, db, cleanup
}

func openDocAlterTestDBWithBackend(t *testing.T, legacy bool) (*collections.CollectionManager, *stdsql.DB, *backenddb.DB, func()) {
	t.Helper()
	dir := t.TempDir()
	if legacy {
		d, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			Durability: backenddb.DurabilityDurable,
		})
		if err != nil {
			t.Fatalf("backenddb.Open: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)
		return mgr, db, d, func() {
			_ = db.Close()
			_ = mgr.Close()
			_ = d.Close()
		}
	}
	d, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALRelaxed, dir))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	backend, err := d.NativeSemanticBackend()
	if err != nil {
		_ = d.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	db := tdbsql.OpenDB(mgr)
	return mgr, db, backend, func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = d.Close()
	}
}

func TestDocAlter_StaleSnapshotRejected_ConcurrentInsert(t *testing.T) {
	backends := []struct {
		name   string
		legacy bool
		with   string
	}{
		{name: "native_json", legacy: false, with: ` WITH (document_format = 'json')`},
		{name: "native_template_v1", legacy: false, with: ` WITH (document_format = 'template_v1')`},
		{name: "legacy_json", legacy: true, with: ` WITH (document_format = 'json')`},
	}

	for _, bk := range backends {
		t.Run(bk.name, func(t *testing.T) {
			t.Run("nullable_add_column_rejects_stale_and_preserves_row", func(t *testing.T) {
				_, db, cleanup := openDocAlterTestDB(t, bk.legacy)
				defer cleanup()
				ctx := context.Background()

				if _, err := db.ExecContext(ctx, `CREATE TABLE docs_stale_null (id INT, name TEXT) ENGINE = document`+bk.with); err != nil {
					t.Fatalf("CREATE TABLE: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO docs_stale_null (id, name) VALUES (1, 'seed')`); err != nil {
					t.Fatalf("seed INSERT: %v", err)
				}

				conn1, err := db.Conn(ctx)
				if err != nil {
					t.Fatalf("conn1: %v", err)
				}
				defer func() { _ = conn1.Close() }()
				conn2, err := db.Conn(ctx)
				if err != nil {
					t.Fatalf("conn2: %v", err)
				}
				defer func() { _ = conn2.Close() }()

				tx1, err := conn1.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("tx1 Begin: %v", err)
				}
				var beforeCount int
				if err := tx1.QueryRowContext(ctx, `SELECT COUNT(*) FROM docs_stale_null`).Scan(&beforeCount); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("tx1 pin SELECT: %v", err)
				}
				if beforeCount != 1 {
					_ = tx1.Rollback()
					t.Fatalf("beforeCount = %d, want 1", beforeCount)
				}

				// Concurrent committed INSERT on conn2 after tx1 pinned its snapshot.
				if _, err := conn2.ExecContext(ctx, `INSERT INTO docs_stale_null (id, name) VALUES (2, 'concurrent')`); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("conn2 INSERT: %v", err)
				}

				if _, err := tx1.ExecContext(ctx, `ALTER TABLE docs_stale_null ADD COLUMN extra TEXT`); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("tx1 ALTER TABLE: %v", err)
				}
				if err := tx1.Commit(); err == nil {
					t.Fatalf("expected stale transactional nullable ALTER TABLE commit to fail with conflict, got nil")
				} else if !errors.Is(err, collections.ErrTxnConflict) && !strings.Contains(strings.ToLower(err.Error()), "conflict") {
					t.Fatalf("expected conflict error on stale ALTER commit, got: %v", err)
				}

				// Verify both rows (including concurrent insert) remain intact.
				rows, err := db.QueryContext(ctx, `SELECT id, name FROM docs_stale_null ORDER BY id`)
				if err != nil {
					t.Fatalf("post-conflict SELECT: %v", err)
				}
				defer func() { _ = rows.Close() }()
				var got []string
				for rows.Next() {
					var id int
					var name string
					if err := rows.Scan(&id, &name); err != nil {
						t.Fatalf("scan: %v", err)
					}
					got = append(got, fmt.Sprintf("%d:%s", id, name))
				}
				if err := rows.Err(); err != nil {
					t.Fatalf("rows.Err: %v", err)
				}
				want := "1:seed,2:concurrent"
				if strings.Join(got, ",") != want {
					t.Fatalf("rows after rejected stale ALTER = %q, want %q", strings.Join(got, ","), want)
				}
			})

			t.Run("not_null_add_column_rejects_stale_and_preserves_row", func(t *testing.T) {
				mgr, db, cleanup := openDocAlterTestDB(t, bk.legacy)
				defer cleanup()
				ctx := context.Background()

				// Create an initially empty ENGINE = document table with DocumentConstraints
				// so ALTER TABLE ADD COLUMN req INT NOT NULL is valid when empty.
				if _, err := db.ExecContext(ctx, `CREATE TABLE docs_stale_nn (id INT NOT NULL) ENGINE = document`+bk.with); err != nil {
					t.Fatalf("CREATE TABLE: %v", err)
				}

				conn1, err := db.Conn(ctx)
				if err != nil {
					t.Fatalf("conn1: %v", err)
				}
				defer func() { _ = conn1.Close() }()

				tx1, err := conn1.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("tx1 Begin: %v", err)
				}
				var beforeCount int
				if err := tx1.QueryRowContext(ctx, `SELECT COUNT(*) FROM docs_stale_nn`).Scan(&beforeCount); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("tx1 pin SELECT: %v", err)
				}
				if beforeCount != 0 {
					_ = tx1.Rollback()
					t.Fatalf("beforeCount = %d, want 0", beforeCount)
				}

				// Concurrent committed insert makes the collection non-empty after tx1 pinned empty snapshot.
				col, err := mgr.OpenCollection("docs_stale_nn")
				if err != nil {
					_ = tx1.Rollback()
					t.Fatalf("OpenCollection: %v", err)
				}
				rawDoc := []byte(`{"id":1,"name":"concurrent_row"}`)
				if strings.Contains(bk.with, "template_v1") {
					var enc collections.TemplateV1Encoder
					rawDoc, err = enc.EncodeDocumentJSON(rawDoc)
					if err != nil {
						_ = tx1.Rollback()
						t.Fatalf("EncodeDocumentJSON: %v", err)
					}
				}
				if _, err := col.Insert([]byte("doc1"), rawDoc); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("concurrent col.Insert: %v", err)
				}

				if _, err := tx1.ExecContext(ctx, `ALTER TABLE docs_stale_nn ADD COLUMN req INT NOT NULL`); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("tx1 ALTER TABLE NOT NULL: %v", err)
				}
				if err := tx1.Commit(); err == nil {
					t.Fatalf("expected stale transactional NOT NULL ALTER TABLE commit to fail with conflict, got nil")
				} else if !errors.Is(err, collections.ErrTxnConflict) && !strings.Contains(strings.ToLower(err.Error()), "conflict") {
					t.Fatalf("expected conflict error on stale NOT NULL ALTER commit, got: %v", err)
				}

				// Concurrent row must still be present and readable.
				var id int
				var name string
				if err := db.QueryRowContext(ctx, `SELECT id, name FROM docs_stale_nn WHERE id = 1`).Scan(&id, &name); err != nil {
					t.Fatalf("post-conflict SELECT concurrent row: %v", err)
				}
				if id != 1 || name != "concurrent_row" {
					t.Fatalf("got (%d, %q), want (1, %q)", id, name, "concurrent_row")
				}
			})

			t.Run("non_concurrent_tx_insert_and_alter_succeeds", func(t *testing.T) {
				_, db, cleanup := openDocAlterTestDB(t, bk.legacy)
				defer cleanup()
				ctx := context.Background()

				if _, err := db.ExecContext(ctx, `CREATE TABLE docs_ok_alter (id INT, name TEXT) ENGINE = document`+bk.with); err != nil {
					t.Fatalf("CREATE TABLE: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO docs_ok_alter (id, name) VALUES (1, 'seed')`); err != nil {
					t.Fatalf("seed INSERT: %v", err)
				}

				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `INSERT INTO docs_ok_alter (id, name) VALUES (2, 'in_tx')`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("in-tx INSERT: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `ALTER TABLE docs_ok_alter ADD COLUMN extra TEXT`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("in-tx ALTER: %v", err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatalf("Commit: %v", err)
				}

				var cnt int
				if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM docs_ok_alter`).Scan(&cnt); err != nil {
					t.Fatalf("SELECT COUNT: %v", err)
				}
				if cnt != 2 {
					t.Fatalf("COUNT(*) = %d, want 2", cnt)
				}
			})
		})
	}
}

func TestDocAlter_DomainDefaultBackfillInTx(t *testing.T) {
	formats := []struct {
		name   string
		with   string
		isBSON bool
	}{
		{name: "json", with: ` WITH (document_format = 'json')`},
		{name: "template_v1", with: ` WITH (document_format = 'template_v1')`},
		{name: "bson", with: ` WITH (document_format = 'bson')`, isBSON: true},
	}

	for _, tc := range formats {
		t.Run(tc.name, func(t *testing.T) {
			mgr, db, cleanup := openDocAlterTestDB(t, false)
			defer cleanup()
			ctx := context.Background()

			if _, err := db.ExecContext(ctx, `CREATE DOMAIN d_nn_def AS INT DEFAULT 7 NOT NULL`); err != nil {
				t.Fatalf("CREATE DOMAIN d_nn_def: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE DOMAIN d_nullable_def AS INT DEFAULT 11`); err != nil {
				t.Fatalf("CREATE DOMAIN d_nullable_def: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE DOMAIN d_no_def AS INT`); err != nil {
				t.Fatalf("CREATE DOMAIN d_no_def: %v", err)
			}

			tbl := "doc_dom_" + tc.name
			if _, err := db.ExecContext(ctx, `CREATE TABLE `+tbl+` (id INT, name TEXT) ENGINE = document`+tc.with); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO `+tbl+` (id, name) VALUES (1, 'alpha')`); err != nil {
				t.Fatalf("INSERT row 1: %v", err)
			}

			// For BSON, also insert a document with rich BSON-specific types to verify
			// unrelated BSON field types are preserved verbatim across transactional backfill.
			var (
				wantOID    = bson.NewObjectID()
				wantTime   = bson.NewDateTimeFromTime(time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC))
				wantBin    = bson.Binary{Subtype: 0x80, Data: []byte{0xDE, 0xAD, 0xBE, 0xEF}}
				wantI32    = int32(42)
				bsonID     = []byte("bson_rich_row")
				tv1ID      = []byte("tv1_rich_row")
				wantTV1Bin = []byte{0xde, 0xad, 0xbe, 0xef}
				isTV1      = strings.Contains(tc.with, "template_v1")
			)
			if tc.isBSON {
				col, err := mgr.OpenCollection(tbl)
				if err != nil {
					t.Fatalf("OpenCollection BSON: %v", err)
				}
				richDoc, err := bson.Marshal(bson.D{
					{Key: "id", Value: int64(2)},
					{Key: "name", Value: "rich"},
					{Key: "i32_field", Value: wantI32},
					{Key: "dt_field", Value: wantTime},
					{Key: "bin_field", Value: wantBin},
					{Key: "oid_field", Value: wantOID},
				})
				if err != nil {
					t.Fatalf("bson.Marshal richDoc: %v", err)
				}
				if _, err := col.Insert(bsonID, richDoc); err != nil {
					t.Fatalf("col.Insert richDoc: %v", err)
				}
			}
			if isTV1 {
				col, err := mgr.OpenCollection(tbl)
				if err != nil {
					t.Fatalf("OpenCollection template_v1: %v", err)
				}
				richTV1, err := collections.EncodeTemplateV1Document(
					[]string{"id", "name", "raw_bin"},
					[]any{int64(2), "rich_tv1", wantTV1Bin},
				)
				if err != nil {
					t.Fatalf("EncodeTemplateV1Document richTV1: %v", err)
				}
				if _, err := col.Insert(tv1ID, richTV1); err != nil {
					t.Fatalf("col.Insert richTV1: %v", err)
				}
			}

			// 1. Rollback check: in-tx SELECT sees domain default, ROLLBACK leaves original rows untouched.
			txRB, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx rb: %v", err)
			}
			if _, err := txRB.ExecContext(ctx, `ALTER TABLE `+tbl+` ADD COLUMN c1 d_nn_def`); err != nil {
				_ = txRB.Rollback()
				t.Fatalf("txRB ALTER ADD c1 d_nn_def: %v", err)
			}
			var rbC1 stdsql.NullInt64
			if err := txRB.QueryRowContext(ctx, `SELECT c1 FROM `+tbl+` WHERE id = 1`).Scan(&rbC1); err != nil {
				_ = txRB.Rollback()
				t.Fatalf("txRB in-tx SELECT: %v", err)
			}
			if !rbC1.Valid || rbC1.Int64 != 7 {
				_ = txRB.Rollback()
				t.Fatalf("txRB in-tx SELECT got c1=%+v, want 7", rbC1)
			}
			if err := txRB.Rollback(); err != nil {
				t.Fatalf("txRB Rollback: %v", err)
			}

			// After ROLLBACK, original rows must not have c1.
			var postRBC1 stdsql.NullInt64
			if err := db.QueryRowContext(ctx, `SELECT c1 FROM `+tbl+` WHERE id = 1`).Scan(&postRBC1); err != nil {
				t.Fatalf("post-rollback SELECT c1: %v", err)
			}
			if postRBC1.Valid {
				t.Fatalf("expected c1 to be absent/NULL after ROLLBACK, got %+v", postRBC1)
			}

			// 2. Commit check: include both pre-existing row and an in-tx RYOW row before ALTER.
			txCommit, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx commit: %v", err)
			}
			if _, err := txCommit.ExecContext(ctx, `INSERT INTO `+tbl+` (id, name) VALUES (3, 'in_tx_row')`); err != nil {
				_ = txCommit.Rollback()
				t.Fatalf("txCommit INSERT row 3: %v", err)
			}
			if _, err := txCommit.ExecContext(ctx, `ALTER TABLE `+tbl+` ADD COLUMN c1 d_nn_def`); err != nil {
				_ = txCommit.Rollback()
				t.Fatalf("txCommit ALTER ADD c1: %v", err)
			}

			checkRows := func(q interface {
				QueryContext(context.Context, string, ...any) (*stdsql.Rows, error)
			}, phase string) {
				rows, err := q.QueryContext(ctx, `SELECT id, c1 FROM `+tbl+` ORDER BY id`)
				if err != nil {
					t.Fatalf("%s SELECT: %v", phase, err)
				}
				defer func() { _ = rows.Close() }()
				count := 0
				for rows.Next() {
					var id int
					var c1 stdsql.NullInt64
					if err := rows.Scan(&id, &c1); err != nil {
						t.Fatalf("%s scan: %v", phase, err)
					}
					if !c1.Valid || c1.Int64 != 7 {
						t.Fatalf("%s row id=%d got c1=%+v, want 7", phase, id, c1)
					}
					count++
				}
				if err := rows.Err(); err != nil {
					t.Fatalf("%s rows.Err: %v", phase, err)
				}
				wantCount := 2
				if tc.isBSON || isTV1 {
					wantCount = 3
				}
				if count != wantCount {
					t.Fatalf("%s row count = %d, want %d", phase, count, wantCount)
				}
			}

			// Verify BEFORE commit (RYOW)
			checkRows(txCommit, "in-tx before commit")

			if err := txCommit.Commit(); err != nil {
				t.Fatalf("txCommit Commit: %v", err)
			}

			// Verify AFTER commit
			checkRows(db, "post-commit")

			// For template-v1, verify the unrelated native templateV1KindBytes field
			// remained native []byte (not corrupted into a base64 JSON string).
			if isTV1 {
				var rawBin any
				if err := db.QueryRowContext(ctx, `SELECT raw_bin FROM `+tbl+` WHERE id = 2`).Scan(&rawBin); err != nil {
					t.Fatalf("post-commit SELECT raw_bin: %v", err)
				}
				gotBytes, ok := rawBin.([]byte)
				if !ok {
					t.Fatalf("template-v1 raw_bin corrupted from []byte to %T (%v)", rawBin, rawBin)
				}
				if !bytes.Equal(gotBytes, wantTV1Bin) {
					t.Fatalf("template-v1 raw_bin = %x, want %x", gotBytes, wantTV1Bin)
				}
			}

			// 3. Column-level NOT NULL + domain default ordering check on a populated
			// DocumentConstraints ENGINE = document table (and negative check without default).
			tblDC := "doc_dom_dc_" + tc.name
			if _, err := db.ExecContext(ctx, `CREATE TABLE `+tblDC+` (id INT NOT NULL) ENGINE = document`+tc.with); err != nil {
				t.Fatalf("CREATE TABLE %s: %v", tblDC, err)
			}
			dcCol, err := mgr.OpenCollection(tblDC)
			if err != nil {
				t.Fatalf("OpenCollection %s: %v", tblDC, err)
			}
			var seedPayload []byte
			if tc.isBSON {
				seedPayload, err = bson.Marshal(bson.D{{Key: "id", Value: int64(1)}})
			} else if strings.Contains(tc.with, "template_v1") {
				var enc collections.TemplateV1Encoder
				seedPayload, err = enc.EncodeDocumentJSON([]byte(`{"id":1}`))
			} else {
				seedPayload = []byte(`{"id":1}`)
			}
			if err != nil {
				t.Fatalf("encode seedPayload: %v", err)
			}
			if _, err := dcCol.Insert([]byte("r1"), seedPayload); err != nil {
				t.Fatalf("seed dcCol.Insert: %v", err)
			}

			// Negative check: NOT NULL column with domain that has NO default must fail on non-empty table.
			txNeg, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx neg: %v", err)
			}
			if _, err := txNeg.ExecContext(ctx, `ALTER TABLE `+tblDC+` ADD COLUMN bad d_no_def NOT NULL`); err == nil {
				_ = txNeg.Rollback()
				t.Fatalf("expected NOT NULL domain without default to fail on non-empty table")
			}
			_ = txNeg.Rollback()

			// Positive check: NOT NULL column with domain default MUST succeed and backfill!
			txDC, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx dc: %v", err)
			}
			if _, err := txDC.ExecContext(ctx, `ALTER TABLE `+tblDC+` ADD COLUMN c2 d_nullable_def NOT NULL`); err != nil {
				_ = txDC.Rollback()
				t.Fatalf("txDC ALTER ADD c2 d_nullable_def NOT NULL: %v", err)
			}
			var dcVal stdsql.NullInt64
			if err := txDC.QueryRowContext(ctx, `SELECT c2 FROM `+tblDC+` WHERE id = 1`).Scan(&dcVal); err != nil {
				_ = txDC.Rollback()
				t.Fatalf("txDC in-tx SELECT c2: %v", err)
			}
			if !dcVal.Valid || dcVal.Int64 != 11 {
				_ = txDC.Rollback()
				t.Fatalf("txDC in-tx SELECT c2 = %+v, want 11", dcVal)
			}
			if err := txDC.Commit(); err != nil {
				t.Fatalf("txDC Commit: %v", err)
			}
			dcVal = stdsql.NullInt64{}
			if err := db.QueryRowContext(ctx, `SELECT c2 FROM `+tblDC+` WHERE id = 1`).Scan(&dcVal); err != nil {
				t.Fatalf("post-commit SELECT c2: %v", err)
			}
			if !dcVal.Valid || dcVal.Int64 != 11 {
				t.Fatalf("post-commit SELECT c2 = %+v, want 11", dcVal)
			}

			// For BSON, inspect raw stored document to verify unrelated BSON types preserved verbatim.
			if tc.isBSON {
				col, err := mgr.OpenCollection(tbl)
				if err != nil {
					t.Fatalf("reopen BSON collection: %v", err)
				}
				rawBytes, err := col.Get(bsonID)
				if err != nil {
					t.Fatalf("col.Get bsonID: %v", err)
				}
				raw := bson.Raw(rawBytes)
				if err := raw.Validate(); err != nil {
					t.Fatalf("raw BSON invalid: %v", err)
				}
				if rv := raw.Lookup("i32_field"); rv.Type != bson.TypeInt32 || rv.Int32() != wantI32 {
					t.Fatalf("i32_field = (type=%v, val=%v), want Int32(%d)", rv.Type, rv, wantI32)
				}
				if rv := raw.Lookup("dt_field"); rv.Type != bson.TypeDateTime || bson.DateTime(rv.DateTime()) != wantTime {
					t.Fatalf("dt_field = (type=%v, val=%v), want DateTime(%v)", rv.Type, rv, wantTime)
				}
				if rv := raw.Lookup("bin_field"); rv.Type != bson.TypeBinary {
					t.Fatalf("bin_field type = %v, want Binary", rv.Type)
				} else {
					sub, data := rv.Binary()
					if sub != wantBin.Subtype || !bytes.Equal(data, wantBin.Data) {
						t.Fatalf("bin_field = (sub=%#x, data=%x), want (%#x, %x)", sub, data, wantBin.Subtype, wantBin.Data)
					}
				}
				if rv := raw.Lookup("oid_field"); rv.Type != bson.TypeObjectID || rv.ObjectID() != wantOID {
					t.Fatalf("oid_field = (type=%v, val=%v), want ObjectID(%v)", rv.Type, rv, wantOID)
				}
			}
		})
	}
}

func TestShowCreate_DocumentConstraints_PreservesDeclaredTypes(t *testing.T) {
	mgr, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()
	ctx := context.Background()

	createDDL := `CREATE TABLE doc_types_orig (
		id BIGSERIAL PRIMARY KEY,
		sm SMALLSERIAL,
		s SERIAL,
		i2 SMALLINT NOT NULL,
		i4 INTEGER,
		i8 BIGINT,
		f4 REAL,
		f8 DOUBLE PRECISION,
		flag BOOLEAN,
		v VARCHAR(32),
		ch CHAR(4),
		j JSON,
		jb JSONB,
		dt DATE,
		ts TIMESTAMP(3),
		tstz TIMESTAMPTZ
	) ENGINE = document`
	if _, err := db.ExecContext(ctx, createDDL); err != nil {
		t.Fatalf("CREATE TABLE doc_types_orig: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE doc_types_orig ADD COLUMN added_int INTEGER`); err != nil {
		t.Fatalf("ALTER TABLE ADD COLUMN added_int: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE doc_types_orig ADD COLUMN added_vc VARCHAR(16)`); err != nil {
		t.Fatalf("ALTER TABLE ADD COLUMN added_vc: %v", err)
	}

	var showName, showDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE doc_types_orig`).Scan(&showName, &showDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE doc_types_orig: %v", err)
	}

	wantSnippets := []string{
		"id BIGSERIAL PRIMARY KEY",
		"sm SMALLSERIAL",
		"s SERIAL",
		"i2 SMALLINT NOT NULL",
		"i4 INTEGER",
		"i8 BIGINT",
		"f4 REAL",
		"flag BOOLEAN",
		"v VARCHAR(32)",
		"ch CHAR(4)",
		"j JSON",
		"jb JSONB",
		"dt DATE",
		"ts TIMESTAMP(3)",
		"tstz TIMESTAMPTZ",
		"added_int INTEGER",
		"added_vc VARCHAR(16)",
	}
	for _, want := range wantSnippets {
		if !strings.Contains(showDDL, want) {
			t.Fatalf("SHOW CREATE TABLE doc_types_orig missing %q in:\n%s", want, showDDL)
		}
	}

	// Replay SHOW CREATE output under a new table name and verify declared types persist identically.
	replayDDL := strings.Replace(showDDL, "doc_types_orig", "doc_types_replay", 1)
	if _, err := db.ExecContext(ctx, replayDDL); err != nil {
		t.Fatalf("replay SHOW CREATE DDL %q: %v", replayDDL, err)
	}

	origCol, err := mgr.OpenCollection("doc_types_orig")
	if err != nil {
		t.Fatalf("OpenCollection orig: %v", err)
	}
	replayCol, err := mgr.OpenCollection("doc_types_replay")
	if err != nil {
		t.Fatalf("OpenCollection replay: %v", err)
	}
	origDC := origCol.Meta().Options.DocumentConstraints
	replayDC := replayCol.Meta().Options.DocumentConstraints
	if origDC == nil || replayDC == nil || len(origDC.Columns) != len(replayDC.Columns) {
		t.Fatalf("DocumentConstraints mismatch: orig=%+v replay=%+v", origDC, replayDC)
	}
	for i := range origDC.Columns {
		oc := origDC.Columns[i]
		rc := replayDC.Columns[i]
		if oc.Name != rc.Name || oc.Type != rc.Type || oc.DeclaredType != rc.DeclaredType || oc.NotNull != rc.NotNull || oc.PrimaryKey != rc.PrimaryKey || oc.AutoIncrement != rc.AutoIncrement {
			t.Fatalf("column %d mismatch after replay:\norig:   %+v\nreplay: %+v", i, oc, rc)
		}
	}

	var replayName, replayShowDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE doc_types_replay`).Scan(&replayName, &replayShowDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE doc_types_replay: %v", err)
	}
	if strings.Replace(replayShowDDL, "doc_types_replay", "doc_types_orig", 1) != showDDL {
		t.Fatalf("SHOW CREATE TABLE not idempotent across replay:\norig:   %s\nreplay: %s", showDDL, replayShowDDL)
	}
}

func TestDocAlter_TemplateV1_UnchangedDefaultPreservesDocument(t *testing.T) {
	mgr, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE DOMAIN d_tv1_def7 AS INT DEFAULT 7 NOT NULL`); err != nil {
		t.Fatalf("CREATE DOMAIN: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE tv1_unchanged (id INT, name TEXT) ENGINE = document WITH (document_format = 'template_v1')`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	col, err := mgr.OpenCollection("tv1_unchanged")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	wantBin := []byte{0xca, 0xfe, 0xba, 0xbe}
	// Pre-existing TD1D document whose undeclared field c1 already equals the new
	// column's default (7), so PatchTemplateV1DocumentInto returns changed == false.
	preSameDoc, err := collections.EncodeTemplateV1Document(
		[]string{"id", "name", "c1", "raw_bin"},
		[]any{int64(1), "already_default", int64(7), wantBin},
	)
	if err != nil {
		t.Fatalf("EncodeTemplateV1Document: %v", err)
	}
	if _, err := col.Insert([]byte("doc_same"), preSameDoc); err != nil {
		t.Fatalf("col.Insert preSameDoc: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO tv1_unchanged (id, name) VALUES (2, 'needs_backfill')`); err != nil {
		t.Fatalf("INSERT row 2: %v", err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE tv1_unchanged ADD COLUMN c1 d_tv1_def7`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ALTER TABLE ADD COLUMN c1: %v", err)
	}

	verify := func(q interface {
		QueryContext(context.Context, string, ...any) (*stdsql.Rows, error)
		QueryRowContext(context.Context, string, ...any) *stdsql.Row
	}, phase string) {
		rows, err := q.QueryContext(ctx, `SELECT id, name, c1 FROM tv1_unchanged ORDER BY id`)
		if err != nil {
			t.Fatalf("%s SELECT: %v", phase, err)
		}
		defer func() { _ = rows.Close() }()
		var got []string
		for rows.Next() {
			var id int
			var name string
			var c1 int64
			if err := rows.Scan(&id, &name, &c1); err != nil {
				t.Fatalf("%s scan: %v", phase, err)
			}
			got = append(got, fmt.Sprintf("%d:%s:%d", id, name, c1))
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("%s rows.Err: %v", phase, err)
		}
		want := "1:already_default:7,2:needs_backfill:7"
		if strings.Join(got, ",") != want {
			t.Fatalf("%s rows = %q, want %q", phase, strings.Join(got, ","), want)
		}
		var rawBin any
		if err := q.QueryRowContext(ctx, `SELECT raw_bin FROM tv1_unchanged WHERE id = 1`).Scan(&rawBin); err != nil {
			t.Fatalf("%s SELECT raw_bin: %v", phase, err)
		}
		gotBytes, ok := rawBin.([]byte)
		if !ok || !bytes.Equal(gotBytes, wantBin) {
			t.Fatalf("%s raw_bin = (%T %v), want []byte(%x)", phase, rawBin, rawBin, wantBin)
		}
	}

	verify(tx, "in-tx")
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	verify(db, "post-commit")
}

func hasCollectionIndex(meta collections.CollectionMeta, name string) bool {
	for _, idx := range meta.Indexes {
		if idx.Name == name {
			return true
		}
	}
	return false
}

func TestDocAlter_StaleSnapshotRejected_ConcurrentDirectCreateIndex_Legacy(t *testing.T) {
	mgr, db, cleanup := openDocAlterTestDB(t, true)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE docs_legacy_idx (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO docs_legacy_idx (id, name) VALUES (1, 'seed')`); err != nil {
		t.Fatalf("seed INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	var cnt int
	if err := tx1.QueryRowContext(ctx, `SELECT COUNT(*) FROM docs_legacy_idx`).Scan(&cnt); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("pin SELECT: %v", err)
	}
	if cnt != 1 {
		_ = tx1.Rollback()
		t.Fatalf("cnt = %d, want 1", cnt)
	}

	// Direct CreateIndex updates legacy catalog metadata and secondary roots
	// without modifying the primary root.
	col, err := mgr.OpenCollection("docs_legacy_idx")
	if err != nil {
		_ = tx1.Rollback()
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.CreateIndex(collections.IndexDefinition{Name: "idx_direct_legacy", Field: "name"}); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("direct col.CreateIndex: %v", err)
	}

	if _, err := tx1.ExecContext(ctx, `ALTER TABLE docs_legacy_idx ADD COLUMN extra TEXT`); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("tx1 ALTER TABLE: %v", err)
	}
	if err := tx1.Commit(); err == nil {
		t.Fatalf("expected transactional ALTER commit to fail with ErrTxnConflict after direct legacy CreateIndex, got nil")
	} else if !errors.Is(err, collections.ErrTxnConflict) && !strings.Contains(strings.ToLower(err.Error()), "conflict") {
		t.Fatalf("expected ErrTxnConflict, got: %v", err)
	}

	// Verify the concurrent index and row remain intact.
	liveCol, err := mgr.OpenCollection("docs_legacy_idx")
	if err != nil {
		t.Fatalf("reopen collection: %v", err)
	}
	if !hasCollectionIndex(liveCol.Meta(), "idx_direct_legacy") {
		t.Fatalf("concurrent direct index idx_direct_legacy was lost: indexes=%+v", liveCol.Meta().Indexes)
	}
	var name string
	if err := db.QueryRowContext(ctx, `SELECT name FROM docs_legacy_idx WHERE id = 1`).Scan(&name); err != nil {
		t.Fatalf("post-conflict SELECT: %v", err)
	}
	if name != "seed" {
		t.Fatalf("got name=%q, want seed", name)
	}
}

func TestDocAlter_ReadCommitted_StagedAlterRejectsConcurrentCreateIndexAfterRefresh(t *testing.T) {
	backends := []struct {
		name   string
		legacy bool
	}{
		{name: "native_json", legacy: false},
		{name: "legacy_json", legacy: true},
	}

	for _, bk := range backends {
		t.Run(bk.name, func(t *testing.T) {
			for _, withSavepoint := range []bool{false, true} {
				subName := "direct_refresh"
				if withSavepoint {
					subName = "refresh_and_savepoint_rollback"
				}
				t.Run(subName, func(t *testing.T) {
					mgr, db, cleanup := openDocAlterTestDB(t, bk.legacy)
					defer cleanup()
					ctx := context.Background()

					if _, err := db.ExecContext(ctx, `CREATE TABLE docs_rc_idx (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
						t.Fatalf("CREATE TABLE: %v", err)
					}
					if _, err := db.ExecContext(ctx, `INSERT INTO docs_rc_idx (id, name) VALUES (1, 'seed')`); err != nil {
						t.Fatalf("seed INSERT: %v", err)
					}

					tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
					if err != nil {
						t.Fatalf("BeginTx READ COMMITTED: %v", err)
					}
					if _, err := tx1.ExecContext(ctx, `ALTER TABLE docs_rc_idx ADD COLUMN extra TEXT`); err != nil {
						_ = tx1.Rollback()
						t.Fatalf("tx1 ALTER TABLE: %v", err)
					}
					if withSavepoint {
						if _, err := tx1.ExecContext(ctx, `SAVEPOINT sp1`); err != nil {
							_ = tx1.Rollback()
							t.Fatalf("SAVEPOINT sp1: %v", err)
						}
					}

					// Concurrent CreateIndex changes live schema after ALTER is staged.
					col, err := mgr.OpenCollection("docs_rc_idx")
					if err != nil {
						_ = tx1.Rollback()
						t.Fatalf("OpenCollection: %v", err)
					}
					if _, err := col.CreateIndex(collections.IndexDefinition{Name: "idx_rc_concurrent", Field: "name"}); err != nil {
						_ = tx1.Rollback()
						t.Fatalf("concurrent col.CreateIndex: %v", err)
					}

					// Subsequent in-tx SELECT refreshes READ COMMITTED view.
					var cnt int
					if err := tx1.QueryRowContext(ctx, `SELECT COUNT(*) FROM docs_rc_idx`).Scan(&cnt); err != nil {
						_ = tx1.Rollback()
						t.Fatalf("in-tx refresh SELECT: %v", err)
					}
					if cnt != 1 {
						_ = tx1.Rollback()
						t.Fatalf("cnt = %d, want 1", cnt)
					}
					if withSavepoint {
						if _, err := tx1.ExecContext(ctx, `ALTER TABLE docs_rc_idx ADD COLUMN extra2 TEXT`); err != nil {
							_ = tx1.Rollback()
							t.Fatalf("tx1 second ALTER TABLE: %v", err)
						}
						if _, err := tx1.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
							_ = tx1.Rollback()
							t.Fatalf("ROLLBACK TO SAVEPOINT sp1: %v", err)
						}
					}

					if err := tx1.Commit(); err == nil {
						t.Fatalf("expected READ COMMITTED staged ALTER commit to fail with ErrTxnConflict after concurrent CreateIndex + refresh, got nil")
					} else if !errors.Is(err, collections.ErrTxnConflict) && !strings.Contains(strings.ToLower(err.Error()), "conflict") {
						t.Fatalf("expected ErrTxnConflict, got: %v", err)
					}

					liveCol, err := mgr.OpenCollection("docs_rc_idx")
					if err != nil {
						t.Fatalf("reopen collection: %v", err)
					}
					if !hasCollectionIndex(liveCol.Meta(), "idx_rc_concurrent") {
						t.Fatalf("concurrent index idx_rc_concurrent was dropped on commit: indexes=%+v", liveCol.Meta().Indexes)
					}
				})
			}
		})
	}
}

func TestDocAlter_AtomicBackupRenameRejectsLateDirectMutation(t *testing.T) {
	backends := []struct {
		name   string
		legacy bool
	}{
		{name: "native_json", legacy: false},
		{name: "legacy_json", legacy: true},
	}

	for _, bk := range backends {
		t.Run(bk.name, func(t *testing.T) {
			t.Run("late_direct_insert_right_before_backup_rename", func(t *testing.T) {
				mgr, db, cleanup := openDocAlterTestDB(t, bk.legacy)
				defer cleanup()
				ctx := context.Background()

				if _, err := db.ExecContext(ctx, `CREATE TABLE docs_race_ins (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("CREATE TABLE: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO docs_race_ins (id, name) VALUES (1, 'seed')`); err != nil {
					t.Fatalf("seed INSERT: %v", err)
				}

				tx1, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				var cnt int
				if err := tx1.QueryRowContext(ctx, `SELECT COUNT(*) FROM docs_race_ins`).Scan(&cnt); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("pin SELECT: %v", err)
				}
				if _, err := tx1.ExecContext(ctx, `ALTER TABLE docs_race_ins ADD COLUMN extra TEXT`); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("ALTER TABLE: %v", err)
				}

				// Inject a direct col.Insert AFTER pre-flight CheckCollectionSnapshotFresh
				// passed and staging completed, immediately before backup rename.
				var hookFired atomic.Bool
				var injectErr error
				restore := tdbsql.SetStageAndSwapBeforeBackupRenameHookForTest(func(table string) {
					if table != "docs_race_ins" || !hookFired.CompareAndSwap(false, true) {
						return
					}
					col, oErr := mgr.OpenCollection(table)
					if oErr != nil {
						injectErr = oErr
						return
					}
					_, injectErr = col.Insert([]byte("late_doc_99"), []byte(`{"id":99,"name":"late_direct"}`))
				})
				defer restore()

				commitErr := tx1.Commit()
				if !hookFired.Load() {
					t.Fatalf("expected backup rename hook to fire")
				}
				if injectErr != nil {
					t.Fatalf("injected direct col.Insert failed: %v", injectErr)
				}
				if commitErr == nil {
					t.Fatalf("expected commit to fail with ErrTxnConflict after late direct insert, got nil")
				}
				if !errors.Is(commitErr, collections.ErrTxnConflict) && !strings.Contains(strings.ToLower(commitErr.Error()), "conflict") {
					t.Fatalf("expected ErrTxnConflict, got: %v", commitErr)
				}

				var gotName string
				if err := db.QueryRowContext(ctx, `SELECT name FROM docs_race_ins WHERE id = 99`).Scan(&gotName); err != nil {
					t.Fatalf("late direct insert row 99 was lost: %v", err)
				}
				if gotName != "late_direct" {
					t.Fatalf("row 99 name = %q, want late_direct", gotName)
				}
			})

			t.Run("late_direct_create_index_right_before_backup_rename", func(t *testing.T) {
				mgr, db, cleanup := openDocAlterTestDB(t, bk.legacy)
				defer cleanup()
				ctx := context.Background()

				if _, err := db.ExecContext(ctx, `CREATE TABLE docs_race_idx (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("CREATE TABLE: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO docs_race_idx (id, name) VALUES (1, 'seed')`); err != nil {
					t.Fatalf("seed INSERT: %v", err)
				}

				tx1, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				if _, err := tx1.ExecContext(ctx, `ALTER TABLE docs_race_idx ADD COLUMN extra TEXT`); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("ALTER TABLE: %v", err)
				}

				var hookFired atomic.Bool
				var injectErr error
				restore := tdbsql.SetStageAndSwapBeforeBackupRenameHookForTest(func(table string) {
					if table != "docs_race_idx" || !hookFired.CompareAndSwap(false, true) {
						return
					}
					col, oErr := mgr.OpenCollection(table)
					if oErr != nil {
						injectErr = oErr
						return
					}
					_, injectErr = col.CreateIndex(collections.IndexDefinition{Name: "idx_late_direct", Field: "name"})
				})
				defer restore()

				commitErr := tx1.Commit()
				if !hookFired.Load() {
					t.Fatalf("expected backup rename hook to fire")
				}
				if injectErr != nil {
					t.Fatalf("injected direct col.CreateIndex failed: %v", injectErr)
				}
				if commitErr == nil {
					t.Fatalf("expected commit to fail with ErrTxnConflict after late direct CreateIndex, got nil")
				}
				if !errors.Is(commitErr, collections.ErrTxnConflict) && !strings.Contains(strings.ToLower(commitErr.Error()), "conflict") {
					t.Fatalf("expected ErrTxnConflict, got: %v", commitErr)
				}

				liveCol, err := mgr.OpenCollection("docs_race_idx")
				if err != nil {
					t.Fatalf("reopen collection: %v", err)
				}
				if !hasCollectionIndex(liveCol.Meta(), "idx_late_direct") {
					t.Fatalf("late direct index idx_late_direct was lost: indexes=%+v", liveCol.Meta().Indexes)
				}
			})

			t.Run("concurrent_direct_inserter_vs_tx_alter_zero_lost_writes", func(t *testing.T) {
				mgr, db, cleanup := openDocAlterTestDB(t, bk.legacy)
				defer cleanup()
				ctx := context.Background()

				if _, err := db.ExecContext(ctx, `CREATE TABLE docs_stress_race (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("CREATE TABLE: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO docs_stress_race (id, name) VALUES (0, 'seed')`); err != nil {
					t.Fatalf("seed INSERT: %v", err)
				}

				stop := make(chan struct{})
				var (
					wg          sync.WaitGroup
					committedMu sync.Mutex
					committed   []int
				)
				wg.Add(1)
				go func() {
					defer wg.Done()
					id := 1
					for {
						select {
						case <-stop:
							return
						default:
						}
						col, err := mgr.OpenCollection("docs_stress_race")
						if err != nil {
							continue
						}
						key := []byte(fmt.Sprintf("direct_%06d", id))
						doc := []byte(fmt.Sprintf(`{"id":%d,"name":"direct_%d"}`, id, id))
						if _, err := col.Insert(key, doc); err == nil {
							committedMu.Lock()
							committed = append(committed, id)
							committedMu.Unlock()
							id++
						}
						if id > 80 {
							return
						}
					}
				}()

				for i := 0; i < 12; i++ {
					tx, err := db.BeginTx(ctx, nil)
					if err != nil {
						continue
					}
					_, aErr := tx.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE docs_stress_race ADD COLUMN c_%d TEXT`, i))
					if aErr != nil {
						_ = tx.Rollback()
						continue
					}
					_ = tx.Commit()
				}
				close(stop)
				wg.Wait()

				// Every direct col.Insert that returned nil MUST remain present.
				rows, err := db.QueryContext(ctx, `SELECT id FROM docs_stress_race`)
				if err != nil {
					t.Fatalf("post-stress SELECT: %v", err)
				}
				defer func() { _ = rows.Close() }()
				present := make(map[int]bool)
				for rows.Next() {
					var id int
					if err := rows.Scan(&id); err != nil {
						t.Fatalf("scan: %v", err)
					}
					present[id] = true
				}
				if err := rows.Err(); err != nil {
					t.Fatalf("rows.Err: %v", err)
				}
				if !present[0] {
					t.Fatalf("seed row 0 missing")
				}
				committedMu.Lock()
				defer committedMu.Unlock()
				if len(committed) == 0 {
					t.Fatalf("expected at least one committed direct insert during stress race")
				}
				for _, id := range committed {
					if !present[id] {
						t.Fatalf("committed direct insert id=%d was LOST across concurrent transactional ALTER", id)
					}
				}
			})
		})
	}
}

// Finding #4 (SQL): A transaction whose snapshot predates a concurrently
// created table must not be able to DROP + CREATE (or ALTER) that table using
// live-handle fallback and overwrite/drop its rows.
func TestDocAlter_SnapshotMembership_DropCreatePostSnapshotTableRejected(t *testing.T) {
	backends := []struct {
		name   string
		legacy bool
	}{
		{name: "native_json", legacy: false},
		{name: "legacy_json", legacy: true},
	}

	for _, bk := range backends {
		t.Run(bk.name, func(t *testing.T) {
			t.Run("drop_and_recreate_post_snapshot_table", func(t *testing.T) {
				_, db, cleanup := openDocAlterTestDB(t, bk.legacy)
				defer cleanup()
				ctx := context.Background()

				// Create an unrelated table so tx1 pins its snapshot before late_tbl exists.
				if _, err := db.ExecContext(ctx, `CREATE TABLE anchor_tbl (id INT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("CREATE anchor_tbl: %v", err)
				}
				tx1, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				defer func() { _ = tx1.Rollback() }()
				var cnt int
				if err := tx1.QueryRowContext(ctx, `SELECT COUNT(*) FROM anchor_tbl`).Scan(&cnt); err != nil {
					t.Fatalf("pin snapshot SELECT: %v", err)
				}

				// Another writer creates and populates late_tbl AFTER tx1's snapshot.
				if _, err := db.ExecContext(ctx, `CREATE TABLE late_tbl (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("concurrent CREATE late_tbl: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO late_tbl (id, name) VALUES (1, 'concurrent_row')`); err != nil {
					t.Fatalf("concurrent INSERT late_tbl: %v", err)
				}

				// Explicit DROP TABLE on a post-snapshot table must fail with ErrTxnConflict.
				if _, err := tx1.ExecContext(ctx, `DROP TABLE late_tbl`); err == nil {
					t.Fatalf("expected DROP TABLE on post-snapshot table to fail, got nil")
				} else if !errors.Is(err, collections.ErrTxnConflict) && !strings.Contains(strings.ToLower(err.Error()), "conflict") {
					t.Fatalf("DROP TABLE post-snapshot err = %v, want ErrTxnConflict", err)
				}

				// DROP TABLE IF EXISTS is a no-op because late_tbl was not in tx1's snapshot;
				// a subsequent CREATE TABLE must fail rather than swap over late_tbl.
				if _, err := tx1.ExecContext(ctx, `DROP TABLE IF EXISTS late_tbl`); err != nil {
					t.Fatalf("DROP TABLE IF EXISTS late_tbl: %v", err)
				}
				if _, err := tx1.ExecContext(ctx, `CREATE TABLE late_tbl (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err == nil {
					// Even if staging succeeded, commit must fail without overwriting.
					if cErr := tx1.Commit(); cErr == nil {
						t.Fatalf("expected CREATE + COMMIT over post-snapshot late_tbl to fail, got nil")
					}
				} else {
					_ = tx1.Rollback()
				}

				// Verify concurrently created table and its populated row remain intact.
				var gotName string
				if err := db.QueryRowContext(ctx, `SELECT name FROM late_tbl WHERE id = 1`).Scan(&gotName); err != nil {
					t.Fatalf("late_tbl row missing/corrupted: %v", err)
				}
				if gotName != "concurrent_row" {
					t.Fatalf("late_tbl name = %q, want concurrent_row", gotName)
				}
			})

			t.Run("alter_post_snapshot_table_rejected", func(t *testing.T) {
				_, db, cleanup := openDocAlterTestDB(t, bk.legacy)
				defer cleanup()
				ctx := context.Background()

				if _, err := db.ExecContext(ctx, `CREATE TABLE anchor_tbl2 (id INT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("CREATE anchor_tbl2: %v", err)
				}
				tx1, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				defer func() { _ = tx1.Rollback() }()
				var cnt int
				if err := tx1.QueryRowContext(ctx, `SELECT COUNT(*) FROM anchor_tbl2`).Scan(&cnt); err != nil {
					t.Fatalf("pin SELECT: %v", err)
				}

				if _, err := db.ExecContext(ctx, `CREATE TABLE late_alter_tbl (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("concurrent CREATE: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO late_alter_tbl (id, name) VALUES (1, 'keep_me')`); err != nil {
					t.Fatalf("concurrent INSERT: %v", err)
				}

				if _, err := tx1.ExecContext(ctx, `ALTER TABLE late_alter_tbl ADD COLUMN extra TEXT`); err == nil {
					t.Fatalf("expected ALTER TABLE on post-snapshot table to fail, got nil")
				} else if !errors.Is(err, collections.ErrTxnConflict) && !strings.Contains(strings.ToLower(err.Error()), "conflict") {
					t.Fatalf("ALTER TABLE post-snapshot err = %v, want ErrTxnConflict", err)
				}

				var gotName string
				if err := db.QueryRowContext(ctx, `SELECT name FROM late_alter_tbl WHERE id = 1`).Scan(&gotName); err != nil {
					t.Fatalf("late_alter_tbl row missing: %v", err)
				}
				if gotName != "keep_me" {
					t.Fatalf("got name=%q, want keep_me", gotName)
				}
			})
		})
	}
}

// Finding #5 (SQL): Direct CollectionManager CreateCollection/Insert attempts
// racing against transactional DDL swaps must never see a vacated public name
// gap or get silently overwritten.
func TestDocAlter_AtomicSwap_NoVacatedGapForDirectCreate(t *testing.T) {
	backends := []struct {
		name   string
		legacy bool
	}{
		{name: "native_json", legacy: false},
		{name: "legacy_json", legacy: true},
	}

	for _, bk := range backends {
		t.Run(bk.name, func(t *testing.T) {
			mgr, db, cleanup := openDocAlterTestDB(t, bk.legacy)
			defer cleanup()
			ctx := context.Background()

			if _, err := db.ExecContext(ctx, `CREATE TABLE swap_gap_tbl (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO swap_gap_tbl (id, name) VALUES (1, 'seed')`); err != nil {
				t.Fatalf("INSERT: %v", err)
			}

			stop := make(chan struct{})
			var createdInGap atomic.Int64
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					_, existed, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{
						Name:    "swap_gap_tbl",
						Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
					})
					if err == nil && !existed {
						createdInGap.Add(1)
					}
				}
			}()

			for i := 0; i < 12; i++ {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx %d: %v", i, err)
				}
				if _, err := tx.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE swap_gap_tbl ADD COLUMN col_%d TEXT`, i)); err != nil {
					_ = tx.Rollback()
					t.Fatalf("ALTER %d: %v", i, err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatalf("Commit %d: %v", i, err)
				}
			}
			close(stop)
			wg.Wait()

			if got := createdInGap.Load(); got != 0 {
				t.Fatalf("direct CreateCollectionWithStatus created collection in vacated swap gap %d times, want 0", got)
			}
		})
	}
}

// Finding #6 (SQL): In a 2-table transactional DDL swap, if Table 2 conflicts
// at swap time, Table 1's replacement must NEVER be published beforehand so a
// direct insert into Table 1 cannot be committed to the replacement and then
// silently discarded on rollback.
func TestDocAlter_TwoTableSwap_SecondConflictNeverPublishesOrDiscardsFirst(t *testing.T) {
	backends := []struct {
		name   string
		legacy bool
	}{
		{name: "native_json", legacy: false},
		{name: "legacy_json", legacy: true},
	}

	for _, bk := range backends {
		t.Run(bk.name, func(t *testing.T) {
			mgr, db, cleanup := openDocAlterTestDB(t, bk.legacy)
			defer cleanup()
			ctx := context.Background()

			if _, err := db.ExecContext(ctx, `CREATE TABLE swap_t1 (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
				t.Fatalf("CREATE swap_t1: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE TABLE swap_t2 (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
				t.Fatalf("CREATE swap_t2: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO swap_t1 (id, name) VALUES (1, 't1_seed')`); err != nil {
				t.Fatalf("seed t1: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO swap_t2 (id, name) VALUES (1, 't2_seed')`); err != nil {
				t.Fatalf("seed t2: %v", err)
			}

			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `ALTER TABLE swap_t1 ADD COLUMN c1 TEXT`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("ALTER swap_t1: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `ALTER TABLE swap_t2 ADD COLUMN c2 TEXT`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("ALTER swap_t2: %v", err)
			}

			// Right before the atomic swap batch executes, inject a direct write
			// into swap_t1 (which must NOT see a published replacement!) and a
			// conflicting direct write into swap_t2.
			var sawT1Altered atomic.Bool
			var t1InsertErr, t2InsertErr error
			var t1Fired, t2Fired atomic.Bool
			restore := tdbsql.SetStageAndSwapBeforeBackupRenameHookForTest(func(table string) {
				switch table {
				case "swap_t1":
					if !t1Fired.CompareAndSwap(false, true) {
						return
					}
					c1, oErr := mgr.OpenCollection("swap_t1")
					if oErr != nil {
						t1InsertErr = oErr
						return
					}
					if c1.Meta().Options.DeclaredColumns != nil {
						for _, colName := range *c1.Meta().Options.DeclaredColumns {
							if colName == "c1" {
								sawT1Altered.Store(true)
							}
						}
					}
					_, t1InsertErr = c1.Insert([]byte("direct_t1_99"), []byte(`{"id":99,"name":"direct_t1_keep"}`))
				case "swap_t2":
					if !t2Fired.CompareAndSwap(false, true) {
						return
					}
					c2, oErr := mgr.OpenCollection("swap_t2")
					if oErr != nil {
						t2InsertErr = oErr
						return
					}
					_, t2InsertErr = c2.Insert([]byte("direct_t2_99"), []byte(`{"id":99,"name":"direct_t2_conflict"}`))
				}
			})
			defer restore()

			commitErr := tx.Commit()
			if !t1Fired.Load() || !t2Fired.Load() {
				t.Fatalf("expected hooks for both swap_t1 and swap_t2 to fire (t1=%v t2=%v)", t1Fired.Load(), t2Fired.Load())
			}
			if sawT1Altered.Load() {
				t.Fatalf("swap_t1 replacement was prematurely visible before swap_t2 validated")
			}
			if t1InsertErr != nil || t2InsertErr != nil {
				t.Fatalf("injected direct inserts failed: t1=%v t2=%v", t1InsertErr, t2InsertErr)
			}
			if commitErr == nil {
				t.Fatalf("expected 2-table swap commit to fail with ErrTxnConflict, got nil")
			}
			if !errors.Is(commitErr, collections.ErrTxnConflict) && !strings.Contains(strings.ToLower(commitErr.Error()), "conflict") {
				t.Fatalf("commitErr = %v, want ErrTxnConflict", commitErr)
			}

			// Both direct writes AND original seed rows must remain intact.
			var gotT1, gotT2 string
			if err := db.QueryRowContext(ctx, `SELECT name FROM swap_t1 WHERE id = 99`).Scan(&gotT1); err != nil {
				t.Fatalf("direct insert into swap_t1 was lost: %v", err)
			}
			if gotT1 != "direct_t1_keep" {
				t.Fatalf("swap_t1 row 99 name = %q, want direct_t1_keep", gotT1)
			}
			if err := db.QueryRowContext(ctx, `SELECT name FROM swap_t2 WHERE id = 99`).Scan(&gotT2); err != nil {
				t.Fatalf("direct insert into swap_t2 was lost: %v", err)
			}
			if gotT2 != "direct_t2_conflict" {
				t.Fatalf("swap_t2 row 99 name = %q, want direct_t2_conflict", gotT2)
			}

			// Neither table should have the rolled-back altered schema or leftover backups.
			metas, err := mgr.ListCollections()
			if err != nil {
				t.Fatalf("ListCollections: %v", err)
			}
			for _, m := range metas {
				if strings.HasPrefix(m.Name, "__treedb_sql_alter_") {
					t.Fatalf("leaked internal swap/backup collection %q after conflict", m.Name)
				}
			}
		})
	}
}

// Finding #7 (SQL): When SwapCollectionsIfTxFresh returns a post-publication
// (Published=true) or ambiguous (Ambiguous=true / ErrCommitAmbiguous) error
// AFTER the catalog change became visible, commitActiveTxWithDDL must reconcile
// the catalog so the original table is cleanly restored under its original name
// and no internal backup or staging collections are left stranded.
func TestDocAlter_PostPublicationSwapErrorReconcilesOriginalTable(t *testing.T) {
	backends := []struct {
		name   string
		legacy bool
	}{
		{name: "native_json", legacy: false},
		{name: "legacy_json", legacy: true},
	}

	for _, bk := range backends {
		t.Run(bk.name, func(t *testing.T) {
			for _, tc := range []struct {
				name      string
				injectRes collections.SwapCollectionsResult
				injectErr error
			}{
				{
					name:      "published_error_after_swap",
					injectRes: collections.SwapCollectionsResult{Published: true},
					injectErr: errors.New("simulated post-publication sync error"),
				},
				{
					name:      "ambiguous_error_after_swap",
					injectRes: collections.SwapCollectionsResult{Ambiguous: true},
					injectErr: collections.ErrCommitAmbiguous,
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					mgr, db, cleanup := openDocAlterTestDB(t, bk.legacy)
					defer cleanup()
					ctx := context.Background()

					if _, err := db.ExecContext(ctx, `CREATE TABLE post_pub_tbl (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
						t.Fatalf("CREATE TABLE: %v", err)
					}
					if _, err := db.ExecContext(ctx, `INSERT INTO post_pub_tbl (id, name) VALUES (1, 'orig_row')`); err != nil {
						t.Fatalf("INSERT: %v", err)
					}

					tx, err := db.BeginTx(ctx, nil)
					if err != nil {
						t.Fatalf("BeginTx: %v", err)
					}
					if _, err := tx.ExecContext(ctx, `ALTER TABLE post_pub_tbl ADD COLUMN added_col TEXT`); err != nil {
						_ = tx.Rollback()
						t.Fatalf("ALTER TABLE: %v", err)
					}
					if _, err := tx.ExecContext(ctx, `INSERT INTO post_pub_tbl (id, name, added_col) VALUES (2, 'uncommitted', 'v')`); err != nil {
						_ = tx.Rollback()
						t.Fatalf("tx INSERT: %v", err)
					}

					var fired atomic.Bool
					restore := tdbsql.SetSwapCollectionsAfterPublishErrHookForTest(func(swaps []collections.CollectionSwapSpec) (collections.SwapCollectionsResult, error) {
						if fired.CompareAndSwap(false, true) {
							return tc.injectRes, tc.injectErr
						}
						return collections.SwapCollectionsResult{Published: true}, nil
					})
					defer restore()

					commitErr := tx.Commit()
					if !fired.Load() {
						t.Fatalf("expected post-publication error hook to fire")
					}
					if !errors.Is(commitErr, tc.injectErr) {
						t.Fatalf("commitErr = %v, want %v", commitErr, tc.injectErr)
					}

					// Original table and row 1 must be cleanly restored; uncommitted row 2 must be absent.
					var gotName string
					if err := db.QueryRowContext(ctx, `SELECT name FROM post_pub_tbl WHERE id = 1`).Scan(&gotName); err != nil {
						t.Fatalf("restored post_pub_tbl missing row 1: %v", err)
					}
					if gotName != "orig_row" {
						t.Fatalf("row 1 name = %q, want orig_row", gotName)
					}
					var count int
					if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM post_pub_tbl`).Scan(&count); err != nil {
						t.Fatalf("COUNT post_pub_tbl: %v", err)
					}
					if count != 1 {
						t.Fatalf("post_pub_tbl row count = %d, want 1 (uncommitted row leaked)", count)
					}

					// Zero stranded __treedb_sql_alter_bak_* or __treedb_sql_alter_* collections!
					metas, err := mgr.ListCollections()
					if err != nil {
						t.Fatalf("ListCollections: %v", err)
					}
					for _, m := range metas {
						if strings.HasPrefix(m.Name, "__treedb_sql_alter_") {
							t.Fatalf("stranded internal backup/staging collection %q after post-publication error", m.Name)
						}
					}
					// Original schema must not retain added_col.
					liveCol, err := mgr.OpenCollection("post_pub_tbl")
					if err != nil {
						t.Fatalf("OpenCollection post_pub_tbl: %v", err)
					}
					if liveCol.Meta().Options.DeclaredColumns != nil {
						for _, colName := range *liveCol.Meta().Options.DeclaredColumns {
							if colName == "added_col" {
								t.Fatalf("uncommitted column added_col remained after reconciliation")
							}
						}
					}
				})
			}
		})
	}
}

func TestDocAlter_BackupEnforcesRLSPolicyAndDirectWriteRefusesRollbackOverwrite(t *testing.T) {
	mgr, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE rls_alter_tbl (id INT, tenant_id TEXT, secret TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO rls_alter_tbl (id, tenant_id, secret) VALUES (1, 'tenant_a', 'top_secret_a')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE rls_alter_tbl ADD COLUMN extra TEXT`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ALTER TABLE: %v", err)
	}

	// Enable RLS on the live table right before SwapCollectionsIfTxFresh runs so
	// txn_ddl must bind the live policy onto the backup collection BEFORE the
	// swap makes the backup visible.
	restorePreSwap := tdbsql.SetStageAndSwapBeforeBackupRenameHookForTest(func(table string) {
		if table == "rls_alter_tbl" {
			mgr.SetCollectionRLSPolicy(table, collections.RLSPolicy{
				Enabled:     true,
				TenantField: "tenant_id",
			})
		}
	})
	defer restorePreSwap()

	var (
		checkedBackupRLS atomic.Bool
		backupName       string
		rlsErr           error
	)
	simErr := errors.New("simulated post-publish failure after direct write")
	restore := tdbsql.SetSwapCollectionsAfterPublishErrHookForTest(func(swaps []collections.CollectionSwapSpec) (collections.SwapCollectionsResult, error) {
		if len(swaps) != 1 || swaps[0].Backup == "" {
			return collections.SwapCollectionsResult{Published: true}, simErr
		}
		backupName = swaps[0].Backup
		// 1. Verify the live backup collection is fenced from public reads AND
		//    retains the target's RLS policy.
		if _, oErr := mgr.OpenCollection(backupName); !errors.Is(oErr, collections.ErrCollectionNotFound) {
			rlsErr = fmt.Errorf("OpenCollection fenced backup = %v, want ErrCollectionNotFound", oErr)
		} else if pol := mgr.CollectionRLSPolicy(backupName); !pol.Enabled || pol.TenantField != "tenant_id" {
			rlsErr = fmt.Errorf("backup RLS policy = %+v, want Enabled=true TenantField=tenant_id", pol)
		}
		checkedBackupRLS.Store(true)
		// 2. Simulate a direct collection writer acknowledging a write on the
		// newly visible target before rollback runs.
		liveTarget, tErr := mgr.OpenCollection("rls_alter_tbl")
		if tErr == nil {
			tenantACtx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "tenant_a"})
			_, _ = liveTarget.InsertContext(tenantACtx, []byte("direct_ack"), []byte(`{"id":99,"tenant_id":"tenant_a","secret":"acknowledged_direct"}`))
		}
		return collections.SwapCollectionsResult{Published: true}, simErr
	})
	defer restore()

	commitErr := tx.Commit()
	if !checkedBackupRLS.Load() {
		t.Fatalf("expected hook to inspect backup RLS (commitErr=%v)", commitErr)
	}
	if rlsErr != nil {
		t.Fatalf("backup RLS check failed: %v", rlsErr)
	}
	// Commit must surface BOTH the original error AND the incomplete-rollback
	// reconciliation error (never silently discarding the acknowledged write).
	if !errors.Is(commitErr, simErr) {
		t.Fatalf("commitErr = %v, want to wrap original %v", commitErr, simErr)
	}
	if !errors.Is(commitErr, collections.ErrTxnConflict) || !strings.Contains(commitErr.Error(), "incomplete rollback") {
		t.Fatalf("commitErr = %v, want incomplete rollback + ErrTxnConflict", commitErr)
	}
	// The direct writer's acknowledged document must be preserved on rls_alter_tbl.
	liveCol, err := mgr.OpenCollection("rls_alter_tbl")
	if err != nil {
		t.Fatalf("OpenCollection rls_alter_tbl: %v", err)
	}
	tenantACtx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "tenant_a"})
	gotDoc, err := liveCol.GetContext(tenantACtx, []byte("direct_ack"))
	if err != nil || !strings.Contains(string(gotDoc), "acknowledged_direct") {
		t.Fatalf("acknowledged direct write was discarded: (%q, %v)", gotDoc, err)
	}
	// Backup must remain fenced from public OpenCollection/DropCollection and
	// still retain its RLS policy after refused rollback.
	if _, err := mgr.OpenCollection(backupName); !errors.Is(err, collections.ErrCollectionNotFound) {
		t.Fatalf("expected fenced backup %q hidden from OpenCollection after refused rollback, got %v", backupName, err)
	}
	if _, err := mgr.DropCollection(backupName); !errors.Is(err, collections.ErrTxnConflict) {
		t.Fatalf("expected fenced backup %q retained against public DropCollection after refused rollback, got %v", backupName, err)
	}
	if !mgr.CollectionRLSPolicy(backupName).Enabled {
		t.Fatalf("retained backup %q lost its RLS policy", backupName)
	}
}

type simulatedAcceptedCommitErr struct {
	msg string
}

func (e simulatedAcceptedCommitErr) Error() string { return e.msg }
func (e simulatedAcceptedCommitErr) CommitPublicationAccepted() bool {
	return true
}

func TestDocAlter_MixedAlterAndOtherTableDMLCommitAtomicallyInSingleSwap(t *testing.T) {
	backends := []struct {
		name   string
		legacy bool
	}{
		{name: "native_json", legacy: false},
		{name: "legacy_json", legacy: true},
	}

	for _, bk := range backends {
		t.Run(bk.name, func(t *testing.T) {
			t.Run("conflict_on_dml_table_prevents_alter_publication", func(t *testing.T) {
				mgr, db, cleanup := openDocAlterTestDB(t, bk.legacy)
				defer cleanup()
				ctx := context.Background()

				if _, err := db.ExecContext(ctx, `CREATE TABLE mix_alter_t1 (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("CREATE t1: %v", err)
				}
				if _, err := db.ExecContext(ctx, `CREATE TABLE mix_dml_t2 (id INT, val TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("CREATE t2: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO mix_alter_t1 (id, name) VALUES (1, 'seed1')`); err != nil {
					t.Fatalf("seed t1: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO mix_dml_t2 (id, val) VALUES (1, 'seed2')`); err != nil {
					t.Fatalf("seed t2: %v", err)
				}

				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `ALTER TABLE mix_alter_t1 ADD COLUMN extra TEXT`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("ALTER t1: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `UPDATE mix_dml_t2 SET val = 'tx_row' WHERE id = 1`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("UPDATE t2: %v", err)
				}

				// Inject a concurrent direct write on the SAME row of mix_dml_t2
				// right before CommitWithCollectionSwaps runs. Because t1's DDL
				// swap and t2's MVCC DML publish in ONE atomic storage commit,
				// the key-level conflict on t2 must reject the entire commit
				// before t1 is ever altered!
				var sawT1InSwap atomic.Bool
				var directErr error
				restore := tdbsql.SetStageAndSwapBeforeBackupRenameHookForTest(func(table string) {
					if table == "mix_alter_t1" && sawT1InSwap.CompareAndSwap(false, true) {
						_, directErr = db.ExecContext(ctx, `UPDATE mix_dml_t2 SET val = 'concurrent_direct' WHERE id = 1`)
					}
				})
				defer restore()

				commitErr := tx.Commit()
				if !sawT1InSwap.Load() {
					t.Fatalf("expected mix_alter_t1 swap hook to fire")
				}
				if directErr != nil {
					t.Fatalf("injected direct update failed: %v", directErr)
				}
				if !errors.Is(commitErr, collections.ErrTxnConflict) {
					t.Fatalf("commitErr = %v, want ErrTxnConflict", commitErr)
				}

				// t1 must NOT have been altered.
				c1, err := mgr.OpenCollection("mix_alter_t1")
				if err != nil {
					t.Fatalf("OpenCollection t1: %v", err)
				}
				if c1.Meta().Options.DeclaredColumns != nil {
					for _, colName := range *c1.Meta().Options.DeclaredColumns {
						if colName == "extra" {
							t.Fatalf("t1 was partially altered despite t2 conflict")
						}
					}
				}
				// t2 must preserve concurrent direct write and NOT contain tx_row.
				var gotVal string
				if err := db.QueryRowContext(ctx, `SELECT val FROM mix_dml_t2 WHERE id = 1`).Scan(&gotVal); err != nil || gotVal != "concurrent_direct" {
					t.Fatalf("t2 row 1 = (%q, %v), want concurrent_direct", gotVal, err)
				}
			})

			t.Run("disjoint_concurrent_dml_on_other_table_succeeds", func(t *testing.T) {
				_, db, cleanup := openDocAlterTestDB(t, bk.legacy)
				defer cleanup()
				ctx := context.Background()

				if _, err := db.ExecContext(ctx, `CREATE TABLE disj_alter_t1 (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("CREATE t1: %v", err)
				}
				if _, err := db.ExecContext(ctx, `CREATE TABLE disj_dml_t2 (id INT, val TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("CREATE t2: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO disj_alter_t1 (id, name) VALUES (1, 'seed1')`); err != nil {
					t.Fatalf("seed t1: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO disj_dml_t2 (id, val) VALUES (1, 'seed_r1'), (2, 'seed_r2')`); err != nil {
					t.Fatalf("seed t2: %v", err)
				}

				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `ALTER TABLE disj_alter_t1 ADD COLUMN extra TEXT`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("ALTER t1: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `UPDATE disj_dml_t2 SET val = 'tx_r1' WHERE id = 1`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("UPDATE t2 id=1: %v", err)
				}

				// Concurrent update to disjoint row id=2 on disj_dml_t2 must NOT
				// conflict with ALTER disj_alter_t1 + UPDATE disj_dml_t2 id=1.
				if _, err := db.ExecContext(ctx, `UPDATE disj_dml_t2 SET val = 'concurrent_r2' WHERE id = 2`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("concurrent UPDATE t2 id=2: %v", err)
				}

				if err := tx.Commit(); err != nil {
					t.Fatalf("tx.Commit with disjoint concurrent DML failed: %v", err)
				}

				var v1, v2 string
				if err := db.QueryRowContext(ctx, `SELECT val FROM disj_dml_t2 WHERE id = 1`).Scan(&v1); err != nil || v1 != "tx_r1" {
					t.Fatalf("row 1 = (%q, %v), want tx_r1", v1, err)
				}
				if err := db.QueryRowContext(ctx, `SELECT val FROM disj_dml_t2 WHERE id = 2`).Scan(&v2); err != nil || v2 != "concurrent_r2" {
					t.Fatalf("row 2 = (%q, %v), want concurrent_r2", v2, err)
				}
			})

			t.Run("newly_created_table_and_altered_table_commit_atomically", func(t *testing.T) {
				_, db, cleanup := openDocAlterTestDB(t, bk.legacy)
				defer cleanup()
				ctx := context.Background()

				if _, err := db.ExecContext(ctx, `CREATE TABLE nat_alter_t1 (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("CREATE t1: %v", err)
				}
				if _, err := db.ExecContext(ctx, `CREATE TABLE nat_dml_t2 (id INT, val TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("CREATE t2: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO nat_alter_t1 (id, name) VALUES (1, 'seed1')`); err != nil {
					t.Fatalf("seed t1: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO nat_dml_t2 (id, val) VALUES (1, 'seed2')`); err != nil {
					t.Fatalf("seed t2: %v", err)
				}

				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `ALTER TABLE nat_alter_t1 ADD COLUMN extra TEXT`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("ALTER t1: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `CREATE TABLE nat_new_t3 (id INT, label TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("CREATE t3: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `INSERT INTO nat_new_t3 (id, label) VALUES (1, 'from_tx')`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("INSERT t3: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `UPDATE nat_dml_t2 SET val = 'tx_updated' WHERE id = 1`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("UPDATE t2: %v", err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatalf("Commit: %v", err)
				}

				var lbl, v2 string
				if err := db.QueryRowContext(ctx, `SELECT label FROM nat_new_t3 WHERE id = 1`).Scan(&lbl); err != nil || lbl != "from_tx" {
					t.Fatalf("t3 label = (%q, %v), want from_tx", lbl, err)
				}
				if err := db.QueryRowContext(ctx, `SELECT val FROM nat_dml_t2 WHERE id = 1`).Scan(&v2); err != nil || v2 != "tx_updated" {
					t.Fatalf("t2 val = (%q, %v), want tx_updated", v2, err)
				}
			})

			t.Run("happy_path_commits_both_atomically", func(t *testing.T) {
				_, db, cleanup := openDocAlterTestDB(t, bk.legacy)
				defer cleanup()
				ctx := context.Background()

				if _, err := db.ExecContext(ctx, `CREATE TABLE mix_ok_t1 (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("CREATE t1: %v", err)
				}
				if _, err := db.ExecContext(ctx, `CREATE TABLE mix_ok_t2 (id INT, val TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("CREATE t2: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO mix_ok_t1 (id, name) VALUES (1, 'seed1')`); err != nil {
					t.Fatalf("seed t1: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO mix_ok_t2 (id, val) VALUES (1, 'seed2')`); err != nil {
					t.Fatalf("seed t2: %v", err)
				}

				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `ALTER TABLE mix_ok_t1 ADD COLUMN extra TEXT`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("ALTER t1: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `INSERT INTO mix_ok_t1 (id, name, extra) VALUES (2, 'new1', 'ext')`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("INSERT t1: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `INSERT INTO mix_ok_t2 (id, val) VALUES (2, 'new2')`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("INSERT t2: %v", err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatalf("Commit: %v", err)
				}

				var ext string
				if err := db.QueryRowContext(ctx, `SELECT extra FROM mix_ok_t1 WHERE id = 2`).Scan(&ext); err != nil || ext != "ext" {
					t.Fatalf("t1 row 2 extra = (%q, %v), want ext", ext, err)
				}
				var val string
				if err := db.QueryRowContext(ctx, `SELECT val FROM mix_ok_t2 WHERE id = 2`).Scan(&val); err != nil || val != "new2" {
					t.Fatalf("t2 row 2 val = (%q, %v), want new2", val, err)
				}
			})
		})
	}
}

func TestDocAlter_Phase4CommitPublicationAcceptedAndAmbiguousSkipUndo(t *testing.T) {
	t.Run("commit_publication_accepted_preserves_state_and_cleans_backup", func(t *testing.T) {
		mgr, db, cleanup := openDocAlterTestDB(t, false)
		defer cleanup()
		ctx := context.Background()

		if _, err := db.ExecContext(ctx, `CREATE TABLE p4_acc_tbl (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO p4_acc_tbl (id, name) VALUES (1, 'seed')`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		if _, err := tx.ExecContext(ctx, `ALTER TABLE p4_acc_tbl ADD COLUMN extra TEXT`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("ALTER TABLE: %v", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO p4_acc_tbl (id, name, extra) VALUES (2, 'committed', 'yes')`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("INSERT row 2: %v", err)
		}

		simErr := simulatedAcceptedCommitErr{msg: "simulated post-publish durability error"}
		restore := tdbsql.SetSwapCollectionsAfterPublishErrHookForTest(func(swaps []collections.CollectionSwapSpec) (collections.SwapCollectionsResult, error) {
			return collections.SwapCollectionsResult{Published: true}, simErr
		})
		defer restore()

		commitErr := tx.Commit()
		if !backenddb.CommitPublicationAccepted(commitErr) {
			t.Fatalf("commitErr = %v, want CommitPublicationAccepted error", commitErr)
		}

		// Committed DDL/DML must be preserved (NOT undone by runUndo).
		var extra string
		if err := db.QueryRowContext(ctx, `SELECT extra FROM p4_acc_tbl WHERE id = 2`).Scan(&extra); err != nil || extra != "yes" {
			t.Fatalf("row 2 extra after CommitPublicationAccepted = (%q, %v), want yes", extra, err)
		}
		// Backup collections must have been cleaned up.
		metas, err := mgr.ListCollections()
		if err != nil {
			t.Fatalf("ListCollections: %v", err)
		}
		for _, m := range metas {
			if strings.HasPrefix(m.Name, "__treedb_sql_alter_") {
				t.Fatalf("stranded backup/temp collection %q after CommitPublicationAccepted", m.Name)
			}
		}
	})

	t.Run("commit_ambiguous_skips_destructive_undo", func(t *testing.T) {
		_, db, cleanup := openDocAlterTestDB(t, false)
		defer cleanup()
		ctx := context.Background()

		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		if _, err := tx.ExecContext(ctx, `CREATE TABLE p4_amb_tbl (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO p4_amb_tbl (id, name) VALUES (2, 'published_maybe')`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("INSERT row 2: %v", err)
		}

		restore := tdbsql.SetPhase4CommitHookForTest(func(ctx context.Context, innerTx *collections.Transaction) error {
			_ = innerTx.Commit(ctx)
			return collections.ErrCommitAmbiguous
		})
		defer restore()

		commitErr := tx.Commit()
		if !errors.Is(commitErr, collections.ErrCommitAmbiguous) {
			t.Fatalf("commitErr = %v, want ErrCommitAmbiguous", commitErr)
		}
		// Destructive undo must NOT have dropped the created table on ErrCommitAmbiguous.
		var name string
		if err := db.QueryRowContext(ctx, `SELECT name FROM p4_amb_tbl WHERE id = 2`).Scan(&name); err != nil || name != "published_maybe" {
			t.Fatalf("row 2 name after ErrCommitAmbiguous = (%q, %v), want published_maybe (undo should be skipped)", name, err)
		}
	})
}

func TestDocAlter_BackupCleanupRetainsRLSPolicyOnReboundBackup(t *testing.T) {
	mgr, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE bak_rls_tbl (id INT, tenant_id TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO bak_rls_tbl (id, tenant_id) VALUES (1, 't1')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE bak_rls_tbl ADD COLUMN extra TEXT`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ALTER TABLE: %v", err)
	}

	restorePreSwap := tdbsql.SetStageAndSwapBeforeBackupRenameHookForTest(func(table string) {
		if table == "bak_rls_tbl" {
			mgr.SetCollectionRLSPolicy(table, collections.RLSPolicy{
				Enabled:     true,
				TenantField: "tenant_id",
			})
		}
	})
	defer restorePreSwap()

	var (
		capturedBackup string
		fenceCheckErr  error
	)
	restorePostSwap := tdbsql.SetSwapCollectionsAfterPublishErrHookForTest(func(swaps []collections.CollectionSwapSpec) (collections.SwapCollectionsResult, error) {
		if len(swaps) == 1 {
			capturedBackup = swaps[0].Backup
			// SQL-owned backups are fenced with persisted PrivateStaging: external
			// OpenCollection and public DropCollection must fail closed while the
			// backup retains the target's RLS policy.
			if _, oErr := mgr.OpenCollection(capturedBackup); !errors.Is(oErr, collections.ErrCollectionNotFound) {
				fenceCheckErr = fmt.Errorf("public OpenCollection(%q) = %v, want ErrCollectionNotFound", capturedBackup, oErr)
			} else if _, dErr := mgr.DropCollection(capturedBackup); !errors.Is(dErr, collections.ErrTxnConflict) {
				fenceCheckErr = fmt.Errorf("public DropCollection(%q) = %v, want ErrTxnConflict", capturedBackup, dErr)
			} else if pol := mgr.CollectionRLSPolicy(capturedBackup); !pol.Enabled || pol.TenantField != "tenant_id" {
				fenceCheckErr = fmt.Errorf("fenced backup RLS = %+v, want Enabled=true TenantField=tenant_id", pol)
			}
		}
		return collections.SwapCollectionsResult{Published: true}, nil
	})
	defer restorePostSwap()

	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if capturedBackup == "" {
		t.Fatalf("expected backup name to be captured")
	}
	if fenceCheckErr != nil {
		t.Fatalf("fenced backup check failed: %v", fenceCheckErr)
	}
	// After normal commit cleanup drops the fenced backup, it must remain
	// absent and its temporary backup RLS policy must be cleared.
	if _, err := mgr.OpenCollection(capturedBackup); !errors.Is(err, collections.ErrCollectionNotFound) {
		t.Fatalf("OpenCollection(%q) after cleanup = %v, want ErrCollectionNotFound", capturedBackup, err)
	}
	if mgr.CollectionRLSPolicy(capturedBackup).Enabled {
		t.Fatalf("temporary backup RLS policy on %q was not cleared after cleanup", capturedBackup)
	}
}

func TestDocAlter_SweptDMLTablePreservesWatchChangeEventsWithoutInvalidation(t *testing.T) {
	backends := []struct {
		name   string
		legacy bool
	}{
		{name: "native_json", legacy: false},
		{name: "legacy_json", legacy: true},
	}

	for _, bk := range backends {
		t.Run(bk.name, func(t *testing.T) {
			mgr, db, cleanup := openDocAlterTestDB(t, bk.legacy)
			defer cleanup()
			ctx := context.Background()

			if _, err := db.ExecContext(ctx, `CREATE TABLE watch_alter_a (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
				t.Fatalf("CREATE a: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE TABLE watch_dml_b (id INT, val TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
				t.Fatalf("CREATE b: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO watch_dml_b (id, val) VALUES (1, 'seed')`); err != nil {
				t.Fatalf("seed b: %v", err)
			}

			watchCtx, cancelWatch := context.WithCancel(ctx)
			defer cancelWatch()
			cs, err := mgr.Watch(watchCtx, collections.WatchOptions{
				Collection: "watch_dml_b",
				BufferSize: 32,
			})
			if err != nil {
				t.Fatalf("Watch(watch_dml_b): %v", err)
			}
			defer func() { _ = cs.Close() }()

			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `ALTER TABLE watch_alter_a ADD COLUMN extra TEXT`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("ALTER a: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO watch_dml_b (id, val) VALUES (2, 'inserted')`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("INSERT b: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `UPDATE watch_dml_b SET val = 'updated' WHERE id = 1`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("UPDATE b: %v", err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("Commit: %v", err)
			}

			// Collect events emitted on watch_dml_b during the commit.
			var sawInsert, sawUpdateOrReplace bool
			for {
				ev, ok, evErr := cs.TryNext()
				if evErr != nil {
					t.Fatalf("TryNext: %v", evErr)
				}
				if !ok {
					break
				}
				if ev.OperationType == collections.ChangeOpRename || ev.OperationType == collections.ChangeOpInvalidate {
					t.Fatalf("swept DML table watch_dml_b received unexpected catalog event: %+v", ev)
				}
				if ev.Collection != "watch_dml_b" {
					t.Fatalf("unexpected event collection %q: %+v", ev.Collection, ev)
				}
				switch ev.OperationType {
				case collections.ChangeOpInsert:
					sawInsert = true
				case collections.ChangeOpUpdate, collections.ChangeOpReplace:
					sawUpdateOrReplace = true
				}
			}
			if !sawInsert || !sawUpdateOrReplace {
				t.Fatalf("missing logical DML events on watch_dml_b: sawInsert=%v sawUpdateOrReplace=%v", sawInsert, sawUpdateOrReplace)
			}

			// Verify the watch stream is still live (not invalidated) for subsequent DML.
			if _, err := db.ExecContext(ctx, `INSERT INTO watch_dml_b (id, val) VALUES (3, 'after')`); err != nil {
				t.Fatalf("post-commit INSERT b: %v", err)
			}
			ev, ok, evErr := cs.TryNext()
			if evErr != nil || !ok || ev.OperationType != collections.ChangeOpInsert {
				t.Fatalf("expected post-commit insert event on still-active watch stream, got ev=%+v ok=%v err=%v", ev, ok, evErr)
			}
		})
	}
}

func TestDocAlter_SerializableSweptSwapDetectsConcurrentWriteOnReadOnlyTable(t *testing.T) {
	backends := []struct {
		name   string
		legacy bool
	}{
		{name: "native_json", legacy: false},
		{name: "legacy_json", legacy: true},
	}

	for _, bk := range backends {
		t.Run(bk.name, func(t *testing.T) {
			mgr, db, cleanup := openDocAlterTestDB(t, bk.legacy)
			defer cleanup()
			ctx := context.Background()

			for _, ddl := range []string{
				`CREATE TABLE ser_a (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`,
				`CREATE TABLE ser_b (id INT, val TEXT) ENGINE = document WITH (document_format = 'json')`,
				`CREATE TABLE ser_c (id INT, v INT) ENGINE = document WITH (document_format = 'json')`,
			} {
				if _, err := db.ExecContext(ctx, ddl); err != nil {
					t.Fatalf("CREATE TABLE: %v", err)
				}
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO ser_a (id, name) VALUES (1, 'a1')`); err != nil {
				t.Fatalf("seed a: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO ser_b (id, val) VALUES (1, 'b1')`); err != nil {
				t.Fatalf("seed b: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO ser_c (id, v) VALUES (1, 10)`); err != nil {
				t.Fatalf("seed c: %v", err)
			}

			tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelSerializable})
			if err != nil {
				t.Fatalf("BeginTx SERIALIZABLE: %v", err)
			}
			// Read ser_c without row locks, ALTER ser_a, and INSERT into ser_b
			// (which gets swept into the swap batch, leaving 0 remaining DML writes for Phase 4).
			var cVal int
			if err := tx.QueryRowContext(ctx, `SELECT v FROM ser_c WHERE id = 1`).Scan(&cVal); err != nil || cVal != 10 {
				_ = tx.Rollback()
				t.Fatalf("SELECT ser_c = (%d, %v), want 10", cVal, err)
			}
			if _, err := tx.ExecContext(ctx, `ALTER TABLE ser_a ADD COLUMN extra TEXT`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("ALTER ser_a: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO ser_b (id, val) VALUES (2, 'from_ser_tx')`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("INSERT ser_b: %v", err)
			}

			// After tx.Validate(ctx) has already run and right before
			// SwapCollectionsIfTxFresh publishes, run a direct collections API
			// transaction that reads old ser_b and mutates ser_c (creating a
			// serializable dependency cycle).
			var directErr error
			var fired atomic.Bool
			restore := tdbsql.SetStageAndSwapBeforeBackupRenameHookForTest(func(table string) {
				if table == "ser_a" && fired.CompareAndSwap(false, true) {
					dtx, bErr := mgr.BeginTransaction(collections.TransactionOptions{
						Isolation: collections.IsolationSerializable,
					})
					if bErr != nil {
						directErr = bErr
						return
					}
					if _, sErr := dtx.Scan("ser_b", 10, func(collections.DocumentRecord) (bool, error) { return true, nil }); sErr != nil {
						_ = dtx.Abort()
						directErr = sErr
						return
					}
					if _, iErr := dtx.Insert("ser_c", []byte("direct_c2"), []byte(`{"id":2,"v":20}`)); iErr != nil {
						_ = dtx.Abort()
						directErr = iErr
						return
					}
					directErr = dtx.Commit(ctx)
				}
			})
			defer restore()

			commitErr := tx.Commit()
			if !fired.Load() {
				t.Fatalf("expected hook to fire before SwapCollectionsIfTxFresh")
			}
			if directErr != nil {
				t.Fatalf("direct collections tx failed: %v", directErr)
			}
			if !errors.Is(commitErr, collections.ErrTxnConflict) {
				t.Fatalf("SERIALIZABLE commitErr = %v, want ErrTxnConflict", commitErr)
			}

			// Neither ser_a nor ser_b should reflect the aborted transaction.
			colA, err := mgr.OpenCollection("ser_a")
			if err != nil {
				t.Fatalf("OpenCollection ser_a: %v", err)
			}
			if colA.Meta().Options.DeclaredColumns != nil {
				for _, colName := range *colA.Meta().Options.DeclaredColumns {
					if colName == "extra" {
						t.Fatalf("ser_a was altered despite SERIALIZABLE conflict on ser_c")
					}
				}
			}
			var bCount int
			if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM ser_b WHERE id = 2`).Scan(&bCount); err != nil || bCount != 0 {
				t.Fatalf("ser_b row 2 count = (%d, %v), want 0", bCount, err)
			}
		})
	}
}

func TestDocAlter_RowSchemaDMLOnlyTablePreservesOmittedNullableFields(t *testing.T) {
	mgr, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE rs_alter_a (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE rs_alter_a: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO rs_alter_a (id, name) VALUES (1, 'seed')`); err != nil {
		t.Fatalf("INSERT rs_alter_a: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE rs_dml_b (id BIGINT PRIMARY KEY, val TEXT, opt TEXT) WITH (document_format = 'template-v1')`); err != nil {
		t.Fatalf("CREATE rs_dml_b: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO rs_dml_b (id, val, opt) VALUES (1, 'untouched', NULL), (2, 'target', 'before')`); err != nil {
		t.Fatalf("seed rs_dml_b: %v", err)
	}
	// Replace row 1 under its actual ordered-PK doc ID with a template-v1
	// document that genuinely OMITS the nullable "opt" field.
	bCol, err := mgr.OpenCollection("rs_dml_b")
	if err != nil {
		t.Fatalf("OpenCollection rs_dml_b: %v", err)
	}
	if bCol.Meta().Options.RowSchema == nil {
		t.Fatalf("expected rs_dml_b to have RowSchema enabled")
	}
	var row1KeyStr string
	if err := db.QueryRowContext(ctx, `SELECT _id FROM rs_dml_b WHERE id = 1`).Scan(&row1KeyStr); err != nil || len(row1KeyStr) == 0 {
		t.Fatalf("SELECT _id for row 1 = (%q, %v)", row1KeyStr, err)
	}
	row1Key := []byte(row1KeyStr)
	var enc collections.TemplateV1Encoder
	doc1, err := enc.EncodeDocumentJSON([]byte(`{"id":1,"val":"untouched"}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON doc1: %v", err)
	}
	if _, err := bCol.Replace(row1Key, doc1); err != nil {
		t.Fatalf("Replace row 1 with omitted opt: %v", err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE rs_alter_a ADD COLUMN extra TEXT`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ALTER rs_alter_a: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE rs_dml_b SET opt = 'after' WHERE id = 2`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE rs_dml_b: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// Row 1 was untouched and must STILL omit "opt" rather than turning it into
	// an explicit null via row-schema sweep re-encoding.
	bLive, err := mgr.OpenCollection("rs_dml_b")
	if err != nil {
		t.Fatalf("OpenCollection rs_dml_b post-commit: %v", err)
	}
	raw1, err := bLive.Get(row1Key)
	if err != nil {
		t.Fatalf("Get row 1: %v", err)
	}
	json1, err := bLive.StoredDocumentJSON(raw1)
	if err != nil {
		t.Fatalf("StoredDocumentJSON row 1: %v", err)
	}
	var m1 map[string]any
	if err := json.Unmarshal(json1, &m1); err != nil {
		t.Fatalf("Unmarshal row 1 %q: %v", json1, err)
	}
	if _, hasOpt := m1["opt"]; hasOpt {
		t.Fatalf("untouched row 1 gained explicit opt field after unrelated ALTER: %s", json1)
	}
	var gotOpt2 string
	if err := db.QueryRowContext(ctx, `SELECT opt FROM rs_dml_b WHERE id = 2`).Scan(&gotOpt2); err != nil || gotOpt2 != "after" {
		t.Fatalf("row 2 opt = (%q, %v), want after", gotOpt2, err)
	}
}

func TestDocAlter_CombinedSwapAndDMLAmbiguousErrorPreservesWholeTransaction(t *testing.T) {
	backends := []struct {
		name   string
		legacy bool
	}{
		{name: "native_json", legacy: false},
		{name: "legacy_json", legacy: true},
	}
	for _, bk := range backends {
		t.Run(bk.name, func(t *testing.T) {
			mgr, db, backend, cleanup := openDocAlterTestDBWithBackend(t, bk.legacy)
			defer cleanup()
			ctx := context.Background()

			if _, err := db.ExecContext(ctx, `CREATE TABLE amb_a (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
				t.Fatalf("CREATE amb_a: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE TABLE amb_b (id INT, val TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
				t.Fatalf("CREATE amb_b: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO amb_a (id, name) VALUES (1, 'orig_a')`); err != nil {
				t.Fatalf("seed amb_a: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO amb_b (id, val) VALUES (1, 'orig_b')`); err != nil {
				t.Fatalf("seed amb_b: %v", err)
			}

			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `ALTER TABLE amb_a ADD COLUMN extra TEXT`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("ALTER amb_a: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO amb_a (id, name, extra) VALUES (2, 'new_a', 'yes')`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("INSERT amb_a: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `UPDATE amb_b SET val = 'updated_b' WHERE id = 1`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("UPDATE amb_b: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `CREATE TABLE amb_new_c (id INT, tag TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("CREATE amb_new_c: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO amb_new_c (id, tag) VALUES (1, 'created_c')`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("INSERT amb_new_c: %v", err)
			}

			var capturedBackup string
			restore := tdbsql.SetSwapCollectionsAfterPublishErrHookForTest(func(swaps []collections.CollectionSwapSpec) (collections.SwapCollectionsResult, error) {
				if len(swaps) > 0 {
					capturedBackup = swaps[0].Backup
				}
				return collections.SwapCollectionsResult{Ambiguous: true}, collections.ErrCommitAmbiguous
			})
			defer restore()

			commitErr := tx.Commit()
			if !errors.Is(commitErr, collections.ErrCommitAmbiguous) {
				t.Fatalf("commitErr = %v, want ErrCommitAmbiguous", commitErr)
			}

			// Because amb_a's swap, amb_b's DML, and amb_new_c's insert were
			// published atomically in one commit, an ambiguous post-publish
			// error must preserve ALL THREE rather than reverting only amb_a
			// and dropping amb_new_c while leaving amb_b modified.
			var gotExtra, gotB, gotC string
			if err := db.QueryRowContext(ctx, `SELECT extra FROM amb_a WHERE id = 2`).Scan(&gotExtra); err != nil || gotExtra != "yes" {
				t.Fatalf("amb_a row 2 extra = (%q, %v), want yes (swap must not be selectively reverted)", gotExtra, err)
			}
			if err := db.QueryRowContext(ctx, `SELECT val FROM amb_b WHERE id = 1`).Scan(&gotB); err != nil || gotB != "updated_b" {
				t.Fatalf("amb_b row 1 val = (%q, %v), want updated_b", gotB, err)
			}
			if err := db.QueryRowContext(ctx, `SELECT tag FROM amb_new_c WHERE id = 1`).Scan(&gotC); err != nil || gotC != "created_c" {
				t.Fatalf("amb_new_c row 1 tag = (%q, %v), want created_c (new table must not be dropped)", gotC, err)
			}
			// Ensure amb_a actually has the new schema column.
			cA, err := mgr.OpenCollection("amb_a")
			if err != nil {
				t.Fatalf("OpenCollection amb_a: %v", err)
			}
			hasExtra := false
			if cA.Meta().Options.DeclaredColumns != nil {
				for _, cn := range *cA.Meta().Options.DeclaredColumns {
					if cn == "extra" {
						hasExtra = true
					}
				}
			}
			if !hasExtra {
				t.Fatalf("amb_a lost extra column after ambiguous combined commit")
			}
			// Ambiguous combined commit must relinquish in-memory staging leases
			// while keeping PrivateStaging intact so a sibling manager's guarded
			// startup reclamation can reclaim the abandoned backup without hanging.
			if capturedBackup == "" {
				t.Fatalf("expected swap backup name to be captured")
			}
			siblingMgr := collections.NewCollectionManager(backend)
			defer func() { _ = siblingMgr.Close() }()
			if dropped, err := siblingMgr.DropCollection(capturedBackup); err != nil || dropped {
				t.Fatalf("expected backup %q to already be reclaimed by sibling startup, DropCollection=(%v, %v)", capturedBackup, dropped, err)
			}
			if _, err := siblingMgr.CreateCollection(&collections.CollectionMeta{
				Name:    capturedBackup,
				Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("expected reclaimed backup name %q to be free for reuse, got CreateCollection err=%v", capturedBackup, err)
			}
		})
	}
}

func TestDocAlter_RLSTableAlterPreservesMultiTenantRows(t *testing.T) {
	mgr, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE rls_mt_tbl (id INT, tenant_id TEXT, val TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE rls_mt_tbl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO rls_mt_tbl (id, tenant_id, val) VALUES (1, 'tenant_a', 'a1'), (2, 'tenant_b', 'b1')`); err != nil {
		t.Fatalf("seed rls_mt_tbl: %v", err)
	}
	mgr.SetCollectionRLSPolicy("rls_mt_tbl", collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
	})

	bypassCtx := collections.WithPrincipal(ctx, collections.Principal{
		TenantID:    "tenant_a",
		SubjectID:   "admin",
		AllowBypass: true,
	})
	if _, err := db.ExecContext(bypassCtx, `ALTER TABLE rls_mt_tbl ADD COLUMN extra TEXT`); err != nil {
		t.Fatalf("ALTER rls_mt_tbl: %v", err)
	}

	// Verify both tenants' rows survived and remain isolated under RLS.
	tenantACtx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "tenant_a"})
	tenantBCtx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "tenant_b"})
	var valA, valB string
	if err := db.QueryRowContext(tenantACtx, `SELECT val FROM rls_mt_tbl WHERE id = 1`).Scan(&valA); err != nil || valA != "a1" {
		t.Fatalf("tenant_a row = (%q, %v), want a1", valA, err)
	}
	if err := db.QueryRowContext(tenantBCtx, `SELECT val FROM rls_mt_tbl WHERE id = 2`).Scan(&valB); err != nil || valB != "b1" {
		t.Fatalf("tenant_b row = (%q, %v), want b1", valB, err)
	}
	var leakCount int
	if err := db.QueryRowContext(tenantACtx, `SELECT COUNT(*) FROM rls_mt_tbl WHERE tenant_id = 'tenant_b'`).Scan(&leakCount); err != nil || leakCount != 0 {
		t.Fatalf("tenant_a saw %d tenant_b rows (err=%v), want 0", leakCount, err)
	}
}

func TestDocAlter_AutocommitAndTxDomainDefaultNotNullParity(t *testing.T) {
	_, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE DOMAIN status_dom AS TEXT DEFAULT 'active'`); err != nil {
		t.Fatalf("CREATE DOMAIN: %v", err)
	}
	for _, tc := range []struct {
		name  string
		table string
		inTxn bool
	}{
		{"autocommit", "doc_dom_auto", false},
		{"transaction", "doc_dom_tx", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := db.ExecContext(ctx, `CREATE TABLE `+tc.table+` (id INT PRIMARY KEY) ENGINE = document WITH (document_format = 'json')`); err != nil {
				t.Fatalf("CREATE TABLE %s: %v", tc.table, err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO `+tc.table+` (id) VALUES (1)`); err != nil {
				t.Fatalf("INSERT %s: %v", tc.table, err)
			}
			if tc.inTxn {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `ALTER TABLE `+tc.table+` ADD COLUMN st status_dom NOT NULL`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("tx ALTER ADD COLUMN domain NOT NULL: %v", err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatalf("Commit: %v", err)
				}
			} else {
				if _, err := db.ExecContext(ctx, `ALTER TABLE `+tc.table+` ADD COLUMN st status_dom NOT NULL`); err != nil {
					t.Fatalf("autocommit ALTER ADD COLUMN domain NOT NULL: %v", err)
				}
			}
			var got string
			if err := db.QueryRowContext(ctx, `SELECT st FROM `+tc.table+` WHERE id = 1`).Scan(&got); err != nil {
				t.Fatalf("SELECT st: %v", err)
			}
			if got != "active" {
				t.Fatalf("%s backfilled st = %q, want active", tc.name, got)
			}
		})
	}

	// Autocommit domain-default backfill across BSON, template-v1 (preserving
	// native byte fields), and raw JSON (preserving untouched bytes/escapes).
	t.Run("autocommit_bson_templatev1_rawjson_preservation", func(t *testing.T) {
		mgr, db2, cleanup2 := openDocAlterTestDB(t, false)
		defer cleanup2()
		if _, err := db2.ExecContext(ctx, `CREATE DOMAIN st_dom AS TEXT DEFAULT 'ready'`); err != nil {
			t.Fatalf("CREATE DOMAIN st_dom: %v", err)
		}

		// 1. BSON table: backfills NOT NULL domain default and preserves unrelated BSON types.
		if _, err := db2.ExecContext(ctx, `CREATE TABLE doc_dom_bson (id INT NOT NULL) ENGINE = document WITH (document_format = 'bson')`); err != nil {
			t.Fatalf("CREATE doc_dom_bson: %v", err)
		}
		bsonCol, err := mgr.OpenCollection("doc_dom_bson")
		if err != nil {
			t.Fatalf("OpenCollection doc_dom_bson: %v", err)
		}
		origBSON, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "raw_bin", Value: []byte{0xDE, 0xAD, 0xBE, 0xEF}},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		if _, err := bsonCol.Insert([]byte("b1"), origBSON); err != nil {
			t.Fatalf("Insert doc_dom_bson: %v", err)
		}
		if _, err := db2.ExecContext(ctx, `ALTER TABLE doc_dom_bson ADD COLUMN st st_dom NOT NULL`); err != nil {
			t.Fatalf("autocommit BSON ALTER ADD COLUMN st_dom NOT NULL: %v", err)
		}
		var bsonSt string
		if err := db2.QueryRowContext(ctx, `SELECT st FROM doc_dom_bson WHERE id = 1`).Scan(&bsonSt); err != nil || bsonSt != "ready" {
			t.Fatalf("BSON backfilled st = (%q, %v), want ready", bsonSt, err)
		}
		reopenBSON, err := mgr.OpenCollection("doc_dom_bson")
		if err != nil {
			t.Fatalf("reopen doc_dom_bson: %v", err)
		}
		afterBSON, err := reopenBSON.Get([]byte("b1"))
		if err != nil {
			t.Fatalf("Get doc_dom_bson: %v", err)
		}
		sub, binVal, ok := bson.Raw(afterBSON).Lookup("raw_bin").BinaryOK()
		if !ok || sub != 0 {
			t.Fatalf("BSON raw_bin lost binary type after autocommit ALTER (ok=%v sub=%d)", ok, sub)
		}
		if !bytes.Equal(binVal, []byte{0xDE, 0xAD, 0xBE, 0xEF}) {
			t.Fatalf("BSON raw_bin bytes = %x, want deadbeef", binVal)
		}

		// 2. Template-v1 table: preserves native byte field type (not coerced to base64 string).
		if _, err := db2.ExecContext(ctx, `CREATE TABLE doc_dom_tv1 (id INT NOT NULL) ENGINE = document WITH (document_format = 'template-v1')`); err != nil {
			t.Fatalf("CREATE doc_dom_tv1: %v", err)
		}
		tv1Col, err := mgr.OpenCollection("doc_dom_tv1")
		if err != nil {
			t.Fatalf("OpenCollection doc_dom_tv1: %v", err)
		}
		var enc collections.TemplateV1Encoder
		tv1Doc, err := enc.EncodeDocument([]string{"id", "payload"}, []any{int64(1), []byte{0x01, 0x02, 0xFF}})
		if err != nil {
			t.Fatalf("EncodeDocument tv1: %v", err)
		}
		if _, err := tv1Col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("t1")}, [][]byte{tv1Doc}, &enc); err != nil {
			t.Fatalf("InsertBatchWithTemplateV1Encoder: %v", err)
		}
		if _, err := db2.ExecContext(ctx, `ALTER TABLE doc_dom_tv1 ADD COLUMN st st_dom NOT NULL`); err != nil {
			t.Fatalf("autocommit template-v1 ALTER ADD COLUMN st_dom NOT NULL: %v", err)
		}
		var tv1St string
		if err := db2.QueryRowContext(ctx, `SELECT st FROM doc_dom_tv1 WHERE id = 1`).Scan(&tv1St); err != nil || tv1St != "ready" {
			t.Fatalf("template-v1 backfilled st = (%q, %v), want ready", tv1St, err)
		}
		reopenTV1, err := mgr.OpenCollection("doc_dom_tv1")
		if err != nil {
			t.Fatalf("reopen doc_dom_tv1: %v", err)
		}
		afterTV1, err := reopenTV1.Get([]byte("t1"))
		if err != nil {
			t.Fatalf("Get doc_dom_tv1: %v", err)
		}
		proj, err := reopenTV1.NewRowFieldProjector([]string{"payload"}, collections.RowFieldProjectorOptions{})
		if err != nil {
			t.Fatalf("NewRowFieldProjector: %v", err)
		}
		defer func() { _ = proj.Close() }()
		vals := make([]collections.ProjectedScalar, 1)
		if _, err := proj.Extract(afterTV1, vals); err != nil {
			t.Fatalf("Extract: %v", err)
		}
		if vals[0].Kind != collections.ProjectedScalarBytes || !bytes.Equal(vals[0].Bytes, []byte{0x01, 0x02, 0xFF}) {
			t.Fatalf("template-v1 payload lost native bytes after autocommit ALTER: got %+v", vals)
		}

		// 3. Raw JSON table: preserves untouched raw JSON fields (duplicate keys & unpaired escapes).
		if _, err := db2.ExecContext(ctx, `CREATE TABLE doc_dom_rawjson (id INT NOT NULL) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE doc_dom_rawjson: %v", err)
		}
		rjCol, err := mgr.OpenCollection("doc_dom_rawjson")
		if err != nil {
			t.Fatalf("OpenCollection doc_dom_rawjson: %v", err)
		}
		rawOrig := []byte(`{"id":1,"dup":1,"dup":2,"esc":"\ud800"}`)
		if _, err := rjCol.Insert([]byte("j1"), rawOrig); err != nil {
			t.Fatalf("Insert doc_dom_rawjson: %v", err)
		}
		if _, err := db2.ExecContext(ctx, `ALTER TABLE doc_dom_rawjson ADD COLUMN st st_dom NOT NULL`); err != nil {
			t.Fatalf("autocommit JSON ALTER ADD COLUMN st_dom NOT NULL: %v", err)
		}
		reopenRJ, err := mgr.OpenCollection("doc_dom_rawjson")
		if err != nil {
			t.Fatalf("reopen doc_dom_rawjson: %v", err)
		}
		afterRJ, err := reopenRJ.Get([]byte("j1"))
		if err != nil {
			t.Fatalf("Get doc_dom_rawjson: %v", err)
		}
		if !bytes.Contains(afterRJ, []byte(`"dup":1,"dup":2,"esc":"\ud800"`)) || !bytes.Contains(afterRJ, []byte(`"st":"ready"`)) {
			t.Fatalf("autocommit JSON ALTER rewrote untouched fields: got %s", string(afterRJ))
		}

		// 4. Deeply nested sibling (>1024 nesting depth) survives both autocommit and explicit-tx domain backfill.
		deepVal := strings.Repeat("[", 1100) + "1" + strings.Repeat("]", 1100)
		deepDoc := []byte(`{"id":1,"deep":` + deepVal + `}`)
		if _, err := db2.ExecContext(ctx, `CREATE TABLE doc_dom_deepjson (id INT NOT NULL) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE doc_dom_deepjson: %v", err)
		}
		djCol, err := mgr.OpenCollection("doc_dom_deepjson")
		if err != nil {
			t.Fatalf("OpenCollection doc_dom_deepjson: %v", err)
		}
		if _, err := djCol.Insert([]byte("d1"), deepDoc); err != nil {
			t.Fatalf("Insert doc_dom_deepjson: %v", err)
		}
		if _, err := db2.ExecContext(ctx, `ALTER TABLE doc_dom_deepjson ADD COLUMN st1 st_dom NOT NULL`); err != nil {
			t.Fatalf("autocommit ALTER with >1024-deep sibling: %v", err)
		}
		txDeep, err := db2.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx txDeep: %v", err)
		}
		if _, err := txDeep.ExecContext(ctx, `ALTER TABLE doc_dom_deepjson ADD COLUMN st2 st_dom NOT NULL`); err != nil {
			_ = txDeep.Rollback()
			t.Fatalf("explicit-tx ALTER with >1024-deep sibling: %v", err)
		}
		if err := txDeep.Commit(); err != nil {
			t.Fatalf("txDeep Commit: %v", err)
		}
		reopenDJ, err := mgr.OpenCollection("doc_dom_deepjson")
		if err != nil {
			t.Fatalf("reopen doc_dom_deepjson: %v", err)
		}
		afterDJ, err := reopenDJ.Get([]byte("d1"))
		if err != nil {
			t.Fatalf("Get doc_dom_deepjson: %v", err)
		}
		if !bytes.Contains(afterDJ, []byte(deepVal)) || !bytes.Contains(afterDJ, []byte(`"st1":"ready"`)) || !bytes.Contains(afterDJ, []byte(`"st2":"ready"`)) {
			t.Fatalf("deep JSON sibling or domain defaults missing after backfill: len=%d", len(afterDJ))
		}

		// 5. Codex P1 + autoreview regressions:
		//    - tx-only ALTER ADD COLUMN with a domain type counts staged
		//      reservedTypesCollection writes in hasOtherCommittedWork so an
		//      ambiguous post-publication error without CommitPublicationAccepted
		//      does NOT reverse the catalog swap while leaving published bindings;
		//    - type-catalog cache is invalidated immediately on swap publication
		//      even when pre-warmed with cached absence of bindings;
		//    - built-in drop-and-recreate on a DB with no _treedb_sql_types
		//      collection succeeds cleanly as a confirmed absent no-op.
		if _, err := db2.ExecContext(ctx, `CREATE DOMAIN pos_score_dom AS INT DEFAULT 7 CHECK (VALUE > 0)`); err != nil {
			t.Fatalf("CREATE DOMAIN pos_score_dom: %v", err)
		}
		if _, err := db2.ExecContext(ctx, `CREATE TABLE doc_dom_ambig (id INT NOT NULL) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE doc_dom_ambig: %v", err)
		}
		// Pre-warm the type-catalog cache with cached absence of bindings for doc_dom_ambig.
		if _, err := db2.ExecContext(ctx, `INSERT INTO doc_dom_ambig (id) VALUES (1)`); err != nil {
			t.Fatalf("INSERT doc_dom_ambig: %v", err)
		}
		txDomAmbig, err := db2.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx txDomAmbig: %v", err)
		}
		if _, err := txDomAmbig.ExecContext(ctx, `ALTER TABLE doc_dom_ambig ADD COLUMN score pos_score_dom NOT NULL`); err != nil {
			_ = txDomAmbig.Rollback()
			t.Fatalf("txDomAmbig ALTER ADD COLUMN pos_score_dom: %v", err)
		}
		restoreHook := tdbsql.SetSwapCollectionsAfterPublishErrHookForTest(func(_ []collections.CollectionSwapSpec) (collections.SwapCollectionsResult, error) {
			return collections.SwapCollectionsResult{Published: true}, collections.ErrCommitAmbiguous
		})
		commitErr := txDomAmbig.Commit()
		restoreHook()
		if !errors.Is(commitErr, collections.ErrCommitAmbiguous) {
			t.Fatalf("txDomAmbig.Commit() = %v, want ErrCommitAmbiguous", commitErr)
		}
		// Because storage publication happened alongside reservedTypesCollection writes,
		// the swap MUST remain installed and the type-catalog cache MUST be invalidated.
		var gotScore int
		if err := db2.QueryRowContext(ctx, `SELECT score FROM doc_dom_ambig WHERE id = 1`).Scan(&gotScore); err != nil {
			t.Fatalf("SELECT score after ambiguous published domain swap (swap erroneously reversed?): %v", err)
		}
		if gotScore != 7 {
			t.Fatalf("score after ambiguous published domain swap = %d, want 7", gotScore)
		}
		if _, err := db2.ExecContext(ctx, `INSERT INTO doc_dom_ambig (id, score) VALUES (2, -5)`); err == nil {
			t.Fatalf("expected domain CHECK constraint to reject score=-5 after published domain swap")
		}

		// Built-in drop-and-recreate in a fresh DB that has never created _treedb_sql_types.
		_, dbNoTypes, cleanNoTypes := openDocAlterTestDB(t, false)
		defer cleanNoTypes()
		if _, err := dbNoTypes.ExecContext(ctx, `CREATE TABLE plain_swap_tbl (id INT NOT NULL) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE plain_swap_tbl: %v", err)
		}
		txPlain, err := dbNoTypes.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx txPlain: %v", err)
		}
		if _, err := txPlain.ExecContext(ctx, `DROP TABLE plain_swap_tbl`); err != nil {
			_ = txPlain.Rollback()
			t.Fatalf("DROP plain_swap_tbl: %v", err)
		}
		if _, err := txPlain.ExecContext(ctx, `CREATE TABLE plain_swap_tbl (id INT NOT NULL, note TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			_ = txPlain.Rollback()
			t.Fatalf("recreate plain_swap_tbl: %v", err)
		}
		if err := txPlain.Commit(); err != nil {
			t.Fatalf("txPlain Commit on DB without _treedb_sql_types: %v", err)
		}
	})
}

func TestDocAlter_SameTxTemplateV1BackfillUniqueIndexOnConflictAndReturning(t *testing.T) {
	_, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()
	ctx := context.Background()

	// 1. CREATE UNIQUE INDEX (success & duplicate rejection), ON CONFLICT DO NOTHING / DO UPDATE
	//    (both secondary unique index and PK with direct JSONB copy), and UPDATE/DELETE RETURNING
	//    all operate cleanly on backfilled template-v1 rows staged in the same transaction.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN tv1_bf_tag_dom AS TEXT DEFAULT 'bf'`); err != nil {
		t.Fatalf("CREATE DOMAIN tv1_bf_tag_dom: %v", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `CREATE TABLE tv1_bf (id INT PRIMARY KEY, code TEXT, payload JSONB, payload_copy JSONB) ENGINE = document WITH (document_format = 'template-v1')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("CREATE tv1_bf: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO tv1_bf (id, code, payload) VALUES (1, 'c1', '{"k":1}'), (2, 'c2', '{"k":2}')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("INSERT tv1_bf: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE tv1_bf ADD COLUMN tag tv1_bf_tag_dom`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ALTER tv1_bf ADD COLUMN tag: %v", err)
	}

	// 1a. CREATE UNIQUE INDEX succeeds on distinct backfilled rows.
	if _, err := tx.ExecContext(ctx, `CREATE UNIQUE INDEX idx_tv1_bf_code ON tv1_bf (code)`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("CREATE UNIQUE INDEX on backfilled tv1_bf: %v", err)
	}
	// 1b. CREATE UNIQUE INDEX rejects duplicate column values on backfilled rows.
	if _, err := tx.ExecContext(ctx, `CREATE UNIQUE INDEX idx_tv1_bf_tag_dup ON tv1_bf (tag)`); err == nil {
		_ = tx.Rollback()
		t.Fatalf("expected CREATE UNIQUE INDEX on duplicate backfilled tag column to fail")
	}

	// 1c. ON CONFLICT DO NOTHING against secondary unique index.
	if _, err := tx.ExecContext(ctx, `INSERT INTO tv1_bf (id, code, payload, tag) VALUES (99, 'c1', '{"k":99}', 'dup') ON CONFLICT (code) DO NOTHING`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ON CONFLICT (code) DO NOTHING: %v", err)
	}
	// 1d. ON CONFLICT (code) DO UPDATE against secondary unique index.
	if _, err := tx.ExecContext(ctx, `INSERT INTO tv1_bf (id, code, payload, tag) VALUES (98, 'c2', '{"k":98}', 'up2') ON CONFLICT (code) DO UPDATE SET tag = EXCLUDED.tag`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ON CONFLICT (code) DO UPDATE: %v", err)
	}
	// 1e. ON CONFLICT (id) DO UPDATE with direct copy from existing JSONB column.
	if _, err := tx.ExecContext(ctx, `INSERT INTO tv1_bf (id, code, payload, tag) VALUES (1, 'c1', '{"k":100}', 'up1') ON CONFLICT (id) DO UPDATE SET payload_copy = tv1_bf.payload, tag = EXCLUDED.tag`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ON CONFLICT (id) DO UPDATE with direct JSONB copy: %v", err)
	}

	// 1f. UPDATE ... RETURNING declared cols and _doc on backfilled row before commit.
	var updID int
	var updTag, updCopy, updDoc string
	if err := tx.QueryRowContext(ctx, `UPDATE tv1_bf SET tag = 'upd_ret' WHERE id = 1 RETURNING id, tag, payload_copy, _doc`).Scan(&updID, &updTag, &updCopy, &updDoc); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE RETURNING on backfilled tv1_bf: %v", err)
	}
	if updID != 1 || updTag != "upd_ret" || !strings.Contains(updCopy, `"k":1`) || !strings.Contains(updDoc, `"upd_ret"`) {
		_ = tx.Rollback()
		t.Fatalf("UPDATE RETURNING got id=%d tag=%q copy=%q doc=%q", updID, updTag, updCopy, updDoc)
	}

	// 1g. DELETE ... RETURNING declared cols and _doc on backfilled row before commit.
	var delID int
	var delCode, delTag, delDoc string
	if err := tx.QueryRowContext(ctx, `DELETE FROM tv1_bf WHERE id = 2 RETURNING id, code, tag, _doc`).Scan(&delID, &delCode, &delTag, &delDoc); err != nil {
		_ = tx.Rollback()
		t.Fatalf("DELETE RETURNING on backfilled tv1_bf: %v", err)
	}
	if delID != 2 || delCode != "c2" || delTag != "up2" || !strings.Contains(delDoc, `"c2"`) {
		_ = tx.Rollback()
		t.Fatalf("DELETE RETURNING got id=%d code=%q tag=%q doc=%q", delID, delCode, delTag, delDoc)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit: %v", err)
	}
}

func TestVectorDomain_Autoreview6557045534(t *testing.T) {
	db, _ := openCachedLeafLogSQLDB(t)
	ctx := context.Background()

	// 1. Null element in JSON-text vector domain cast must be rejected.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN vec2_ar AS VECTOR(2)`); err != nil {
		t.Fatalf("CREATE DOMAIN vec2_ar: %v", err)
	}
	var dummy any
	if err := db.QueryRowContext(ctx, `SELECT CAST('[1,null]' AS vec2_ar)`).Scan(&dummy); err == nil {
		t.Fatalf("CAST('[1,null]' AS vec2_ar) succeeded (%v), want error", dummy)
	}

	// 2. Float32 overflow (1e39) must be rejected for BOTH native array and JSON text.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN vec1_ar AS VECTOR(1)`); err != nil {
		t.Fatalf("CREATE DOMAIN vec1_ar: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT CAST(ARRAY[1e39] AS vec1_ar)`).Scan(&dummy); err == nil {
		t.Fatalf("CAST(ARRAY[1e39] AS vec1_ar) succeeded (%v), want error", dummy)
	}
	if err := db.QueryRowContext(ctx, `SELECT CAST('[1e39]' AS vec1_ar)`).Scan(&dummy); err == nil {
		t.Fatalf("CAST('[1e39]' AS vec1_ar) succeeded (%v), want error", dummy)
	}

	// 3. Typed column table inherits domain vector dimension and rejects conflicting vector_dim.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN vec3_ar AS VECTOR(3)`); err != nil {
		t.Fatalf("CREATE DOMAIN vec3_ar: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE t_vec3_col (id INT, v vec3_ar) ENGINE = column`); err != nil {
		t.Fatalf("CREATE TABLE t_vec3_col without redundant vector_dim failed: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE t_vec3_conflict (id INT, v vec3_ar) ENGINE = column WITH (vector_dim = 4)`); err == nil {
		t.Fatalf("CREATE TABLE with conflicting vector_dim=4 on vec3_ar succeeded, want error")
	}

	// 4. Row-schema INSERT coerces JSON-text vector domain inputs for BOTH explicit
	//    INSERT values and omitted-column JSON-text domain defaults.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN vec2_def_ar AS VECTOR(2) DEFAULT '[1,2]'`); err != nil {
		t.Fatalf("CREATE DOMAIN vec2_def_ar: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE t_vec2_ins (id INT PRIMARY KEY, v vec2_def_ar) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE t_vec2_ins: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO t_vec2_ins (id, v) VALUES (1, '[3,4]')`); err != nil {
		t.Fatalf("INSERT explicit JSON-text vector domain value: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO t_vec2_ins (id) VALUES (2)`); err != nil {
		t.Fatalf("INSERT omitted-column JSON-text vector domain default: %v", err)
	}
	var cnt int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM t_vec2_ins`).Scan(&cnt); err != nil {
		t.Fatalf("SELECT COUNT(*) FROM t_vec2_ins: %v", err)
	}
	if cnt != 2 {
		t.Fatalf("t_vec2_ins count = %d, want 2", cnt)
	}

	// 5. Autoreview 6557195084 (PRRT_kwDOWSOVKs7KXUQE): preserve INT2 and INT4
	//    document-constraint declared types in SHOW CREATE TABLE round-trip.
	metaInt := collections.CollectionMeta{
		Name: "t_int2_int4_rt",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "INT", NotNull: true, PrimaryKey: true},
					{Name: "s", Type: collections.RowColInt64, DeclaredType: "INT2"},
					{Name: "n", Type: collections.RowColInt64, DeclaredType: "INT4"},
				},
			},
		},
	}
	ddl := tdbsql.FormatShowCreateTable(metaInt)
	if !strings.Contains(ddl, "SMALLINT") || !strings.Contains(ddl, "INTEGER") {
		t.Fatalf("FormatShowCreateTable lost INT2/INT4 bounds: %s", ddl)
	}
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("replay FormatShowCreateTable DDL (%s): %v", ddl, err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO t_int2_int4_rt (id, s, n) VALUES (1, 40000, 1)`); err == nil {
		t.Fatalf("expected INT2/SMALLINT overflow on s=40000 after SHOW CREATE replay")
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO t_int2_int4_rt (id, s, n) VALUES (1, 1, 3000000000)`); err == nil {
		t.Fatalf("expected INT4/INTEGER overflow on n=3000000000 after SHOW CREATE replay")
	}
}

func TestDocAlter_AmbiguousCombinedCommit_PreservesPublishedBackupRLS(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		mode := "native"
		if legacy {
			mode = "legacy"
		}
		t.Run(mode, func(t *testing.T) {
			mgr, db, _, cleanup := openDocAlterTestDBWithBackend(t, legacy)
			defer cleanup()
			ctx := collections.WithPrincipal(context.Background(), collections.Principal{
				TenantID:    "t1",
				AllowBypass: true,
			})

			if _, err := db.ExecContext(ctx, `CREATE TABLE amb_rls_a (id INT, tenant TEXT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
				t.Fatalf("CREATE amb_rls_a: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE TABLE amb_rls_b (id INT, val TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
				t.Fatalf("CREATE amb_rls_b: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO amb_rls_a (id, tenant, name) VALUES (1, 't1', 'orig_a')`); err != nil {
				t.Fatalf("seed amb_rls_a: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO amb_rls_b (id, val) VALUES (1, 'orig_b')`); err != nil {
				t.Fatalf("seed amb_rls_b: %v", err)
			}
			mgr.SetCollectionRLSPolicy("amb_rls_a", collections.RLSPolicy{
				Enabled:     true,
				TenantField: "tenant",
			})

			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `ALTER TABLE amb_rls_a ADD COLUMN extra TEXT`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("ALTER amb_rls_a: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `UPDATE amb_rls_b SET val = 'updated_b' WHERE id = 1`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("UPDATE amb_rls_b: %v", err)
			}

			var capturedBackup string
			restore := tdbsql.SetSwapCollectionsAfterPublishErrHookForTest(func(swaps []collections.CollectionSwapSpec) (collections.SwapCollectionsResult, error) {
				if len(swaps) > 0 {
					capturedBackup = swaps[0].Backup
				}
				return collections.SwapCollectionsResult{Ambiguous: true}, collections.ErrCommitAmbiguous
			})
			defer restore()

			if err := tx.Commit(); !errors.Is(err, collections.ErrCommitAmbiguous) {
				t.Fatalf("tx.Commit err = %v, want ErrCommitAmbiguous", err)
			}
			if capturedBackup == "" {
				t.Fatalf("expected captured backup name")
			}
			// Because the swap actually published, ReconcileAmbiguousSwapNoInstall
			// must leave the backup's preserved RLS policy intact.
			if pol := mgr.CollectionRLSPolicy(capturedBackup); !pol.Enabled || pol.TenantField != "tenant" {
				t.Fatalf("published ambiguous backup %q RLS = %+v, want enabled tenant policy", capturedBackup, pol)
			}
		})
	}
}

func TestDocAlter_SameTxDropCreateTemplateV1BackfillPKJoinReadsDoc(t *testing.T) {
	_, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()
	ctx := context.Background()

	// Committed predecessor qualifies the PK-join point lookup path even after
	// same-transaction DROP + CREATE recreates the table as staged-created.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN tv1_rc_tag_dom AS TEXT DEFAULT 'bf_tag'`); err != nil {
		t.Fatalf("CREATE DOMAIN tv1_rc_tag_dom: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE tv1_recreate_join (id INT PRIMARY KEY, name TEXT) ENGINE = document WITH (document_format = 'template-v1')`); err != nil {
		t.Fatalf("CREATE predecessor tv1_recreate_join: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO tv1_recreate_join (id, name) VALUES (1, 'old')`); err != nil {
		t.Fatalf("INSERT predecessor: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE tv1_join_src (id INT PRIMARY KEY, note TEXT) ENGINE = document WITH (document_format = 'template-v1')`); err != nil {
		t.Fatalf("CREATE tv1_join_src: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO tv1_join_src (id, note) VALUES (1, 'from_src'), (2, 'from_src_2')`); err != nil {
		t.Fatalf("INSERT tv1_join_src: %v", err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `DROP TABLE tv1_recreate_join`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("DROP tv1_recreate_join: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `CREATE TABLE tv1_recreate_join (id INT PRIMARY KEY, name TEXT, out_val TEXT) ENGINE = document WITH (document_format = 'template-v1')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("recreate tv1_recreate_join: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO tv1_recreate_join (id, name) VALUES (1, 'new_one'), (2, 'new_two')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("INSERT recreated tv1_recreate_join: %v", err)
	}
	// Backfill stages TD1I/TD1H envelopes and deletes stagedTemplateJSON overlays.
	if _, err := tx.ExecContext(ctx, `ALTER TABLE tv1_recreate_join ADD COLUMN tag tv1_rc_tag_dom`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ALTER ADD COLUMN tag tv1_rc_tag_dom: %v", err)
	}

	// PK-join UPDATE ... FROM reading _doc from the recreated backfilled table.
	if _, err := tx.ExecContext(ctx, `
		UPDATE tv1_recreate_join AS t
		SET out_val = JSON_EXTRACT(t._doc, '$.tag') || ':' || s.note
		FROM tv1_join_src AS s
		WHERE t.id = s.id AND JSON_EXTRACT(t._doc, '$.tag') = 'bf_tag'
	`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE FROM PK join reading _doc: %v", err)
	}

	var gotOut1, gotOut2 string
	if err := tx.QueryRowContext(ctx, `SELECT out_val FROM tv1_recreate_join WHERE id = 1`).Scan(&gotOut1); err != nil {
		_ = tx.Rollback()
		t.Fatalf("SELECT id=1: %v", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT out_val FROM tv1_recreate_join WHERE id = 2`).Scan(&gotOut2); err != nil {
		_ = tx.Rollback()
		t.Fatalf("SELECT id=2: %v", err)
	}
	if gotOut1 != "bf_tag:from_src" || gotOut2 != "bf_tag:from_src_2" {
		_ = tx.Rollback()
		t.Fatalf("UPDATE FROM PK join got (%q, %q), want (bf_tag:from_src, bf_tag:from_src_2)", gotOut1, gotOut2)
	}

	// Also verify PK-join DELETE ... USING reading _doc from the recreated table.
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM tv1_recreate_join AS t
		USING tv1_join_src AS s
		WHERE t.id = s.id AND t.id = 2 AND JSON_EXTRACT(t._doc, '$.tag') = 'bf_tag'
	`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("DELETE USING PK join reading _doc: %v", err)
	}
	var rem int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM tv1_recreate_join`).Scan(&rem); err != nil {
		_ = tx.Rollback()
		t.Fatalf("SELECT COUNT: %v", err)
	}
	if rem != 1 {
		_ = tx.Rollback()
		t.Fatalf("remaining rows after DELETE USING = %d, want 1", rem)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit: %v", err)
	}
}

func TestDocAlter_RejectsCommitWhenBackfillDomainReplacedConcurrently(t *testing.T) {
	for _, tc := range []struct {
		name   string
		engine string
	}{
		{name: "document", engine: "ENGINE = document WITH (document_format = 'json')"},
		{name: "row", engine: "ENGINE = row"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, db, cleanup := openDocAlterTestDB(t, false)
			defer cleanup()
			ctx := context.Background()

			domName := "dom_replace_" + tc.name
			tblName := "tbl_dom_replace_" + tc.name
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE DOMAIN %s AS INT DEFAULT 1 CHECK (VALUE > 0)`, domName)); err != nil {
				t.Fatalf("CREATE DOMAIN initial: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (id INT PRIMARY KEY) %s`, tblName, tc.engine)); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id) VALUES (1)`, tblName)); err != nil {
				t.Fatalf("INSERT seed: %v", err)
			}

			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			if _, err := tx.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN v %s`, tblName, domName)); err != nil {
				_ = tx.Rollback()
				t.Fatalf("ALTER TABLE ADD COLUMN: %v", err)
			}

			// Concurrent connection drops and recreates the domain with a stricter
			// constraint (VALUE > 1) before tx commits its backfilled value of 1.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`DROP DOMAIN %s`, domName)); err != nil {
				_ = tx.Rollback()
				t.Fatalf("concurrent DROP DOMAIN: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE DOMAIN %s AS INT DEFAULT 2 CHECK (VALUE > 1)`, domName)); err != nil {
				_ = tx.Rollback()
				t.Fatalf("concurrent CREATE DOMAIN stricter: %v", err)
			}

			err = tx.Commit()
			if err == nil {
				t.Fatalf("expected tx.Commit to fail when domain %q was replaced concurrently, got nil", domName)
			}
			if !errors.Is(err, collections.ErrTxnConflict) {
				t.Fatalf("tx.Commit err = %v, want ErrTxnConflict", err)
			}
		})
	}
}

func TestDocAlter_CoercedDomainValueStoredAndNumericShowCreateRoundTrip(t *testing.T) {
	// 1. PRRT_kwDOWSOVKs7KYxof: when ALTER TABLE ADD COLUMN binds a NUMERIC(4,1) domain
	//    with CHECK (VALUE = 1.2) to an existing document field 1.24, BOTH autocommit and
	//    transactional ALTER must store the coerced value (1.2) that satisfied the CHECK.
	for _, inTx := range []bool{false, true} {
		mode := "autocommit"
		if inTx {
			mode = "transactional"
		}
		t.Run("coerced_domain_value_"+mode, func(t *testing.T) {
			mgr, db, cleanup := openDocAlterTestDB(t, false)
			defer cleanup()
			ctx := context.Background()

			if _, err := db.ExecContext(ctx, `CREATE DOMAIN num41_eq12 AS NUMERIC(4,1) CHECK (VALUE = 1.2)`); err != nil {
				t.Fatalf("CREATE DOMAIN num41_eq12: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE TABLE t_dom_coerce (id INT) ENGINE = document WITH (document_format = 'json')`); err != nil {
				t.Fatalf("CREATE TABLE t_dom_coerce: %v", err)
			}
			col, err := mgr.OpenCollection("t_dom_coerce")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			if _, err := col.Insert([]byte("r1"), []byte(`{"id":1,"amt":1.24}`)); err != nil {
				t.Fatalf("Insert raw doc with amt=1.24: %v", err)
			}

			if inTx {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `ALTER TABLE t_dom_coerce ADD COLUMN amt num41_eq12`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("tx ALTER ADD COLUMN amt: %v", err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatalf("tx Commit: %v", err)
				}
			} else {
				if _, err := db.ExecContext(ctx, `ALTER TABLE t_dom_coerce ADD COLUMN amt num41_eq12`); err != nil {
					t.Fatalf("autocommit ALTER ADD COLUMN amt: %v", err)
				}
			}

			var got float64
			if err := db.QueryRowContext(ctx, `SELECT amt FROM t_dom_coerce WHERE id = 1`).Scan(&got); err != nil {
				t.Fatalf("SELECT amt: %v", err)
			}
			if got != 1.2 {
				t.Fatalf("stored amt after %s ALTER = %v, want coerced 1.2", mode, got)
			}
		})
	}

	// 2. PRRT_kwDOWSOVKs7KYxoj + bare NUMERIC/DECIMAL: preserve NUMERIC(p,s),
	//    DECIMAL(p,s), bare NUMERIC, and bare DECIMAL across CREATE TABLE ->
	//    SHOW CREATE TABLE -> replay and pg_catalog (OID 1700 / numeric) on ENGINE = document.
	t.Run("show_create_numeric_and_decimal_roundtrip", func(t *testing.T) {
		_, db, cleanup := openDocAlterTestDB(t, false)
		defer cleanup()
		ctx := context.Background()

		if _, err := db.ExecContext(ctx, `CREATE TABLE t_num_rt (id INT PRIMARY KEY, n NUMERIC(8,2), d DECIMAL(6,1), bn NUMERIC, bd DECIMAL) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE TABLE t_num_rt: %v", err)
		}
		var tblName, showDDL string
		if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE t_num_rt`).Scan(&tblName, &showDDL); err != nil {
			t.Fatalf("SHOW CREATE TABLE t_num_rt: %v", err)
		}
		for _, want := range []string{"NUMERIC(8,2)", "DECIMAL(6,1)", "bn NUMERIC", "bd DECIMAL"} {
			if !strings.Contains(showDDL, want) {
				t.Fatalf("SHOW CREATE TABLE missing %q: %s", want, showDDL)
			}
		}
		for _, colName := range []string{"n", "d", "bn", "bd"} {
			var typID int64
			if err := db.QueryRowContext(ctx, `
				SELECT a.atttypid
				FROM pg_catalog.pg_attribute a
				JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
				WHERE c.relname = 't_num_rt' AND a.attname = $1
			`, colName).Scan(&typID); err != nil {
				t.Fatalf("pg_attribute lookup for %s: %v", colName, err)
			}
			if typID != 1700 {
				t.Fatalf("pg_attribute atttypid for %s = %d, want 1700 (numeric)", colName, typID)
			}
		}
		if _, err := db.ExecContext(ctx, `DROP TABLE t_num_rt`); err != nil {
			t.Fatalf("DROP TABLE t_num_rt: %v", err)
		}
		if _, err := db.ExecContext(ctx, showDDL); err != nil {
			t.Fatalf("replay SHOW CREATE TABLE DDL (%s): %v", showDDL, err)
		}
		var tblName2, showDDL2 string
		if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE t_num_rt`).Scan(&tblName2, &showDDL2); err != nil {
			t.Fatalf("second SHOW CREATE TABLE t_num_rt: %v", err)
		}
		if showDDL2 != showDDL {
			t.Fatalf("SHOW CREATE round-trip mismatch:\n first: %s\nsecond: %s", showDDL, showDDL2)
		}
	})

	// 3. PRRT_kwDOWSOVKs7KZXFo & PRRT_kwDOWSOVKs7KZXFw:
	//    - Adding a JSON/JSONB domain preserves exact JSON numbers outside int64/uint64
	//      (e.g. 18446744073709551617) without float64 round-trip corruption.
	//    - Adding a JSON/JSONB domain accepts and preserves exact BSON Decimal128
	//      integers above MaxInt64 (e.g. 9223372036854775808).
	for _, inTx := range []bool{false, true} {
		mode := "autocommit"
		if inTx {
			mode = "transactional"
		}
		t.Run("json_domain_preserves_exact_json_and_bson_numbers_"+mode, func(t *testing.T) {
			mgr, db, cleanup := openDocAlterTestDB(t, false)
			defer cleanup()
			ctx := context.Background()

			if _, err := db.ExecContext(ctx, `CREATE DOMAIN jdom_big AS JSON CHECK (VALUE = '18446744073709551617')`); err != nil {
				t.Fatalf("CREATE DOMAIN jdom_big: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE DOMAIN jdom_u64 AS JSON CHECK (VALUE = '9223372036854775808')`); err != nil {
				t.Fatalf("CREATE DOMAIN jdom_u64: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE TABLE t_json_exact (id INT) ENGINE = document WITH (document_format = 'json')`); err != nil {
				t.Fatalf("CREATE TABLE t_json_exact: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE TABLE t_bson_exact (id INT) ENGINE = document WITH (document_format = 'bson')`); err != nil {
				t.Fatalf("CREATE TABLE t_bson_exact: %v", err)
			}
			jCol, err := mgr.OpenCollection("t_json_exact")
			if err != nil {
				t.Fatalf("OpenCollection t_json_exact: %v", err)
			}
			if _, err := jCol.Insert([]byte("j1"), []byte(`{"id":1,"big":18446744073709551617}`)); err != nil {
				t.Fatalf("Insert t_json_exact: %v", err)
			}
			bCol, err := mgr.OpenCollection("t_bson_exact")
			if err != nil {
				t.Fatalf("OpenCollection t_bson_exact: %v", err)
			}
			dec128, err := bson.ParseDecimal128("9223372036854775808")
			if err != nil {
				t.Fatalf("ParseDecimal128: %v", err)
			}
			rawBSON, err := bson.Marshal(bson.D{
				{Key: "id", Value: int64(1)},
				{Key: "big", Value: dec128},
			})
			if err != nil {
				t.Fatalf("bson.Marshal: %v", err)
			}
			if _, err := bCol.Insert([]byte("b1"), rawBSON); err != nil {
				t.Fatalf("Insert t_bson_exact: %v", err)
			}

			if inTx {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `ALTER TABLE t_json_exact ADD COLUMN big jdom_big`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("tx ALTER t_json_exact: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `ALTER TABLE t_bson_exact ADD COLUMN big jdom_u64`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("tx ALTER t_bson_exact: %v", err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatalf("tx Commit: %v", err)
				}
			} else {
				if _, err := db.ExecContext(ctx, `ALTER TABLE t_json_exact ADD COLUMN big jdom_big`); err != nil {
					t.Fatalf("autocommit ALTER t_json_exact: %v", err)
				}
				if _, err := db.ExecContext(ctx, `ALTER TABLE t_bson_exact ADD COLUMN big jdom_u64`); err != nil {
					t.Fatalf("autocommit ALTER t_bson_exact: %v", err)
				}
			}

			// Verify original JSON bytes still hold exact 18446744073709551617 (not 1.8446744073709552e+19).
			jCol2, err := mgr.OpenCollection("t_json_exact")
			if err != nil {
				t.Fatalf("reopen t_json_exact: %v", err)
			}
			gotJSON, found, err := jCol2.GetInto([]byte("j1"), nil)
			if err != nil || !found {
				t.Fatalf("GetInto j1: found=%v err=%v", found, err)
			}
			if !strings.Contains(string(gotJSON), "18446744073709551617") {
				t.Fatalf("%s ALTER corrupted exact JSON number: got %s", mode, string(gotJSON))
			}

			// Verify original BSON Decimal128 value is still preserved intact.
			bCol2, err := mgr.OpenCollection("t_bson_exact")
			if err != nil {
				t.Fatalf("reopen t_bson_exact: %v", err)
			}
			gotBSON, found, err := bCol2.GetInto([]byte("b1"), nil)
			if err != nil || !found {
				t.Fatalf("GetInto b1: found=%v err=%v", found, err)
			}
			rv := bson.Raw(gotBSON).Lookup("big")
			gotDec, ok := rv.Decimal128OK()
			if !ok || gotDec.String() != "9223372036854775808" {
				t.Fatalf("%s ALTER did not preserve BSON Decimal128: type=%v val=%q", mode, rv.Type, gotDec.String())
			}
		})
	}

	// 4. PRRT_kwDOWSOVKs7KaJv3: adopting an existing JSON base64 BYTEA field into a
	//    BYTEA domain must decode the stored base64 bytes before running domain casts
	//    and CHECKs, and must NOT double-encode "YWJj" into "WVdKag==".
	for _, inTx := range []bool{false, true} {
		mode := "autocommit"
		if inTx {
			mode = "transactional"
		}
		t.Run("bytea_domain_decodes_existing_json_storage_"+mode, func(t *testing.T) {
			mgr, db, cleanup := openDocAlterTestDB(t, false)
			defer cleanup()
			ctx := context.Background()

			if _, err := db.ExecContext(ctx, `CREATE DOMAIN bin3 AS BYTEA CHECK (octet_length(VALUE) = 3)`); err != nil {
				t.Fatalf("CREATE DOMAIN bin3: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE DOMAIN bin4 AS BYTEA CHECK (octet_length(VALUE) = 4)`); err != nil {
				t.Fatalf("CREATE DOMAIN bin4: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE TABLE t_bin_dom (id INT) ENGINE = document WITH (document_format = 'json')`); err != nil {
				t.Fatalf("CREATE TABLE t_bin_dom: %v", err)
			}
			col, err := mgr.OpenCollection("t_bin_dom")
			if err != nil {
				t.Fatalf("OpenCollection t_bin_dom: %v", err)
			}
			if _, err := col.Insert([]byte("b1"), []byte(`{"id":1,"bin":"YWJj"}`)); err != nil {
				t.Fatalf("Insert t_bin_dom: %v", err)
			}

			// bin4 (octet_length = 4) must REJECT "YWJj" (which decodes to 3 bytes "abc", not 4 literal ASCII bytes).
			if inTx {
				txBad, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx bad: %v", err)
				}
				if _, err := txBad.ExecContext(ctx, `ALTER TABLE t_bin_dom ADD COLUMN bin bin4`); err == nil {
					_ = txBad.Rollback()
					t.Fatalf("tx ALTER with bin4 unexpectedly accepted 3-byte base64 value YWJj")
				}
				_ = txBad.Rollback()
			} else {
				if _, err := db.ExecContext(ctx, `ALTER TABLE t_bin_dom ADD COLUMN bin bin4`); err == nil {
					t.Fatalf("autocommit ALTER with bin4 unexpectedly accepted 3-byte base64 value YWJj")
				}
			}

			if inTx {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				if _, err := tx.ExecContext(ctx, `ALTER TABLE t_bin_dom ADD COLUMN bin bin3`); err != nil {
					_ = tx.Rollback()
					t.Fatalf("tx ALTER ADD COLUMN bin: %v", err)
				}
				if err := tx.Commit(); err != nil {
					t.Fatalf("tx Commit: %v", err)
				}
			} else {
				if _, err := db.ExecContext(ctx, `ALTER TABLE t_bin_dom ADD COLUMN bin bin3`); err != nil {
					t.Fatalf("autocommit ALTER ADD COLUMN bin: %v", err)
				}
			}

			// Verify stored JSON still holds base64 "YWJj" (3 bytes "abc"), NOT double-encoded "WVdKag==".
			col2, err := mgr.OpenCollection("t_bin_dom")
			if err != nil {
				t.Fatalf("reopen t_bin_dom: %v", err)
			}
			gotRaw, found, err := col2.GetInto([]byte("b1"), nil)
			if err != nil || !found {
				t.Fatalf("GetInto b1: found=%v err=%v", found, err)
			}
			if !strings.Contains(string(gotRaw), `"YWJj"`) || strings.Contains(string(gotRaw), `"WVdKag=="`) {
				t.Fatalf("%s ALTER BYTEA domain corrupted stored JSON: %s", mode, string(gotRaw))
			}
		})
	}

	// 5. CodeRabbit 652b3baf + treedb-autoreview 6560540431 regressions:
	//    - PRRT_kwDOWSOVKs7KdVUx: reject ambiguous duplicate JSON keys at the
	//      altered column path across autocommit and transactional ALTER so
	//      validation, SELECT, ordered lookup, RLS full scan, and backfill all
	//      agree on the exact same value.
	//    - PRRT_kwDOWSOVKs7KabJW: JSON domain default returning a JSON string preserves string type.
	//    - PRRT_kwDOWSOVKs7KabJb: AllowBypass DDL in a tx does NOT leak bypass to later SELECTs.
	t.Run("duplicate_json_keys_rejected_consistently", func(t *testing.T) {
		for _, inTx := range []bool{false, true} {
			mode := "autocommit"
			if inTx {
				mode = "transactional"
			}
			t.Run(mode, func(t *testing.T) {
				mgr, db, cleanup := openDocAlterTestDB(t, false)
				defer cleanup()
				ctx := context.Background()

				if _, err := db.ExecContext(ctx, `CREATE DOMAIN pos_i AS INT CHECK (VALUE > 0)`); err != nil {
					t.Fatalf("CREATE DOMAIN pos_i: %v", err)
				}
				for _, tbl := range []string{"t_dup_first_ok", "t_dup_first_bad", "t_unambig_ok"} {
					if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (id INT) ENGINE = document WITH (document_format = 'json')`, tbl)); err != nil {
						t.Fatalf("CREATE TABLE %s: %v", tbl, err)
					}
				}
				firstOkCol, _ := mgr.OpenCollection("t_dup_first_ok")
				firstBadCol, _ := mgr.OpenCollection("t_dup_first_bad")
				unambigCol, _ := mgr.OpenCollection("t_unambig_ok")
				// Both duplicate-key orders are ambiguous across first-match vs last-match SQL read paths and must be rejected.
				_, _ = firstOkCol.Insert([]byte("k1"), []byte(`{"id":1,"x":7,"x":-1}`))
				_, _ = firstBadCol.Insert([]byte("k1"), []byte(`{"id":1,"x":-1,"x":7}`))
				_, _ = unambigCol.Insert([]byte("k1"), []byte(`{"id":1,"tenant":"t1","x":7}`))

				runAlter := func(tbl string) error {
					q := "ALTER TABLE " + tbl + " ADD COLUMN x pos_i"
					if !inTx {
						_, err := db.ExecContext(ctx, q)
						return err
					}
					tx, err := db.BeginTx(ctx, nil)
					if err != nil {
						return err
					}
					if _, err := tx.ExecContext(ctx, q); err != nil {
						_ = tx.Rollback()
						return err
					}
					return tx.Commit()
				}
				if err := runAlter("t_dup_first_ok"); err == nil {
					t.Fatalf("%s ALTER t_dup_first_ok (x=7, x=-1) unexpectedly succeeded", mode)
				}
				if err := runAlter("t_dup_first_bad"); err == nil {
					t.Fatalf("%s ALTER t_dup_first_bad (x=-1, x=7) unexpectedly succeeded", mode)
				}
				if err := runAlter("t_unambig_ok"); err != nil {
					t.Fatalf("%s ALTER t_unambig_ok (x=7) failed: %v", mode, err)
				}
				var got int64
				if err := db.QueryRowContext(ctx, `SELECT x FROM t_unambig_ok WHERE id = 1`).Scan(&got); err != nil || got != 7 {
					t.Fatalf("%s SELECT x from t_unambig_ok = (%d, %v), want (7, nil)", mode, got, err)
				}
				mgr.SetCollectionRLSPolicy("t_unambig_ok", collections.RLSPolicy{Enabled: true, TenantField: "tenant"})
				tenantCtx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "t1"})
				var gotRLS int64
				if err := db.QueryRowContext(tenantCtx, `SELECT x FROM t_unambig_ok WHERE id = 1`).Scan(&gotRLS); err != nil || gotRLS != 7 {
					t.Fatalf("%s RLS SELECT x from t_unambig_ok = (%d, %v), want (7, nil)", mode, gotRLS, err)
				}
			})
		}
	})

	t.Run("json_domain_default_preserves_string_provenance", func(t *testing.T) {
		_, db, cleanup := openDocAlterTestDB(t, false)
		defer cleanup()
		ctx := context.Background()

		if _, err := db.ExecContext(ctx, `CREATE DOMAIN jdom_str AS JSON DEFAULT JSON_EXTRACT('{"x":"123"}', '$.x')`); err != nil {
			t.Fatalf("CREATE DOMAIN jdom_str: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN jdom_hello AS JSON DEFAULT JSON_EXTRACT('{"x":"hello"}', '$.x')`); err != nil {
			t.Fatalf("CREATE DOMAIN jdom_hello: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE TABLE t_jdom_def (id INT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE TABLE t_jdom_def: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO t_jdom_def (id) VALUES (1)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}
		if _, err := db.ExecContext(ctx, `ALTER TABLE t_jdom_def ADD COLUMN s jdom_str`); err != nil {
			t.Fatalf("ALTER ADD s jdom_str: %v", err)
		}
		if _, err := db.ExecContext(ctx, `ALTER TABLE t_jdom_def ADD COLUMN h jdom_hello`); err != nil {
			t.Fatalf("ALTER ADD h jdom_hello: %v", err)
		}
		var docStr string
		if err := db.QueryRowContext(ctx, `SELECT CAST(_doc AS TEXT) FROM t_jdom_def WHERE id = 1`).Scan(&docStr); err != nil {
			t.Fatalf("SELECT _doc: %v", err)
		}
		if !strings.Contains(docStr, `"s":"123"`) || !strings.Contains(docStr, `"h":"hello"`) {
			t.Fatalf("JSON domain defaults lost string provenance: %s", docStr)
		}
	})

	t.Run("ddl_rls_bypass_does_not_leak_to_later_data_statements", func(t *testing.T) {
		mgr, db, cleanup := openDocAlterTestDB(t, false)
		defer cleanup()
		ctx := context.Background()

		if _, err := db.ExecContext(ctx, `CREATE TABLE t_rls_ddl_scope (id INT, tenant TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO t_rls_ddl_scope (id, tenant) VALUES (1, 't1'), (2, 't2')`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}
		mgr.SetCollectionRLSPolicy("t_rls_ddl_scope", collections.RLSPolicy{Enabled: true, TenantField: "tenant"})

		bypassCtx := collections.WithPrincipal(ctx, collections.Principal{AllowBypass: true})
		tenant1Ctx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "t1"})

		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Rollback() }()

		// Before DDL: principal-less SELECT must fail with missing principal.
		var cnt int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM t_rls_ddl_scope`).Scan(&cnt); err == nil {
			t.Fatalf("principal-less SELECT before DDL unexpectedly succeeded: cnt=%d", cnt)
		}
		// Run DDL with AllowBypass principal.
		if _, err := tx.ExecContext(bypassCtx, `ALTER TABLE t_rls_ddl_scope ADD COLUMN extra TEXT`); err != nil {
			t.Fatalf("ALTER TABLE with AllowBypass: %v", err)
		}
		// After DDL: principal-less SELECT must STILL fail!
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM t_rls_ddl_scope`).Scan(&cnt); err == nil {
			t.Fatalf("principal-less SELECT after AllowBypass DDL leaked bypass: cnt=%d", cnt)
		}
		// Tenant-only SELECT must ALSO be rejected rather than inheriting unrestricted AllowBypass access.
		if err := tx.QueryRowContext(tenant1Ctx, `SELECT COUNT(*) FROM t_rls_ddl_scope`).Scan(&cnt); !errors.Is(err, collections.ErrRLSMissingPrincipal) {
			t.Fatalf("tenant1 SELECT after AllowBypass DDL got (cnt=%d, err=%v), want ErrRLSMissingPrincipal", cnt, err)
		}
		// Commit must still succeed cleanly.
		if err := tx.Commit(); err != nil {
			t.Fatalf("tx.Commit after AllowBypass DDL: %v", err)
		}
	})

	t.Run("autoreview_6560255980_bson_decimal128_dotted_path_and_json_string_domain", func(t *testing.T) {
		mgr, db, cleanup := openDocAlterTestDB(t, false)
		defer cleanup()
		ctx := context.Background()

		// 1. PRRT_kwDOWSOVKs7Kc1Lk: BSON Decimal128 (top-level fractional/large and nested
		//    inside array/object) passes JSON domain ADD COLUMN in both autocommit and txn ALTER.
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN jdom_any AS JSON CHECK (VALUE IS NOT NULL)`); err != nil {
			t.Fatalf("CREATE DOMAIN jdom_any: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "t_bson_dec128_auto",
			Options: collections.CollectionOptions{Engine: collections.EngineDocument, DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection t_bson_dec128_auto: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "t_bson_dec128_tx",
			Options: collections.CollectionOptions{Engine: collections.EngineDocument, DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection t_bson_dec128_tx: %v", err)
		}
		decFrac, err := bson.ParseDecimal128("12345678901234567890123.456")
		if err != nil {
			t.Fatalf("ParseDecimal128: %v", err)
		}
		rawDec1, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "amt", Value: decFrac},
		})
		if err != nil {
			t.Fatalf("marshal rawDec1: %v", err)
		}
		rawDec2, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(2)},
			{Key: "amt", Value: bson.D{{Key: "nested", Value: bson.A{decFrac}}}},
		})
		if err != nil {
			t.Fatalf("marshal rawDec2: %v", err)
		}
		for _, tbl := range []string{"t_bson_dec128_auto", "t_bson_dec128_tx"} {
			c, _ := mgr.OpenCollection(tbl)
			if _, err := c.Insert([]byte("1"), rawDec1); err != nil {
				t.Fatalf("Insert %s 1: %v", tbl, err)
			}
			if _, err := c.Insert([]byte("2"), rawDec2); err != nil {
				t.Fatalf("Insert %s 2: %v", tbl, err)
			}
		}
		if _, err := db.ExecContext(ctx, `ALTER TABLE t_bson_dec128_auto ADD COLUMN amt jdom_any`); err != nil {
			t.Fatalf("autocommit ALTER BSON Decimal128 JSON domain: %v", err)
		}
		txDec, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx dec128: %v", err)
		}
		if _, err := txDec.ExecContext(ctx, `ALTER TABLE t_bson_dec128_tx ADD COLUMN amt jdom_any`); err != nil {
			_ = txDec.Rollback()
			t.Fatalf("txn ALTER BSON Decimal128 JSON domain: %v", err)
		}
		if err := txDec.Commit(); err != nil {
			t.Fatalf("txn commit BSON Decimal128 JSON domain: %v", err)
		}

		// 2. PRRT_kwDOWSOVKs7Kc1Lv: extractExistingDocFieldForAlter and
		//    patchJSONDocumentSetField use identical dot-path lookup/backfill
		//    semantics (first-match at each segment, preserving {"a":{"b":7}}),
		//    while SQL ADD COLUMN continues to reject dotted column names.
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN d_int99 AS INT DEFAULT 99`); err != nil {
			t.Fatalf("CREATE DOMAIN d_int99: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "t_json_dotted_alter",
			Options: collections.CollectionOptions{Engine: collections.EngineDocument, DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection t_json_dotted_alter: %v", err)
		}
		if _, err := db.ExecContext(ctx, `ALTER TABLE t_json_dotted_alter ADD COLUMN "a.b" d_int99`); err == nil {
			t.Fatalf("expected ALTER ADD COLUMN \"a.b\" to reject dotted column name")
		}

		// 3. PRRT_kwDOWSOVKs7Kc1L0: JSON domain CHECK (VALUE = '1') rejects stored
		//    JSON string "1" during ALTER (matching INSERT) and accepts JSON number 1.
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN jdom_eq_one AS JSON CHECK (VALUE = '1')`); err != nil {
			t.Fatalf("CREATE DOMAIN jdom_eq_one: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "t_jdom_str_bad",
			Options: collections.CollectionOptions{Engine: collections.EngineDocument, DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection t_jdom_str_bad: %v", err)
		}
		badCol, _ := mgr.OpenCollection("t_jdom_str_bad")
		if _, err := badCol.Insert([]byte("b1"), []byte(`{"id":1,"v":"1"}`)); err != nil {
			t.Fatalf("Insert bad string 1: %v", err)
		}
		if _, err := db.ExecContext(ctx, `ALTER TABLE t_jdom_str_bad ADD COLUMN v jdom_eq_one`); err == nil {
			t.Fatalf("ALTER ADD COLUMN v jdom_eq_one unexpectedly accepted stored JSON string \"1\"")
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "t_jdom_num_ok",
			Options: collections.CollectionOptions{Engine: collections.EngineDocument, DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection t_jdom_num_ok: %v", err)
		}
		okCol, _ := mgr.OpenCollection("t_jdom_num_ok")
		if _, err := okCol.Insert([]byte("ok1"), []byte(`{"id":1,"v":1}`)); err != nil {
			t.Fatalf("Insert ok num 1: %v", err)
		}
		if _, err := db.ExecContext(ctx, `ALTER TABLE t_jdom_num_ok ADD COLUMN v jdom_eq_one`); err != nil {
			t.Fatalf("ALTER ADD COLUMN v jdom_eq_one rejected stored JSON number 1: %v", err)
		}
		gotOk, err := okCol.Get([]byte("ok1"))
		if err != nil || string(gotOk) != `{"id":1,"v":1}` {
			t.Fatalf("ALTER ADD COLUMN v jdom_eq_one rewrote existing doc: %q err=%v", string(gotOk), err)
		}

		// 4. PRRT_kwDOWSOVKs7KdVU3: Transactional ALTER on a native RequiresRLS
		//    collection commits cleanly when unchanged and still conflicts when
		//    mutated concurrently.
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN d_rls_tag AS TEXT DEFAULT 'ok'`); err != nil {
			t.Fatalf("CREATE DOMAIN d_rls_tag: %v", err)
		}
		rlsCols := []string{"id", "tenant"}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:        "t_native_rls_tx",
			RequiresRLS: true,
			Options: collections.CollectionOptions{
				Engine:          collections.EngineDocument,
				DocumentFormat:  collections.DocumentFormatJSON,
				DeclaredColumns: &rlsCols,
			},
		}); err != nil {
			t.Fatalf("CreateCollection t_native_rls_tx: %v", err)
		}
		mgr.SetCollectionRLSPolicy("t_native_rls_tx", collections.RLSPolicy{Enabled: true, TenantField: "tenant"})
		if meta, ok := mgr.CachedMeta("t_native_rls_tx"); !ok || !meta.RequiresRLS {
			t.Fatalf("expected RequiresRLS=true on t_native_rls_tx, meta=%+v ok=%v", meta, ok)
		}

		bypassCtx := collections.WithPrincipal(ctx, collections.Principal{AllowBypass: true})
		tenant1Ctx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "t1"})
		tenant2Ctx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "t2"})
		rlsCol, err := mgr.OpenCollection("t_native_rls_tx")
		if err != nil {
			t.Fatalf("OpenCollection t_native_rls_tx: %v", err)
		}
		if _, err := rlsCol.InsertContext(tenant1Ctx, []byte("r1"), []byte(`{"id":1,"tenant":"t1"}`)); err != nil {
			t.Fatalf("InsertContext t1: %v", err)
		}
		if _, err := rlsCol.InsertContext(tenant2Ctx, []byte("r2"), []byte(`{"id":2,"tenant":"t2"}`)); err != nil {
			t.Fatalf("InsertContext t2: %v", err)
		}

		// Unchanged native RequiresRLS collection must commit cleanly.
		txOK, err := db.BeginTx(bypassCtx, nil)
		if err != nil {
			t.Fatalf("BeginTx native RLS OK: %v", err)
		}
		if _, err := txOK.ExecContext(bypassCtx, `ALTER TABLE t_native_rls_tx ADD COLUMN tag d_rls_tag`); err != nil {
			_ = txOK.Rollback()
			t.Fatalf("txOK ALTER native RLS: %v", err)
		}
		if err := txOK.Commit(); err != nil {
			t.Fatalf("txOK Commit on unchanged native RequiresRLS collection failed: %v", err)
		}
		var tagVal string
		if err := db.QueryRowContext(tenant1Ctx, `SELECT tag FROM t_native_rls_tx WHERE id = 1`).Scan(&tagVal); err != nil || tagVal != "ok" {
			t.Fatalf("tenant1 SELECT tag = (%q, %v), want (\"ok\", nil)", tagVal, err)
		}

		// Concurrently mutated native RequiresRLS collection must still conflict on commit.
		txConflict, err := db.BeginTx(bypassCtx, nil)
		if err != nil {
			t.Fatalf("BeginTx native RLS conflict: %v", err)
		}
		if _, err := txConflict.ExecContext(bypassCtx, `ALTER TABLE t_native_rls_tx ADD COLUMN tag2 d_rls_tag`); err != nil {
			_ = txConflict.Rollback()
			t.Fatalf("txConflict ALTER native RLS: %v", err)
		}
		rlsColAfter, err := mgr.OpenCollection("t_native_rls_tx")
		if err != nil {
			_ = txConflict.Rollback()
			t.Fatalf("reopen t_native_rls_tx: %v", err)
		}
		if _, err := rlsColAfter.InsertContext(tenant1Ctx, []byte("r3"), []byte(`{"id":3,"tenant":"t1","tag":"concurrent"}`)); err != nil {
			_ = txConflict.Rollback()
			t.Fatalf("concurrent InsertContext on native RLS collection: %v", err)
		}
		if err := txConflict.Commit(); err == nil {
			t.Fatalf("txConflict Commit unexpectedly succeeded after concurrent mutation on native RequiresRLS collection")
		}

		// 5. PRRT_kwDOWSOVKs7Kdfr0: Transactional ALTER ADD COLUMN with a domain
		//    default calling to_regclass('...') must NOT deadlock on tx.mu.
		if _, err := db.ExecContext(ctx, `CREATE TABLE t_regclass_doc (id INT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE TABLE t_regclass_doc: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO t_regclass_doc (id) VALUES (1)`); err != nil {
			t.Fatalf("INSERT t_regclass_doc: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN d_regclass AS TEXT DEFAULT to_regclass('t_regclass_doc')`); err != nil {
			t.Fatalf("CREATE DOMAIN d_regclass: %v", err)
		}
		txReg, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx t_regclass_doc: %v", err)
		}
		if _, err := txReg.ExecContext(ctx, `ALTER TABLE t_regclass_doc ADD COLUMN rel d_regclass`); err != nil {
			_ = txReg.Rollback()
			t.Fatalf("txReg ALTER ADD COLUMN d_regclass: %v", err)
		}
		if err := txReg.Commit(); err != nil {
			t.Fatalf("txReg Commit: %v", err)
		}
		var relVal string
		if err := db.QueryRowContext(ctx, `SELECT rel FROM t_regclass_doc WHERE id = 1`).Scan(&relVal); err != nil || relVal == "" {
			t.Fatalf("SELECT rel = (%q, %v), want non-empty OID string from to_regclass", relVal, err)
		}

		// 6. PRRT_kwDOWSOVKs7Kdfrn: Transactional ALTER COLUMN TYPE clears stale
		//    domain bindings so SHOW CREATE emits TEXT both in-tx and post-commit.
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN d_retype_int AS INT`); err != nil {
			t.Fatalf("CREATE DOMAIN d_retype_int: %v", err)
		}
		txRetype, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx retype: %v", err)
		}
		if _, err := txRetype.ExecContext(ctx, `CREATE TABLE t_retype_dom (id INT PRIMARY KEY, v d_retype_int) ENGINE = row`); err != nil {
			_ = txRetype.Rollback()
			t.Fatalf("CREATE TABLE t_retype_dom: %v", err)
		}
		if _, err := txRetype.ExecContext(ctx, `ALTER TABLE t_retype_dom ALTER COLUMN v TYPE TEXT`); err != nil {
			_ = txRetype.Rollback()
			t.Fatalf("ALTER COLUMN v TYPE TEXT: %v", err)
		}
		var showInTxTbl, showInTxSQL string
		if err := txRetype.QueryRowContext(ctx, `SHOW CREATE TABLE t_retype_dom`).Scan(&showInTxTbl, &showInTxSQL); err != nil {
			_ = txRetype.Rollback()
			t.Fatalf("in-tx SHOW CREATE t_retype_dom: %v", err)
		}
		if strings.Contains(showInTxSQL, "d_retype_int") || !strings.Contains(showInTxSQL, "TEXT") {
			_ = txRetype.Rollback()
			t.Fatalf("in-tx SHOW CREATE kept stale domain binding: %s", showInTxSQL)
		}
		if err := txRetype.Commit(); err != nil {
			t.Fatalf("txRetype Commit: %v", err)
		}
		var showPostTbl, showPostSQL string
		if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE t_retype_dom`).Scan(&showPostTbl, &showPostSQL); err != nil {
			t.Fatalf("post-commit SHOW CREATE t_retype_dom: %v", err)
		}
		if strings.Contains(showPostSQL, "d_retype_int") || !strings.Contains(showPostSQL, "TEXT") {
			t.Fatalf("post-commit SHOW CREATE kept stale domain binding: %s", showPostSQL)
		}

		// 7. PRRT_kwDOWSOVKs7Kdfru: Explicit JSON_EXTRACT string inserted into
		//    JSON-domain column on unconstrained document table preserves string provenance.
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN jdom_plain AS JSON`); err != nil {
			t.Fatalf("CREATE DOMAIN jdom_plain: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE TABLE t_jdom_ins (id INT, j jdom_plain) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE TABLE t_jdom_ins: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO t_jdom_ins (id, j) VALUES (1, JSON_EXTRACT('{"x":"123"}', '$.x')), (2, JSON_EXTRACT('{"x":"hello"}', '$.x'))`); err != nil {
			t.Fatalf("INSERT explicit JSON_EXTRACT into JSON domain: %v", err)
		}
		var doc1, doc2 string
		if err := db.QueryRowContext(ctx, `SELECT CAST(_doc AS TEXT) FROM t_jdom_ins WHERE id = 1`).Scan(&doc1); err != nil {
			t.Fatalf("SELECT doc1: %v", err)
		}
		if err := db.QueryRowContext(ctx, `SELECT CAST(_doc AS TEXT) FROM t_jdom_ins WHERE id = 2`).Scan(&doc2); err != nil {
			t.Fatalf("SELECT doc2: %v", err)
		}
		if !strings.Contains(doc1, `"j":"123"`) || !strings.Contains(doc2, `"j":"hello"`) {
			t.Fatalf("explicit JSON_EXTRACT INSERT into JSON domain lost string provenance: doc1=%s doc2=%s", doc1, doc2)
		}
	})
}

func TestAutoreview6562586012_BSONExactJSONDefaultsStreamingAlterAndJSONNullDomain(t *testing.T) {
	mgr, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()
	ctx := context.Background()

	// 1. PRRT_kwDOWSOVKs7KhCuG: BSON ADD COLUMN JSON domain defaults preserve
	//    exact values that round-trip through autocommit and transactional SQL
	//    reads, and explicitly reject precision-losing literals instead of
	//    silently rounding to float64.
	t.Run("bson_exact_json_domain_defaults", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN jdom_u64_def AS JSONB DEFAULT '{"u":9223372036854775808,"d":1.5}'`); err != nil {
			t.Fatalf("CREATE DOMAIN jdom_u64_def: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN jdom_lossy_frac AS JSONB DEFAULT '0.1234567890123456789'`); err != nil {
			t.Fatalf("CREATE DOMAIN jdom_lossy_frac: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN jdom_lossy_int AS JSONB DEFAULT '18446744073709551617'`); err != nil {
			t.Fatalf("CREATE DOMAIN jdom_lossy_int: %v", err)
		}
		for _, inTx := range []bool{false, true} {
			mode := "autocommit"
			if inTx {
				mode = "transactional"
			}
			tbl := "ar_bson_exact_def_" + mode
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (id INT PRIMARY KEY) ENGINE = document WITH (document_format = 'bson')`, tbl)); err != nil {
				t.Fatalf("CREATE %s: %v", tbl, err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id) VALUES (1)`, tbl)); err != nil {
				t.Fatalf("INSERT %s: %v", tbl, err)
			}
			execAlter := func(stmt string) error {
				if !inTx {
					_, err := db.ExecContext(ctx, stmt)
					return err
				}
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					return err
				}
				if _, err := tx.ExecContext(ctx, stmt); err != nil {
					_ = tx.Rollback()
					return err
				}
				return tx.Commit()
			}
			// Lossy fractional and out-of-range integer literals must be rejected cleanly.
			if err := execAlter(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN bad_frac jdom_lossy_frac`, tbl)); err == nil {
				t.Fatalf("%s BSON ADD COLUMN lossy fractional default unexpectedly succeeded", mode)
			}
			if err := execAlter(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN bad_int jdom_lossy_int`, tbl)); err == nil {
				t.Fatalf("%s BSON ADD COLUMN out-of-range integer default unexpectedly succeeded", mode)
			}
			// Exact uint64 (Decimal128) + exact float64 (1.5) succeed and round-trip in BOTH autocommit and transactional SQL reads.
			if err := execAlter(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN ok_def jdom_u64_def`, tbl)); err != nil {
				t.Fatalf("%s BSON ADD COLUMN exact default: %v", mode, err)
			}
			checkReadback := func(label string, queryRow func(string, ...any) *stdsql.Row) {
				t.Helper()
				var gotU uint64
				var gotD float64
				if err := queryRow(fmt.Sprintf(`SELECT JSON_EXTRACT(ok_def, '$.u'), JSON_EXTRACT(ok_def, '$.d') FROM %s WHERE id = 1`, tbl)).Scan(&gotU, &gotD); err != nil {
					t.Fatalf("%s %s readback: %v", mode, label, err)
				}
				if gotU != 9223372036854775808 || gotD != 1.5 {
					t.Fatalf("%s %s readback got (%d, %v), want (9223372036854775808, 1.5)", mode, label, gotU, gotD)
				}
			}
			checkReadback("autocommit_select", func(q string, args ...any) *stdsql.Row { return db.QueryRowContext(ctx, q, args...) })
			rtx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx readback: %v", err)
			}
			checkReadback("tx_select", func(q string, args ...any) *stdsql.Row { return rtx.QueryRowContext(ctx, q, args...) })
			_ = rtx.Rollback()
		}
	})

	// 2. Cross-file (sql/domain_ddl_w7.go:1094): JSONB domain with DEFAULT 'null'
	//    and CHECK (VALUE IS NOT NULL) must reject BOTH backfilled defaults AND
	//    adopted stored JSON nulls consistently, while preserving the distinction
	//    between an absent field and a stored JSON null for nullable domains.
	t.Run("json_null_domain_check_consistency", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN jdom_null_nonnull AS JSONB DEFAULT 'null' CHECK (VALUE IS NOT NULL)`); err != nil {
			t.Fatalf("CREATE DOMAIN jdom_null_nonnull: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN jdom_null_mustnull AS JSONB DEFAULT 'null' CHECK (VALUE IS NULL)`); err != nil {
			t.Fatalf("CREATE DOMAIN jdom_null_mustnull: %v", err)
		}
		for _, inTx := range []bool{false, true} {
			mode := "autocommit"
			if inTx {
				mode = "transactional"
			}
			execAlter := func(stmt string) error {
				if !inTx {
					_, err := db.ExecContext(ctx, stmt)
					return err
				}
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					return err
				}
				if _, err := tx.ExecContext(ctx, stmt); err != nil {
					_ = tx.Rollback()
					return err
				}
				return tx.Commit()
			}
			// (a) Backfill path: field absent, DEFAULT 'null' must be rejected by CHECK (VALUE IS NOT NULL).
			tblBackfill := "ar_jnull_bf_" + mode
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (id INT PRIMARY KEY) ENGINE = document WITH (document_format = 'json')`, tblBackfill)); err != nil {
				t.Fatalf("CREATE %s: %v", tblBackfill, err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id) VALUES (1)`, tblBackfill)); err != nil {
				t.Fatalf("INSERT %s: %v", tblBackfill, err)
			}
			if err := execAlter(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN c jdom_null_nonnull`, tblBackfill)); err == nil {
				t.Fatalf("%s ADD COLUMN jdom_null_nonnull backfill unexpectedly succeeded; want CHECK (VALUE IS NOT NULL) rejection", mode)
			}
			// Nullable CHECK (VALUE IS NULL) accepts DEFAULT 'null' and writes a stored JSON null (not absent).
			if err := execAlter(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN c_ok jdom_null_mustnull`, tblBackfill)); err != nil {
				t.Fatalf("%s ADD COLUMN jdom_null_mustnull backfill: %v", mode, err)
			}
			var rawAfter string
			if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT CAST(_doc AS TEXT) FROM %s WHERE id = 1`, tblBackfill)).Scan(&rawAfter); err != nil {
				t.Fatalf("SELECT raw %s: %v", tblBackfill, err)
			}
			if !strings.Contains(rawAfter, `"c_ok":null`) {
				t.Fatalf("%s expected stored JSON null for c_ok, got %s", mode, rawAfter)
			}

			// (b) Existing stored JSON null path: adopting {"c":null} must also be rejected by CHECK (VALUE IS NOT NULL)
			//     and accepted by CHECK (VALUE IS NULL).
			tblAdopt := "ar_jnull_adopt_" + mode
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    tblAdopt,
				Options: collections.CollectionOptions{Engine: collections.EngineDocument, DocumentFormat: collections.DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection %s: %v", tblAdopt, err)
			}
			colAdopt, _ := mgr.OpenCollection(tblAdopt)
			if _, err := colAdopt.Insert([]byte("k1"), []byte(`{"id":1,"c":null,"c_ok":null}`)); err != nil {
				t.Fatalf("Insert %s: %v", tblAdopt, err)
			}
			if err := execAlter(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN c jdom_null_nonnull`, tblAdopt)); err == nil {
				t.Fatalf("%s ADD COLUMN jdom_null_nonnull adopt existing null unexpectedly succeeded", mode)
			}
			if err := execAlter(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN c_ok jdom_null_mustnull`, tblAdopt)); err != nil {
				t.Fatalf("%s ADD COLUMN jdom_null_mustnull adopt existing null: %v", mode, err)
			}
		}
	})

	// 3. PRRT_kwDOWSOVKs7KhCuJ & PRRT_kwDOWSOVKs7KhCuQ: Multi-batch (>1024 rows)
	//    streaming ADD COLUMN in both autocommit and transactional paths preserves
	//    statement atomicity on batch-2 failure and backfills all batches on success.
	t.Run("streaming_multibatch_add_column_atomicity", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar_stream_tag_v1 AS TEXT DEFAULT 'v1'`); err != nil {
			t.Fatalf("CREATE DOMAIN ar_stream_tag_v1: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar_stream_tag_v2 AS TEXT DEFAULT 'v2'`); err != nil {
			t.Fatalf("CREATE DOMAIN ar_stream_tag_v2: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar_stream_int_7 AS INT DEFAULT 7`); err != nil {
			t.Fatalf("CREATE DOMAIN ar_stream_int_7: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar_stream_int_9 AS INT DEFAULT 9`); err != nil {
			t.Fatalf("CREATE DOMAIN ar_stream_int_9: %v", err)
		}
		const totalRows = 1200
		seedTable := func(t *testing.T, tbl string, failOnLast bool) {
			t.Helper()
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (id INT PRIMARY KEY) ENGINE = document WITH (document_format = 'json')`, tbl)); err != nil {
				t.Fatalf("CREATE TABLE %s: %v", tbl, err)
			}
			col, _ := mgr.OpenCollection(tbl)
			ids := make([][]byte, totalRows)
			docs := make([][]byte, totalRows)
			for i := 0; i < totalRows; i++ {
				ids[i] = []byte(fmt.Sprintf("%08d", i))
				if failOnLast && i == totalRows-1 {
					docs[i] = []byte(fmt.Sprintf(`{"id":%d,"bad_col":"not_an_int"}`, i))
				} else {
					docs[i] = []byte(fmt.Sprintf(`{"id":%d}`, i))
				}
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch %s: %v", tbl, err)
			}
		}

		// Autocommit success (>1024 rows).
		seedTable(t, "ar_stream_auto_ok", false)
		if _, err := db.ExecContext(ctx, `ALTER TABLE ar_stream_auto_ok ADD COLUMN tag ar_stream_tag_v1`); err != nil {
			t.Fatalf("autocommit streaming ALTER ok: %v", err)
		}
		var cnt int
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM ar_stream_auto_ok WHERE tag = 'v1'`).Scan(&cnt); err != nil || cnt != totalRows {
			t.Fatalf("autocommit streaming count = (%d, %v), want (%d, nil)", cnt, err, totalRows)
		}

		// Autocommit failure on batch 2 leaves live table untouched (no partial swap).
		seedTable(t, "ar_stream_auto_fail", true)
		if _, err := db.ExecContext(ctx, `ALTER TABLE ar_stream_auto_fail ADD COLUMN bad_col ar_stream_int_7`); err == nil {
			t.Fatalf("autocommit streaming ALTER expected failure on batch 2 row")
		}
		var untouched int
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM ar_stream_auto_fail WHERE bad_col = 7`).Scan(&untouched); err != nil || untouched != 0 {
			t.Fatalf("autocommit failed ALTER leaked partial backfill: count=(%d, %v)", untouched, err)
		}

		// Transactional success (>1024 rows) with preexisting in-tx puts AND deletes
		// across page boundaries plus read-your-own-writes before commit.
		seedTable(t, "ar_stream_tx_ok", false)
		txOK, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx ok: %v", err)
		}
		if _, err := txOK.ExecContext(ctx, `DELETE FROM ar_stream_tx_ok WHERE _id = '00001100'`); err != nil {
			_ = txOK.Rollback()
			t.Fatalf("pre-ALTER DELETE in txOK: %v", err)
		}
		if _, err := txOK.ExecContext(ctx, `INSERT INTO ar_stream_tx_ok (id) VALUES (99999)`); err != nil {
			_ = txOK.Rollback()
			t.Fatalf("pre-ALTER INSERT in txOK: %v", err)
		}
		if _, err := txOK.ExecContext(ctx, `ALTER TABLE ar_stream_tx_ok ADD COLUMN tag ar_stream_tag_v2`); err != nil {
			_ = txOK.Rollback()
			t.Fatalf("tx streaming ALTER ok: %v", err)
		}
		if err := txOK.QueryRowContext(ctx, `SELECT COUNT(*) FROM ar_stream_tx_ok WHERE tag = 'v2'`).Scan(&cnt); err != nil || cnt != totalRows {
			_ = txOK.Rollback()
			t.Fatalf("in-tx streaming count = (%d, %v), want (%d, nil)", cnt, err, totalRows)
		}
		var insertedTag string
		if err := txOK.QueryRowContext(ctx, `SELECT tag FROM ar_stream_tx_ok WHERE id = 99999`).Scan(&insertedTag); err != nil || insertedTag != "v2" {
			_ = txOK.Rollback()
			t.Fatalf("in-tx preexisting insert tag = (%q, %v), want ('v2', nil)", insertedTag, err)
		}
		if err := txOK.Commit(); err != nil {
			t.Fatalf("Commit txOK: %v", err)
		}
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM ar_stream_tx_ok WHERE tag = 'v2'`).Scan(&cnt); err != nil || cnt != totalRows {
			t.Fatalf("post-commit streaming count = (%d, %v), want (%d, nil)", cnt, err, totalRows)
		}

		// Transactional failure on batch 2 rolls back batch 1 staged writes atomically
		// inside the STILL-OPEN transaction!
		seedTable(t, "ar_stream_tx_fail", true)
		txFail, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx fail: %v", err)
		}
		if _, err := txFail.ExecContext(ctx, `ALTER TABLE ar_stream_tx_fail ADD COLUMN bad_col ar_stream_int_9`); err == nil {
			_ = txFail.Rollback()
			t.Fatalf("tx streaming ALTER expected failure on batch 2 row")
		}
		// Inside the same open transaction, ALL 1200 rows remain intact and
		// zero rows have leaked batch-1 backfill bad_col = 9!
		var txTotal, txLeaked int
		if err := txFail.QueryRowContext(ctx, `SELECT COUNT(*) FROM ar_stream_tx_fail`).Scan(&txTotal); err != nil || txTotal != totalRows {
			_ = txFail.Rollback()
			t.Fatalf("in-tx total count after failed ALTER = (%d, %v), want (%d, nil)", txTotal, err, totalRows)
		}
		if err := txFail.QueryRowContext(ctx, `SELECT COUNT(*) FROM ar_stream_tx_fail WHERE bad_col = 9`).Scan(&txLeaked); err != nil || txLeaked != 0 {
			_ = txFail.Rollback()
			t.Fatalf("failed tx streaming ALTER leaked batch 1 writes into open tx: count=(%d, %v)", txLeaked, err)
		}
		_ = txFail.Rollback()
	})
}

func TestAutoreview6563887100_PublicBuiltinTypesAndShowCreateNumericReplay(t *testing.T) {
	ctx := context.Background()
	db, _ := openCachedLeafLogSQLDB(t)

	// 1. PRRT_kwDOWSOVKs7Kjbpy: public-qualified built-in types like public.vector(3)
	//    and public.numeric(10,2) parse with their modifiers cleanly.
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar_pub_vec (id INT, emb public.vector(3), amt public.numeric(10,2)) ENGINE = column`); err != nil {
		t.Fatalf("CREATE TABLE with public.vector(3) and public.numeric(10,2): %v", err)
	}

	// 2. Cross-file 1 & 2: SHOW CREATE TABLE preserves NUMERIC / DECIMAL (bare and
	//    precision/scale) on BOTH row tables AND ENGINE = column tables, and
	//    replaying the emitted DDL preserves the logical numeric type.
	for _, tc := range []struct {
		name      string
		ddl       string
		replayTbl string
		wantSubs  []string
	}{
		{
			name:      "row_table_numeric_decimal",
			ddl:       `CREATE TABLE ar_sc_row_num (id BIGINT PRIMARY KEY, a NUMERIC, b DECIMAL(12,4)) ENGINE = row`,
			replayTbl: "ar_sc_row_num_replay",
			wantSubs:  []string{"NUMERIC", "DECIMAL(12,4)"},
		},
		{
			name:      "column_table_numeric_decimal",
			ddl:       `CREATE TABLE ar_sc_col_num (id BIGINT, a NUMERIC, b DECIMAL(12,4)) ENGINE = column`,
			replayTbl: "ar_sc_col_num_replay",
			wantSubs:  []string{"NUMERIC", "DECIMAL(12,4)"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := db.ExecContext(ctx, tc.ddl); err != nil {
				t.Fatalf("create %s: %v", tc.name, err)
			}
			var tbl, createSQL string
			srcTbl := strings.TrimSuffix(tc.replayTbl, "_replay")
			if err := db.QueryRowContext(ctx, "SHOW CREATE TABLE "+srcTbl).Scan(&tbl, &createSQL); err != nil {
				t.Fatalf("SHOW CREATE TABLE %s: %v", srcTbl, err)
			}
			for _, sub := range tc.wantSubs {
				if !strings.Contains(createSQL, sub) {
					t.Fatalf("SHOW CREATE TABLE %s = %q, missing %q", srcTbl, createSQL, sub)
				}
			}
			// Replay emitted DDL under a new table name and verify SHOW CREATE matches.
			replayDDL := strings.Replace(createSQL, srcTbl, tc.replayTbl, 1)
			if _, err := db.ExecContext(ctx, replayDDL); err != nil {
				t.Fatalf("replay DDL (%s): %v", replayDDL, err)
			}
			var rTbl, rSQL string
			if err := db.QueryRowContext(ctx, "SHOW CREATE TABLE "+tc.replayTbl).Scan(&rTbl, &rSQL); err != nil {
				t.Fatalf("SHOW CREATE TABLE %s: %v", tc.replayTbl, err)
			}
			for _, sub := range tc.wantSubs {
				if !strings.Contains(rSQL, sub) {
					t.Fatalf("replayed SHOW CREATE TABLE %s = %q, missing %q", tc.replayTbl, rSQL, sub)
				}
			}
		})
	}
}

func TestAutoreview6564101772_PublicBuiltinTypesBSONJSONDomainAndRawDocNullString(t *testing.T) {
	ctx := context.Background()
	db, _ := openCachedLeafLogSQLDB(t)

	// 1. PRRT_kwDOWSOVKs7Kj1Ne: public-qualified built-in types from sql/ddl.go
	//    (oid, inet, varbinary, uint64, tsvector) work in CREATE TABLE and CREATE DOMAIN.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar_pub_inet_dom AS public.inet`); err != nil {
		t.Fatalf("CREATE DOMAIN AS public.inet: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar_pub_more_builtins (
		id public.oid,
		ip ar_pub_inet_dom,
		raw public.varbinary,
		cnt public.uint64,
		tsv public.tsvector
	) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE with public-qualified builtins: %v", err)
	}

	// 2. PRRT_kwDOWSOVKs7KjpjG: BSON INSERT for JSON-domain explicit & default
	//    values uses exact JSON-number conversion matching ALTER ADD COLUMN.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar_bson_jdom_u64 AS JSON DEFAULT '{"u":18446744073709551615}'`); err != nil {
		t.Fatalf("CREATE DOMAIN ar_bson_jdom_u64: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar_bson_jdom_lossy AS JSON DEFAULT '{"f":0.12345678901234567890123456789}'`); err != nil {
		t.Fatalf("CREATE DOMAIN ar_bson_jdom_lossy: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar_bson_jdom_ins (id INT, j ar_bson_jdom_u64) ENGINE = document WITH (document_format = 'bson')`); err != nil {
		t.Fatalf("CREATE TABLE ar_bson_jdom_ins: %v", err)
	}
	// Default value uint64 exact round-trip.
	if _, err := db.ExecContext(ctx, `INSERT INTO ar_bson_jdom_ins (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT default uint64 JSON domain into BSON: %v", err)
	}
	// Explicit value uint64 exact round-trip.
	if _, err := db.ExecContext(ctx, `INSERT INTO ar_bson_jdom_ins (id, j) VALUES (2, '{"u":18446744073709551615}')`); err != nil {
		t.Fatalf("INSERT explicit uint64 JSON domain into BSON: %v", err)
	}
	// Explicit lossy fraction rejected on BSON.
	if _, err := db.ExecContext(ctx, `INSERT INTO ar_bson_jdom_ins (id, j) VALUES (3, '{"f":0.12345678901234567890123456789}')`); err == nil {
		t.Fatalf("INSERT explicit lossy JSON domain into BSON unexpectedly succeeded")
	}
	// Default lossy fraction rejected on BSON.
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar_bson_jdom_lossy_tbl (id INT, j ar_bson_jdom_lossy) ENGINE = document WITH (document_format = 'bson')`); err != nil {
		t.Fatalf("CREATE TABLE ar_bson_jdom_lossy_tbl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar_bson_jdom_lossy_tbl (id) VALUES (1)`); err == nil {
		t.Fatalf("INSERT default lossy JSON domain into BSON unexpectedly succeeded")
	}
	// Verify uint64 values round-tripped without float64 precision loss.
	for _, id := range []int{1, 2} {
		var got string
		if err := db.QueryRowContext(ctx, `SELECT JSON_EXTRACT(j, '$.u') FROM ar_bson_jdom_ins WHERE id = ?`, id).Scan(&got); err != nil {
			t.Fatalf("SELECT j.u for id=%d: %v", id, err)
		}
		if got != "18446744073709551615" {
			t.Fatalf("BSON JSON domain uint64 id=%d got %q, want 18446744073709551615", id, got)
		}
	}

	// 3. PRRT_kwDOWSOVKs7KjpjR: raw _doc INSERT distinguishes decoded JSON string
	//    "null" from JSON null for JSON domain NOT NULL and CHECK constraints.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar_raw_jdom_nn AS JSON NOT NULL`); err != nil {
		t.Fatalf("CREATE DOMAIN ar_raw_jdom_nn: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar_raw_jdom_nn_tbl (j ar_raw_jdom_nn) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE ar_raw_jdom_nn_tbl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar_raw_jdom_nn_tbl (_doc) VALUES ('{"j":"null"}')`); err != nil {
		t.Fatalf("raw _doc INSERT with JSON string \"null\" into NOT NULL JSON domain failed: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar_raw_jdom_nn_tbl (_doc) VALUES ('{"j":null}')`); err == nil {
		t.Fatalf("raw _doc INSERT with JSON null into NOT NULL JSON domain unexpectedly succeeded")
	}

	if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar_raw_jdom_isnull AS JSON CHECK (VALUE IS NULL)`); err != nil {
		t.Fatalf("CREATE DOMAIN ar_raw_jdom_isnull: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar_raw_jdom_isnull_tbl (j ar_raw_jdom_isnull) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE ar_raw_jdom_isnull_tbl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar_raw_jdom_isnull_tbl (_doc) VALUES ('{"j":null}')`); err != nil {
		t.Fatalf("raw _doc INSERT with JSON null into CHECK (VALUE IS NULL) JSON domain failed: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar_raw_jdom_isnull_tbl (_doc) VALUES ('{"j":"null"}')`); err == nil {
		t.Fatalf("raw _doc INSERT with JSON string \"null\" into CHECK (VALUE IS NULL) JSON domain unexpectedly succeeded")
	}
}

func TestAutoreview6564414176_EmptyDocShowCreateAndTxBindingLookupErrors(t *testing.T) {
	ctx := context.Background()
	mgr, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()

	// 1. Cross-file 2: Adding a nullable domain column to an empty zero-column
	//    ENGINE = document table preserves column + domain in SHOW CREATE both
	//    in-tx and post-commit, and replaying SHOW CREATE preserves the domain.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar_zero_dom AS INT CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN ar_zero_dom: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar_zero_doc () ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE ar_zero_doc: %v", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE ar_zero_doc ADD COLUMN score ar_zero_dom`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("in-tx ADD COLUMN score ar_zero_dom: %v", err)
	}
	var tbl, txDDL string
	if err := tx.QueryRowContext(ctx, `SHOW CREATE TABLE ar_zero_doc`).Scan(&tbl, &txDDL); err != nil {
		_ = tx.Rollback()
		t.Fatalf("in-tx SHOW CREATE TABLE ar_zero_doc: %v", err)
	}
	if !strings.Contains(txDDL, "score") || !strings.Contains(txDDL, "ar_zero_dom") {
		_ = tx.Rollback()
		t.Fatalf("in-tx SHOW CREATE TABLE ar_zero_doc = %q, want score and ar_zero_dom", txDDL)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit ar_zero_doc: %v", err)
	}
	var postDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar_zero_doc`).Scan(&tbl, &postDDL); err != nil {
		t.Fatalf("post-commit SHOW CREATE TABLE ar_zero_doc: %v", err)
	}
	if !strings.Contains(postDDL, "score") || !strings.Contains(postDDL, "ar_zero_dom") {
		t.Fatalf("post-commit SHOW CREATE TABLE ar_zero_doc = %q, want score and ar_zero_dom", postDDL)
	}
	replayDDL := strings.Replace(postDDL, "ar_zero_doc", "ar_zero_doc_replay", 1)
	if _, err := db.ExecContext(ctx, replayDDL); err != nil {
		t.Fatalf("replay SHOW CREATE (%s): %v", replayDDL, err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar_zero_doc_replay (score) VALUES (-5)`); err == nil {
		t.Fatalf("replayed zero-doc table lost domain CHECK constraint")
	}

	// 2. Inline PRRT_kwDOWSOVKs7Kka5E + Cross-file 1:
	//    (a) Transactional DROP COLUMN / ALTER COLUMN TYPE removing the last
	//        domain binding stages an explicit empty map so DROP DOMAIN succeeds.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar_drop_bind_dom AS INT CHECK (VALUE >= 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN ar_drop_bind_dom: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar_drop_bind_tbl (id INT PRIMARY KEY, v ar_drop_bind_dom) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE ar_drop_bind_tbl: %v", err)
	}
	txDrop, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx txDrop: %v", err)
	}
	if _, err := txDrop.ExecContext(ctx, `ALTER TABLE ar_drop_bind_tbl DROP COLUMN v`); err != nil {
		_ = txDrop.Rollback()
		t.Fatalf("in-tx DROP COLUMN v: %v", err)
	}
	if err := txDrop.Commit(); err != nil {
		t.Fatalf("Commit txDrop: %v", err)
	}
	if _, err := db.ExecContext(ctx, `DROP DOMAIN ar_drop_bind_dom`); err != nil {
		t.Fatalf("DROP DOMAIN after transactional DROP COLUMN failed (stale binding?): %v", err)
	}

	//    (b) When loading persisted bindings from _sys_types fails (simulated by
	//        enabling RLS on _sys_types without bypass), transactional ADD COLUMN
	//        (doc & row) and DROP COLUMN / ALTER TYPE abort cleanly without
	//        staging partial schema mutations or clobbering existing bindings.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar_err_dom1 AS INT CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN ar_err_dom1: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar_err_dom2 AS INT CHECK (VALUE > 10)`); err != nil {
		t.Fatalf("CREATE DOMAIN ar_err_dom2: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar_err_doc (a ar_err_dom1) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE ar_err_doc: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar_err_row (id INT PRIMARY KEY, a ar_err_dom1) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE ar_err_row: %v", err)
	}
	// Trigger a catalog read error on _treedb_sql_types during transactional ALTER.
	mgr.SetCollectionRLSPolicy("_treedb_sql_types", collections.RLSPolicy{Enabled: true, TenantField: "tenant"})
	defer mgr.SetCollectionRLSPolicy("_treedb_sql_types", collections.RLSPolicy{})

	for _, alterSQL := range []string{
		`ALTER TABLE ar_err_doc ADD COLUMN b ar_err_dom2`,
		`ALTER TABLE ar_err_row ADD COLUMN b ar_err_dom2`,
		`ALTER TABLE ar_err_row DROP COLUMN a`,
		`ALTER TABLE ar_err_row ALTER COLUMN a TYPE TEXT`,
	} {
		txErr, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx for %q: %v", alterSQL, err)
		}
		if _, err := txErr.ExecContext(ctx, alterSQL); err == nil {
			_ = txErr.Rollback()
			t.Fatalf("%q unexpectedly succeeded despite _treedb_sql_types read error", alterSQL)
		}
		_ = txErr.Rollback()
	}
	// Restore _treedb_sql_types access and verify existing bindings on ar_err_doc / ar_err_row survived intact.
	mgr.SetCollectionRLSPolicy("_treedb_sql_types", collections.RLSPolicy{})
	if _, err := db.ExecContext(ctx, `INSERT INTO ar_err_doc (a) VALUES (-1)`); err == nil {
		t.Fatalf("ar_err_doc lost existing ar_err_dom1 binding")
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar_err_row (id, a) VALUES (1, -1)`); err == nil {
		t.Fatalf("ar_err_row lost existing ar_err_dom1 binding")
	}
}

func TestAutoreview6564706390_DocArrayParityNotNullDomainBackfillBitVarbitAndShowCreateUnion(t *testing.T) {
	ctx := context.Background()
	mgr, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()

	// 1. PRRT_kwDOWSOVKs7Kk-6P: CREATE TABLE t () + ADD COLUMN a INT + ADD COLUMN b INT[]
	//    matches CREATE TABLE t (a INT, b INT[]) ENGINE = document (no spurious 0A000).
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_direct (a INT, b INT[]) ENGINE = document`); err != nil {
		t.Fatalf("CREATE direct (a INT, b INT[]): %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_alter () ENGINE = document`); err != nil {
		t.Fatalf("CREATE empty doc: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE ar65647_alter ADD COLUMN a INT`); err != nil {
		t.Fatalf("ADD COLUMN a INT: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE ar65647_alter ADD COLUMN b INT[]`); err != nil {
		t.Fatalf("ADD COLUMN b INT[] after nullable scalar: %v", err)
	}
	// Also verify inside a transaction!
	txArr, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx txArr: %v", err)
	}
	if _, err := txArr.ExecContext(ctx, `CREATE TABLE ar65647_tx_alter () ENGINE = document`); err != nil {
		_ = txArr.Rollback()
		t.Fatalf("tx CREATE empty doc: %v", err)
	}
	if _, err := txArr.ExecContext(ctx, `ALTER TABLE ar65647_tx_alter ADD COLUMN a INT`); err != nil {
		_ = txArr.Rollback()
		t.Fatalf("tx ADD COLUMN a INT: %v", err)
	}
	if _, err := txArr.ExecContext(ctx, `ALTER TABLE ar65647_tx_alter ADD COLUMN b INT[]`); err != nil {
		_ = txArr.Rollback()
		t.Fatalf("tx ADD COLUMN b INT[] after nullable scalar: %v", err)
	}
	if err := txArr.Commit(); err != nil {
		t.Fatalf("Commit txArr: %v", err)
	}

	// 2. Cross-file 1: NOT NULL domain-default backfill on metadata-free document tables
	//    works in both autocommit and transactional paths AND enforces NOT NULL on future writes.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar65647_nn_def AS INT DEFAULT 42`); err != nil {
		t.Fatalf("CREATE DOMAIN ar65647_nn_def: %v", err)
	}
	for _, tc := range []struct {
		name string
		inTx bool
	}{
		{name: "autocommit", inTx: false},
		{name: "transactional", inTx: true},
	} {
		tbl := "ar65647_nndef_" + tc.name
		if _, err := db.ExecContext(ctx, `CREATE TABLE `+tbl+` (a INT) ENGINE = document`); err != nil {
			t.Fatalf("CREATE %s: %v", tbl, err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO `+tbl+` (a) VALUES (1)`); err != nil {
			t.Fatalf("INSERT %s: %v", tbl, err)
		}
		if tc.inTx {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx %s: %v", tbl, err)
			}
			if _, err := tx.ExecContext(ctx, `ALTER TABLE `+tbl+` ADD COLUMN b ar65647_nn_def NOT NULL`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("tx ADD COLUMN b NOT NULL on %s: %v", tbl, err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("Commit %s: %v", tbl, err)
			}
		} else {
			if _, err := db.ExecContext(ctx, `ALTER TABLE `+tbl+` ADD COLUMN b ar65647_nn_def NOT NULL`); err != nil {
				t.Fatalf("autocommit ADD COLUMN b NOT NULL on %s: %v", tbl, err)
			}
		}
		var gotB int
		if err := db.QueryRowContext(ctx, `SELECT b FROM `+tbl+` WHERE a = 1`).Scan(&gotB); err != nil || gotB != 42 {
			t.Fatalf("%s backfilled b = (%d, %v), want (42, nil)", tbl, gotB, err)
		}
		// Future write with explicit NULL must be rejected by persisted DocumentConstraints!
		if _, err := db.ExecContext(ctx, `INSERT INTO `+tbl+` (a, b) VALUES (2, NULL)`); err == nil {
			t.Fatalf("%s accepted explicit NULL for NOT NULL column b after ALTER", tbl)
		}
		// Positional INSERT still sees ordered union (a, b)!
		if _, err := db.ExecContext(ctx, `INSERT INTO `+tbl+` VALUES (3, 99)`); err != nil {
			t.Fatalf("%s positional INSERT (3, 99): %v", tbl, err)
		}
	}

	// 3. Cross-file 2: BIT, BIT(n), VARBIT, VARBIT(n), BIT VARYING(n) round-trip in SHOW CREATE.
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_bits (
		id INT PRIMARY KEY,
		b1 BIT,
		b2 BIT(4),
		v1 VARBIT,
		v2 VARBIT(8),
		v3 BIT VARYING(6)
	) ENGINE = document`); err != nil {
		t.Fatalf("CREATE ar65647_bits: %v", err)
	}
	var showTbl, bitDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar65647_bits`).Scan(&showTbl, &bitDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE ar65647_bits: %v", err)
	}
	for _, want := range []string{"b1 BIT", "b2 BIT(4)", "v1 VARBIT", "v2 VARBIT(8)", "v3 VARBIT(6)"} {
		if !strings.Contains(bitDDL, want) {
			t.Fatalf("SHOW CREATE TABLE ar65647_bits = %q, missing %q", bitDDL, want)
		}
	}
	replayBitDDL := strings.Replace(bitDDL, "ar65647_bits", "ar65647_bits_replay", 1)
	if _, err := db.ExecContext(ctx, replayBitDDL); err != nil {
		t.Fatalf("replay bit DDL (%s): %v", replayBitDDL, err)
	}
	var replayBitShow string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar65647_bits_replay`).Scan(&showTbl, &replayBitShow); err != nil {
		t.Fatalf("SHOW CREATE TABLE ar65647_bits_replay: %v", err)
	}
	for _, want := range []string{"b1 BIT", "b2 BIT(4)", "v1 VARBIT", "v2 VARBIT(8)", "v3 VARBIT(6)"} {
		if !strings.Contains(replayBitShow, want) {
			t.Fatalf("replayed SHOW CREATE TABLE ar65647_bits_replay = %q, missing %q", replayBitShow, want)
		}
	}

	// 4. Cross-file 3: SHOW CREATE TABLE renders the ordered union of declared + constrained
	//    columns when all types are recoverable (including domain-bound declared columns), and
	//    returns explicit SQLSTATE 0A000 when a partial column list would omit an unrecoverable column.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar65647_union_dom AS INT CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN ar65647_union_dom: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_union_ok (d ar65647_union_dom) ENGINE = document`); err != nil {
		t.Fatalf("CREATE ar65647_union_ok: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE ar65647_union_ok ADD COLUMN req ar65647_nn_def NOT NULL`); err != nil {
		t.Fatalf("ALTER ar65647_union_ok ADD COLUMN req ar65647_nn_def NOT NULL: %v", err)
	}
	var unionDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar65647_union_ok`).Scan(&showTbl, &unionDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE ar65647_union_ok: %v", err)
	}
	if !strings.Contains(unionDDL, "ar65647_union_dom") || !strings.Contains(unionDDL, "ar65647_nn_def") || !strings.Contains(unionDDL, "NOT NULL") {
		t.Fatalf("SHOW CREATE TABLE ar65647_union_ok = %q, want both domain d and req ar65647_nn_def NOT NULL", unionDDL)
	}
	// Declared-only unconstrained document table preserves declared column names,
	// types, and order on SHOW CREATE replay without inventing DocumentConstraints,
	// so positional INSERT keeps working identically.
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_decl_only (a BIGINT, b TEXT) ENGINE = document`); err != nil {
		t.Fatalf("CREATE ar65647_decl_only: %v", err)
	}
	var declOnlyDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar65647_decl_only`).Scan(&showTbl, &declOnlyDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE ar65647_decl_only: %v", err)
	}
	if !strings.Contains(declOnlyDDL, "a BIGINT") || !strings.Contains(declOnlyDDL, "b TEXT") {
		t.Fatalf("SHOW CREATE TABLE ar65647_decl_only = %q, want declared columns a BIGINT and b TEXT", declOnlyDDL)
	}
	replayDeclOnly := strings.Replace(declOnlyDDL, "ar65647_decl_only", "ar65647_decl_only_rt", 1)
	if _, err := db.ExecContext(ctx, replayDeclOnly); err != nil {
		t.Fatalf("replay ar65647_decl_only (%s): %v", replayDeclOnly, err)
	}
	declRTCol, err := mgr.OpenCollection("ar65647_decl_only_rt")
	if err != nil {
		t.Fatalf("OpenCollection ar65647_decl_only_rt: %v", err)
	}
	if declRTCol.Meta().Options.DocumentConstraints != nil {
		t.Fatalf("replayed declared-only doc table invented DocumentConstraints: %+v", declRTCol.Meta().Options.DocumentConstraints)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar65647_decl_only_rt VALUES (123, 'ok')`); err != nil {
		t.Fatalf("positional INSERT on replayed declared-only doc table: %v", err)
	}
	var gotA int
	var gotB string
	if err := db.QueryRowContext(ctx, `SELECT a, b FROM ar65647_decl_only_rt`).Scan(&gotA, &gotB); err != nil || gotA != 123 || gotB != "ok" {
		t.Fatalf("SELECT replayed declared-only doc table = (%d, %q, %v), want (123, 'ok', nil)", gotA, gotB, err)
	}

	// SQL-created declared-only table promoted by adding a NOT NULL domain column
	// with a default preserves BOTH original column types AND the exact constrained
	// column subset in SHOW CREATE and replays faithfully (accepting out-of-type
	// values in formerly declaration-only plain while rejecting NULL in req).
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_promoted (plain INT) ENGINE = document`); err != nil {
		t.Fatalf("CREATE ar65647_promoted: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE ar65647_promoted ADD COLUMN req ar65647_nn_def NOT NULL`); err != nil {
		t.Fatalf("ALTER ar65647_promoted ADD COLUMN req: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar65647_promoted (plain, req) VALUES ('non_int_ok', 7)`); err != nil {
		t.Fatalf("original ar65647_promoted rejected string in unconstrained plain: %v", err)
	}
	var promotedDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar65647_promoted`).Scan(&showTbl, &promotedDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE ar65647_promoted: %v", err)
	}
	if !strings.Contains(promotedDDL, "plain INTEGER") || !strings.Contains(promotedDDL, "ar65647_nn_def") || !strings.Contains(promotedDDL, "NOT NULL") || !strings.Contains(promotedDDL, "document_constraints = (req)") {
		t.Fatalf("SHOW CREATE TABLE ar65647_promoted = %q, want plain INTEGER, req ar65647_nn_def NOT NULL, and document_constraints = (req)", promotedDDL)
	}
	replayPromoted := strings.Replace(promotedDDL, "ar65647_promoted", "ar65647_promoted_rt", 1)
	if _, err := db.ExecContext(ctx, replayPromoted); err != nil {
		t.Fatalf("replay ar65647_promoted (%s): %v", replayPromoted, err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar65647_promoted_rt (plain, req) VALUES ('non_int_ok', 7)`); err != nil {
		t.Fatalf("replayed ar65647_promoted_rt rejected string in unconstrained plain: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar65647_promoted_rt (plain, req) VALUES (7, NULL)`); err == nil {
		t.Fatalf("replayed promoted doc table accepted NULL for NOT NULL column req")
	}

	// Cross-file 1 (6565657354) + Codex P2 PRRT_kwDOWSOVKs7KnByd / PRRT_kwDOWSOVKs7KnByj +
	// PRRT_kwDOWSOVKs7KnHcY: CREATE TABLE LIKE on a promoted mixed document table
	// (including an unconstrained array column with modifiers like VARCHAR(12)[]
	// and supported PG scalar types like INET / TIMETZ) preserves ALL declaration-only
	// and constrained columns + types in order AND carries the exact constrained-column
	// subset so plain/addr stay unconstrained and req stays NOT NULL.
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_promoted_arr (plain INT, tags VARCHAR(12)[], addr INET, tz TIMETZ) ENGINE = document`); err != nil {
		t.Fatalf("CREATE ar65647_promoted_arr: %v", err)
	}
	var promotedArrDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar65647_promoted_arr`).Scan(&showTbl, &promotedArrDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE ar65647_promoted_arr: %v", err)
	}
	if !strings.Contains(promotedArrDDL, "addr INET") || !strings.Contains(promotedArrDDL, "tz TIMETZ") || !strings.Contains(promotedArrDDL, "tags VARCHAR(12)[]") {
		t.Fatalf("SHOW CREATE TABLE ar65647_promoted_arr = %q, want addr INET, tz TIMETZ, tags VARCHAR(12)[]", promotedArrDDL)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE ar65647_promoted_arr ADD COLUMN req ar65647_nn_def NOT NULL`); err != nil {
		t.Fatalf("ALTER ar65647_promoted_arr ADD COLUMN req: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_promoted_like (LIKE ar65647_promoted_arr) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE LIKE ar65647_promoted_arr: %v", err)
	}
	likeCol, err := mgr.OpenCollection("ar65647_promoted_like")
	if err != nil {
		t.Fatalf("OpenCollection ar65647_promoted_like: %v", err)
	}
	if likeCol.Meta().Options.DeclaredColumns == nil || len(*likeCol.Meta().Options.DeclaredColumns) != 5 ||
		(*likeCol.Meta().Options.DeclaredColumns)[0] != "plain" || (*likeCol.Meta().Options.DeclaredColumns)[1] != "tags" ||
		(*likeCol.Meta().Options.DeclaredColumns)[2] != "addr" || (*likeCol.Meta().Options.DeclaredColumns)[3] != "tz" ||
		(*likeCol.Meta().Options.DeclaredColumns)[4] != "req" {
		t.Fatalf("LIKE ar65647_promoted_arr DeclaredColumns = %+v, want [plain tags addr tz req]", likeCol.Meta().Options.DeclaredColumns)
	}
	var promotedLikeDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar65647_promoted_like`).Scan(&showTbl, &promotedLikeDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE ar65647_promoted_like: %v", err)
	}
	if !strings.Contains(promotedLikeDDL, "addr INET") || !strings.Contains(promotedLikeDDL, "tz TIMETZ") || !strings.Contains(promotedLikeDDL, "tags VARCHAR(12)[]") || !strings.Contains(promotedLikeDDL, "document_constraints = (req)") {
		t.Fatalf("SHOW CREATE TABLE ar65647_promoted_like = %q, want addr INET, tz TIMETZ, tags VARCHAR(12)[], and document_constraints = (req)", promotedLikeDDL)
	}
	if likeCol.Meta().Options.DocumentConstraints == nil || len(likeCol.Meta().Options.DocumentConstraints.Columns) != 1 || likeCol.Meta().Options.DocumentConstraints.Columns[0].Name != "req" {
		t.Fatalf("LIKE ar65647_promoted_arr DocumentConstraints = %+v, want only [req]", likeCol.Meta().Options.DocumentConstraints)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar65647_promoted_like (plain, req) VALUES ('non_int_ok', 7)`); err != nil {
		t.Fatalf("LIKE ar65647_promoted_like rejected string in unconstrained plain: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar65647_promoted_like (plain, req) VALUES (1, NULL)`); err == nil {
		t.Fatalf("LIKE ar65647_promoted_like accepted NULL for NOT NULL column req")
	}

	// Codex P2 PRRT_kwDOWSOVKs7Knggq: CREATE TABLE LIKE on a fully constrained
	// nullable document table (document_constraints = 'strict') and on a table
	// with EXCLUDING DEFAULTS must preserve DocumentConstraints type enforcement.
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_strict_nullable (v INT) ENGINE = document WITH (document_constraints = 'strict')`); err != nil {
		t.Fatalf("CREATE ar65647_strict_nullable: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_strict_nullable_like (LIKE ar65647_strict_nullable) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE LIKE ar65647_strict_nullable: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar65647_strict_nullable_like (v) VALUES ('not_an_int')`); err == nil {
		t.Fatalf("LIKE ar65647_strict_nullable_like accepted non-integer string; expected DocumentConstraints enforcement")
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar65647_strict_nullable_like (v) VALUES (42)`); err != nil {
		t.Fatalf("LIKE ar65647_strict_nullable_like valid INSERT failed: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_def_only (v INT DEFAULT 1) ENGINE = document`); err != nil {
		t.Fatalf("CREATE ar65647_def_only: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_def_excl_like (LIKE ar65647_def_only EXCLUDING DEFAULTS) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE LIKE ar65647_def_only EXCLUDING DEFAULTS: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar65647_def_excl_like (v) VALUES ('not_an_int')`); err == nil {
		t.Fatalf("LIKE ar65647_def_excl_like accepted non-integer string after EXCLUDING DEFAULTS")
	}

	// PRRT_kwDOWSOVKs7Km0gZ: Array modifiers (VARCHAR(12)[]) and fixed vector
	// dimensions (VECTOR(3)) round-trip cleanly in document SHOW CREATE (both
	// declaration-only and constrained).
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_arr_vec (tags VARCHAR(12)[], emb VECTOR(3)) ENGINE = document`); err != nil {
		t.Fatalf("CREATE ar65647_arr_vec: %v", err)
	}
	var arrVecDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar65647_arr_vec`).Scan(&showTbl, &arrVecDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE ar65647_arr_vec: %v", err)
	}
	if !strings.Contains(arrVecDDL, "tags VARCHAR(12)[]") || !strings.Contains(arrVecDDL, "emb VECTOR(3)") {
		t.Fatalf("SHOW CREATE TABLE ar65647_arr_vec = %q, want tags VARCHAR(12)[] and emb VECTOR(3)", arrVecDDL)
	}
	replayArrVec := strings.Replace(arrVecDDL, "ar65647_arr_vec", "ar65647_arr_vec_rt", 1)
	if _, err := db.ExecContext(ctx, replayArrVec); err != nil {
		t.Fatalf("replay ar65647_arr_vec (%s): %v", replayArrVec, err)
	}
	var rtArrVecDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar65647_arr_vec_rt`).Scan(&showTbl, &rtArrVecDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE ar65647_arr_vec_rt: %v", err)
	}
	if !strings.Contains(rtArrVecDDL, "tags VARCHAR(12)[]") || !strings.Contains(rtArrVecDDL, "emb VECTOR(3)") {
		t.Fatalf("replayed SHOW CREATE TABLE ar65647_arr_vec_rt = %q, want tags VARCHAR(12)[] and emb VECTOR(3)", rtArrVecDDL)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_constrained_vec (id INT PRIMARY KEY, emb VECTOR(3)) ENGINE = document`); err != nil {
		t.Fatalf("CREATE ar65647_constrained_vec: %v", err)
	}
	var cVecDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar65647_constrained_vec`).Scan(&showTbl, &cVecDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE ar65647_constrained_vec: %v", err)
	}
	if !strings.Contains(cVecDDL, "emb VECTOR(3)") {
		t.Fatalf("SHOW CREATE TABLE ar65647_constrained_vec = %q, want emb VECTOR(3)", cVecDDL)
	}
	replayCVec := strings.Replace(cVecDDL, "ar65647_constrained_vec", "ar65647_constrained_vec_rt", 1)
	if _, err := db.ExecContext(ctx, replayCVec); err != nil {
		t.Fatalf("replay ar65647_constrained_vec (%s): %v", replayCVec, err)
	}

	// Cross-file 2 (6565657354): Explicit empty column list () is preserved in
	// SHOW CREATE and replayed table still exposes 0 columns on SELECT *.
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_empty_cols () ENGINE = document`); err != nil {
		t.Fatalf("CREATE ar65647_empty_cols: %v", err)
	}
	var emptyDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar65647_empty_cols`).Scan(&showTbl, &emptyDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE ar65647_empty_cols: %v", err)
	}
	if !strings.Contains(emptyDDL, "ar65647_empty_cols ()") {
		t.Fatalf("SHOW CREATE TABLE ar65647_empty_cols = %q, want explicit ()", emptyDDL)
	}
	replayEmpty := strings.Replace(emptyDDL, "ar65647_empty_cols", "ar65647_empty_cols_rt", 1)
	if _, err := db.ExecContext(ctx, replayEmpty); err != nil {
		t.Fatalf("replay ar65647_empty_cols (%s): %v", replayEmpty, err)
	}
	emptyRows, err := db.QueryContext(ctx, `SELECT * FROM ar65647_empty_cols_rt`)
	if err != nil {
		t.Fatalf("SELECT * FROM ar65647_empty_cols_rt: %v", err)
	}
	emptyCols, colErr := emptyRows.Columns()
	_ = emptyRows.Close()
	if colErr != nil || len(emptyCols) != 0 {
		t.Fatalf("replayed empty table SELECT * columns = (%v, %v), want 0 columns", emptyCols, colErr)
	}

	// Older legacy catalog with DeclaredColumns but NO DeclaredColumnTypes fails
	// closed with SQLSTATE 0A000 on both SHOW CREATE TABLE and promoting ALTER.
	legacyUntypedCols := []string{"plain"}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "ar65647_legacy_untyped",
		Options: collections.CollectionOptions{
			Engine:          collections.EngineDocument,
			DocumentFormat:  collections.DocumentFormatJSON,
			DeclaredColumns: &legacyUntypedCols,
		},
	}); err != nil {
		t.Fatalf("CreateCollection ar65647_legacy_untyped: %v", err)
	}
	var tmpDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar65647_legacy_untyped`).Scan(&showTbl, &tmpDDL); err == nil {
		t.Fatalf("SHOW CREATE TABLE ar65647_legacy_untyped unexpectedly succeeded with %q, want SQLSTATE 0A000", tmpDDL)
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "0A000" {
			t.Fatalf("SHOW CREATE TABLE ar65647_legacy_untyped err = %v, want SQLSTATE 0A000", err)
		}
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE ar65647_legacy_untyped ADD COLUMN req ar65647_nn_def NOT NULL`); err == nil {
		t.Fatalf("autocommit ALTER promoting legacy untyped catalog unexpectedly succeeded")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "0A000" {
			t.Fatalf("autocommit ALTER legacy untyped err = %v, want SQLSTATE 0A000", err)
		}
	}
	txLegacy, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx legacy untyped: %v", err)
	}
	if _, err := txLegacy.ExecContext(ctx, `ALTER TABLE ar65647_legacy_untyped ADD COLUMN req ar65647_nn_def NOT NULL`); err == nil {
		_ = txLegacy.Rollback()
		t.Fatalf("tx ALTER promoting legacy untyped catalog unexpectedly succeeded")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "0A000" {
			_ = txLegacy.Rollback()
			t.Fatalf("tx ALTER legacy untyped err = %v, want SQLSTATE 0A000", err)
		}
	}
	_ = txLegacy.Rollback()
	if colLegacy, err := mgr.OpenCollection("ar65647_legacy_untyped"); err != nil || colLegacy.Meta().Options.DocumentConstraints != nil {
		t.Fatalf("legacy untyped catalog mutated after rejected ALTER: err=%v dc=%+v", err, colLegacy.Meta().Options.DocumentConstraints)
	}

	// 5. PRRT_kwDOWSOVKs7Kla4s: nullable domain column with UNIQUE constraint
	//    succeeds in SHOW CREATE TABLE and round-trips both domain and UNIQUE.
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar65647_uemail AS TEXT CHECK (LENGTH(VALUE) > 3)`); err != nil {
		t.Fatalf("CREATE DOMAIN ar65647_uemail: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_dom_uniq (email ar65647_uemail UNIQUE) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE ar65647_dom_uniq: %v", err)
	}
	var domUniqDDL string
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar65647_dom_uniq`).Scan(&showTbl, &domUniqDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE ar65647_dom_uniq: %v", err)
	}
	if !strings.Contains(domUniqDDL, "ar65647_uemail") || !strings.Contains(domUniqDDL, "UNIQUE") {
		t.Fatalf("SHOW CREATE TABLE ar65647_dom_uniq = %q, want ar65647_uemail and UNIQUE", domUniqDDL)
	}
	replayDomUniq := strings.ReplaceAll(domUniqDDL, "ar65647_dom_uniq", "ar65647_dom_uniq_rt")
	if _, err := db.ExecContext(ctx, replayDomUniq); err != nil {
		t.Fatalf("replay ar65647_dom_uniq (%s): %v", replayDomUniq, err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar65647_dom_uniq_rt (email) VALUES ('a@b.com')`); err != nil {
		t.Fatalf("first insert into replayed dom_uniq: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar65647_dom_uniq_rt (email) VALUES ('a@b.com')`); err == nil {
		t.Fatalf("duplicate insert into replayed dom_uniq unexpectedly succeeded")
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ar65647_dom_uniq_rt (email) VALUES ('x')`); err == nil {
		t.Fatalf("domain-violating insert into replayed dom_uniq unexpectedly succeeded")
	}

	// 6. PRRT_kwDOWSOVKs7Kla41: SHOW CREATE TABLE propagates type catalog read errors
	//    instead of silently falling back to storage types.
	if _, err := db.ExecContext(ctx, `CREATE TABLE ar65647_row_dom (id INT PRIMARY KEY, email ar65647_uemail) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE ar65647_row_dom: %v", err)
	}
	mgr.SetCollectionRLSPolicy("_treedb_sql_types", collections.RLSPolicy{Enabled: true, TenantField: "tenant"})
	defer mgr.SetCollectionRLSPolicy("_treedb_sql_types", collections.RLSPolicy{})
	if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar65647_row_dom`).Scan(&showTbl, &tmpDDL); err == nil {
		t.Fatalf("SHOW CREATE TABLE ar65647_row_dom succeeded with %q despite _treedb_sql_types read error", tmpDDL)
	}
	mgr.SetCollectionRLSPolicy("_treedb_sql_types", collections.RLSPolicy{})
}

func TestDocAlter_ReadCommitted_PriorWriteOrRowLockAcceptsDisjointInsertBeforeAlter(t *testing.T) {
	backends := []struct {
		name   string
		legacy bool
	}{
		{name: "native_json", legacy: false},
		{name: "legacy_json", legacy: true},
	}

	for _, bk := range backends {
		t.Run(bk.name, func(t *testing.T) {
			// 1. Disjoint insert committed before READ COMMITTED ALTER (with prior
			//    write or FOR UPDATE row lock in tx1) is incorporated and commits cleanly.
			for _, priorMode := range []string{"prior_write", "prior_row_lock"} {
				t.Run(priorMode+"_disjoint_insert_before_alter", func(t *testing.T) {
					_, db, cleanup := openDocAlterTestDB(t, bk.legacy)
					defer cleanup()
					ctx := context.Background()

					if _, err := db.ExecContext(ctx, `CREATE TABLE docs_rc_disjoint (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
						t.Fatalf("CREATE TABLE: %v", err)
					}
					if _, err := db.ExecContext(ctx, `INSERT INTO docs_rc_disjoint (id, name) VALUES (1, 'seed')`); err != nil {
						t.Fatalf("seed INSERT: %v", err)
					}

					tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
					if err != nil {
						t.Fatalf("BeginTx: %v", err)
					}
					if priorMode == "prior_write" {
						if _, err := tx1.ExecContext(ctx, `UPDATE docs_rc_disjoint SET name = 'tx1_updated' WHERE id = 1`); err != nil {
							_ = tx1.Rollback()
							t.Fatalf("tx1 prior UPDATE: %v", err)
						}
					} else {
						var got string
						if err := tx1.QueryRowContext(ctx, `SELECT name FROM docs_rc_disjoint WHERE id = 1 FOR UPDATE`).Scan(&got); err != nil {
							_ = tx1.Rollback()
							t.Fatalf("tx1 FOR UPDATE: %v", err)
						}
					}

					// Concurrent disjoint insert committed BEFORE tx1's ALTER refresh.
					if _, err := db.ExecContext(ctx, `INSERT INTO docs_rc_disjoint (id, name) VALUES (2, 'peer_disjoint')`); err != nil {
						_ = tx1.Rollback()
						t.Fatalf("peer disjoint INSERT: %v", err)
					}

					// READ COMMITTED refreshes before ALTER, incorporating row 2 into the replacement.
					if _, err := tx1.ExecContext(ctx, `ALTER TABLE docs_rc_disjoint ADD COLUMN extra TEXT`); err != nil {
						_ = tx1.Rollback()
						t.Fatalf("tx1 ALTER TABLE: %v", err)
					}
					if err := tx1.Commit(); err != nil {
						t.Fatalf("tx1.Commit() failed after disjoint insert before ALTER: %v", err)
					}

					var cnt int
					if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM docs_rc_disjoint`).Scan(&cnt); err != nil {
						t.Fatalf("post-commit COUNT: %v", err)
					}
					if cnt != 2 {
						t.Fatalf("post-commit COUNT = %d, want 2 (both original/updated row 1 and disjoint peer row 2)", cnt)
					}
					var peerName string
					if err := db.QueryRowContext(ctx, `SELECT name FROM docs_rc_disjoint WHERE id = 2`).Scan(&peerName); err != nil || peerName != "peer_disjoint" {
						t.Fatalf("peer row 2 = (%q, %v), want (peer_disjoint, nil)", peerName, err)
					}
					if _, err := db.ExecContext(ctx, `UPDATE docs_rc_disjoint SET extra = 'ok' WHERE id = 2`); err != nil {
						t.Fatalf("post-commit UPDATE added column extra: %v", err)
					}
				})
			}

			// 2. Concurrent schema change (CREATE INDEX) before ALTER is still rejected.
			t.Run("prior_write_concurrent_schema_change_rejected", func(t *testing.T) {
				mgr, db, cleanup := openDocAlterTestDB(t, bk.legacy)
				defer cleanup()
				ctx := context.Background()

				if _, err := db.ExecContext(ctx, `CREATE TABLE docs_rc_schema (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("CREATE TABLE: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO docs_rc_schema (id, name) VALUES (1, 'seed')`); err != nil {
					t.Fatalf("seed INSERT: %v", err)
				}

				tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				if _, err := tx1.ExecContext(ctx, `UPDATE docs_rc_schema SET name = 'tx1_updated' WHERE id = 1`); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("tx1 prior UPDATE: %v", err)
				}
				col, err := mgr.OpenCollection("docs_rc_schema")
				if err != nil {
					_ = tx1.Rollback()
					t.Fatalf("OpenCollection: %v", err)
				}
				if _, err := col.CreateIndex(collections.IndexDefinition{Name: "idx_rc_schema_peer", Field: "name"}); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("peer CreateIndex: %v", err)
				}
				if _, err := tx1.ExecContext(ctx, `ALTER TABLE docs_rc_schema ADD COLUMN extra TEXT`); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("tx1 ALTER: %v", err)
				}
				if err := tx1.Commit(); err == nil {
					t.Fatalf("expected commit to reject concurrent schema change before ALTER")
				} else if !errors.Is(err, collections.ErrTxnConflict) && !strings.Contains(strings.ToLower(err.Error()), "conflict") {
					t.Fatalf("expected ErrTxnConflict, got: %v", err)
				}
			})

			// 3. Disjoint insert committed AFTER ALTER (not incorporated into the
			//    replacement) is still rejected even after a later RC refresh.
			t.Run("unincorporated_insert_after_alter_still_rejected", func(t *testing.T) {
				_, db, cleanup := openDocAlterTestDB(t, bk.legacy)
				defer cleanup()
				ctx := context.Background()

				if _, err := db.ExecContext(ctx, `CREATE TABLE docs_rc_after (id INT, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
					t.Fatalf("CREATE TABLE: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO docs_rc_after (id, name) VALUES (1, 'seed')`); err != nil {
					t.Fatalf("seed INSERT: %v", err)
				}

				tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				if _, err := tx1.ExecContext(ctx, `UPDATE docs_rc_after SET name = 'tx1_updated' WHERE id = 1`); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("tx1 prior UPDATE: %v", err)
				}
				if _, err := tx1.ExecContext(ctx, `ALTER TABLE docs_rc_after ADD COLUMN extra TEXT`); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("tx1 ALTER: %v", err)
				}
				// Concurrent insert arrives AFTER ALTER scanned and backfilled.
				if _, err := db.ExecContext(ctx, `INSERT INTO docs_rc_after (id, name) VALUES (2, 'late_peer')`); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("late peer INSERT: %v", err)
				}
				// Subsequent RC statement triggers RefreshForStatement; must keep ALTER's earlier data baseline.
				var cnt int
				if err := tx1.QueryRowContext(ctx, `SELECT COUNT(*) FROM docs_rc_after`).Scan(&cnt); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("post-alter SELECT: %v", err)
				}
				if err := tx1.Commit(); err == nil {
					t.Fatalf("expected commit to reject unincorporated insert arriving after ALTER")
				} else if !errors.Is(err, collections.ErrTxnConflict) && !strings.Contains(strings.ToLower(err.Error()), "conflict") {
					t.Fatalf("expected ErrTxnConflict, got: %v", err)
				}
				var lateName string
				if err := db.QueryRowContext(ctx, `SELECT name FROM docs_rc_after WHERE id = 2`).Scan(&lateName); err != nil || lateName != "late_peer" {
					t.Fatalf("late peer row 2 was lost: (%q, %v)", lateName, err)
				}
			})
		})
	}
}
