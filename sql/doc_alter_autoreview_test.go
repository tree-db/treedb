package sql_test

import (
	"bytes"
	"context"
	stdsql "database/sql"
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
		return mgr, db, func() {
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
	return mgr, db, func() {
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
