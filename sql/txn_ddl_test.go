package sql_test

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	tdbsql "treedb.dev/sql"
)

func openNativeSQLTestManager(t testing.TB) (*collections.CollectionManager, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open native owner: %v", err)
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

func TestSQLTxnDDL_CreateTableRollbackAndCommit(t *testing.T) {
	engines := []struct {
		name      string
		createSQL string
		insertSQL string
		selectSQL string
	}{
		{
			name:      "row",
			createSQL: `CREATE TABLE mig_users (id BIGINT PRIMARY KEY, name TEXT NOT NULL) ENGINE = row`,
			insertSQL: `INSERT INTO mig_users (id, name) VALUES (1, 'alice'), (2, 'bob')`,
			selectSQL: `SELECT id, name FROM mig_users ORDER BY id`,
		},
		{
			name:      "json",
			createSQL: `CREATE TABLE mig_users (id BIGINT, name TEXT) ENGINE = document WITH (document_format = 'json')`,
			insertSQL: `INSERT INTO mig_users (_id, id, name) VALUES ('1', 1, 'alice'), ('2', 2, 'bob')`,
			selectSQL: `SELECT id, name FROM mig_users ORDER BY id`,
		},
	}

	for _, eng := range engines {
		t.Run(eng.name, func(t *testing.T) {
			mgr, cleanup := openNativeSQLTestManager(t)
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			// 1. CREATE TABLE + INSERT + SELECT (RYOW) + ROLLBACK -> zero catalog entry left.
			tx, err := db.Begin()
			if err != nil {
				t.Fatalf("begin rollback tx: %v", err)
			}
			if _, err := tx.Exec(eng.createSQL); err != nil {
				t.Fatalf("CREATE TABLE in tx: %v", err)
			}
			if _, err := tx.Exec(eng.insertSQL); err != nil {
				t.Fatalf("INSERT into newly created table in tx: %v", err)
			}
			// RYOW inside tx must see both rows.
			rows, err := tx.Query(eng.selectSQL)
			if err != nil {
				t.Fatalf("SELECT in tx: %v", err)
			}
			var gotNames []string
			for rows.Next() {
				var id int64
				var name string
				if err := rows.Scan(&id, &name); err != nil {
					t.Fatalf("scan in tx: %v", err)
				}
				gotNames = append(gotNames, name)
			}
			_ = rows.Close()
			if len(gotNames) != 2 || gotNames[0] != "alice" || gotNames[1] != "bob" {
				t.Fatalf("RYOW rows = %v, want [alice bob]", gotNames)
			}
			// Another connection outside the tx must NOT see the uncommitted table.
			if _, err := db.Query(`SELECT * FROM mig_users`); !errors.Is(err, collections.ErrCollectionNotFound) {
				t.Fatalf("uncommitted table visible outside tx: err=%v, want ErrCollectionNotFound", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatalf("rollback: %v", err)
			}
			if _, err := mgr.OpenCollection("mig_users"); !errors.Is(err, collections.ErrCollectionNotFound) {
				t.Fatalf("table still exists after ROLLBACK: err=%v", err)
			}
			if tables := queryShowTables(t, db); len(tables) != 0 {
				t.Fatalf("SHOW TABLES after ROLLBACK = %v, want empty", tables)
			}

			// 2. CREATE TABLE + INSERT + UPDATE + DELETE + COMMIT -> published atomically.
			tx2, err := db.Begin()
			if err != nil {
				t.Fatalf("begin commit tx: %v", err)
			}
			if _, err := tx2.Exec(eng.createSQL); err != nil {
				t.Fatalf("CREATE TABLE in tx2: %v", err)
			}
			if _, err := tx2.Exec(eng.insertSQL); err != nil {
				t.Fatalf("INSERT in tx2: %v", err)
			}
			if _, err := tx2.Exec(`UPDATE mig_users SET name = 'alicia' WHERE id = 1`); err != nil {
				t.Fatalf("UPDATE in tx2: %v", err)
			}
			if _, err := tx2.Exec(`DELETE FROM mig_users WHERE id = 2`); err != nil {
				t.Fatalf("DELETE in tx2: %v", err)
			}
			if err := tx2.Commit(); err != nil {
				t.Fatalf("commit tx2: %v", err)
			}

			// Subsequent session must see mig_users and its updated row.
			var id int64
			var name string
			if err := db.QueryRow(eng.selectSQL).Scan(&id, &name); err != nil {
				t.Fatalf("SELECT after commit: %v", err)
			}
			if id != 1 || name != "alicia" {
				t.Fatalf("after commit got (%d, %q), want (1, alicia)", id, name)
			}
		})
	}
}

func TestSQLTxnDDL_DropTableRollbackAndCommit(t *testing.T) {
	engines := []struct {
		name      string
		createSQL string
		insertSQL string
	}{
		{
			name:      "row",
			createSQL: `CREATE TABLE drop_me (id BIGINT PRIMARY KEY, val TEXT) ENGINE = row`,
			insertSQL: `INSERT INTO drop_me (id, val) VALUES (1, 'keep')`,
		},
		{
			name:      "json",
			createSQL: `CREATE TABLE drop_me (id BIGINT, val TEXT) ENGINE = document WITH (document_format = 'json')`,
			insertSQL: `INSERT INTO drop_me (_id, id, val) VALUES ('1', 1, 'keep')`,
		},
	}

	for _, eng := range engines {
		t.Run(eng.name, func(t *testing.T) {
			mgr, cleanup := openNativeSQLTestManager(t)
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			if _, err := db.Exec(eng.createSQL); err != nil {
				t.Fatalf("seed create: %v", err)
			}
			if _, err := db.Exec(eng.insertSQL); err != nil {
				t.Fatalf("seed insert: %v", err)
			}

			// DROP TABLE + ROLLBACK preserves table and rows.
			tx, err := db.Begin()
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.Exec(`DROP TABLE drop_me`); err != nil {
				t.Fatalf("DROP TABLE in tx: %v", err)
			}
			if _, err := tx.Query(`SELECT * FROM drop_me`); !errors.Is(err, collections.ErrCollectionNotFound) {
				t.Fatalf("SELECT after DROP TABLE in tx: err=%v, want ErrCollectionNotFound", err)
			}
			// Outside session still sees drop_me before COMMIT.
			var v string
			if err := db.QueryRow(`SELECT val FROM drop_me WHERE id = 1`).Scan(&v); err != nil || v != "keep" {
				t.Fatalf("outside SELECT during uncommitted DROP: got (%q, %v), want (keep, nil)", v, err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatalf("rollback: %v", err)
			}
			if err := db.QueryRow(`SELECT val FROM drop_me WHERE id = 1`).Scan(&v); err != nil || v != "keep" {
				t.Fatalf("after ROLLBACK of DROP TABLE: got (%q, %v), want (keep, nil)", v, err)
			}

			// DROP TABLE + COMMIT removes table.
			tx2, err := db.Begin()
			if err != nil {
				t.Fatalf("begin tx2: %v", err)
			}
			if _, err := tx2.Exec(`DROP TABLE drop_me`); err != nil {
				t.Fatalf("DROP TABLE in tx2: %v", err)
			}
			if err := tx2.Commit(); err != nil {
				t.Fatalf("commit tx2: %v", err)
			}
			if _, err := mgr.OpenCollection("drop_me"); !errors.Is(err, collections.ErrCollectionNotFound) {
				t.Fatalf("table still exists after committed DROP TABLE: err=%v", err)
			}
		})
	}
}

func TestSQLTxnDDL_AlterTableRollbackAndCommit(t *testing.T) {
	engines := []struct {
		name       string
		createSQL  string
		insert1SQL string
		insert2SQL string
	}{
		{
			name:       "row",
			createSQL:  `CREATE TABLE alt_tbl (id BIGINT PRIMARY KEY, name TEXT) ENGINE = row`,
			insert1SQL: `INSERT INTO alt_tbl (id, name) VALUES (1, 'one')`,
			insert2SQL: `INSERT INTO alt_tbl (id, name, note) VALUES (2, 'two', 'added')`,
		},
		{
			name:       "json",
			createSQL:  `CREATE TABLE alt_tbl (id BIGINT, name TEXT) ENGINE = document WITH (document_format = 'json')`,
			insert1SQL: `INSERT INTO alt_tbl (_id, id, name) VALUES ('1', 1, 'one')`,
			insert2SQL: `INSERT INTO alt_tbl (_id, id, name, note) VALUES ('2', 2, 'two', 'added')`,
		},
	}

	for _, eng := range engines {
		t.Run(eng.name, func(t *testing.T) {
			mgr, cleanup := openNativeSQLTestManager(t)
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			if _, err := db.Exec(eng.createSQL); err != nil {
				t.Fatalf("seed create: %v", err)
			}
			if _, err := db.Exec(eng.insert1SQL); err != nil {
				t.Fatalf("seed insert: %v", err)
			}

			// ALTER TABLE ADD COLUMN + INSERT + RYOW SELECT + ROLLBACK.
			tx, err := db.Begin()
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.Exec(`ALTER TABLE alt_tbl ADD COLUMN note TEXT NULL`); err != nil {
				t.Fatalf("ALTER TABLE ADD COLUMN in tx: %v", err)
			}
			if _, err := tx.Exec(eng.insert2SQL); err != nil {
				t.Fatalf("INSERT with new column in tx: %v", err)
			}
			var cnt int64
			if err := tx.QueryRow(`SELECT COUNT(*) FROM alt_tbl WHERE note = 'added'`).Scan(&cnt); err != nil || cnt != 1 {
				t.Fatalf("RYOW SELECT on added column: got (%d, %v), want (1, nil)", cnt, err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatalf("rollback: %v", err)
			}

			// Verify schema and rows reverted after ROLLBACK.
			col, err := mgr.OpenCollection("alt_tbl")
			if err != nil {
				t.Fatalf("open alt_tbl: %v", err)
			}
			for _, dc := range tdbsql.DeclaredSchemaColumns(col.Meta()) {
				if dc == "note" {
					t.Fatalf("column 'note' persisted after ROLLBACK")
				}
			}
			if err := db.QueryRow(`SELECT COUNT(*) FROM alt_tbl`).Scan(&cnt); err != nil || cnt != 1 {
				t.Fatalf("row count after ROLLBACK = (%d, %v), want (1, nil)", cnt, err)
			}

			// ALTER TABLE ADD COLUMN + INSERT + COMMIT.
			tx2, err := db.Begin()
			if err != nil {
				t.Fatalf("begin tx2: %v", err)
			}
			if _, err := tx2.Exec(`ALTER TABLE alt_tbl ADD COLUMN note TEXT NULL`); err != nil {
				t.Fatalf("ALTER TABLE ADD COLUMN in tx2: %v", err)
			}
			if _, err := tx2.Exec(eng.insert2SQL); err != nil {
				t.Fatalf("INSERT with new column in tx2: %v", err)
			}
			if err := tx2.Commit(); err != nil {
				t.Fatalf("commit tx2: %v", err)
			}

			var note1 stdsql.NullString
			if err := db.QueryRow(`SELECT note FROM alt_tbl WHERE id = 1`).Scan(&note1); err != nil || note1.Valid {
				t.Fatalf("row 1 note after COMMIT = (%+v, %v), want NULL", note1, err)
			}
			var note2 stdsql.NullString
			if err := db.QueryRow(`SELECT note FROM alt_tbl WHERE id = 2`).Scan(&note2); err != nil || !note2.Valid || note2.String != "added" {
				t.Fatalf("row 2 note after COMMIT = (%+v, %v), want 'added'", note2, err)
			}
		})
	}
}

func TestSQLTxnDDL_CreateAndDropIndexRollbackAndCommit(t *testing.T) {
	engines := []struct {
		name      string
		createSQL string
		insertSQL string
	}{
		{
			name:      "row",
			createSQL: `CREATE TABLE idx_tbl (id BIGINT PRIMARY KEY, email TEXT) ENGINE = row`,
			insertSQL: `INSERT INTO idx_tbl (id, email) VALUES (1, 'a@example.com')`,
		},
		{
			name:      "json",
			createSQL: `CREATE TABLE idx_tbl (id BIGINT, email TEXT) ENGINE = document WITH (document_format = 'json')`,
			insertSQL: `INSERT INTO idx_tbl (_id, id, email) VALUES ('1', 1, 'a@example.com')`,
		},
	}

	for _, eng := range engines {
		t.Run(eng.name, func(t *testing.T) {
			mgr, cleanup := openNativeSQLTestManager(t)
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			if _, err := db.Exec(eng.createSQL); err != nil {
				t.Fatalf("seed create: %v", err)
			}
			if _, err := db.Exec(eng.insertSQL); err != nil {
				t.Fatalf("seed insert: %v", err)
			}

			// CREATE INDEX + ROLLBACK -> no index exists.
			tx, err := db.Begin()
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.Exec(`CREATE INDEX idx_email ON idx_tbl (email)`); err != nil {
				t.Fatalf("CREATE INDEX in tx: %v", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatalf("rollback: %v", err)
			}
			col, err := mgr.OpenCollection("idx_tbl")
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			if len(col.Meta().Indexes) != 0 {
				t.Fatalf("indexes after ROLLBACK = %+v, want empty", col.Meta().Indexes)
			}

			// CREATE INDEX + COMMIT -> index persists.
			tx2, err := db.Begin()
			if err != nil {
				t.Fatalf("begin tx2: %v", err)
			}
			if _, err := tx2.Exec(`CREATE UNIQUE INDEX idx_email ON idx_tbl (email)`); err != nil {
				t.Fatalf("CREATE UNIQUE INDEX in tx2: %v", err)
			}
			if err := tx2.Commit(); err != nil {
				t.Fatalf("commit tx2: %v", err)
			}
			col, _ = mgr.OpenCollection("idx_tbl")
			if len(col.Meta().Indexes) != 1 || col.Meta().Indexes[0].Name != "idx_email" {
				t.Fatalf("indexes after COMMIT = %+v, want [idx_email]", col.Meta().Indexes)
			}

			// DROP INDEX + ROLLBACK -> index restored.
			tx3, err := db.Begin()
			if err != nil {
				t.Fatalf("begin tx3: %v", err)
			}
			if _, err := tx3.Exec(`DROP INDEX idx_email ON idx_tbl`); err != nil {
				t.Fatalf("DROP INDEX in tx3: %v", err)
			}
			if err := tx3.Rollback(); err != nil {
				t.Fatalf("rollback tx3: %v", err)
			}
			col, _ = mgr.OpenCollection("idx_tbl")
			if len(col.Meta().Indexes) != 1 || col.Meta().Indexes[0].Name != "idx_email" {
				t.Fatalf("indexes after ROLLBACK of DROP INDEX = %+v, want [idx_email]", col.Meta().Indexes)
			}

			// DROP INDEX + COMMIT -> index removed.
			tx4, err := db.Begin()
			if err != nil {
				t.Fatalf("begin tx4: %v", err)
			}
			if _, err := tx4.Exec(`DROP INDEX idx_email ON idx_tbl`); err != nil {
				t.Fatalf("DROP INDEX in tx4: %v", err)
			}
			if err := tx4.Commit(); err != nil {
				t.Fatalf("commit tx4: %v", err)
			}
			col, _ = mgr.OpenCollection("idx_tbl")
			if len(col.Meta().Indexes) != 0 {
				t.Fatalf("indexes after COMMIT of DROP INDEX = %+v, want empty", col.Meta().Indexes)
			}
		})
	}
}

func TestSQLTxnDDL_Savepoints(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE keep_tbl (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO keep_tbl (id, v) VALUES (1, 'orig')`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(`CREATE TABLE t1 (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		t.Fatalf("create t1: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO t1 (id, v) VALUES (1, 't1_val')`); err != nil {
		t.Fatalf("insert t1: %v", err)
	}
	if _, err := tx.Exec(`SAVEPOINT sp1`); err != nil {
		t.Fatalf("savepoint sp1: %v", err)
	}
	if _, err := tx.Exec(`CREATE TABLE t2 (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		t.Fatalf("create t2: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO t2 (id, v) VALUES (2, 't2_val')`); err != nil {
		t.Fatalf("insert t2: %v", err)
	}
	if _, err := tx.Exec(`DROP TABLE keep_tbl`); err != nil {
		t.Fatalf("drop keep_tbl: %v", err)
	}
	if _, err := tx.Exec(`ROLLBACK TO SAVEPOINT sp1`); err != nil {
		t.Fatalf("rollback to sp1: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// t1 must exist with its row.
	var v string
	if err := db.QueryRow(`SELECT v FROM t1 WHERE id = 1`).Scan(&v); err != nil || v != "t1_val" {
		t.Fatalf("t1 after commit: got (%q, %v), want (t1_val, nil)", v, err)
	}
	// t2 must NOT exist.
	if _, err := mgr.OpenCollection("t2"); !errors.Is(err, collections.ErrCollectionNotFound) {
		t.Fatalf("t2 exists after ROLLBACK TO SAVEPOINT: err=%v", err)
	}
	// keep_tbl must still exist with its original row.
	if err := db.QueryRow(`SELECT v FROM keep_tbl WHERE id = 1`).Scan(&v); err != nil || v != "orig" {
		t.Fatalf("keep_tbl after commit: got (%q, %v), want (orig, nil)", v, err)
	}
}

func TestSQLTxnDDL_ReadOnlyRejectsDDL(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE ro_tbl (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_v ON ro_tbl (v)`); err != nil {
		t.Fatalf("seed index: %v", err)
	}

	tx, err := db.BeginTx(context.Background(), &stdsql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("begin read only: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	ddlStmts := []string{
		`CREATE TABLE ro_new (id BIGINT PRIMARY KEY) ENGINE = row`,
		`DROP TABLE ro_tbl`,
		`ALTER TABLE ro_tbl ADD COLUMN extra TEXT NULL`,
		`CREATE INDEX idx_v2 ON ro_tbl (v)`,
		`DROP INDEX idx_v ON ro_tbl`,
	}
	for _, q := range ddlStmts {
		if _, err := tx.Exec(q); !errors.Is(err, tdbsql.ErrReadOnlyTransaction) {
			t.Fatalf("%q in READ ONLY tx: got err=%v, want ErrReadOnlyTransaction", q, err)
		}
	}
}

func TestSQLTxnDDL_ConcurrentIsolation(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE shared_tbl (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO shared_tbl (id, v) VALUES (1, 'init')`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				tx, err := db.Begin()
				if err != nil {
					errCh <- err
					return
				}
				tbl := "conc_tbl_" + string(rune('a'+worker))
				if _, err := tx.Exec(`CREATE TABLE ` + tbl + ` (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
					_ = tx.Rollback()
					errCh <- err
					return
				}
				if _, err := tx.Exec(`INSERT INTO ` + tbl + ` (id, v) VALUES (1, 'ok')`); err != nil {
					_ = tx.Rollback()
					errCh <- err
					return
				}
				if i%2 == 0 {
					if err := tx.Rollback(); err != nil {
						errCh <- err
						return
					}
				} else {
					if err := tx.Commit(); err != nil {
						errCh <- err
						return
					}
					if _, err := db.Exec(`DROP TABLE IF EXISTS ` + tbl); err != nil {
						errCh <- err
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent txn DDL error: %v", err)
	}
}

func TestSQLTxnDDL_CreateTableInsertOnConflict(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := tx.Exec(`CREATE TABLE upsert_new (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO upsert_new (id, v) VALUES (1, 'first')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("initial INSERT: %v", err)
	}
	var retID int64
	var retV string
	if err := tx.QueryRow(`INSERT INTO upsert_new (id, v) VALUES (1, 'updated') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, v`).Scan(&retID, &retV); err != nil {
		_ = tx.Rollback()
		t.Fatalf("INSERT ON CONFLICT DO UPDATE RETURNING: %v", err)
	}
	if retID != 1 || retV != "updated" {
		_ = tx.Rollback()
		t.Fatalf("RETURNING got (%d, %q), want (1, %q)", retID, retV, "updated")
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	var gotV string
	if err := db.QueryRow(`SELECT v FROM upsert_new WHERE id = 1`).Scan(&gotV); err != nil {
		t.Fatalf("post-commit SELECT: %v", err)
	}
	if gotV != "updated" {
		t.Fatalf("post-commit v=%q, want %q", gotV, "updated")
	}
}

func TestSQLTxnDDL_DropRecreateDifferentSchemaAndSavepointRollback(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE recreate_tbl (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO recreate_tbl (id, v) VALUES (1, 'orig')`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	// Part 1: DROP + CREATE with different schema + INSERT + SELECT (direct & extended) + ROLLBACK.
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin 1: %v", err)
	}
	if _, err := tx.Exec(`DROP TABLE recreate_tbl`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("DROP TABLE: %v", err)
	}
	if _, err := tx.Exec(`CREATE TABLE recreate_tbl (id BIGINT PRIMARY KEY, score BIGINT, tag TEXT) ENGINE = row`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("CREATE TABLE recreate: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO recreate_tbl (id, score, tag) VALUES (1, 99, 'fresh')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("INSERT recreated: %v", err)
	}
	var gotScore int64
	var gotTag string
	if err := tx.QueryRow(`SELECT score, tag FROM recreate_tbl WHERE id = 1`).Scan(&gotScore, &gotTag); err != nil {
		_ = tx.Rollback()
		t.Fatalf("direct SELECT recreated: %v", err)
	}
	if gotScore != 99 || gotTag != "fresh" {
		_ = tx.Rollback()
		t.Fatalf("direct SELECT got (%d, %q), want (99, %q)", gotScore, gotTag, "fresh")
	}
	if err := tx.QueryRow(`WITH c AS (SELECT id, score, tag FROM recreate_tbl) SELECT score, tag FROM c WHERE id = 1`).Scan(&gotScore, &gotTag); err != nil {
		_ = tx.Rollback()
		t.Fatalf("extended SELECT recreated: %v", err)
	}
	if gotScore != 99 || gotTag != "fresh" {
		_ = tx.Rollback()
		t.Fatalf("extended SELECT got (%d, %q), want (99, %q)", gotScore, gotTag, "fresh")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback 1: %v", err)
	}

	var origV string
	if err := db.QueryRow(`SELECT v FROM recreate_tbl WHERE id = 1`).Scan(&origV); err != nil {
		t.Fatalf("post-rollback SELECT: %v", err)
	}
	if origV != "orig" {
		t.Fatalf("post-rollback v=%q, want %q", origV, "orig")
	}

	// Part 2: SAVEPOINT -> DROP -> CREATE -> INSERT(id=1) -> ROLLBACK TO SAVEPOINT -> UPDATE(id=1) -> COMMIT.
	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin 2: %v", err)
	}
	if _, err := tx2.Exec(`SAVEPOINT sp`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("SAVEPOINT: %v", err)
	}
	if _, err := tx2.Exec(`DROP TABLE recreate_tbl`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("DROP TABLE 2: %v", err)
	}
	if _, err := tx2.Exec(`CREATE TABLE recreate_tbl (id BIGINT PRIMARY KEY, score BIGINT) ENGINE = row`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("CREATE TABLE 2: %v", err)
	}
	if _, err := tx2.Exec(`INSERT INTO recreate_tbl (id, score) VALUES (1, 42)`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("INSERT 2: %v", err)
	}
	if _, err := tx2.Exec(`ROLLBACK TO SAVEPOINT sp`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("ROLLBACK TO SAVEPOINT: %v", err)
	}
	if _, err := tx2.Exec(`UPDATE recreate_tbl SET v = 'updated_after_sp' WHERE id = 1`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("UPDATE after savepoint rollback: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("Commit 2: %v", err)
	}

	var updatedV string
	if err := db.QueryRow(`SELECT v FROM recreate_tbl WHERE id = 1`).Scan(&updatedV); err != nil {
		t.Fatalf("post-commit SELECT 2: %v", err)
	}
	if updatedV != "updated_after_sp" {
		t.Fatalf("post-commit v=%q, want %q", updatedV, "updated_after_sp")
	}
}

func TestSQLTxnDDL_CreateUniqueIndexThenInsertDuplicateFailsAtomically(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE uniq_late_tbl (id BIGINT PRIMARY KEY, v TEXT) ENGINE = row`); err != nil {
		t.Fatalf("seed create: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO uniq_late_tbl (id, v) VALUES (1, 'dup')`); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := tx.Exec(`CREATE UNIQUE INDEX idx_uniq_late_v ON uniq_late_tbl (v)`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("CREATE UNIQUE INDEX: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO uniq_late_tbl (id, v) VALUES (2, 'dup')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("INSERT duplicate: %v", err)
	}
	if err := tx.Commit(); err == nil {
		t.Fatalf("expected Commit to fail due to duplicate value violating pending unique index")
	}

	// Verify atomicity: duplicate row (id=2) must NOT have been committed.
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM uniq_late_tbl`).Scan(&cnt); err != nil {
		t.Fatalf("post-failed-commit COUNT: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("post-failed-commit row count=%d, want 1", cnt)
	}
}

func TestSQLTxnDDL_AlterAddColumnDefaultPreservesUntouchedJSONRawBytes(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE DOMAIN status_dom AS TEXT DEFAULT 'active'`); err != nil {
		t.Fatalf("CREATE DOMAIN: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE raw_json_backfill (id BIGINT) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	col, err := mgr.OpenCollection("raw_json_backfill")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	// Raw JSON with duplicate members in an untouched field, an unpaired
	// surrogate escape, and a >2^53 integer that float64 would round.
	origRaw := []byte(`{"id":1,"dup":1,"dup":2,"raw":"\uD800","big":9007199254740993}`)
	if _, err := col.Insert([]byte("doc1"), origRaw); err != nil {
		t.Fatalf("Insert raw JSON: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := tx.Exec(`ALTER TABLE raw_json_backfill ADD COLUMN status status_dom`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ALTER TABLE ADD COLUMN domain default: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	liveCol, err := mgr.OpenCollection("raw_json_backfill")
	if err != nil {
		t.Fatalf("re-OpenCollection: %v", err)
	}
	gotRaw, err := liveCol.Get([]byte("doc1"))
	if err != nil {
		t.Fatalf("Get doc1: %v", err)
	}
	wantPrefix := []byte(`{"id":1,"dup":1,"dup":2,"raw":"\uD800","big":9007199254740993`)
	if !bytes.Contains(gotRaw, wantPrefix) {
		t.Fatalf("backfilled JSON lost untouched raw bytes: got=%s want prefix=%s", gotRaw, wantPrefix)
	}
	if !bytes.Contains(gotRaw, []byte(`"status":"active"`)) {
		t.Fatalf("backfilled JSON missing default status: got=%s", gotRaw)
	}
}

func TestSQLTxnDDL_AlterAddColumnDomainDefault_VolatileAndNotNull(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	for _, ddl := range []string{
		`CREATE DOMAIN rand_dom AS DOUBLE PRECISION DEFAULT random()`,
		`CREATE DOMAIN nn_def_dom AS BIGINT DEFAULT 7`,
		`CREATE DOMAIN no_def_dom AS BIGINT`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatalf("exec %q: %v", ddl, err)
		}
	}

	assertDistinctFloatRows := func(t *testing.T, queryer interface {
		Query(string, ...any) (*stdsql.Rows, error)
	}, q string, wantRows int) {
		t.Helper()
		rows, err := queryer.Query(q)
		if err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		defer func() { _ = rows.Close() }()
		seen := make(map[float64]struct{}, wantRows)
		count := 0
		for rows.Next() {
			var v float64
			if err := rows.Scan(&v); err != nil {
				t.Fatalf("scan %q: %v", q, err)
			}
			seen[v] = struct{}{}
			count++
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err %q: %v", q, err)
		}
		if count != wantRows {
			t.Fatalf("query %q returned %d rows, want %d", q, count, wantRows)
		}
		if len(seen) < 2 {
			t.Fatalf("query %q produced identical values across all %d rows (%v); expected per-row volatile evaluation", q, wantRows, seen)
		}
	}

	// 1. Populated document table — autocommit volatile domain default.
	if _, err := db.Exec(`CREATE TABLE doc_auto_dom (id BIGINT) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE doc_auto_dom: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO doc_auto_dom (_id, id) VALUES ('1', 1), ('2', 2), ('3', 3)`); err != nil {
		t.Fatalf("INSERT doc_auto_dom: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE doc_auto_dom ADD COLUMN r rand_dom`); err != nil {
		t.Fatalf("ALTER TABLE doc_auto_dom ADD COLUMN r rand_dom: %v", err)
	}
	assertDistinctFloatRows(t, db, `SELECT r FROM doc_auto_dom ORDER BY id`, 3)

	// 2. Populated document table — in-tx volatile domain default (RYOW + post-commit).
	if _, err := db.Exec(`CREATE TABLE doc_tx_dom (id BIGINT) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE doc_tx_dom: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO doc_tx_dom (_id, id) VALUES ('1', 1), ('2', 2), ('3', 3)`); err != nil {
		t.Fatalf("INSERT doc_tx_dom: %v", err)
	}
	txDoc, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin doc_tx_dom: %v", err)
	}
	if _, err := txDoc.Exec(`ALTER TABLE doc_tx_dom ADD COLUMN r rand_dom`); err != nil {
		_ = txDoc.Rollback()
		t.Fatalf("tx ALTER TABLE doc_tx_dom: %v", err)
	}
	assertDistinctFloatRows(t, txDoc, `SELECT r FROM doc_tx_dom ORDER BY id`, 3)
	if err := txDoc.Commit(); err != nil {
		t.Fatalf("Commit doc_tx_dom: %v", err)
	}
	assertDistinctFloatRows(t, db, `SELECT r FROM doc_tx_dom ORDER BY id`, 3)

	// 3. Populated row table — autocommit volatile domain default AND NOT NULL inherited domain default.
	if _, err := db.Exec(`CREATE TABLE row_auto_dom (id BIGINT PRIMARY KEY, name TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE row_auto_dom: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO row_auto_dom (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')`); err != nil {
		t.Fatalf("INSERT row_auto_dom: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE row_auto_dom ADD COLUMN r rand_dom`); err != nil {
		t.Fatalf("ALTER TABLE row_auto_dom ADD COLUMN r rand_dom: %v", err)
	}
	assertDistinctFloatRows(t, db, `SELECT r FROM row_auto_dom ORDER BY id`, 3)
	if _, err := db.Exec(`ALTER TABLE row_auto_dom ADD COLUMN n nn_def_dom NOT NULL`); err != nil {
		t.Fatalf("ALTER TABLE row_auto_dom ADD COLUMN n nn_def_dom NOT NULL: %v", err)
	}
	var sumN int64
	if err := db.QueryRow(`SELECT SUM(n) FROM row_auto_dom`).Scan(&sumN); err != nil {
		t.Fatalf("SELECT SUM(n) row_auto_dom: %v", err)
	}
	if sumN != 21 {
		t.Fatalf("row_auto_dom SUM(n) = %d, want 21", sumN)
	}
	if _, err := db.Exec(`ALTER TABLE row_auto_dom ADD COLUMN bad no_def_dom NOT NULL`); err == nil {
		t.Fatalf("expected autocommit ADD COLUMN no_def_dom NOT NULL on populated row table to fail")
	}

	// 4. Populated row table — in-tx volatile domain default AND NOT NULL inherited domain default.
	if _, err := db.Exec(`CREATE TABLE row_tx_dom (id BIGINT PRIMARY KEY, name TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE row_tx_dom: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO row_tx_dom (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')`); err != nil {
		t.Fatalf("INSERT row_tx_dom: %v", err)
	}
	txRow, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin row_tx_dom: %v", err)
	}
	if _, err := txRow.Exec(`ALTER TABLE row_tx_dom ADD COLUMN r rand_dom`); err != nil {
		_ = txRow.Rollback()
		t.Fatalf("tx ALTER TABLE row_tx_dom ADD COLUMN r: %v", err)
	}
	if _, err := txRow.Exec(`ALTER TABLE row_tx_dom ADD COLUMN n nn_def_dom NOT NULL`); err != nil {
		_ = txRow.Rollback()
		t.Fatalf("tx ALTER TABLE row_tx_dom ADD COLUMN n NOT NULL: %v", err)
	}
	assertDistinctFloatRows(t, txRow, `SELECT r FROM row_tx_dom ORDER BY id`, 3)
	if err := txRow.QueryRow(`SELECT SUM(n) FROM row_tx_dom`).Scan(&sumN); err != nil {
		_ = txRow.Rollback()
		t.Fatalf("tx RYOW SUM(n) row_tx_dom: %v", err)
	}
	if sumN != 21 {
		_ = txRow.Rollback()
		t.Fatalf("tx RYOW row_tx_dom SUM(n) = %d, want 21", sumN)
	}
	if err := txRow.Commit(); err != nil {
		t.Fatalf("Commit row_tx_dom: %v", err)
	}
	assertDistinctFloatRows(t, db, `SELECT r FROM row_tx_dom ORDER BY id`, 3)
	if err := db.QueryRow(`SELECT SUM(n) FROM row_tx_dom`).Scan(&sumN); err != nil {
		t.Fatalf("post-commit SUM(n) row_tx_dom: %v", err)
	}
	if sumN != 21 {
		t.Fatalf("post-commit row_tx_dom SUM(n) = %d, want 21", sumN)
	}

	txBad, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin txBad: %v", err)
	}
	if _, err := txBad.Exec(`ALTER TABLE row_tx_dom ADD COLUMN bad no_def_dom NOT NULL`); err == nil {
		_ = txBad.Rollback()
		t.Fatalf("expected in-tx ADD COLUMN no_def_dom NOT NULL on populated row table to fail")
	}
	_ = txBad.Rollback()

	// 5. Populated document table — in-tx ALTER TABLE ADD COLUMN with nullable
	//    domain DEFAULT NULL must preserve all existing documents (RYOW and post-commit).
	if _, err := db.Exec(`CREATE DOMAIN null_def_dom AS TEXT DEFAULT NULL`); err != nil {
		t.Fatalf("CREATE DOMAIN null_def_dom: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE doc_tx_null_dom (id BIGINT, label TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE doc_tx_null_dom: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO doc_tx_null_dom (_id, id, label) VALUES ('d1', 1, 'alpha'), ('d2', 2, 'beta')`); err != nil {
		t.Fatalf("INSERT doc_tx_null_dom: %v", err)
	}
	txNullDom, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin doc_tx_null_dom: %v", err)
	}
	if _, err := txNullDom.Exec(`ALTER TABLE doc_tx_null_dom ADD COLUMN opt null_def_dom`); err != nil {
		_ = txNullDom.Rollback()
		t.Fatalf("tx ALTER TABLE doc_tx_null_dom ADD COLUMN opt null_def_dom: %v", err)
	}
	checkNullDomRows := func(label string, q interface {
		Query(string, ...any) (*stdsql.Rows, error)
	}) {
		t.Helper()
		rows, qErr := q.Query(`SELECT _id, id, label, opt FROM doc_tx_null_dom ORDER BY id`)
		if qErr != nil {
			t.Fatalf("%s query: %v", label, qErr)
		}
		defer func() { _ = rows.Close() }()
		type rowRec struct {
			docID string
			id    int64
			lbl   string
			opt   stdsql.NullString
		}
		var got []rowRec
		for rows.Next() {
			var r rowRec
			if sErr := rows.Scan(&r.docID, &r.id, &r.lbl, &r.opt); sErr != nil {
				t.Fatalf("%s scan: %v", label, sErr)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("%s rows.Err: %v", label, err)
		}
		if len(got) != 2 || got[0].docID != "d1" || got[0].lbl != "alpha" || got[0].opt.Valid || got[1].docID != "d2" || got[1].lbl != "beta" || got[1].opt.Valid {
			t.Fatalf("%s rows mismatch: got=%+v", label, got)
		}
	}
	checkNullDomRows("RYOW", txNullDom)
	if err := txNullDom.Commit(); err != nil {
		t.Fatalf("Commit doc_tx_null_dom: %v", err)
	}
	checkNullDomRows("post-commit", db)

	// 6. Newly staged template-v1 table in a transaction: BYTEA domain default
	//    must read as native bytes (not base64 string) both in RYOW and post-commit,
	//    and SHOW CREATE TABLE must retain the bound domain name in-tx and post-commit.
	if _, err := db.Exec(`CREATE DOMAIN bin_def_dom AS BYTEA DEFAULT '\xdeadbeef'::bytea`); err != nil {
		t.Fatalf("CREATE DOMAIN bin_def_dom: %v", err)
	}
	txBin, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin txBin: %v", err)
	}
	if _, err := txBin.Exec(`CREATE TABLE doc_tx_tpl_bin (id BIGINT PRIMARY KEY) ENGINE = document WITH (document_format = 'template-v1')`); err != nil {
		_ = txBin.Rollback()
		t.Fatalf("CREATE TABLE doc_tx_tpl_bin: %v", err)
	}
	if _, err := txBin.Exec(`INSERT INTO doc_tx_tpl_bin (id) VALUES (1)`); err != nil {
		_ = txBin.Rollback()
		t.Fatalf("INSERT doc_tx_tpl_bin: %v", err)
	}
	if _, err := txBin.Exec(`ALTER TABLE doc_tx_tpl_bin ADD COLUMN payload bin_def_dom`); err != nil {
		_ = txBin.Rollback()
		t.Fatalf("ALTER TABLE doc_tx_tpl_bin ADD COLUMN payload bin_def_dom: %v", err)
	}
	wantBin := []byte{0xDE, 0xAD, 0xBE, 0xEF}
	var ryowBin []byte
	if err := txBin.QueryRow(`SELECT payload FROM doc_tx_tpl_bin WHERE id = 1`).Scan(&ryowBin); err != nil {
		_ = txBin.Rollback()
		t.Fatalf("RYOW SELECT payload: %v", err)
	}
	if !bytes.Equal(ryowBin, wantBin) {
		_ = txBin.Rollback()
		t.Fatalf("RYOW BYTEA domain default = %x (%q), want %x", ryowBin, string(ryowBin), wantBin)
	}
	var tblName, showTxDDL string
	if err := txBin.QueryRow(`SHOW CREATE TABLE doc_tx_tpl_bin`).Scan(&tblName, &showTxDDL); err != nil {
		_ = txBin.Rollback()
		t.Fatalf("in-tx SHOW CREATE TABLE doc_tx_tpl_bin: %v", err)
	}
	if !bytes.Contains([]byte(showTxDDL), []byte("bin_def_dom")) {
		_ = txBin.Rollback()
		t.Fatalf("in-tx SHOW CREATE TABLE lost domain binding: %s", showTxDDL)
	}
	if err := txBin.Commit(); err != nil {
		t.Fatalf("Commit txBin: %v", err)
	}
	var postBin []byte
	if err := db.QueryRow(`SELECT payload FROM doc_tx_tpl_bin WHERE id = 1`).Scan(&postBin); err != nil {
		t.Fatalf("post-commit SELECT payload: %v", err)
	}
	if !bytes.Equal(postBin, wantBin) {
		t.Fatalf("post-commit BYTEA domain default = %x (%q), want %x", postBin, string(postBin), wantBin)
	}
	var showPostDDL string
	if err := db.QueryRow(`SHOW CREATE TABLE doc_tx_tpl_bin`).Scan(&tblName, &showPostDDL); err != nil {
		t.Fatalf("post-commit SHOW CREATE TABLE doc_tx_tpl_bin: %v", err)
	}
	if !bytes.Contains([]byte(showPostDDL), []byte("bin_def_dom")) {
		t.Fatalf("post-commit SHOW CREATE TABLE lost domain binding: %s", showPostDDL)
	}

	// 7. Existing undeclared document fields must be preserved (not overwritten
	//    with default) and validated against domain CHECK constraints in BOTH
	//    autocommit and explicit-transaction ALTER TABLE ADD COLUMN.
	if _, err := db.Exec(`CREATE DOMAIN pos_def7 AS INT DEFAULT 7 NOT NULL CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN pos_def7: %v", err)
	}
	for _, mode := range []string{"autocommit", "tx"} {
		tbl := "doc_preserve_" + mode
		if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id INT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("%s CREATE TABLE: %v", mode, err)
		}
		col, err := mgr.OpenCollection(tbl)
		if err != nil {
			t.Fatalf("%s OpenCollection: %v", mode, err)
		}
		// Row 1 already has undeclared qty=42; row 2 is missing qty.
		if _, err := col.Insert([]byte("p1"), []byte(`{"id":1,"qty":42}`)); err != nil {
			t.Fatalf("%s Insert p1: %v", mode, err)
		}
		if _, err := col.Insert([]byte("p2"), []byte(`{"id":2}`)); err != nil {
			t.Fatalf("%s Insert p2: %v", mode, err)
		}
		if mode == "autocommit" {
			if _, err := db.Exec(`ALTER TABLE ` + tbl + ` ADD COLUMN qty pos_def7`); err != nil {
				t.Fatalf("%s ALTER ADD COLUMN qty pos_def7: %v", mode, err)
			}
		} else {
			txP, err := db.Begin()
			if err != nil {
				t.Fatalf("%s Begin: %v", mode, err)
			}
			if _, err := txP.Exec(`ALTER TABLE ` + tbl + ` ADD COLUMN qty pos_def7`); err != nil {
				_ = txP.Rollback()
				t.Fatalf("%s tx ALTER ADD COLUMN qty pos_def7: %v", mode, err)
			}
			if err := txP.Commit(); err != nil {
				t.Fatalf("%s Commit: %v", mode, err)
			}
		}
		var q1, q2 int64
		if err := db.QueryRow(`SELECT qty FROM ` + tbl + ` WHERE id = 1`).Scan(&q1); err != nil || q1 != 42 {
			t.Fatalf("%s row 1 existing qty = (%d, %v), want 42 (must not overwrite with default 7)", mode, q1, err)
		}
		if err := db.QueryRow(`SELECT qty FROM ` + tbl + ` WHERE id = 2`).Scan(&q2); err != nil || q2 != 7 {
			t.Fatalf("%s row 2 missing qty = (%d, %v), want 7", mode, q2, err)
		}

		// Incompatible existing value (-5 violates CHECK (VALUE > 0)) must fail.
		badTbl := "doc_bad_existing_" + mode
		if _, err := db.Exec(`CREATE TABLE ` + badTbl + ` (id INT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("%s CREATE badTbl: %v", mode, err)
		}
		badCol, err := mgr.OpenCollection(badTbl)
		if err != nil {
			t.Fatalf("%s OpenCollection badTbl: %v", mode, err)
		}
		if _, err := badCol.Insert([]byte("b1"), []byte(`{"id":1,"qty":-5}`)); err != nil {
			t.Fatalf("%s Insert bad b1: %v", mode, err)
		}
		if mode == "autocommit" {
			if _, err := db.Exec(`ALTER TABLE ` + badTbl + ` ADD COLUMN qty pos_def7`); err == nil {
				t.Fatalf("%s expected ALTER to reject existing qty=-5 violating CHECK", mode)
			}
		} else {
			txB, err := db.Begin()
			if err != nil {
				t.Fatalf("%s Begin bad: %v", mode, err)
			}
			_, aErr := txB.Exec(`ALTER TABLE ` + badTbl + ` ADD COLUMN qty pos_def7`)
			_ = txB.Rollback()
			if aErr == nil {
				t.Fatalf("%s expected tx ALTER to reject existing qty=-5 violating CHECK", mode)
			}
		}
	}

	// 8. Authorized RLS AllowBypass ADD COLUMN must work inside an explicit
	//    transaction as well as autocommit, while unauthorized callers fail.
	if _, err := db.Exec(`CREATE TABLE rls_tx_alter (id INT, tenant_id TEXT, val TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE rls_tx_alter: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO rls_tx_alter (id, tenant_id, val) VALUES (1, 't1', 'v1'), (2, 't2', 'v2')`); err != nil {
		t.Fatalf("INSERT rls_tx_alter: %v", err)
	}
	mgr.SetCollectionRLSPolicy("rls_tx_alter", collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	bypassCtx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1", SubjectID: "admin", AllowBypass: true})
	noBypassCtx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1", SubjectID: "user"})
	txDeny, err := db.BeginTx(noBypassCtx, nil)
	if err != nil {
		t.Fatalf("BeginTx noBypass: %v", err)
	}
	if _, err := txDeny.ExecContext(noBypassCtx, `ALTER TABLE rls_tx_alter ADD COLUMN extra TEXT`); err == nil {
		_ = txDeny.Rollback()
		t.Fatalf("expected tx ALTER on RLS table without AllowBypass to fail")
	}
	_ = txDeny.Rollback()
	txAllow, err := db.BeginTx(bypassCtx, nil)
	if err != nil {
		t.Fatalf("BeginTx allowBypass: %v", err)
	}
	if _, err := txAllow.ExecContext(bypassCtx, `ALTER TABLE rls_tx_alter ADD COLUMN extra pos_def7`); err != nil {
		_ = txAllow.Rollback()
		t.Fatalf("tx ALTER on RLS table with AllowBypass failed: %v", err)
	}
	if err := txAllow.Commit(); err != nil {
		t.Fatalf("Commit txAllow: %v", err)
	}
	var gotT1, gotT2 int64
	if err := db.QueryRowContext(collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1"}), `SELECT extra FROM rls_tx_alter WHERE id = 1`).Scan(&gotT1); err != nil || gotT1 != 7 {
		t.Fatalf("tenant t1 extra = (%d, %v), want 7", gotT1, err)
	}
	if err := db.QueryRowContext(collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t2"}), `SELECT extra FROM rls_tx_alter WHERE id = 2`).Scan(&gotT2); err != nil || gotT2 != 7 {
		t.Fatalf("tenant t2 extra = (%d, %v), want 7", gotT2, err)
	}
}

func TestShowCreateTable_DocumentPreservesTimestampWithTimeZone(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_tstz",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "ts_tz", Type: collections.RowColString, DeclaredType: "TIMESTAMP(6) WITH TIME ZONE"},
					{Name: "ts_notz", Type: collections.RowColString, DeclaredType: "TIMESTAMP(3) WITHOUT TIME ZONE"},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	var tblName, ddl string
	if err := db.QueryRow(`SHOW CREATE TABLE doc_tstz`).Scan(&tblName, &ddl); err != nil {
		t.Fatalf("SHOW CREATE TABLE: %v", err)
	}
	if !bytes.Contains([]byte(ddl), []byte(`TIMESTAMP(6) WITH TIME ZONE`)) {
		t.Fatalf("SHOW CREATE lost TIMESTAMP(6) WITH TIME ZONE: %s", ddl)
	}
	if !bytes.Contains([]byte(ddl), []byte(`TIMESTAMP(3) WITHOUT TIME ZONE`)) {
		t.Fatalf("SHOW CREATE lost TIMESTAMP(3) WITHOUT TIME ZONE: %s", ddl)
	}
	if !bytes.Contains([]byte(ddl), []byte(`document_constraints = 'strict'`)) {
		t.Fatalf("SHOW CREATE missing document_constraints = 'strict' for nullable-only DocumentConstraints: %s", ddl)
	}
	replayDDL := strings.Replace(ddl, "doc_tstz", "doc_tstz_replay", 1)
	if _, err := db.Exec(replayDDL); err != nil {
		t.Fatalf("replay SHOW CREATE doc_tstz (%s): %v", replayDDL, err)
	}
	replayCol, err := mgr.OpenCollection("doc_tstz_replay")
	if err != nil {
		t.Fatalf("OpenCollection doc_tstz_replay: %v", err)
	}
	if dc := replayCol.Meta().Options.DocumentConstraints; dc == nil || len(dc.Columns) != 2 ||
		dc.Columns[0].DeclaredType != "TIMESTAMPTZ(6)" ||
		dc.Columns[1].DeclaredType != "TIMESTAMP(3)" {
		t.Fatalf("replayed doc_tstz_replay lost DocumentConstraints: %+v", dc)
	}
	// Also verify nullable-only INT DocumentConstraints round-trips via SHOW CREATE
	// and preserves typed validation & coercion on replay.
	if _, err := db.Exec(`CREATE TABLE doc_null_strict (n INT) ENGINE = document WITH (document_constraints = 'strict')`); err != nil {
		t.Fatalf("CREATE TABLE doc_null_strict: %v", err)
	}
	var strictTbl, strictDDL string
	if err := db.QueryRow(`SHOW CREATE TABLE doc_null_strict`).Scan(&strictTbl, &strictDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE doc_null_strict: %v", err)
	}
	if !strings.Contains(strictDDL, `document_constraints = 'strict'`) {
		t.Fatalf("SHOW CREATE doc_null_strict missing document_constraints = 'strict': %s", strictDDL)
	}
	if _, err := db.Exec(strings.Replace(strictDDL, "doc_null_strict", "doc_null_strict_rt", 1)); err != nil {
		t.Fatalf("replay doc_null_strict: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO doc_null_strict_rt (n) VALUES ('not-an-int')`); err == nil {
		t.Fatalf("replayed doc_null_strict_rt accepted non-integer string; DocumentConstraints validation was lost")
	}
	if _, err := db.Exec(`INSERT INTO doc_null_strict_rt (n) VALUES (42)`); err != nil {
		t.Fatalf("replayed doc_null_strict_rt rejected valid integer: %v", err)
	}
}

func TestDocAlter_AutoreviewExistingValidationAndTemplateV1Compound(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. SMALLINT overflow (SQLSTATE 22003) and incompatible BOOLEAN NOT NULL
	//    must be rejected in BOTH autocommit and transactional ALTER TABLE.
	for _, mode := range []string{"autocommit", "tx"} {
		tbl := "doc_alter_val_" + mode
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: tbl,
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("%s create: %v", mode, err)
		}
		col, err := mgr.OpenCollection(tbl)
		if err != nil {
			t.Fatalf("%s open: %v", mode, err)
		}
		if _, err := col.Insert([]byte("r1"), []byte(`{"id":1,"small":32768,"flag":"not-a-bool"}`)); err != nil {
			t.Fatalf("%s insert: %v", mode, err)
		}
		execAlter := func(q string) error {
			if mode == "autocommit" {
				_, err := db.Exec(q)
				return err
			}
			tx, err := db.Begin()
			if err != nil {
				return err
			}
			_, err = tx.Exec(q)
			_ = tx.Rollback()
			return err
		}
		errSmall := execAlter(`ALTER TABLE ` + tbl + ` ADD COLUMN small SMALLINT`)
		if errSmall == nil {
			t.Fatalf("%s: expected SMALLINT overflow error for 32768", mode)
		}
		var stateErr *tdbsql.SQLStateError
		if !errors.As(errSmall, &stateErr) || stateErr.Code != "22003" {
			t.Fatalf("%s: SMALLINT overflow err=%v, want SQLSTATE 22003", mode, errSmall)
		}
		if errBool := execAlter(`ALTER TABLE ` + tbl + ` ADD COLUMN flag BOOLEAN NOT NULL`); errBool == nil {
			t.Fatalf("%s: expected incompatible string rejected for BOOLEAN NOT NULL", mode)
		}
	}

	// 2. Template-v1 document table with existing JSON object and array fields:
	//    both autocommit ALTER and tx CREATE+INSERT+ALTER+pre-commit SELECT must
	//    accept JSONB NOT NULL and preserve the compound values instead of NULL.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_tpl_compound_auto",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatTemplateV1,
		},
	}); err != nil {
		t.Fatalf("create doc_tpl_compound_auto: %v", err)
	}
	tcol, err := mgr.OpenCollection("doc_tpl_compound_auto")
	if err != nil {
		t.Fatalf("open doc_tpl_compound_auto: %v", err)
	}
	var tplEnc collections.TemplateV1Encoder
	envDoc, err := tplEnc.EncodeDocumentJSON([]byte(`{"id":1,"obj":{"k":"v"},"arr":[1,2,3]}`))
	if err != nil {
		t.Fatalf("encode template-v1 doc: %v", err)
	}
	if _, err := tcol.Insert([]byte("c1"), envDoc); err != nil {
		t.Fatalf("insert doc_tpl_compound_auto: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE doc_tpl_compound_auto ADD COLUMN obj JSONB NOT NULL`); err != nil {
		t.Fatalf("autocommit template-v1 ALTER obj JSONB NOT NULL: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE doc_tpl_compound_auto ADD COLUMN arr JSONB NOT NULL`); err != nil {
		t.Fatalf("autocommit template-v1 ALTER arr JSONB NOT NULL: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin tx template-v1 compound: %v", err)
	}
	if _, err := tx.Exec(`CREATE TABLE doc_tpl_compound_tx (id INT NOT NULL) ENGINE = document WITH (document_format = 'template_v1')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx CREATE template-v1: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO doc_tpl_compound_tx (id, obj, arr) VALUES (1, '{"nested":42}'::jsonb, '[7,8]'::jsonb)`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx INSERT template-v1 compound: %v", err)
	}
	if _, err := tx.Exec(`ALTER TABLE doc_tpl_compound_tx ADD COLUMN obj JSONB NOT NULL`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx ALTER template-v1 obj JSONB NOT NULL: %v", err)
	}
	if _, err := tx.Exec(`ALTER TABLE doc_tpl_compound_tx ADD COLUMN arr JSONB NOT NULL`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx ALTER template-v1 arr JSONB NOT NULL: %v", err)
	}
	var gotObj, gotArr string
	if err := tx.QueryRow(`SELECT obj, arr FROM doc_tpl_compound_tx WHERE id = 1`).Scan(&gotObj, &gotArr); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx pre-commit SELECT compound fields after ALTER: %v", err)
	}
	if !bytes.Contains([]byte(gotObj), []byte(`42`)) || !bytes.Contains([]byte(gotArr), []byte(`7`)) {
		_ = tx.Rollback()
		t.Fatalf("tx pre-commit compound got obj=%q arr=%q, want nested 42 and [7,8]", gotObj, gotArr)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit tx template-v1 compound: %v", err)
	}

	// 3. Same-transaction CREATE (template-v1) + INSERT + domain-default ALTER
	//    backfill (which clears stagedTemplateJSON) + UPDATE (SET and INC) +
	//    pre-commit SELECT + COMMIT + post-commit SELECT must all succeed without
	//    requiring a live collection handle.
	if _, err := db.Exec(`CREATE DOMAIN ar_tpl_score_dom AS INT DEFAULT 10`); err != nil {
		t.Fatalf("CREATE DOMAIN ar_tpl_score_dom: %v", err)
	}
	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin tx2 template-v1 backfill update: %v", err)
	}
	if _, err := tx2.Exec(`CREATE TABLE doc_tpl_backfill_upd (id INT PRIMARY KEY, name TEXT) ENGINE = document WITH (document_format = 'template_v1')`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 CREATE doc_tpl_backfill_upd: %v", err)
	}
	if _, err := tx2.Exec(`INSERT INTO doc_tpl_backfill_upd (id, name) VALUES (1, 'alice')`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 INSERT doc_tpl_backfill_upd: %v", err)
	}
	if _, err := tx2.Exec(`ALTER TABLE doc_tpl_backfill_upd ADD COLUMN score ar_tpl_score_dom NOT NULL`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 ALTER ADD COLUMN domain default: %v", err)
	}
	// Verify _doc projection and COUNT(_doc) materialize the self-contained
	// staged template-v1 envelope immediately after backfill in the creating tx.
	var backfilledDoc stdsql.NullString
	if err := tx2.QueryRow(`SELECT _doc FROM doc_tpl_backfill_upd WHERE id = 1`).Scan(&backfilledDoc); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 SELECT _doc after backfill: %v", err)
	}
	if !backfilledDoc.Valid || !strings.Contains(backfilledDoc.String, `"score":10`) {
		_ = tx2.Rollback()
		t.Fatalf("tx2 SELECT _doc after backfill = %+v, want JSON containing \"score\":10", backfilledDoc)
	}
	var docCount int
	if err := tx2.QueryRow(`SELECT COUNT(_doc) FROM doc_tpl_backfill_upd`).Scan(&docCount); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 SELECT COUNT(_doc) after backfill: %v", err)
	}
	if docCount != 1 {
		_ = tx2.Rollback()
		t.Fatalf("tx2 SELECT COUNT(_doc) after backfill = %d, want 1", docCount)
	}
	if _, err := tx2.Exec(`UPDATE doc_tpl_backfill_upd SET name = 'bob', score = score + 5 WHERE id = 1`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 UPDATE after domain-default backfill: %v", err)
	}
	var preName string
	var preScore int
	if err := tx2.QueryRow(`SELECT name, score FROM doc_tpl_backfill_upd WHERE id = 1`).Scan(&preName, &preScore); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 pre-commit SELECT after UPDATE: %v", err)
	}
	if preName != "bob" || preScore != 15 {
		_ = tx2.Rollback()
		t.Fatalf("tx2 pre-commit got (%q, %d), want (bob, 15)", preName, preScore)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("Commit tx2 template-v1 backfill update: %v", err)
	}
	var postName string
	var postScore int
	if err := db.QueryRow(`SELECT name, score FROM doc_tpl_backfill_upd WHERE id = 1`).Scan(&postName, &postScore); err != nil {
		t.Fatalf("post-commit SELECT after tx2: %v", err)
	}
	if postName != "bob" || postScore != 15 {
		t.Fatalf("post-commit got (%q, %d), want (bob, 15)", postName, postScore)
	}

	// 4. SHOW CREATE TABLE must explicitly qualify public user types (and quote
	//    schema and type separately) so replay under a search_path with a
	//    same-named domain earlier in search_path still binds to public.<domain>.
	if _, err := db.Exec(`CREATE DOMAIN show_dom_q AS INT CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN public.show_dom_q: %v", err)
	}
	if _, err := db.Exec(`CREATE SCHEMA shadow_s`); err != nil {
		t.Fatalf("CREATE SCHEMA shadow_s: %v", err)
	}
	if _, err := db.Exec(`CREATE DOMAIN shadow_s.show_dom_q AS TEXT CHECK (VALUE = 'only_text')`); err != nil {
		t.Fatalf("CREATE DOMAIN shadow_s.show_dom_q: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE show_dom_src (id INT PRIMARY KEY, v show_dom_q NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE show_dom_src: %v", err)
	}
	var showTbl, showDDL string
	if err := db.QueryRow(`SHOW CREATE TABLE show_dom_src`).Scan(&showTbl, &showDDL); err != nil {
		t.Fatalf("SHOW CREATE TABLE show_dom_src: %v", err)
	}
	if !strings.Contains(showDDL, "public.show_dom_q") {
		t.Fatalf("SHOW CREATE TABLE did not qualify public domain: %s", showDDL)
	}
	// Replay under SET search_path = shadow_s, public: must bind to public.show_dom_q (INT > 0), NOT shadow_s.show_dom_q (TEXT).
	ctx := context.Background()
	conn2, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer conn2.Close()
	if _, err := conn2.ExecContext(ctx, `SET search_path TO shadow_s, public`); err != nil {
		t.Fatalf("SET search_path: %v", err)
	}
	replayDDL := strings.Replace(showDDL, "CREATE TABLE show_dom_src", "CREATE TABLE public.show_dom_replay", 1)
	if _, err := conn2.ExecContext(ctx, replayDDL); err != nil {
		t.Fatalf("replay SHOW CREATE TABLE under shadowing search_path (%s): %v", replayDDL, err)
	}
	if _, err := conn2.ExecContext(ctx, `INSERT INTO public.show_dom_replay (id, v) VALUES (1, 42)`); err != nil {
		t.Fatalf("insert valid INT into replayed table failed (bound wrong domain?): %v", err)
	}
	if _, err := conn2.ExecContext(ctx, `INSERT INTO public.show_dom_replay (id, v) VALUES (2, -5)`); err == nil {
		t.Fatalf("expected CHECK (VALUE > 0) violation on public.show_dom_q")
	}

	// 5. JSON/JSONB domain defaults store structured JSON values (not strings)
	//    across autocommit ALTER, transactional ALTER, and schemaless INSERT,
	//    distinguishing JSON 'null' from SQL NULL; UBIGINT domain defaults
	//    backfill properly; adopting an existing field as a domain column
	//    rejects stored representation mismatches (e.g. string "7" for INT domain).
	if _, err := db.Exec(`CREATE DOMAIN ar_json_obj_dom AS JSONB DEFAULT '{"a":1}'`); err != nil {
		t.Fatalf("CREATE DOMAIN ar_json_obj_dom: %v", err)
	}
	if _, err := db.Exec(`CREATE DOMAIN ar_json_null_dom AS JSONB DEFAULT 'null'`); err != nil {
		t.Fatalf("CREATE DOMAIN ar_json_null_dom: %v", err)
	}
	if _, err := db.Exec(`CREATE DOMAIN ar_json_sqlnull_dom AS JSONB DEFAULT NULL`); err != nil {
		t.Fatalf("CREATE DOMAIN ar_json_sqlnull_dom: %v", err)
	}
	if _, err := db.Exec(`CREATE DOMAIN ar_ubig_dom AS UBIGINT DEFAULT 7`); err != nil {
		t.Fatalf("CREATE DOMAIN ar_ubig_dom: %v", err)
	}
	if _, err := db.Exec(`CREATE DOMAIN ar_pos_int_dom AS INTEGER CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN ar_pos_int_dom: %v", err)
	}

	for _, fmtName := range []string{"json", "bson", "template_v1"} {
		t.Run("domain_backfill_and_adopt_"+fmtName, func(t *testing.T) {
			autoTbl := "ar_dom_auto_" + fmtName
			if _, err := db.Exec(fmt.Sprintf(`CREATE TABLE %s (id INT) ENGINE = document WITH (document_format = '%s')`, autoTbl, fmtName)); err != nil {
				t.Fatalf("CREATE %s: %v", autoTbl, err)
			}
			if _, err := db.Exec(fmt.Sprintf(`INSERT INTO %s (id) VALUES (1)`, autoTbl)); err != nil {
				t.Fatalf("INSERT %s: %v", autoTbl, err)
			}
			if _, err := db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN j ar_json_obj_dom`, autoTbl)); err != nil {
				t.Fatalf("autocommit ALTER ADD j: %v", err)
			}
			if _, err := db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN jn ar_json_null_dom`, autoTbl)); err != nil {
				t.Fatalf("autocommit ALTER ADD jn: %v", err)
			}
			if _, err := db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN jsql ar_json_sqlnull_dom`, autoTbl)); err != nil {
				t.Fatalf("autocommit ALTER ADD jsql: %v", err)
			}
			if _, err := db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN u ar_ubig_dom`, autoTbl)); err != nil {
				t.Fatalf("autocommit ALTER ADD u: %v", err)
			}
			// Insert a new schemaless row so schemaless INSERT domain defaults match ALTER backfill.
			if _, err := db.Exec(fmt.Sprintf(`INSERT INTO %s (id) VALUES (2)`, autoTbl)); err != nil {
				t.Fatalf("INSERT row 2 %s: %v", autoTbl, err)
			}
			for _, id := range []int{1, 2} {
				var gotA int
				var gotU uint64
				if err := db.QueryRow(fmt.Sprintf(`SELECT (j->>'a')::INT, u FROM %s WHERE id = %d`, autoTbl, id)).Scan(&gotA, &gotU); err != nil {
					t.Fatalf("SELECT autocommit %s id=%d: %v", autoTbl, id, err)
				}
				if gotA != 1 || gotU != 7 {
					t.Fatalf("%s id=%d got (j->>'a'=%d, u=%d), want (1, 7)", autoTbl, id, gotA, gotU)
				}
			}

			// Transactional ALTER path (constrained document table with NOT NULL UBIGINT domain).
			txTbl := "ar_dom_tx_" + fmtName
			if _, err := db.Exec(fmt.Sprintf(`CREATE TABLE %s (id INT PRIMARY KEY) ENGINE = document WITH (document_format = '%s')`, txTbl, fmtName)); err != nil {
				t.Fatalf("CREATE %s: %v", txTbl, err)
			}
			if _, err := db.Exec(fmt.Sprintf(`INSERT INTO %s (id) VALUES (1)`, txTbl)); err != nil {
				t.Fatalf("INSERT %s: %v", txTbl, err)
			}
			dtx, err := db.Begin()
			if err != nil {
				t.Fatalf("Begin tx ALTER %s: %v", txTbl, err)
			}
			if _, err := dtx.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN j ar_json_obj_dom`, txTbl)); err != nil {
				_ = dtx.Rollback()
				t.Fatalf("tx ALTER ADD j: %v", err)
			}
			if _, err := dtx.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN u ar_ubig_dom NOT NULL`, txTbl)); err != nil {
				_ = dtx.Rollback()
				t.Fatalf("tx ALTER ADD u: %v", err)
			}
			if err := dtx.Commit(); err != nil {
				t.Fatalf("Commit tx ALTER %s: %v", txTbl, err)
			}
			var txA int
			var txU uint64
			if err := db.QueryRow(fmt.Sprintf(`SELECT (j->>'a')::INT, u FROM %s WHERE id = 1`, txTbl)).Scan(&txA, &txU); err != nil {
				t.Fatalf("SELECT tx %s: %v", txTbl, err)
			}
			if txA != 1 || txU != 7 {
				t.Fatalf("%s got (j->>'a'=%d, u=%d), want (1, 7)", txTbl, txA, txU)
			}

			// Adopting an existing string "7" as an INTEGER domain column must fail
			// in both autocommit and transactional ALTER.
			adoptTbl := "ar_dom_adopt_" + fmtName
			if _, err := db.Exec(fmt.Sprintf(`CREATE TABLE %s (id INT) ENGINE = document WITH (document_format = '%s')`, adoptTbl, fmtName)); err != nil {
				t.Fatalf("CREATE %s: %v", adoptTbl, err)
			}
			if _, err := db.Exec(fmt.Sprintf(`INSERT INTO %s (id, v) VALUES (1, '7')`, adoptTbl)); err != nil {
				t.Fatalf("INSERT string '7' into %s: %v", adoptTbl, err)
			}
			if _, err := db.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN v ar_pos_int_dom`, adoptTbl)); err == nil {
				t.Fatalf("autocommit ALTER adopted string '7' as INTEGER domain on %s", adoptTbl)
			}
			atx, err := db.Begin()
			if err != nil {
				t.Fatalf("Begin adopt tx %s: %v", adoptTbl, err)
			}
			if _, err := atx.Exec(fmt.Sprintf(`ALTER TABLE %s ADD COLUMN v ar_pos_int_dom`, adoptTbl)); err == nil {
				_ = atx.Rollback()
				t.Fatalf("tx ALTER adopted string '7' as INTEGER domain on %s", adoptTbl)
			}
			_ = atx.Rollback()
		})
	}

	// 6. Autocommit ALTER captures source metadata and freshness from the exact
	//    same catalog snapshot: a concurrent Collection.CreateIndex cannot be
	//    silently dropped at publication.
	if _, err := db.Exec(`CREATE TABLE ar_alter_conc_idx (id INT PRIMARY KEY, name TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE ar_alter_conc_idx: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO ar_alter_conc_idx (id, name) VALUES (1, 'a')`); err != nil {
		t.Fatalf("INSERT ar_alter_conc_idx: %v", err)
	}
	idxCol, err := mgr.OpenCollection("ar_alter_conc_idx")
	if err != nil {
		t.Fatalf("OpenCollection ar_alter_conc_idx: %v", err)
	}
	tokBefore, metaBefore, err := mgr.CaptureCollectionFreshnessWithMeta("ar_alter_conc_idx")
	if err != nil {
		t.Fatalf("CaptureCollectionFreshnessWithMeta before CreateIndex: %v", err)
	}
	if len(metaBefore.Indexes) != 0 {
		t.Fatalf("expected 0 indexes before CreateIndex, got %d", len(metaBefore.Indexes))
	}
	if _, err := idxCol.CreateIndex(collections.IndexDefinition{Name: "idx_name", Field: "name"}); err != nil {
		t.Fatalf("CreateIndex idx_name: %v", err)
	}
	_, metaAfter, err := mgr.CaptureCollectionFreshnessWithMeta("ar_alter_conc_idx")
	if err != nil {
		t.Fatalf("CaptureCollectionFreshnessWithMeta after CreateIndex: %v", err)
	}
	if len(metaAfter.Indexes) != 1 || metaAfter.Indexes[0].Name != "idx_name" {
		t.Fatalf("CaptureCollectionFreshnessWithMeta missed concurrent index: %+v", metaAfter.Indexes)
	}
	// Using the pre-index freshness token after CreateIndex must fail with ErrTxnConflict.
	stageMeta := metaBefore
	stageMeta.Name = "ar_alter_conc_idx_stage"
	_, stageInc, _, stageLease, err := mgr.CreatePrivateStagingCollection(stageMeta)
	if err != nil {
		t.Fatalf("CreatePrivateStagingCollection: %v", err)
	}
	defer func() {
		_, _ = stageLease.Drop()
		stageLease.Release()
	}()
	swapTx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction swapTx: %v", err)
	}
	defer func() { _ = swapTx.Abort() }()
	if _, err := swapTx.CommitWithCollectionSwaps(ctx, []collections.CollectionSwapSpec{{
		Target:                         "ar_alter_conc_idx",
		Replacement:                    "ar_alter_conc_idx_stage",
		ExpectedTargetFreshness:        &tokBefore,
		ExpectedReplacementIncarnation: stageInc,
		ReplacementLease:               stageLease,
	}}); !errors.Is(err, collections.ErrTxnConflict) {
		t.Fatalf("CommitWithCollectionSwaps with stale pre-index freshness = %v, want ErrTxnConflict", err)
	}
}
