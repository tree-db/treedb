package sql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
)

func openPersistentNativeSQLTestManager(t *testing.T, dir string) (*collections.CollectionManager, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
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

func TestAutocommitAlterAddColumn_PrivateStagingInvisibilityAndCrashReclaim(t *testing.T) {
	cases := []struct {
		name      string
		table     string
		createSQL string
		insertSQL string
		alter1SQL string
		alter2SQL string
		checkSQL  string
		wantVal   int64
	}{
		{
			name:      "row",
			table:     "ac_priv_row",
			createSQL: `CREATE TABLE ac_priv_row (id BIGINT PRIMARY KEY, v BIGINT) ENGINE = row`,
			insertSQL: `INSERT INTO ac_priv_row (id, v) VALUES (1, 10), (2, 20)`,
			alter1SQL: `ALTER TABLE ac_priv_row ADD COLUMN n nn_stage_dom NOT NULL`,
			alter2SQL: `ALTER TABLE ac_priv_row ADD COLUMN n2 nn_stage_dom NOT NULL`,
			checkSQL:  `SELECT SUM(n) FROM ac_priv_row`,
			wantVal:   14,
		},
		{
			name:      "document",
			table:     "ac_priv_doc",
			createSQL: `CREATE TABLE ac_priv_doc (id BIGINT, v BIGINT) ENGINE = document WITH (document_format = 'json')`,
			insertSQL: `INSERT INTO ac_priv_doc (_id, id, v) VALUES ('1', 1, 10), ('2', 2, 20)`,
			alter1SQL: `ALTER TABLE ac_priv_doc ADD COLUMN n nn_stage_dom`,
			alter2SQL: `ALTER TABLE ac_priv_doc ADD COLUMN n2 nn_stage_dom`,
			checkSQL:  `SELECT SUM(n) FROM ac_priv_doc`,
			wantVal:   14,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			mgr, closeMgr := openPersistentNativeSQLTestManager(t, dir)
			db := OpenDB(mgr)

			if _, err := db.Exec(`CREATE DOMAIN nn_stage_dom AS BIGINT DEFAULT 7`); err != nil {
				_ = db.Close()
				closeMgr()
				t.Fatalf("CREATE DOMAIN: %v", err)
			}
			if _, err := db.Exec(tc.createSQL); err != nil {
				_ = db.Close()
				closeMgr()
				t.Fatalf("CREATE TABLE: %v", err)
			}
			if _, err := db.Exec(tc.insertSQL); err != nil {
				_ = db.Close()
				closeMgr()
				t.Fatalf("INSERT: %v", err)
			}

			// Phase 1: During copy before swap publication, the private staging
			// collection must be invisible to external ListCollections / OpenCollection.
			var seenTemp1 string
			hook1 := func(tempName string) error {
				seenTemp1 = tempName
				if cols, err := mgr.ListCollections(); err != nil {
					t.Errorf("ListCollections inside hook: %v", err)
				} else if slices.ContainsFunc(cols, func(m collections.CollectionMeta) bool { return m.Name == tempName }) {
					t.Errorf("staging collection %q leaked into ListCollections during autocommit ALTER", tempName)
				}
				if _, err := mgr.OpenCollection(tempName); err == nil {
					t.Errorf("staging collection %q unexpectedly openable via OpenCollection during autocommit ALTER", tempName)
				}
				return nil
			}
			testBeforeAutocommitAlterPublishHook.Store(&hook1)
			_, alterErr := db.Exec(tc.alter1SQL)
			testBeforeAutocommitAlterPublishHook.Store(nil)
			if alterErr != nil {
				_ = db.Close()
				closeMgr()
				t.Fatalf("phase 1 ALTER failed: %v", alterErr)
			}
			if seenTemp1 == "" {
				_ = db.Close()
				closeMgr()
				t.Fatalf("expected phase 1 pre-publish hook to observe private staging collection name")
			}
			var gotSum int64
			if err := db.QueryRow(tc.checkSQL).Scan(&gotSum); err != nil {
				_ = db.Close()
				closeMgr()
				t.Fatalf("phase 1 checkSQL: %v", err)
			}
			if gotSum != tc.wantVal {
				_ = db.Close()
				closeMgr()
				t.Fatalf("phase 1 SUM(n) = %d, want %d", gotSum, tc.wantVal)
			}

			// Phase 2: Simulate a crash right before swap publication. The private
			// staging collection must remain invisible and be reclaimed on reopen.
			var crashedTemp string
			hook2 := func(tempName string) error {
				crashedTemp = tempName
				return errTestSimulateAlterCrash
			}
			testBeforeAutocommitAlterPublishHook.Store(&hook2)
			_, crashErr := db.Exec(tc.alter2SQL)
			testBeforeAutocommitAlterPublishHook.Store(nil)
			if crashErr == nil || !strings.Contains(crashErr.Error(), errTestSimulateAlterCrash.Error()) {
				_ = db.Close()
				closeMgr()
				t.Fatalf("phase 2 expected simulated crash error, got: %v", crashErr)
			}
			if crashedTemp == "" {
				_ = db.Close()
				closeMgr()
				t.Fatalf("expected phase 2 pre-publish hook to record staging name")
			}
			_ = db.Close()
			closeMgr()

			// Reopen from disk: private staging collection must be reclaimed and
			// target table must still have its phase-1 data intact without n2.
			mgr2, closeMgr2 := openPersistentNativeSQLTestManager(t, dir)
			defer closeMgr2()
			db2 := OpenDB(mgr2)
			defer func() { _ = db2.Close() }()

			cols, err := mgr2.ListCollections()
			if err != nil {
				t.Fatalf("reopened ListCollections: %v", err)
			}
			for _, m := range cols {
				if m.Name == crashedTemp || strings.HasPrefix(m.Name, "__treedb_sql_alter_") {
					t.Fatalf("abandoned staging collection %q survived reopen: cols=%v", m.Name, cols)
				}
			}
			if _, err := mgr2.OpenCollection(crashedTemp); err == nil {
				t.Fatalf("abandoned staging collection %q remained openable after reopen", crashedTemp)
			}
			// Verify the persisted PrivateStaging catalog entry was actually reclaimed
			// (not merely hidden by ListCollections/OpenCollection filters): creating a
			// fresh collection under crashedTemp must report existed=false.
			if _, existed, cErr := mgr2.CreateCollectionWithStatus(collections.CollectionMeta{
				Name:    crashedTemp,
				Options: collections.CollectionOptions{Engine: collections.EngineDocument, DocumentFormat: collections.DocumentFormatJSON},
			}); cErr != nil || existed {
				t.Fatalf("reclamation probe CreateCollectionWithStatus(%q) = (existed=%v, err=%v), want (false, nil)", crashedTemp, existed, cErr)
			}
			if _, dErr := mgr2.DropCollection(crashedTemp); dErr != nil {
				t.Fatalf("cleanup reclamation probe %q: %v", crashedTemp, dErr)
			}
			if err := db2.QueryRow(tc.checkSQL).Scan(&gotSum); err != nil {
				t.Fatalf("reopened checkSQL: %v", err)
			}
			if gotSum != tc.wantVal {
				t.Fatalf("reopened SUM(n) = %d, want %d", gotSum, tc.wantVal)
			}
			// Atomic domain binding check: column n (published in phase 1) MUST have
			// its domain binding durably persisted, while column n2 (crashed before
			// swap in phase 2) MUST have neither schema nor domain binding present.
			typesCol, tErr := mgr2.OpenCollection(reservedTypesCollection)
			if tErr != nil {
				t.Fatalf("OpenCollection(%s): %v", reservedTypesCollection, tErr)
			}
			rawBinding, gErr := typesCol.Get([]byte("col:" + tc.table))
			if gErr != nil || len(rawBinding) == 0 {
				t.Fatalf("Get(%s) domain binding: raw=%q err=%v", tc.table, string(rawBinding), gErr)
			}
			var persisted persistedTableTypeBindings
			if err := json.Unmarshal(rawBinding, &persisted); err != nil {
				t.Fatalf("unmarshal domain binding: %v", err)
			}
			if persisted.Columns["n"] != "nn_stage_dom" {
				t.Fatalf("expected atomic domain binding for n=nn_stage_dom on %s, got %v", tc.table, persisted.Columns)
			}
			if _, leaked := persisted.Columns["n2"]; leaked {
				t.Fatalf("crashed phase-2 ALTER leaked domain binding for n2 on %s: %v", tc.table, persisted.Columns)
			}

			// Phase 3: Concurrent direct collection write committed after copy
			// begins must be rejected by snapTx freshness validation so the
			// concurrent write is never silently discarded by the swap.
			liveCol, oErr := mgr2.OpenCollection(tc.table)
			if oErr != nil {
				t.Fatalf("OpenCollection(%s) phase 3: %v", tc.table, oErr)
			}
			var concErr error
			hook3 := func(_ string) error {
				if tc.name == "document" {
					_, concErr = liveCol.Insert([]byte("conc99"), []byte(`{"id":99,"v":999,"n":7}`))
				} else {
					_, concErr = liveCol.InsertRowBatch([][]byte{[]byte("8000000000000063")}, [][]collections.RowValue{{
						collections.RowInt64(99),
						collections.RowInt64(999),
						collections.RowInt64(7),
					}})
				}
				return nil
			}
			testBeforeAutocommitAlterPublishHook.Store(&hook3)
			_, conflictErr := db2.Exec(`ALTER TABLE ` + tc.table + ` ADD COLUMN extra_plain BIGINT`)
			testBeforeAutocommitAlterPublishHook.Store(nil)
			if concErr != nil {
				t.Fatalf("phase 3 concurrent direct write failed: %v", concErr)
			}
			if conflictErr == nil {
				t.Fatalf("phase 3 expected autocommit ALTER to fail on concurrent write conflict")
			}
			var got99 int64
			if err := db2.QueryRow(`SELECT v FROM ` + tc.table + ` WHERE id = 99`).Scan(&got99); err != nil || got99 != 999 {
				t.Fatalf("phase 3 concurrent direct write was lost: got (%d, %v), want (999, nil)", got99, err)
			}
		})
	}
}

func TestAutoreview6565257278_RLSReservedNamespaceOIDBitVarbitAndAtomicRowAlterBindings(t *testing.T) {
	ctx := context.Background()

	// 1. PRRT_kwDOWSOVKs7Kl1Lz: An existing RequiresRLS table whose RLS policy is
	//    unavailable fails closed on OpenCollection, yet stays reserved in the SQL
	//    namespace for both autocommit and transactional CREATE VIEW.
	t.Run("rls_unavailable_table_reserved_in_sql_namespace", func(t *testing.T) {
		dir := t.TempDir()
		d, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()
		mgr := collections.NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()
		db := OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:        "rls_hidden_tbl",
			RequiresRLS: true,
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection rls_hidden_tbl: %v", err)
		}
		// OpenCollection still fails closed when required RLS policy is unavailable.
		if _, err := mgr.OpenCollection("rls_hidden_tbl"); !errors.Is(err, collections.ErrCollectionNotFound) {
			t.Fatalf("OpenCollection on RLS-unavailable table = %v, want ErrCollectionNotFound", err)
		}
		// Autocommit CREATE VIEW with the same name must reject as already existing.
		if _, err := db.ExecContext(ctx, `CREATE VIEW rls_hidden_tbl AS SELECT 1 AS x`); err == nil {
			t.Fatalf("autocommit CREATE VIEW collided with RLS-unavailable table")
		} else if !strings.Contains(err.Error(), "already exists") {
			t.Fatalf("autocommit CREATE VIEW err = %v, want already exists error", err)
		}
		// Transactional CREATE VIEW must also reject with 42P07 (either on DDL or commit).
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		_, execErr := tx.ExecContext(ctx, `CREATE VIEW rls_hidden_tbl AS SELECT 1 AS x`)
		var commitErr error
		if execErr == nil {
			commitErr = tx.Commit()
		} else {
			_ = tx.Rollback()
		}
		finalErr := execErr
		if finalErr == nil {
			finalErr = commitErr
		}
		if finalErr == nil {
			t.Fatalf("transactional CREATE VIEW collided with RLS-unavailable table")
		}
		var se *SQLStateError
		if !errors.As(finalErr, &se) || se.Code != "42P07" {
			t.Fatalf("transactional CREATE VIEW err = %v, want SQLSTATE 42P07", finalErr)
		}
	})

	// 2. Cross-file 2 & 3: OID preserves PostgreSQL catalog type OID 26 and
	//    SHOW CREATE replay; BIT / BIT(n) / VARBIT / VARBIT(n) preserve exact
	//    type & length modifiers in SHOW CREATE and replay on BOTH ENGINE = row
	//    and ENGINE = column.
	t.Run("oid_catalog_and_bit_varbit_show_create_row_and_column", func(t *testing.T) {
		opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
		opts.DisableBackgroundPrune = true
		opts.IndexOuterLeavesInValueLog = true
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		defer func() { _ = cleanup() }()
		mgr := collections.NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()
		db := OpenDB(mgr)
		defer func() { _ = db.Close() }()

		for _, eng := range []string{"row", "column"} {
			tbl := "ar656525_types_" + eng
			pkSuffix := ""
			if eng == "row" {
				pkSuffix = " PRIMARY KEY"
			}
			createSQL := fmt.Sprintf(`CREATE TABLE %s (
				id INT%s,
				rel OID,
				b1 BIT,
				b4 BIT(4),
				vb VARBIT,
				vb8 VARBIT(8)
			) ENGINE = %s`, tbl, pkSuffix, eng)
			if _, err := db.ExecContext(ctx, createSQL); err != nil {
				t.Fatalf("CREATE %s: %v", tbl, err)
			}
			if eng == "row" {
				col, err := mgr.OpenCollection(tbl)
				if err != nil {
					t.Fatalf("OpenCollection %s: %v", tbl, err)
				}
				var oidCol collections.RowColumnDef
				for _, c := range col.Meta().Options.RowSchema.Columns {
					if c.Name == "rel" {
						oidCol = c
					}
				}
				pgOID, _, _, _ := TypeFromRowColumn(oidCol).ToCatalogMeta()
				if pgOID != 26 {
					t.Fatalf("ENGINE = row OID column TypeFromRowColumn catalog OID = %d, want 26 (declared=%q)", pgOID, oidCol.DeclaredType)
				}
				var catalogOID int
				if err := db.QueryRowContext(ctx, `SELECT a.atttypid FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid WHERE c.relname = '`+tbl+`' AND a.attname = 'rel'`).Scan(&catalogOID); err != nil {
					t.Fatalf("pg_attribute lookup for %s.rel: %v", tbl, err)
				}
				if catalogOID != 26 {
					t.Fatalf("pg_attribute.atttypid for %s.rel = %d, want 26", tbl, catalogOID)
				}
			}

			var showTbl, showDDL string
			if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE `+tbl).Scan(&showTbl, &showDDL); err != nil {
				t.Fatalf("SHOW CREATE TABLE %s: %v", tbl, err)
			}
			for _, want := range []string{"rel OID", "b1 BIT", "b4 BIT(4)", "vb VARBIT", "vb8 VARBIT(8)"} {
				if !strings.Contains(showDDL, want) {
					t.Fatalf("SHOW CREATE TABLE %s = %q, missing %q", tbl, showDDL, want)
				}
			}
			replayTbl := tbl + "_rt"
			replayDDL := strings.Replace(showDDL, tbl, replayTbl, 1)
			if _, err := db.ExecContext(ctx, replayDDL); err != nil {
				t.Fatalf("replay %s (%s): %v", replayTbl, replayDDL, err)
			}
			var rtDDL string
			if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE `+replayTbl).Scan(&showTbl, &rtDDL); err != nil {
				t.Fatalf("SHOW CREATE TABLE %s: %v", replayTbl, err)
			}
			for _, want := range []string{"rel OID", "b1 BIT", "b4 BIT(4)", "vb VARBIT", "vb8 VARBIT(8)"} {
				if !strings.Contains(rtDDL, want) {
					t.Fatalf("replayed SHOW CREATE TABLE %s = %q, missing %q", replayTbl, rtDDL, want)
				}
			}
		}
	})

	// 3. Cross-file 4: Autocommit ALTER TABLE stages domain binding updates in
	//    the exact same commit as the collection swap; injecting a failure right
	//    before commit leaves BOTH original schema AND original bindings intact,
	//    and a subsequent clean ALTER retypes cleanly with updated SHOW CREATE.
	t.Run("autocommit_row_alter_atomic_domain_bindings_failure_injection", func(t *testing.T) {
		dir := t.TempDir()
		d, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = d.Close() }()
		mgr := collections.NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()
		db := OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.ExecContext(ctx, `CREATE DOMAIN ar656525_dom AS INT CHECK (VALUE > 0)`); err != nil {
			t.Fatalf("CREATE DOMAIN: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE TABLE ar656525_atomic_row (id INT PRIMARY KEY, v ar656525_dom) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO ar656525_atomic_row (id, v) VALUES (1, 10)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		injectedErr := errors.New("injected catalog write failure before atomic row alter commit")
		failHook := func(table string) error {
			if table == "ar656525_atomic_row" {
				return injectedErr
			}
			return nil
		}
		testBeforeAutocommitRowAlterCommitHook.Store(&failHook)
		_, alterErr := db.ExecContext(ctx, `ALTER TABLE ar656525_atomic_row ALTER COLUMN v TYPE TEXT`)
		testBeforeAutocommitRowAlterCommitHook.Store(nil)
		if !errors.Is(alterErr, injectedErr) {
			t.Fatalf("ALTER with injected failure = %v, want %v", alterErr, injectedErr)
		}
		// Original row schema AND original domain binding must BOTH survive intact.
		colAfterFail, err := mgr.OpenCollection("ar656525_atomic_row")
		if err != nil {
			t.Fatalf("OpenCollection after failed alter: %v", err)
		}
		if gotType := colAfterFail.Meta().Options.RowSchema.Columns[1].Type; gotType != collections.RowColInt64 {
			t.Fatalf("failed alter leaked schema change: col v type = %v, want RowColInt64", gotType)
		}
		var showTbl, showBefore string
		if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar656525_atomic_row`).Scan(&showTbl, &showBefore); err != nil {
			t.Fatalf("SHOW CREATE after failed alter: %v", err)
		}
		if !strings.Contains(showBefore, "ar656525_dom") {
			t.Fatalf("failed alter lost domain binding in SHOW CREATE: %q", showBefore)
		}
		// Clean retry succeeds atomically: schema is TEXT and stale domain binding is cleared.
		if _, err := db.ExecContext(ctx, `ALTER TABLE ar656525_atomic_row ALTER COLUMN v TYPE TEXT`); err != nil {
			t.Fatalf("clean ALTER COLUMN v TYPE TEXT: %v", err)
		}
		var showAfter string
		if err := db.QueryRowContext(ctx, `SHOW CREATE TABLE ar656525_atomic_row`).Scan(&showTbl, &showAfter); err != nil {
			t.Fatalf("SHOW CREATE after clean alter: %v", err)
		}
		if strings.Contains(showAfter, "ar656525_dom") || !strings.Contains(showAfter, "v TEXT") {
			t.Fatalf("SHOW CREATE after clean alter = %q, want v TEXT without stale domain", showAfter)
		}
		if _, err := db.ExecContext(ctx, `DROP DOMAIN ar656525_dom`); err != nil {
			t.Fatalf("DROP DOMAIN after retype failed (stale binding?): %v", err)
		}
	})
}
