package sql

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
)

func dupTblOpenNativeManager(t *testing.T) (*collections.CollectionManager, func()) {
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

func dupTblOpenLegacyManager(t *testing.T) (*collections.CollectionManager, func()) {
	t.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open legacy backend: %v", err)
	}
	mgr := collections.NewCollectionManager(db)
	return mgr, func() {
		_ = mgr.Close()
		_ = db.Close()
	}
}

func TestDuplicateCreateTableIncompatibleRace(t *testing.T) {
	backends := []struct {
		name     string
		open     func(*testing.T) (*collections.CollectionManager, func())
		isNative bool
	}{
		{name: "native", open: dupTblOpenNativeManager, isNative: true},
		{name: "legacy", open: dupTblOpenLegacyManager, isNative: false},
	}

	for _, tc := range backends {
		t.Run(tc.name, func(t *testing.T) {
			mgr, cleanup := tc.open(t)
			defer cleanup()

			ctx := context.Background()
			stmt1, err := Parse(`CREATE TABLE race_incompat (id BIGINT PRIMARY KEY, title TEXT)`)
			if err != nil {
				t.Fatalf("Parse stmt1: %v", err)
			}
			stmt2, err := Parse(`CREATE TABLE race_incompat (id BIGINT PRIMARY KEY, body TEXT, extra INT)`)
			if err != nil {
				t.Fatalf("Parse stmt2: %v", err)
			}
			meta1, _, err := buildCreateTableMeta(ctx, mgr, stmt1.(*CreateTableStmt), false)
			if err != nil {
				t.Fatalf("buildCreateTableMeta 1: %v", err)
			}
			meta2, _, err := buildCreateTableMeta(ctx, mgr, stmt2.(*CreateTableStmt), false)
			if err != nil {
				t.Fatalf("buildCreateTableMeta 2: %v", err)
			}

			// Simulate a competing writer that bypasses the SQL table write lock and
			// publishes meta1 between tableExists and CreateCollectionWithStatus.
			if _, existed, err := mgr.CreateCollectionWithStatus(meta1); err != nil || existed {
				t.Fatalf("seed CreateCollectionWithStatus: existed=%v err=%v", existed, err)
			}

			// Confirm the raw manager call returns ErrCollectionSchemaIncompatible with existed=false
			// (and preserves the legacy message text and ErrNativeSemanticUnsupported on native).
			_, existed, rawErr := mgr.CreateCollectionWithStatus(meta2)
			if existed || !errors.Is(rawErr, collections.ErrCollectionSchemaIncompatible) {
				t.Fatalf("raw CreateCollectionWithStatus: existed=%v err=%v, want existed=false ErrCollectionSchemaIncompatible", existed, rawErr)
			}
			if !strings.Contains(rawErr.Error(), `collections: existing schema for "race_incompat" is incompatible`) {
				t.Fatalf("raw error text = %q, want legacy incompatible schema substring", rawErr.Error())
			}
			if tc.isNative && !errors.Is(rawErr, backenddb.ErrNativeSemanticUnsupported) {
				t.Fatalf("native raw CreateCollectionWithStatus err=%v, want ErrNativeSemanticUnsupported preserved", rawErr)
			}

			// Our helper must classify the incompatible-schema race as existed=true, err=nil
			// so both execCreateTableWithCreatedLocked and commitActiveTxWithDDL Phase 1
			// return SQLSTATE 42P07 (or no-op for IF NOT EXISTS).
			if _, existed, err := createTableCollectionWithStatus(mgr, meta2); err != nil || !existed {
				t.Fatalf("createTableCollectionWithStatus(incompatible): existed=%v err=%v, want existed=true err=nil", existed, err)
			}

			// Non-matching errors and missing-table sentinel errors must not be remapped.
			if isCreateCollectionExistsConflict(mgr, "race_incompat", errors.New("unrelated failure")) {
				t.Fatalf("unrelated error on existing table must not be treated as duplicate-table conflict")
			}
			if isCreateCollectionExistsConflict(mgr, "missing_table", collections.ErrCollectionSchemaIncompatible) {
				t.Fatalf("ErrCollectionSchemaIncompatible for missing table must not be treated as duplicate-table conflict")
			}
			if isCreateCollectionExistsConflict(mgr, "race_incompat", backenddb.ErrNativeSemanticUnsupported) {
				t.Fatalf("bare ErrNativeSemanticUnsupported without ErrCollectionSchemaIncompatible must not be remapped")
			}

			// reservedViewsCollection incompatible schema must not be mapped to existed=true.
			viewsMeta := meta2
			viewsMeta.Name = reservedViewsCollection
			if _, existed, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{Name: reservedViewsCollection}); err != nil || existed {
				t.Fatalf("seed reservedViewsCollection: existed=%v err=%v", existed, err)
			}
			if _, existed, err := createTableCollectionWithStatus(mgr, viewsMeta); existed || !errors.Is(err, collections.ErrCollectionSchemaIncompatible) {
				t.Fatalf("createTableCollectionWithStatus(reservedViewsCollection): existed=%v err=%v, want existed=false ErrCollectionSchemaIncompatible", existed, err)
			}
		})
	}
}

func TestDuplicateCreateTableRollbackSeqCleanupSerialized(t *testing.T) {
	mgr, cleanup := dupTblOpenNativeManager(t)
	defer cleanup()

	ctx := context.Background()
	c := &sqlConn{connector: NewConnector(mgr)}
	drvTx, err := c.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() {
		if drvTx != nil {
			_ = drvTx.Rollback()
		}
	}()

	const tbl = "seq_lock_race"
	stmt, err := Parse(`CREATE TABLE ` + tbl + ` (id SERIAL PRIMARY KEY, name TEXT)`)
	if err != nil {
		t.Fatalf("Parse CREATE TABLE: %v", err)
	}
	if _, err := c.execCreateTableInTx(ctx, stmt.(*CreateTableStmt), nil); err != nil {
		t.Fatalf("execCreateTableInTx: %v", err)
	}
	tx := c.activeTx

	// Hold the table write lock to simulate a competing CREATE TABLE in flight.
	unlock, err := acquireTableWriteLock(ctx, mgr, tbl)
	if err != nil {
		t.Fatalf("acquireTableWriteLock: %v", err)
	}

	cleanupDone := make(chan struct{})
	go func() {
		defer close(cleanupDone)
		cleanupRolledBackSerialSequences(mgr, tx)
	}()

	// Rollback sequence cleanup must block until the table write lock is released,
	// proving tableExists + resetTableSerialSequences cannot interleave with CREATE TABLE.
	select {
	case <-cleanupDone:
		unlock()
		t.Fatalf("cleanupRolledBackSerialSequences completed while table write lock was held")
	case <-time.After(50 * time.Millisecond):
	}

	// While still holding the table write lock, publish the competing table and advance
	// its SERIAL sequence high-water mark to 3 (then simulate deleting id=3).
	meta, _, err := buildCreateTableMeta(ctx, mgr, stmt.(*CreateTableStmt), false)
	if err != nil {
		unlock()
		t.Fatalf("buildCreateTableMeta: %v", err)
	}
	if _, existed, err := mgr.CreateCollectionWithStatus(meta); err != nil || existed {
		unlock()
		t.Fatalf("competing CreateCollectionWithStatus: existed=%v err=%v", existed, err)
	}
	initColumnSerialSequence(mgr, tbl, "id", 3)
	unlock()

	select {
	case <-cleanupDone:
	case <-time.After(5 * time.Second):
		t.Fatalf("cleanupRolledBackSerialSequences deadlocked after releasing table write lock")
	}

	// Abort the losing tx cleanly via driver handle.
	if err := drvTx.Rollback(); err != nil {
		t.Fatalf("drvTx.Rollback: %v", err)
	}
	drvTx = nil

	// Next SERIAL value for the competing table MUST be 4 (sequence was preserved).
	col, err := mgr.OpenCollection(tbl)
	if err != nil {
		t.Fatalf("OpenCollection(%q): %v", tbl, err)
	}
	nextID, err := nextSerialValue(ctx, mgr, col, tbl, "id")
	if err != nil {
		t.Fatalf("nextSerialValue: %v", err)
	}
	if nextID != 4 {
		t.Fatalf("nextSerialValue after concurrent create + rollback cleanup = %d, want 4", nextID)
	}
}

func TestDuplicateCreateTableCommitCancelReleasesBarrierPromptly(t *testing.T) {
	mgr, cleanup := dupTblOpenNativeManager(t)
	defer cleanup()

	ctx := context.Background()
	c := &sqlConn{connector: NewConnector(mgr)}
	if _, err := c.BeginTx(ctx, driver.TxOptions{}); err != nil {
		t.Fatalf("BeginTx: %v", err)
	}

	const tbl = "cancel_commit_tbl"
	stmt, err := Parse(`CREATE TABLE ` + tbl + ` (id SERIAL PRIMARY KEY, name TEXT)`)
	if err != nil {
		t.Fatalf("Parse CREATE TABLE: %v", err)
	}
	if _, err := c.execCreateTableInTx(ctx, stmt.(*CreateTableStmt), nil); err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("execCreateTableInTx: %v", err)
	}

	// Simulate a competing CREATE TABLE / CTAS holding the destination write lock.
	unlockTbl, err := acquireTableWriteLock(ctx, mgr, tbl)
	if err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("acquireTableWriteLock: %v", err)
	}
	tblUnlocked := false
	defer func() {
		if !tblUnlocked {
			unlockTbl()
		}
	}()

	commitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()

	commitErr := make(chan error, 1)
	go func() {
		commitErr <- c.commitActiveTx(commitCtx, c.activeTx)
	}()

	// Canceled COMMIT must return promptly even though the table lock is still held.
	select {
	case err := <-commitErr:
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			t.Fatalf("commitActiveTx err = %v, want context cancellation", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("canceled commitActiveTx blocked while destination table lock was held")
	}

	// Exclusive DDL barrier must already be released while destination lock is still held.
	barrierCtx, barrierCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer barrierCancel()
	unlockBarrier, err := acquireTableWriteLock(barrierCtx, mgr, txDDLBarrierLockKey)
	if err != nil {
		t.Fatalf("exclusive DDL barrier was still held after canceled COMMIT: %v", err)
	}
	unlockBarrier()

	// Publish the competing table with SERIAL high-water mark = 3 and release the lock.
	meta, _, err := buildCreateTableMeta(ctx, mgr, stmt.(*CreateTableStmt), false)
	if err != nil {
		t.Fatalf("buildCreateTableMeta: %v", err)
	}
	if _, existed, err := mgr.CreateCollectionWithStatus(meta); err != nil || existed {
		t.Fatalf("competing CreateCollectionWithStatus: existed=%v err=%v", existed, err)
	}
	initColumnSerialSequence(mgr, tbl, "id", 3)
	unlockTbl()
	tblUnlocked = true

	col, err := mgr.OpenCollection(tbl)
	if err != nil {
		t.Fatalf("OpenCollection(%q): %v", tbl, err)
	}
	nextID, err := nextSerialValue(ctx, mgr, col, tbl, "id")
	if err != nil {
		t.Fatalf("nextSerialValue: %v", err)
	}
	if nextID != 4 {
		t.Fatalf("nextSerialValue after canceled COMMIT = %d, want 4", nextID)
	}
}

func TestDuplicateCreateTableRollbackAfterDropSerialColumn(t *testing.T) {
	mgr, cleanup := dupTblOpenNativeManager(t)
	defer cleanup()

	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := tx.Exec(`CREATE TABLE r762 (id BIGINT PRIMARY KEY, n SERIAL)`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("CREATE TABLE r762: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO r762 (id) VALUES (1)`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("INSERT r762: %v", err)
	}
	if _, err := tx.Exec(`ALTER TABLE r762 DROP COLUMN n`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ALTER TABLE DROP COLUMN n: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	if _, err := db.Exec(`CREATE TABLE r762 (id BIGINT PRIMARY KEY, n SERIAL)`); err != nil {
		t.Fatalf("recreate r762: %v", err)
	}
	var gotN int64
	if err := db.QueryRow(`INSERT INTO r762 (id) VALUES (1) RETURNING n`).Scan(&gotN); err != nil {
		t.Fatalf("insert recreated r762: %v", err)
	}
	if gotN != 1 {
		t.Fatalf("first generated n after rollback of dropped SERIAL column = %d, want 1", gotN)
	}
}

func TestDuplicateCreateTableCommitCancelCleansSequenceOnRecreate(t *testing.T) {
	t.Run("uncontested_precanceled_commit", func(t *testing.T) {
		mgr, cleanup := dupTblOpenNativeManager(t)
		defer cleanup()

		ctx := context.Background()
		c := &sqlConn{connector: NewConnector(mgr)}
		if _, err := c.BeginTx(ctx, driver.TxOptions{}); err != nil {
			t.Fatalf("BeginTx: %v", err)
		}

		const tbl = "cancel_uncontested"
		if _, err := c.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
			_ = c.abortActiveTx()
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := c.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('a')`, nil); err != nil {
			_ = c.abortActiveTx()
			t.Fatalf("INSERT: %v", err)
		}

		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		err := c.commitActiveTx(canceledCtx, c.activeTx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("commitActiveTx err = %v, want context.Canceled", err)
		}

		db := OpenDB(mgr)
		defer func() { _ = db.Close() }()
		if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id SERIAL PRIMARY KEY, name TEXT)`); err != nil {
			t.Fatalf("recreate %s: %v", tbl, err)
		}
		var gotID int64
		if err := db.QueryRow(`INSERT INTO ` + tbl + ` (name) VALUES ('b') RETURNING id`).Scan(&gotID); err != nil {
			t.Fatalf("insert recreated %s: %v", tbl, err)
		}
		if gotID != 1 {
			t.Fatalf("first generated id after uncontested canceled COMMIT = %d, want 1", gotID)
		}
	})

	t.Run("contested_commit_timeout_then_recreate", func(t *testing.T) {
		mgr, cleanup := dupTblOpenNativeManager(t)
		defer cleanup()

		ctx := context.Background()
		c := &sqlConn{connector: NewConnector(mgr)}
		if _, err := c.BeginTx(ctx, driver.TxOptions{}); err != nil {
			t.Fatalf("BeginTx: %v", err)
		}

		const tbl = "cancel_contested"
		if _, err := c.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
			_ = c.abortActiveTx()
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := c.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('a')`, nil); err != nil {
			_ = c.abortActiveTx()
			t.Fatalf("INSERT: %v", err)
		}

		unlockTbl, err := acquireTableWriteLock(ctx, mgr, tbl)
		if err != nil {
			_ = c.abortActiveTx()
			t.Fatalf("acquireTableWriteLock: %v", err)
		}
		tblUnlocked := false
		defer func() {
			if !tblUnlocked {
				unlockTbl()
			}
		}()

		commitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		commitErr := make(chan error, 1)
		go func() {
			commitErr <- c.commitActiveTx(commitCtx, c.activeTx)
		}()

		select {
		case err := <-commitErr:
			if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
				t.Fatalf("commitActiveTx err = %v, want context cancellation", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("canceled commitActiveTx blocked while destination table lock was held")
		}

		// Exclusive DDL barrier must already be released while destination lock is still held.
		barrierCtx, barrierCancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer barrierCancel()
		unlockBarrier, err := acquireTableWriteLock(barrierCtx, mgr, txDDLBarrierLockKey)
		if err != nil {
			t.Fatalf("exclusive DDL barrier still held after canceled COMMIT: %v", err)
		}
		unlockBarrier()

		// Release competing lock without creating the table, then recreate it via SQL.
		unlockTbl()
		tblUnlocked = true

		db := OpenDB(mgr)
		defer func() { _ = db.Close() }()
		if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id SERIAL PRIMARY KEY, name TEXT)`); err != nil {
			t.Fatalf("recreate %s: %v", tbl, err)
		}
		var gotID int64
		if err := db.QueryRow(`INSERT INTO ` + tbl + ` (name) VALUES ('b') RETURNING id`).Scan(&gotID); err != nil {
			t.Fatalf("insert recreated %s: %v", tbl, err)
		}
		if gotID != 1 {
			t.Fatalf("first generated id after contested canceled COMMIT = %d, want 1", gotID)
		}
	})

	t.Run("contested_commit_timeout_then_tx_recreate", func(t *testing.T) {
		mgr, cleanup := dupTblOpenNativeManager(t)
		defer cleanup()

		ctx := context.Background()
		c := &sqlConn{connector: NewConnector(mgr)}
		if _, err := c.BeginTx(ctx, driver.TxOptions{}); err != nil {
			t.Fatalf("BeginTx: %v", err)
		}

		const tbl = "cancel_tx_recreate"
		if _, err := c.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
			_ = c.abortActiveTx()
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := c.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('a')`, nil); err != nil {
			_ = c.abortActiveTx()
			t.Fatalf("INSERT: %v", err)
		}

		unlockTbl, err := acquireTableWriteLock(ctx, mgr, tbl)
		if err != nil {
			_ = c.abortActiveTx()
			t.Fatalf("acquireTableWriteLock: %v", err)
		}
		tblUnlocked := false
		defer func() {
			if !tblUnlocked {
				unlockTbl()
			}
		}()

		commitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		commitErr := make(chan error, 1)
		go func() {
			commitErr <- c.commitActiveTx(commitCtx, c.activeTx)
		}()

		select {
		case err := <-commitErr:
			if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
				t.Fatalf("commitActiveTx err = %v, want context cancellation", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("canceled commitActiveTx blocked while destination table lock was held")
		}

		// Competing holder releases without creating the table; unlock drains the deferred reset.
		unlockTbl()
		tblUnlocked = true

		// Recreate and insert inside a brand-new transaction.
		db := OpenDB(mgr)
		defer func() { _ = db.Close() }()
		tx2, err := db.Begin()
		if err != nil {
			t.Fatalf("tx2 Begin: %v", err)
		}
		if _, err := tx2.Exec(`CREATE TABLE ` + tbl + ` (id SERIAL PRIMARY KEY, name TEXT)`); err != nil {
			_ = tx2.Rollback()
			t.Fatalf("tx2 CREATE TABLE: %v", err)
		}
		var gotID int64
		if err := tx2.QueryRow(`INSERT INTO ` + tbl + ` (name) VALUES ('b') RETURNING id`).Scan(&gotID); err != nil {
			_ = tx2.Rollback()
			t.Fatalf("tx2 INSERT: %v", err)
		}
		if err := tx2.Commit(); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}
		if gotID != 1 {
			t.Fatalf("first generated id in transactional recreate = %d, want 1", gotID)
		}
	})

	t.Run("contested_commit_competing_create_close_no_leak", func(t *testing.T) {
		mgr, cleanup := dupTblOpenNativeManager(t)
		ctx := context.Background()

		c := &sqlConn{connector: NewConnector(mgr)}
		if _, err := c.BeginTx(ctx, driver.TxOptions{}); err != nil {
			cleanup()
			t.Fatalf("BeginTx: %v", err)
		}

		const tbl = "cancel_leak_check"
		key := makeTableLockKey(mgr, tbl)
		if _, err := c.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
			_ = c.abortActiveTx()
			cleanup()
			t.Fatalf("CREATE TABLE: %v", err)
		}

		unlockTbl, err := acquireTableWriteLock(ctx, mgr, tbl)
		if err != nil {
			_ = c.abortActiveTx()
			cleanup()
			t.Fatalf("acquireTableWriteLock: %v", err)
		}

		commitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		commitErr := make(chan error, 1)
		go func() {
			commitErr <- c.commitActiveTx(commitCtx, c.activeTx)
		}()
		select {
		case err := <-commitErr:
			if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
				unlockTbl()
				cleanup()
				t.Fatalf("commitActiveTx err = %v, want context cancellation", err)
			}
		case <-time.After(2 * time.Second):
			unlockTbl()
			cleanup()
			t.Fatalf("canceled commitActiveTx blocked")
		}

		// Competing writer publishes the table, advances its sequence, then unlocks.
		stmt, err := Parse(`CREATE TABLE ` + tbl + ` (id SERIAL PRIMARY KEY, name TEXT)`)
		if err != nil {
			unlockTbl()
			cleanup()
			t.Fatalf("Parse: %v", err)
		}
		meta, _, err := buildCreateTableMeta(ctx, mgr, stmt.(*CreateTableStmt), false)
		if err != nil {
			unlockTbl()
			cleanup()
			t.Fatalf("buildCreateTableMeta: %v", err)
		}
		if _, existed, err := mgr.CreateCollectionWithStatus(meta); err != nil || existed {
			unlockTbl()
			cleanup()
			t.Fatalf("competing CreateCollectionWithStatus: existed=%v err=%v", existed, err)
		}
		initColumnSerialSequence(mgr, tbl, "id", 3)
		unlockTbl()

		// Competing sequence must remain untouched, and lock entry must be reclaimed on unlock.
		col, err := mgr.OpenCollection(tbl)
		if err != nil {
			cleanup()
			t.Fatalf("OpenCollection: %v", err)
		}
		nextID, err := nextSerialValue(ctx, mgr, col, tbl, "id")
		if err != nil {
			cleanup()
			t.Fatalf("nextSerialValue: %v", err)
		}
		if nextID != 4 {
			cleanup()
			t.Fatalf("nextSerialValue = %d, want 4", nextID)
		}

		cleanup()
		sqlTableLockMu.Lock()
		_, leaked := sqlTableLocks[key]
		sqlTableLockMu.Unlock()
		if leaked {
			t.Fatalf("table lock entry for closed DB key %+v leaked in sqlTableLocks", key)
		}
	})
}

func TestDuplicateCreateTableDeferredFKCancelReleasesBarrierPromptly(t *testing.T) {
	mgr, cleanup := dupTblOpenNativeManager(t)
	defer cleanup()

	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE def_fk_parent (id BIGINT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE parent: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE def_fk_child (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES def_fk_parent(id) DEFERRABLE INITIALLY DEFERRED)`); err != nil {
		t.Fatalf("CREATE child: %v", err)
	}

	ctx := context.Background()
	c := &sqlConn{connector: NewConnector(mgr)}
	if _, err := c.BeginTx(ctx, driver.TxOptions{}); err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := c.ExecContext(ctx, `INSERT INTO def_fk_child (id, pid) VALUES (1, 999)`, nil); err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("INSERT child: %v", err)
	}

	const tbl = "def_fk_cancel_tbl"
	if _, err := c.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("CREATE staged table: %v", err)
	}
	if _, err := c.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('a')`, nil); err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("INSERT staged table: %v", err)
	}

	unlockTbl, err := acquireTableWriteLock(ctx, mgr, tbl)
	if err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("acquireTableWriteLock: %v", err)
	}
	tblUnlocked := false
	defer func() {
		if !tblUnlocked {
			unlockTbl()
		}
	}()

	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()

	commitErr := make(chan error, 1)
	go func() {
		commitErr <- c.commitActiveTx(canceledCtx, c.activeTx)
	}()

	select {
	case err := <-commitErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("commitActiveTx err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("canceled commitActiveTx blocked during deferred FK cleanup")
	}

	// Shared DDL barrier must already be released while destination lock is still held.
	barrierCtx, barrierCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer barrierCancel()
	unlockBarrier, err := acquireTableWriteLock(barrierCtx, mgr, txDDLBarrierLockKey)
	if err != nil {
		t.Fatalf("shared DDL barrier was still held after canceled deferred FK COMMIT: %v", err)
	}
	unlockBarrier()

	unlockTbl()
	tblUnlocked = true

	if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id SERIAL PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("recreate %s: %v", tbl, err)
	}
	var gotID int64
	if err := db.QueryRow(`INSERT INTO ` + tbl + ` (name) VALUES ('b') RETURNING id`).Scan(&gotID); err != nil {
		t.Fatalf("insert recreated %s: %v", tbl, err)
	}
	if gotID != 1 {
		t.Fatalf("first generated id after canceled deferred FK COMMIT = %d, want 1", gotID)
	}
}

func TestDuplicateCreateTableRollbackCancelReleasesBarrierPromptly(t *testing.T) {
	mgr, cleanup := dupTblOpenNativeManager(t)
	defer cleanup()

	ctx := context.Background()
	c := &sqlConn{connector: NewConnector(mgr)}
	if _, err := c.ExecContext(ctx, `BEGIN`, nil); err != nil {
		t.Fatalf("BEGIN: %v", err)
	}

	const tbl = "rollback_cancel_tbl"
	if _, err := c.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("CREATE staged table: %v", err)
	}
	if _, err := c.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('a')`, nil); err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("INSERT staged table: %v", err)
	}

	unlockTbl, err := acquireTableWriteLock(ctx, mgr, tbl)
	if err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("acquireTableWriteLock: %v", err)
	}
	tblUnlocked := false
	defer func() {
		if !tblUnlocked {
			unlockTbl()
		}
	}()

	rollbackCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()

	rbErr := make(chan error, 1)
	go func() {
		_, err := c.ExecContext(rollbackCtx, `ROLLBACK`, nil)
		rbErr <- err
	}()

	select {
	case err := <-rbErr:
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			t.Fatalf("ROLLBACK err = %v, want context cancellation", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("canceled SQL ROLLBACK blocked while destination table lock was held")
	}

	// Shared DDL barrier must already be released while destination lock is still held.
	barrierCtx, barrierCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer barrierCancel()
	unlockBarrier, err := acquireTableWriteLock(barrierCtx, mgr, txDDLBarrierLockKey)
	if err != nil {
		t.Fatalf("shared DDL barrier was still held after canceled SQL ROLLBACK: %v", err)
	}
	unlockBarrier()

	unlockTbl()
	tblUnlocked = true

	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id SERIAL PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("recreate %s: %v", tbl, err)
	}
	var gotID int64
	if err := db.QueryRow(`INSERT INTO ` + tbl + ` (name) VALUES ('b') RETURNING id`).Scan(&gotID); err != nil {
		t.Fatalf("insert recreated %s: %v", tbl, err)
	}
	if gotID != 1 {
		t.Fatalf("first generated id after canceled SQL ROLLBACK = %d, want 1", gotID)
	}
}

func TestDuplicateCreateTableBatchAndResetSessionCancelReleaseBarrier(t *testing.T) {
	t.Run("batch_error_with_timeout", func(t *testing.T) {
		mgr, cleanup := dupTblOpenNativeManager(t)
		defer cleanup()

		ctx := context.Background()
		const tbl = "batch_cancel_tbl"
		unlockTbl, err := acquireTableWriteLock(ctx, mgr, tbl)
		if err != nil {
			t.Fatalf("acquireTableWriteLock: %v", err)
		}
		tblUnlocked := false
		defer func() {
			if !tblUnlocked {
				unlockTbl()
			}
		}()

		c := &sqlConn{connector: NewConnector(mgr)}
		batchCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()

		batchDone := make(chan error, 1)
		go func() {
			_, err := c.ExecContext(batchCtx,
				`BEGIN; CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT); INSERT INTO `+tbl+` (name) VALUES ('a'); INSERT INTO missing_tbl_759 (id) VALUES (1)`,
				nil,
			)
			batchDone <- err
		}()

		select {
		case err := <-batchDone:
			if err == nil {
				t.Fatalf("expected batch error, got nil")
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("multi-statement ExecContext rollback blocked while destination lock was held")
		}

		barrierCtx, barrierCancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer barrierCancel()
		unlockBarrier, err := acquireTableWriteLock(barrierCtx, mgr, txDDLBarrierLockKey)
		if err != nil {
			t.Fatalf("shared DDL barrier still held after failed batch rollback: %v", err)
		}
		unlockBarrier()

		unlockTbl()
		tblUnlocked = true

		db := OpenDB(mgr)
		defer func() { _ = db.Close() }()
		if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id SERIAL PRIMARY KEY, name TEXT)`); err != nil {
			t.Fatalf("recreate %s: %v", tbl, err)
		}
		var gotID int64
		if err := db.QueryRow(`INSERT INTO ` + tbl + ` (name) VALUES ('b') RETURNING id`).Scan(&gotID); err != nil {
			t.Fatalf("insert recreated %s: %v", tbl, err)
		}
		if gotID != 1 {
			t.Fatalf("first generated id after canceled batch rollback = %d, want 1", gotID)
		}
	})

	t.Run("reset_session_canceled", func(t *testing.T) {
		mgr, cleanup := dupTblOpenNativeManager(t)
		defer cleanup()

		ctx := context.Background()
		c := &sqlConn{connector: NewConnector(mgr)}
		if _, err := c.ExecContext(ctx, `BEGIN`, nil); err != nil {
			t.Fatalf("BEGIN: %v", err)
		}
		const tbl = "reset_cancel_tbl"
		if _, err := c.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
			_ = c.abortActiveTx()
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := c.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('a')`, nil); err != nil {
			_ = c.abortActiveTx()
			t.Fatalf("INSERT: %v", err)
		}

		unlockTbl, err := acquireTableWriteLock(ctx, mgr, tbl)
		if err != nil {
			_ = c.abortActiveTx()
			t.Fatalf("acquireTableWriteLock: %v", err)
		}
		tblUnlocked := false
		defer func() {
			if !tblUnlocked {
				unlockTbl()
			}
		}()

		resetCtx, cancel := context.WithCancel(ctx)
		cancel()
		resetDone := make(chan error, 1)
		go func() {
			resetDone <- c.ResetSession(resetCtx)
		}()

		select {
		case err := <-resetDone:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("ResetSession err = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("canceled ResetSession blocked while destination lock was held")
		}

		barrierCtx, barrierCancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer barrierCancel()
		unlockBarrier, err := acquireTableWriteLock(barrierCtx, mgr, txDDLBarrierLockKey)
		if err != nil {
			t.Fatalf("shared DDL barrier still held after canceled ResetSession: %v", err)
		}
		unlockBarrier()

		unlockTbl()
		tblUnlocked = true

		db := OpenDB(mgr)
		defer func() { _ = db.Close() }()
		if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id SERIAL PRIMARY KEY, name TEXT)`); err != nil {
			t.Fatalf("recreate %s: %v", tbl, err)
		}
		var gotID int64
		if err := db.QueryRow(`INSERT INTO ` + tbl + ` (name) VALUES ('b') RETURNING id`).Scan(&gotID); err != nil {
			t.Fatalf("insert recreated %s: %v", tbl, err)
		}
		if gotID != 1 {
			t.Fatalf("first generated id after canceled ResetSession = %d, want 1", gotID)
		}
	})
}

func TestDuplicateCreateTableDeferredResetPreservesNewerStagedTx(t *testing.T) {
	t.Run("deferred_reset_before_competing_unlock", func(t *testing.T) {
		mgr, cleanup := dupTblOpenNativeManager(t)
		ctx := context.Background()

		const tbl = "deferred_staged_race"
		key := makeTableLockKey(mgr, tbl)

		// Competing holder retains the destination write lock without creating the table.
		unlockTbl, err := acquireTableWriteLock(ctx, mgr, tbl)
		if err != nil {
			cleanup()
			t.Fatalf("acquireTableWriteLock: %v", err)
		}
		tblUnlocked := false
		defer func() {
			if !tblUnlocked {
				unlockTbl()
			}
			cleanup()
		}()

		// tx1 stages CREATE TABLE + INSERT (allocates id=1), then COMMIT times out and defers reset.
		c1 := &sqlConn{connector: NewConnector(mgr)}
		if _, err := c1.BeginTx(ctx, driver.TxOptions{}); err != nil {
			t.Fatalf("c1 BeginTx: %v", err)
		}
		if _, err := c1.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
			_ = c1.abortActiveTx()
			t.Fatalf("c1 CREATE TABLE: %v", err)
		}
		if _, err := c1.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('tx1')`, nil); err != nil {
			_ = c1.abortActiveTx()
			t.Fatalf("c1 INSERT: %v", err)
		}
		commitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		if err := c1.commitActiveTx(commitCtx, c1.activeTx); !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			t.Fatalf("c1 commitActiveTx err = %v, want context cancellation", err)
		}

		// BEFORE unlockTbl() is released, tx2 stages replacement CREATE TABLE + inserts row 1.
		c2 := &sqlConn{connector: NewConnector(mgr)}
		if _, err := c2.BeginTx(ctx, driver.TxOptions{}); err != nil {
			t.Fatalf("c2 BeginTx: %v", err)
		}
		if _, err := c2.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
			_ = c2.abortActiveTx()
			t.Fatalf("c2 CREATE TABLE: %v", err)
		}
		if _, err := c2.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('row1')`, nil); err != nil {
			_ = c2.abortActiveTx()
			t.Fatalf("c2 INSERT row1: %v", err)
		}

		// Release competing lock without publishing any table; must NOT wipe tx2's sequence.
		unlockTbl()
		tblUnlocked = true

		// Insert row 2 in tx2 and commit; must receive the next distinct ID (not duplicate row 1's ID).
		if _, err := c2.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('row2')`, nil); err != nil {
			_ = c2.abortActiveTx()
			t.Fatalf("c2 INSERT row2: %v", err)
		}
		if err := c2.commitActiveTx(ctx, c2.activeTx); err != nil {
			t.Fatalf("c2 commitActiveTx: %v", err)
		}

		db := OpenDB(mgr)
		defer func() { _ = db.Close() }()
		rows, err := db.Query(`SELECT id, name FROM ` + tbl + ` ORDER BY id`)
		if err != nil {
			t.Fatalf("SELECT rows: %v", err)
		}
		defer func() { _ = rows.Close() }()
		type rowRec struct {
			id   int64
			name string
		}
		var got []rowRec
		for rows.Next() {
			var r rowRec
			if err := rows.Scan(&r.id, &r.name); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		if len(got) != 2 || got[0].name != "row1" || got[1].name != "row2" || got[1].id != got[0].id+1 {
			t.Fatalf("got rows %+v, want 2 rows with distinct consecutive IDs (row1, row2)", got)
		}

		// Lock entry must be reclaimed once tx2 commits.
		sqlTableLockMu.Lock()
		_, leaked := sqlTableLocks[key]
		sqlTableLockMu.Unlock()
		if leaked {
			t.Fatalf("table lock entry for key %+v leaked after commit", key)
		}
	})

	t.Run("tx2_staged_before_tx1_cancels", func(t *testing.T) {
		mgr, cleanup := dupTblOpenNativeManager(t)
		defer cleanup()
		ctx := context.Background()

		const tbl = "overlap_staged_race"
		c1 := &sqlConn{connector: NewConnector(mgr)}
		if _, err := c1.BeginTx(ctx, driver.TxOptions{}); err != nil {
			t.Fatalf("c1 BeginTx: %v", err)
		}
		if _, err := c1.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
			_ = c1.abortActiveTx()
			t.Fatalf("c1 CREATE TABLE: %v", err)
		}
		if _, err := c1.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('tx1')`, nil); err != nil {
			_ = c1.abortActiveTx()
			t.Fatalf("c1 INSERT: %v", err)
		}

		c2 := &sqlConn{connector: NewConnector(mgr)}
		if _, err := c2.BeginTx(ctx, driver.TxOptions{}); err != nil {
			_ = c1.abortActiveTx()
			t.Fatalf("c2 BeginTx: %v", err)
		}
		if _, err := c2.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
			_ = c1.abortActiveTx()
			_ = c2.abortActiveTx()
			t.Fatalf("c2 CREATE TABLE: %v", err)
		}
		if _, err := c2.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('row1')`, nil); err != nil {
			_ = c1.abortActiveTx()
			_ = c2.abortActiveTx()
			t.Fatalf("c2 INSERT row1: %v", err)
		}

		// tx1 aborts while tx2 is live; must NOT wipe tx2's sequence even without lock contention.
		if err := c1.abortActiveTx(); err != nil {
			_ = c2.abortActiveTx()
			t.Fatalf("c1 abortActiveTx: %v", err)
		}

		if _, err := c2.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('row2')`, nil); err != nil {
			_ = c2.abortActiveTx()
			t.Fatalf("c2 INSERT row2: %v", err)
		}
		if err := c2.commitActiveTx(ctx, c2.activeTx); err != nil {
			t.Fatalf("c2 commitActiveTx: %v", err)
		}

		db := OpenDB(mgr)
		defer func() { _ = db.Close() }()
		var cnt int64
		var minID, maxID int64
		if err := db.QueryRow(`SELECT COUNT(*), MIN(id), MAX(id) FROM `+tbl).Scan(&cnt, &minID, &maxID); err != nil {
			t.Fatalf("SELECT summary: %v", err)
		}
		if cnt != 2 || maxID != minID+1 {
			t.Fatalf("got count=%d min=%d max=%d, want 2 rows with consecutive distinct IDs", cnt, minID, maxID)
		}
	})
}

func TestDuplicateCreateTableSavepointRollbackReleasesStagedRef(t *testing.T) {
	mgr, cleanup := dupTblOpenNativeManager(t)
	defer cleanup()
	ctx := context.Background()

	const tbl = "sp_ref_tbl"
	key := makeTableLockKey(mgr, tbl)

	// txA creates a table inside a savepoint and rolls back to that savepoint.
	cA := &sqlConn{connector: NewConnector(mgr)}
	if _, err := cA.ExecContext(ctx, `BEGIN`, nil); err != nil {
		t.Fatalf("cA BEGIN: %v", err)
	}
	if _, err := cA.ExecContext(ctx, `SAVEPOINT s`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cA SAVEPOINT s: %v", err)
	}
	if _, err := cA.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cA CREATE TABLE: %v", err)
	}
	if _, err := cA.ExecContext(ctx, `ROLLBACK TO SAVEPOINT s`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cA ROLLBACK TO SAVEPOINT s: %v", err)
	}

	// txB stages the same table, allocates SERIAL id=1, and rolls back.
	// Because txA already released its stagedCreates ref on ROLLBACK TO s,
	// txB's rollback must clean up the sequence.
	cB := &sqlConn{connector: NewConnector(mgr)}
	if _, err := cB.ExecContext(ctx, `BEGIN`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cB BEGIN: %v", err)
	}
	if _, err := cB.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
		_ = cA.abortActiveTx()
		_ = cB.abortActiveTx()
		t.Fatalf("cB CREATE TABLE: %v", err)
	}
	if _, err := cB.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('b')`, nil); err != nil {
		_ = cA.abortActiveTx()
		_ = cB.abortActiveTx()
		t.Fatalf("cB INSERT: %v", err)
	}
	if _, err := cB.ExecContext(ctx, `ROLLBACK`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cB ROLLBACK: %v", err)
	}

	// txA commits with no staged DDL.
	if err := cA.commitActiveTx(ctx, cA.activeTx); err != nil {
		t.Fatalf("cA commitActiveTx: %v", err)
	}

	// Recreate the table and verify the first generated SERIAL ID is 1 (not 2).
	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id SERIAL PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("recreate %s: %v", tbl, err)
	}
	var gotID int64
	if err := db.QueryRow(`INSERT INTO ` + tbl + ` (name) VALUES ('fresh') RETURNING id`).Scan(&gotID); err != nil {
		t.Fatalf("insert recreated %s: %v", tbl, err)
	}
	if gotID != 1 {
		t.Fatalf("first generated id after savepoint rollback + txB abort = %d, want 1", gotID)
	}

	sqlTableLockMu.Lock()
	_, leaked := sqlTableLocks[key]
	sqlTableLockMu.Unlock()
	if leaked {
		t.Fatalf("table lock entry for key %+v leaked", key)
	}

	// Also verify RELEASE SAVEPOINT preserves the outer ref until outer ROLLBACK TO / COMMIT.
	const innerTbl = "sp_inner_tbl"
	innerKey := makeTableLockKey(mgr, innerTbl)
	cC := &sqlConn{connector: NewConnector(mgr)}
	if _, err := cC.ExecContext(ctx, `BEGIN`, nil); err != nil {
		t.Fatalf("cC BEGIN: %v", err)
	}
	if _, err := cC.ExecContext(ctx, `SAVEPOINT s1`, nil); err != nil {
		_ = cC.abortActiveTx()
		t.Fatalf("cC SAVEPOINT s1: %v", err)
	}
	if _, err := cC.ExecContext(ctx, `SAVEPOINT s2`, nil); err != nil {
		_ = cC.abortActiveTx()
		t.Fatalf("cC SAVEPOINT s2: %v", err)
	}
	if _, err := cC.ExecContext(ctx, `CREATE TABLE `+innerTbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
		_ = cC.abortActiveTx()
		t.Fatalf("cC CREATE innerTbl: %v", err)
	}
	if _, err := cC.ExecContext(ctx, `RELEASE SAVEPOINT s2`, nil); err != nil {
		_ = cC.abortActiveTx()
		t.Fatalf("cC RELEASE s2: %v", err)
	}
	if _, err := cC.ExecContext(ctx, `ROLLBACK TO SAVEPOINT s1`, nil); err != nil {
		_ = cC.abortActiveTx()
		t.Fatalf("cC ROLLBACK TO s1: %v", err)
	}
	if err := cC.commitActiveTx(ctx, cC.activeTx); err != nil {
		t.Fatalf("cC commitActiveTx: %v", err)
	}
	sqlTableLockMu.Lock()
	_, innerLeaked := sqlTableLocks[innerKey]
	sqlTableLockMu.Unlock()
	if innerLeaked {
		t.Fatalf("nested savepoint table lock entry for key %+v leaked", innerKey)
	}
}

func TestDuplicateCreateTableAtomicStagedCheckAndReset(t *testing.T) {
	mgr, cleanup := dupTblOpenNativeManager(t)
	defer cleanup()
	ctx := context.Background()

	const tbl = "atomic_seq_tbl"
	c1 := &sqlConn{connector: NewConnector(mgr)}
	if _, err := c1.BeginTx(ctx, driver.TxOptions{}); err != nil {
		t.Fatalf("c1 BeginTx: %v", err)
	}
	if _, err := c1.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
		_ = c1.abortActiveTx()
		t.Fatalf("c1 CREATE TABLE: %v", err)
	}
	if _, err := c1.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('tx1')`, nil); err != nil {
		_ = c1.abortActiveTx()
		t.Fatalf("c1 INSERT: %v", err)
	}

	c2 := &sqlConn{connector: NewConnector(mgr)}
	fired := false
	var hookErr error
	prevHook := testAfterAbortedSeqExistsCheck
	testAfterAbortedSeqExistsCheck = func(table string) {
		if table != tbl || fired {
			return
		}
		fired = true
		if _, err := c2.BeginTx(ctx, driver.TxOptions{}); err != nil {
			hookErr = err
			return
		}
		if _, err := c2.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
			hookErr = err
			return
		}
		if _, err := c2.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('row1')`, nil); err != nil {
			hookErr = err
			return
		}
	}
	defer func() {
		testAfterAbortedSeqExistsCheck = prevHook
	}()

	// Abort c1: tableExists sees false, hook stages c2 and allocates row1 BEFORE
	// resetAbortedTableSequenceLocked acquires sqlTableLockMu. The atomic check
	// under sqlTableLockMu must see c2's stagedCreates > 0 and skip the reset.
	if err := c1.abortActiveTx(); err != nil {
		_ = c2.abortActiveTx()
		t.Fatalf("c1 abortActiveTx: %v", err)
	}
	if !fired {
		_ = c2.abortActiveTx()
		t.Fatalf("expected testAfterAbortedSeqExistsCheck hook to fire")
	}
	if hookErr != nil {
		_ = c2.abortActiveTx()
		t.Fatalf("hook tx2 setup failed: %v", hookErr)
	}

	if _, err := c2.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('row2')`, nil); err != nil {
		_ = c2.abortActiveTx()
		t.Fatalf("c2 INSERT row2: %v", err)
	}
	if err := c2.commitActiveTx(ctx, c2.activeTx); err != nil {
		t.Fatalf("c2 commitActiveTx: %v", err)
	}

	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()
	var cnt, minID, maxID int64
	if err := db.QueryRow(`SELECT COUNT(*), MIN(id), MAX(id) FROM `+tbl).Scan(&cnt, &minID, &maxID); err != nil {
		t.Fatalf("SELECT summary: %v", err)
	}
	if cnt != 2 || maxID != minID+1 {
		t.Fatalf("got count=%d min=%d max=%d, want 2 rows with distinct consecutive IDs", cnt, minID, maxID)
	}
}

func TestDuplicateCreateTableCreateThenDropRetainsPendingReset(t *testing.T) {
	for _, commitTxB := range []bool{false, true} {
		name := "txB_rollback"
		if commitTxB {
			name = "txB_commit"
		}
		t.Run(name, func(t *testing.T) {
			mgr, cleanup := dupTblOpenNativeManager(t)
			defer cleanup()
			ctx := context.Background()

			tbl := "create_drop_seq_" + name
			key := makeTableLockKey(mgr, tbl)

			// txA stages CREATE TABLE + INSERT (allocates id=1).
			cA := &sqlConn{connector: NewConnector(mgr)}
			if _, err := cA.ExecContext(ctx, `BEGIN`, nil); err != nil {
				t.Fatalf("cA BEGIN: %v", err)
			}
			if _, err := cA.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
				_ = cA.abortActiveTx()
				t.Fatalf("cA CREATE TABLE: %v", err)
			}
			if _, err := cA.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('a')`, nil); err != nil {
				_ = cA.abortActiveTx()
				t.Fatalf("cA INSERT: %v", err)
			}

			// txB stages CREATE TABLE followed by DROP TABLE for the same name.
			cB := &sqlConn{connector: NewConnector(mgr)}
			if _, err := cB.ExecContext(ctx, `BEGIN`, nil); err != nil {
				_ = cA.abortActiveTx()
				t.Fatalf("cB BEGIN: %v", err)
			}
			if _, err := cB.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
				_ = cA.abortActiveTx()
				_ = cB.abortActiveTx()
				t.Fatalf("cB CREATE TABLE: %v", err)
			}
			if _, err := cB.ExecContext(ctx, `DROP TABLE `+tbl, nil); err != nil {
				_ = cA.abortActiveTx()
				_ = cB.abortActiveTx()
				t.Fatalf("cB DROP TABLE: %v", err)
			}

			// txA rolls back while txB is still open (txB already dropped its staged table
			// and released its stagedCreates ref, so A's sequence reset runs immediately).
			if _, err := cA.ExecContext(ctx, `ROLLBACK`, nil); err != nil {
				_ = cB.abortActiveTx()
				t.Fatalf("cA ROLLBACK: %v", err)
			}

			// Recreate the table and insert BEFORE txB finishes to verify txB's
			// dropped staged table does not indefinitely defer A's SERIAL reset.
			db := OpenDB(mgr)
			defer func() { _ = db.Close() }()
			if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id SERIAL PRIMARY KEY, name TEXT)`); err != nil {
				_ = cB.abortActiveTx()
				t.Fatalf("recreate %s before txB finish: %v", tbl, err)
			}
			var gotID int64
			if err := db.QueryRow(`INSERT INTO ` + tbl + ` (name) VALUES ('fresh') RETURNING id`).Scan(&gotID); err != nil {
				_ = cB.abortActiveTx()
				t.Fatalf("insert recreated %s before txB finish: %v", tbl, err)
			}
			if gotID != 1 {
				_ = cB.abortActiveTx()
				t.Fatalf("first generated id before txB finish (%s) = %d, want 1", name, gotID)
			}

			if commitTxB {
				// Expected to conflict with the already-committed autocommit CREATE TABLE or commit cleanly.
				if err := cB.commitActiveTx(ctx, cB.activeTx); err != nil {
					_ = cB.abortActiveTx()
				}
			} else {
				if _, err := cB.ExecContext(ctx, `ROLLBACK`, nil); err != nil {
					t.Fatalf("cB ROLLBACK: %v", err)
				}
			}

			sqlTableLockMu.Lock()
			_, leaked := sqlTableLocks[key]
			sqlTableLockMu.Unlock()
			if leaked {
				t.Fatalf("table lock entry for key %+v leaked", key)
			}
		})
	}
}

func TestDuplicateCreateTableSavepointDropRollbackRestoresStagedCreateRef(t *testing.T) {
	mgr, cleanup := dupTblOpenNativeManager(t)
	defer cleanup()
	ctx := context.Background()

	tbl := "sp_drop_restore_seq"
	key := makeTableLockKey(mgr, tbl)

	// txA stages CREATE TABLE + INSERT (allocates SERIAL id=1).
	cA := &sqlConn{connector: NewConnector(mgr)}
	if _, err := cA.ExecContext(ctx, `BEGIN`, nil); err != nil {
		t.Fatalf("cA BEGIN: %v", err)
	}
	if _, err := cA.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cA CREATE TABLE: %v", err)
	}
	if _, err := cA.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('a')`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cA INSERT: %v", err)
	}

	// txB stages CREATE TABLE, takes savepoint, drops table (releases ref),
	// then ROLLBACK TO savepoint (must re-acquire stagedCreates ref).
	cB := &sqlConn{connector: NewConnector(mgr)}
	if _, err := cB.ExecContext(ctx, `BEGIN`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cB BEGIN: %v", err)
	}
	if _, err := cB.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
		_ = cA.abortActiveTx()
		_ = cB.abortActiveTx()
		t.Fatalf("cB CREATE TABLE: %v", err)
	}
	if _, err := cB.ExecContext(ctx, `SAVEPOINT sp1`, nil); err != nil {
		_ = cA.abortActiveTx()
		_ = cB.abortActiveTx()
		t.Fatalf("cB SAVEPOINT: %v", err)
	}
	if _, err := cB.ExecContext(ctx, `DROP TABLE `+tbl, nil); err != nil {
		_ = cA.abortActiveTx()
		_ = cB.abortActiveTx()
		t.Fatalf("cB DROP TABLE: %v", err)
	}
	sqlTableLockMu.Lock()
	var afterDrop int
	if e := sqlTableLocks[key]; e != nil {
		afterDrop = e.stagedCreates
	}
	sqlTableLockMu.Unlock()
	if afterDrop != 2 {
		_ = cA.abortActiveTx()
		_ = cB.abortActiveTx()
		t.Fatalf("stagedCreates after txB DROP with live savepoint sp1 = %d, want 2 (txA + txB savepoint)", afterDrop)
	}
	if _, err := cB.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`, nil); err != nil {
		_ = cA.abortActiveTx()
		_ = cB.abortActiveTx()
		t.Fatalf("cB ROLLBACK TO sp1: %v", err)
	}
	sqlTableLockMu.Lock()
	var afterRestore int
	if e := sqlTableLocks[key]; e != nil {
		afterRestore = e.stagedCreates
	}
	sqlTableLockMu.Unlock()
	if afterRestore != 2 {
		_ = cA.abortActiveTx()
		_ = cB.abortActiveTx()
		t.Fatalf("stagedCreates after txB ROLLBACK TO sp1 = %d, want 2 (txA + txB)", afterRestore)
	}

	// Now txA rolls back while txB holds its restored ref; pendingSeqReset must be deferred.
	if _, err := cA.ExecContext(ctx, `ROLLBACK`, nil); err != nil {
		_ = cB.abortActiveTx()
		t.Fatalf("cA ROLLBACK: %v", err)
	}
	sqlTableLockMu.Lock()
	entry := sqlTableLocks[key]
	if entry == nil || !entry.pendingSeqReset || entry.stagedCreates != 1 {
		var pending bool
		var sc int
		if entry != nil {
			pending = entry.pendingSeqReset
			sc = entry.stagedCreates
		}
		sqlTableLockMu.Unlock()
		_ = cB.abortActiveTx()
		t.Fatalf("after cA rollback: pendingSeqReset=%v stagedCreates=%d, want true and 1", pending, sc)
	}
	sqlTableLockMu.Unlock()

	if _, err := cB.ExecContext(ctx, `ROLLBACK`, nil); err != nil {
		t.Fatalf("cB ROLLBACK: %v", err)
	}
	sqlTableLockMu.Lock()
	_, leaked := sqlTableLocks[key]
	sqlTableLockMu.Unlock()
	if leaked {
		t.Fatalf("table lock entry for key %+v leaked", key)
	}
}

func TestDuplicateCreateTableSavepointPreservesOuterSequence(t *testing.T) {
	mgr, cleanup := dupTblOpenNativeManager(t)
	defer cleanup()
	ctx := context.Background()

	tbl := "sp_outer_seq"
	c := &sqlConn{connector: NewConnector(mgr)}
	if _, err := c.ExecContext(ctx, `BEGIN`, nil); err != nil {
		t.Fatalf("BEGIN: %v", err)
	}
	if _, err := c.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := c.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('a')`, nil); err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("INSERT a: %v", err)
	}
	if _, err := c.ExecContext(ctx, `SAVEPOINT a`, nil); err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("SAVEPOINT a: %v", err)
	}
	if _, err := c.ExecContext(ctx, `DROP TABLE `+tbl, nil); err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("DROP TABLE: %v", err)
	}
	if _, err := c.ExecContext(ctx, `SAVEPOINT b`, nil); err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("SAVEPOINT b: %v", err)
	}
	if _, err := c.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("recreate CREATE TABLE: %v", err)
	}
	if _, err := c.ExecContext(ctx, `ROLLBACK TO SAVEPOINT b`, nil); err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("ROLLBACK TO b: %v", err)
	}
	if _, err := c.ExecContext(ctx, `ROLLBACK TO SAVEPOINT a`, nil); err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("ROLLBACK TO a: %v", err)
	}
	if _, err := c.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('b')`, nil); err != nil {
		_ = c.abortActiveTx()
		t.Fatalf("INSERT b after ROLLBACK TO a: %v", err)
	}
	if err := c.commitActiveTx(ctx, c.activeTx); err != nil {
		t.Fatalf("COMMIT: %v", err)
	}

	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM ` + tbl).Scan(&count); err != nil {
		t.Fatalf("COUNT: %v", err)
	}
	if count != 2 {
		t.Fatalf("row count = %d, want 2", count)
	}
	var maxID int64
	if err := db.QueryRow(`SELECT MAX(id) FROM ` + tbl).Scan(&maxID); err != nil {
		t.Fatalf("MAX(id): %v", err)
	}
	if maxID != 2 {
		t.Fatalf("max id = %d, want 2", maxID)
	}
}

func TestDuplicateCreateTableSavepointProtectsAgainstCompetingReset(t *testing.T) {
	mgr, cleanup := dupTblOpenNativeManager(t)
	defer cleanup()
	ctx := context.Background()

	tbl := "sp_competing_reset_seq"
	key := makeTableLockKey(mgr, tbl)

	// txA creates t, inserts SERIAL id=1, takes savepoint spA, and drops t.
	cA := &sqlConn{connector: NewConnector(mgr)}
	if _, err := cA.ExecContext(ctx, `BEGIN`, nil); err != nil {
		t.Fatalf("cA BEGIN: %v", err)
	}
	if _, err := cA.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cA CREATE TABLE: %v", err)
	}
	if _, err := cA.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('a')`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cA INSERT a: %v", err)
	}
	if _, err := cA.ExecContext(ctx, `SAVEPOINT spA`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cA SAVEPOINT spA: %v", err)
	}
	if _, err := cA.ExecContext(ctx, `DROP TABLE `+tbl, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cA DROP TABLE: %v", err)
	}

	// txB takes savepoint spB, creates the same table, and rolls back to spB
	// (attempting a sequence reset while txA's spA can still restore the table).
	cB := &sqlConn{connector: NewConnector(mgr)}
	if _, err := cB.ExecContext(ctx, `BEGIN`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cB BEGIN: %v", err)
	}
	if _, err := cB.ExecContext(ctx, `SAVEPOINT spB`, nil); err != nil {
		_ = cA.abortActiveTx()
		_ = cB.abortActiveTx()
		t.Fatalf("cB SAVEPOINT spB: %v", err)
	}
	if _, err := cB.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
		_ = cA.abortActiveTx()
		_ = cB.abortActiveTx()
		t.Fatalf("cB CREATE TABLE: %v", err)
	}
	if _, err := cB.ExecContext(ctx, `ROLLBACK TO SAVEPOINT spB`, nil); err != nil {
		_ = cA.abortActiveTx()
		_ = cB.abortActiveTx()
		t.Fatalf("cB ROLLBACK TO spB: %v", err)
	}
	if _, err := cB.ExecContext(ctx, `ROLLBACK`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cB ROLLBACK: %v", err)
	}

	// txA rolls back to spA, restoring row id=1, and inserts a second row (must get id=2).
	if _, err := cA.ExecContext(ctx, `ROLLBACK TO SAVEPOINT spA`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cA ROLLBACK TO spA: %v", err)
	}
	if _, err := cA.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('b')`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cA INSERT b after ROLLBACK TO spA: %v", err)
	}
	if err := cA.commitActiveTx(ctx, cA.activeTx); err != nil {
		t.Fatalf("cA COMMIT: %v", err)
	}

	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()
	var maxID int64
	if err := db.QueryRow(`SELECT MAX(id) FROM ` + tbl).Scan(&maxID); err != nil {
		t.Fatalf("MAX(id): %v", err)
	}
	if maxID != 2 {
		t.Fatalf("max id = %d, want 2", maxID)
	}
	sqlTableLockMu.Lock()
	_, leaked := sqlTableLocks[key]
	sqlTableLockMu.Unlock()
	if leaked {
		t.Fatalf("table lock entry for key %+v leaked", key)
	}
}

func TestDuplicateCreateTableReleaseSavepointReleasesDroppedRef(t *testing.T) {
	mgr, cleanup := dupTblOpenNativeManager(t)
	defer cleanup()
	ctx := context.Background()

	tbl := "release_sp_drop_seq"
	key := makeTableLockKey(mgr, tbl)

	// txA creates t and allocates SERIAL id=1.
	cA := &sqlConn{connector: NewConnector(mgr)}
	if _, err := cA.ExecContext(ctx, `BEGIN`, nil); err != nil {
		t.Fatalf("cA BEGIN: %v", err)
	}
	if _, err := cA.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cA CREATE TABLE: %v", err)
	}
	if _, err := cA.ExecContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('a')`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cA INSERT: %v", err)
	}

	// txB stages t, takes savepoint, drops t (ref kept), then releases savepoint
	// (ref must be released immediately since neither tx nor savepoints retain t).
	cB := &sqlConn{connector: NewConnector(mgr)}
	if _, err := cB.ExecContext(ctx, `BEGIN`, nil); err != nil {
		_ = cA.abortActiveTx()
		t.Fatalf("cB BEGIN: %v", err)
	}
	if _, err := cB.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
		_ = cA.abortActiveTx()
		_ = cB.abortActiveTx()
		t.Fatalf("cB CREATE TABLE: %v", err)
	}
	if _, err := cB.ExecContext(ctx, `SAVEPOINT sp1`, nil); err != nil {
		_ = cA.abortActiveTx()
		_ = cB.abortActiveTx()
		t.Fatalf("cB SAVEPOINT: %v", err)
	}
	if _, err := cB.ExecContext(ctx, `DROP TABLE `+tbl, nil); err != nil {
		_ = cA.abortActiveTx()
		_ = cB.abortActiveTx()
		t.Fatalf("cB DROP TABLE: %v", err)
	}
	if _, err := cB.ExecContext(ctx, `RELEASE SAVEPOINT sp1`, nil); err != nil {
		_ = cA.abortActiveTx()
		_ = cB.abortActiveTx()
		t.Fatalf("cB RELEASE SAVEPOINT: %v", err)
	}

	// txA rolls back; reset must run immediately because txB released its last retaining savepoint.
	if _, err := cA.ExecContext(ctx, `ROLLBACK`, nil); err != nil {
		_ = cB.abortActiveTx()
		t.Fatalf("cA ROLLBACK: %v", err)
	}

	// Recreate and insert BEFORE txB finishes; first SERIAL id must be 1.
	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id SERIAL PRIMARY KEY, name TEXT)`); err != nil {
		_ = cB.abortActiveTx()
		t.Fatalf("recreate %s: %v", tbl, err)
	}
	var gotID int64
	if err := db.QueryRow(`INSERT INTO ` + tbl + ` (name) VALUES ('fresh') RETURNING id`).Scan(&gotID); err != nil {
		_ = cB.abortActiveTx()
		t.Fatalf("insert recreated %s: %v", tbl, err)
	}
	if gotID != 1 {
		_ = cB.abortActiveTx()
		t.Fatalf("first generated id = %d, want 1", gotID)
	}
	if _, err := cB.ExecContext(ctx, `ROLLBACK`, nil); err != nil {
		t.Fatalf("cB ROLLBACK: %v", err)
	}
	sqlTableLockMu.Lock()
	_, leaked := sqlTableLocks[key]
	sqlTableLockMu.Unlock()
	if leaked {
		t.Fatalf("table lock entry for key %+v leaked", key)
	}
}

func TestDuplicateCreateTableAcquireStagedCreateRespectsContext(t *testing.T) {
	mgr, cleanup := dupTblOpenNativeManager(t)
	defer cleanup()

	tbl := "ctx_cancel_staged_create"
	key := makeTableLockKey(mgr, tbl)

	// Hold seqResetDone open to simulate an in-flight sequence reset.
	done := make(chan struct{})
	sqlTableLockMu.Lock()
	sqlTableLocks[key] = &tableLockEntry{refs: 1, seqResetDone: done}
	sqlTableLockMu.Unlock()
	defer func() {
		sqlTableLockMu.Lock()
		delete(sqlTableLocks, key)
		sqlTableLockMu.Unlock()
		close(done)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := acquireTableStagedCreateCtx(ctx, mgr, tbl); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("acquireTableStagedCreateCtx waited too long: %v", elapsed)
	}
	sqlTableLockMu.Lock()
	e := sqlTableLocks[key]
	refs := 0
	if e != nil {
		refs = e.refs
	}
	sqlTableLockMu.Unlock()
	if refs != 1 {
		t.Fatalf("entry.refs after canceled wait = %d, want 1", refs)
	}
}

func TestDuplicateCreateTableTransactionalStageRace(t *testing.T) {
	cases := []struct {
		name        string
		stmtSQL     string
		ifNotExists bool
		tbl         string
	}{
		{
			name:    "create_table_42p07",
			stmtSQL: `CREATE TABLE stage_race_create (id BIGINT PRIMARY KEY, body TEXT)`,
			tbl:     "stage_race_create",
		},
		{
			name:        "create_table_if_not_exists_noop",
			stmtSQL:     `CREATE TABLE IF NOT EXISTS stage_race_create_ine (id BIGINT PRIMARY KEY, body TEXT)`,
			ifNotExists: true,
			tbl:         "stage_race_create_ine",
		},
		{
			name:    "ctas_42p07",
			stmtSQL: `CREATE TABLE stage_race_ctas AS SELECT id, label FROM stage_race_src`,
			tbl:     "stage_race_ctas",
		},
		{
			name:        "ctas_if_not_exists_noop",
			stmtSQL:     `CREATE TABLE IF NOT EXISTS stage_race_ctas_ine AS SELECT id, label FROM stage_race_src`,
			ifNotExists: true,
			tbl:         "stage_race_ctas_ine",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mgr, cleanup := dupTblOpenNativeManager(t)
			defer cleanup()
			db := OpenDB(mgr)
			defer func() { _ = db.Close() }()
			ctx := context.Background()

			if _, err := db.Exec(`CREATE TABLE stage_race_src (id BIGINT PRIMARY KEY, label TEXT)`); err != nil {
				t.Fatalf("seed src: %v", err)
			}
			if _, err := db.Exec(`INSERT INTO stage_race_src (id, label) VALUES (1, 'a')`); err != nil {
				t.Fatalf("seed src row: %v", err)
			}

			c := &sqlConn{connector: NewConnector(mgr)}
			if _, err := c.ExecContext(ctx, `BEGIN`, nil); err != nil {
				t.Fatalf("BEGIN: %v", err)
			}
			defer func() {
				if c.activeTx != nil {
					_ = c.abortActiveTx()
				}
			}()

			fired := false
			var publishErr error
			prevHook := testBeforeStageCreateInTx
			testBeforeStageCreateInTx = func(table string) {
				if table != tc.tbl || fired {
					return
				}
				fired = true
				// Publish destination table with an incompatible schema right between
				// CollectionExistsInTx and StageCreateCollection.
				_, publishErr = db.Exec(`CREATE TABLE ` + tc.tbl + ` (id BIGINT PRIMARY KEY, other INT)`)
			}
			defer func() {
				testBeforeStageCreateInTx = prevHook
			}()

			_, err := c.ExecContext(ctx, tc.stmtSQL, nil)
			if !fired {
				t.Fatalf("expected testBeforeStageCreateInTx hook to fire")
			}
			if publishErr != nil {
				t.Fatalf("competing autocommit CREATE TABLE failed: %v", publishErr)
			}
			if tc.ifNotExists {
				if err != nil {
					t.Fatalf("IF NOT EXISTS staging race err = %v, want nil no-op", err)
				}
			} else {
				var se *SQLStateError
				if !errors.As(err, &se) || se.SQLState() != "42P07" {
					t.Fatalf("staging race err = %v, want SQLSTATE 42P07", err)
				}
			}

			// Newly acquired staged-create ref must have been released cleanly.
			key := makeTableLockKey(mgr, tc.tbl)
			sqlTableLockMu.Lock()
			_, leaked := sqlTableLocks[key]
			sqlTableLockMu.Unlock()
			if leaked {
				t.Fatalf("staged-create ref for key %+v leaked after staging race", key)
			}
		})
	}
}

func TestStagedCreateTableSerialLosingMaxInt64DoesNotOverflowWinner(t *testing.T) {
	mgr, cleanup := dupTblOpenNativeManager(t)
	defer cleanup()

	ctx := context.Background()
	const tbl = "staged_serial_loser_max"
	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()

	cLose := &sqlConn{connector: NewConnector(mgr)}
	if _, err := cLose.ExecContext(ctx, `BEGIN`, nil); err != nil {
		t.Fatalf("cLose BEGIN: %v", err)
	}
	defer func() {
		if cLose.activeTx != nil {
			_ = cLose.abortActiveTx()
		}
	}()
	if _, err := cLose.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`, nil); err != nil {
		t.Fatalf("cLose CREATE TABLE: %v", err)
	}
	if _, err := cLose.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, name) VALUES (%d, 'loser-max')`, tbl, int64(math.MaxInt64)), nil); err != nil {
		t.Fatalf("cLose INSERT max int64: %v", err)
	}

	// Uncommitted staged table advances must NOT leak into global or persisted sequence state.
	key := serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"}
	serialSeqMu.Lock()
	entry, hasGlobal := serialSeqMap[key]
	serialSeqMu.Unlock()
	if hasGlobal {
		entry.mu.Lock()
		globalVal := entry.cur
		entry.mu.Unlock()
		t.Fatalf("global serialSeqMap unexpectedly populated for unpublished staged table: %d", globalVal)
	}
	if persistedVal, hasPersisted, err := loadPersistedSerialValue(mgr, tbl, "id"); err != nil {
		t.Fatalf("loadPersistedSerialValue: %v", err)
	} else if hasPersisted {
		t.Fatalf("persisted SERIAL sequence unexpectedly written for unpublished staged table: %d", persistedVal)
	}

	// Winning creator publishes an empty table with the same name and schema while
	// the losing staged creator still holds its uncommitted txDDL read lock.
	createStmt, err := Parse(`CREATE TABLE ` + tbl + ` (id SERIAL PRIMARY KEY, name TEXT)`)
	if err != nil {
		t.Fatalf("Parse winning CREATE TABLE: %v", err)
	}
	winMeta, _, err := buildCreateTableMeta(ctx, mgr, createStmt.(*CreateTableStmt), false)
	if err != nil {
		t.Fatalf("buildCreateTableMeta: %v", err)
	}
	if _, existed, err := mgr.CreateCollectionWithStatus(winMeta); err != nil || existed {
		t.Fatalf("winning CreateCollectionWithStatus: existed=%v err=%v", existed, err)
	}

	// Loser's COMMIT must fail with 42P07 without touching winner's sequence.
	_, err = cLose.ExecContext(ctx, `COMMIT`, nil)
	var se *SQLStateError
	if !errors.As(err, &se) || se.SQLState() != "42P07" {
		t.Fatalf("cLose COMMIT err = %v, want SQLSTATE 42P07", err)
	}

	// Winner's first generated ID must be 1 (not overflow).
	var firstID int64
	if err := db.QueryRow(`INSERT INTO ` + tbl + ` (name) VALUES ('winner-1') RETURNING id`).Scan(&firstID); err != nil {
		t.Fatalf("winner first INSERT: %v", err)
	}
	if firstID != 1 {
		t.Fatalf("winner first generated ID = %d, want 1", firstID)
	}

	var secondID int64
	if err := db.QueryRow(`INSERT INTO ` + tbl + ` (name) VALUES ('winner-2') RETURNING id`).Scan(&secondID); err != nil {
		t.Fatalf("winner second INSERT: %v", err)
	}
	if secondID != 2 {
		t.Fatalf("winner second generated ID = %d, want 2", secondID)
	}
}

func TestStagedCreateTableSerialWinnerMergesAdvancesOnCommit(t *testing.T) {
	mgr, cleanup := dupTblOpenNativeManager(t)
	defer cleanup()

	ctx := context.Background()
	const tbl = "staged_serial_winner_merge"
	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()
	if _, err := tx.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	var id1, id3 int64
	if err := tx.QueryRowContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('a') RETURNING id`).Scan(&id1); err != nil {
		t.Fatalf("INSERT a: %v", err)
	}
	if id1 != 1 {
		t.Fatalf("id1 = %d, want 1", id1)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO `+tbl+` (id, name) VALUES (10, 'b')`); err != nil {
		t.Fatalf("INSERT explicit 10: %v", err)
	}
	if err := tx.QueryRowContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('c') RETURNING id`).Scan(&id3); err != nil {
		t.Fatalf("INSERT c: %v", err)
	}
	if id3 != 11 {
		t.Fatalf("id3 = %d, want 11", id3)
	}

	// Still uncommitted: global and persisted sequence state must remain untouched.
	key := serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"}
	serialSeqMu.Lock()
	_, hasGlobal := serialSeqMap[key]
	serialSeqMu.Unlock()
	if hasGlobal {
		t.Fatalf("global serialSeqMap unexpectedly populated before commit")
	}
	if _, hasPersisted, err := loadPersistedSerialValue(mgr, tbl, "id"); err != nil {
		t.Fatalf("loadPersistedSerialValue before commit: %v", err)
	} else if hasPersisted {
		t.Fatalf("persisted SERIAL sequence unexpectedly written before commit")
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	tx = nil

	// After commit, both global and persisted sequence must reflect 11.
	if persistedVal, hasPersisted, err := loadPersistedSerialValue(mgr, tbl, "id"); err != nil {
		t.Fatalf("loadPersistedSerialValue after commit: %v", err)
	} else if !hasPersisted || persistedVal != 11 {
		t.Fatalf("persisted SERIAL sequence after commit = (%d, %v), want (11, true)", persistedVal, hasPersisted)
	}

	// Delete the high-water row and clear the in-memory cache to verify persistence.
	if _, err := db.ExecContext(ctx, `DELETE FROM `+tbl+` WHERE id = 11`); err != nil {
		t.Fatalf("DELETE id=11: %v", err)
	}
	evictSerialSeqEntry(key)

	var id4 int64
	if err := db.QueryRowContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('d') RETURNING id`).Scan(&id4); err != nil {
		t.Fatalf("INSERT d after commit: %v", err)
	}
	if id4 != 12 {
		t.Fatalf("id4 after commit and cache clear = %d, want 12", id4)
	}
}

func TestStagedCreateTableSerialSavepointAndRecreate(t *testing.T) {
	mgr, cleanup := dupTblOpenNativeManager(t)
	defer cleanup()

	ctx := context.Background()
	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Savepoint rollback inside staged create discards rolled-back MaxInt64 advance.
	t.Run("savepoint_rollback", func(t *testing.T) {
		const tbl = "staged_serial_sp"
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() {
			if tx != nil {
				_ = tx.Rollback()
			}
		}()
		if _, err := tx.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		var id1, id2 int64
		if err := tx.QueryRowContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('a') RETURNING id`).Scan(&id1); err != nil {
			t.Fatalf("INSERT a: %v", err)
		}
		if id1 != 1 {
			t.Fatalf("id1 = %d, want 1", id1)
		}
		if _, err := tx.ExecContext(ctx, `SAVEPOINT sp1`); err != nil {
			t.Fatalf("SAVEPOINT: %v", err)
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, name) VALUES (%d, 'rolled-back')`, tbl, int64(math.MaxInt64))); err != nil {
			t.Fatalf("INSERT max int64: %v", err)
		}
		if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
			t.Fatalf("ROLLBACK TO SAVEPOINT: %v", err)
		}
		if err := tx.QueryRowContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('b') RETURNING id`).Scan(&id2); err != nil {
			t.Fatalf("INSERT b: %v", err)
		}
		if id2 != 2 {
			t.Fatalf("id2 after savepoint rollback = %d, want 2", id2)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		tx = nil

		var id3 int64
		if err := db.QueryRowContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('c') RETURNING id`).Scan(&id3); err != nil {
			t.Fatalf("INSERT c: %v", err)
		}
		if id3 != 3 {
			t.Fatalf("id3 after commit = %d, want 3", id3)
		}
	})

	// DROP + CREATE in the same tx isolates and resets the recreated table's sequence on commit.
	t.Run("drop_and_recreate_in_tx", func(t *testing.T) {
		const tbl = "staged_serial_recreate"
		if _, err := db.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`); err != nil {
			t.Fatalf("CREATE seed table: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO `+tbl+` (id, name) VALUES (100, 'old')`); err != nil {
			t.Fatalf("INSERT seed row: %v", err)
		}

		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() {
			if tx != nil {
				_ = tx.Rollback()
			}
		}()
		if _, err := tx.ExecContext(ctx, `DROP TABLE `+tbl); err != nil {
			t.Fatalf("DROP TABLE: %v", err)
		}
		if _, err := tx.ExecContext(ctx, `CREATE TABLE `+tbl+` (id SERIAL PRIMARY KEY, name TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		var newID int64
		if err := tx.QueryRowContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('fresh') RETURNING id`).Scan(&newID); err != nil {
			t.Fatalf("INSERT fresh: %v", err)
		}
		if newID != 1 {
			t.Fatalf("newID inside recreate tx = %d, want 1", newID)
		}

		// Live sequence for the still-published old table remains 100 until commit.
		key := serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"}
		serialSeqMu.Lock()
		liveEntry := serialSeqMap[key]
		serialSeqMu.Unlock()
		var liveVal int64
		if liveEntry != nil {
			liveEntry.mu.Lock()
			liveVal = liveEntry.cur
			liveEntry.mu.Unlock()
		}
		if liveVal != 100 {
			t.Fatalf("live sequence before recreate commit = %d, want 100", liveVal)
		}

		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		tx = nil

		var afterID int64
		if err := db.QueryRowContext(ctx, `INSERT INTO `+tbl+` (name) VALUES ('after') RETURNING id`).Scan(&afterID); err != nil {
			t.Fatalf("INSERT after recreate commit: %v", err)
		}
		if afterID != 2 {
			t.Fatalf("afterID after recreate commit = %d, want 2", afterID)
		}
	})
}
