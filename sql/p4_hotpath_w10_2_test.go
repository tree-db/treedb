package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func w10_2_openDB(tb testing.TB) (*stdsql.DB, *collections.CollectionManager, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, tb.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("open treedb: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	db := OpenDB(mgr)
	cleanup := func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = owner.Close()
	}
	return db, mgr, cleanup
}

// ============================================================================
// Task 1: nextSerialValue lock-free fast path, race, eviction & reset tests
// ============================================================================

func TestW10_2_NextSerialValueConcurrentRaceEvictionAndReset(t *testing.T) {
	ctx := context.Background()
	db, mgr, cleanup := w10_2_openDB(t)
	defer cleanup()

	// Phase 1: 64 concurrent goroutines allocating IDs + concurrent observeSerialValue
	// -> strict uniqueness, monotonicity past observed values, persistence across reopen.
	const tbl = "w10_2_serial_conc"
	if _, err := db.ExecContext(ctx, `CREATE TABLE `+tbl+` (id BIGSERIAL PRIMARY KEY, tag TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	col, err := mgr.OpenCollection(tbl)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const workers = 64
	const perWorker = 250
	results := make([][]int64, workers)
	var wg sync.WaitGroup
	var errCount atomic.Int64

	// Concurrent observer jumping ahead in steps while workers allocate on fast path.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, jump := range []int64{500, 5000, 25000} {
			if err := observeSerialValue(ctx, mgr, col, tbl, "id", jump); err != nil {
				errCount.Add(1)
				t.Errorf("observeSerialValue(%d): %v", jump, err)
			}
			runtime.Gosched()
		}
	}()

	for w := 0; w < workers; w++ {
		wg.Add(1)
		results[w] = make([]int64, 0, perWorker)
		go func(id int) {
			defer wg.Done()
			local := results[id]
			var prev int64
			for i := 0; i < perWorker; i++ {
				v, err := nextSerialValue(ctx, mgr, col, tbl, "id")
				if err != nil {
					errCount.Add(1)
					t.Errorf("worker %d nextSerialValue: %v", id, err)
					return
				}
				if v <= prev {
					errCount.Add(1)
					t.Errorf("worker %d non-monotonic: got %d after %d", id, v, prev)
					return
				}
				prev = v
				local = append(local, v)
			}
			results[id] = local
		}(w)
	}
	wg.Wait()
	if errCount.Load() != 0 {
		t.Fatalf("encountered %d concurrent errors", errCount.Load())
	}

	seen := make(map[int64]struct{}, workers*perWorker)
	var maxIssued int64
	for w := 0; w < workers; w++ {
		for _, v := range results[w] {
			if _, dup := seen[v]; dup {
				t.Fatalf("duplicate serial value %d", v)
			}
			seen[v] = struct{}{}
			if v > maxIssued {
				maxIssued = v
			}
		}
	}
	if len(seen) != workers*perWorker {
		t.Fatalf("unique values = %d, want %d", len(seen), workers*perWorker)
	}

	// After observer jumped to 25000, the next serial must be strictly > max(maxIssued, 25000).
	afterObs, err := nextSerialValue(ctx, mgr, col, tbl, "id")
	if err != nil {
		t.Fatalf("nextSerialValue after concurrent observe: %v", err)
	}
	if afterObs <= 25000 || afterObs <= maxIssued {
		t.Fatalf("afterObs = %d, want > max(25000, %d)", afterObs, maxIssued)
	}

	// Phase 2: Eviction sentinel invariant — evicted entry must have curAtomic == -1
	// so a preempted reader holding c=0 or any c>=0 can NEVER succeed CAS(c, c+1).
	key := serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"}
	serialSeqMu.RLock()
	oldEntry := serialSeqMap[key]
	serialSeqMu.RUnlock()
	if oldEntry == nil {
		t.Fatalf("expected serialSeqMap entry before eviction")
	}
	evictSerialSeqEntry(key)
	if got := oldEntry.curAtomic.Load(); got != -1 {
		t.Fatalf("evicted entry curAtomic = %d, want -1", got)
	}
	if got := oldEntry.highWaterAtomic.Load(); got != 0 {
		t.Fatalf("evicted entry highWaterAtomic = %d, want 0", got)
	}
	if oldEntry.curAtomic.CompareAndSwap(0, 1) {
		t.Fatalf("evicted entry erroneously allowed CAS(0, 1)")
	}

	// Reopen monotonicity: next value after eviction must be strictly > afterObs.
	reopened, err := nextSerialValue(ctx, mgr, col, tbl, "id")
	if err != nil {
		t.Fatalf("nextSerialValue after eviction: %v", err)
	}
	if reopened <= afterObs {
		t.Fatalf("reopened serial = %d, want > %d", reopened, afterObs)
	}

	// Phase 3: Concurrent hammer of nextSerialValue + evictSerialSeqEntry + resetTableSerialSequences.
	const tblReset = "w10_2_serial_reset"
	if _, err := db.ExecContext(ctx, `CREATE TABLE `+tblReset+` (id BIGSERIAL PRIMARY KEY, tag TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE reset: %v", err)
	}
	colReset, err := mgr.OpenCollection(tblReset)
	if err != nil {
		t.Fatalf("OpenCollection reset: %v", err)
	}

	var rwg sync.WaitGroup
	stopCh := make(chan struct{})
	for w := 0; w < 16; w++ {
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				v, err := nextSerialValue(ctx, mgr, colReset, tblReset, "id")
				if err != nil || v <= 0 {
					t.Errorf("concurrent reset nextSerialValue = (%d, %v)", v, err)
					return
				}
			}
		}()
	}
	for i := 0; i < 10; i++ {
		resetTableSerialSequences(mgr, tblReset)
		time.Sleep(2 * time.Millisecond)
	}
	close(stopCh)
	rwg.Wait()

	// Final clean reset must restart sequence cleanly at 1.
	resetTableSerialSequences(mgr, tblReset)
	if serialTableResetActive.Load() != 0 {
		t.Fatalf("serialTableResetActive = %d after reset, want 0", serialTableResetActive.Load())
	}
	fresh, err := nextSerialValue(ctx, mgr, colReset, tblReset, "id")
	if err != nil || fresh != 1 {
		t.Fatalf("fresh serial after reset = (%d, %v), want (1, nil)", fresh, err)
	}
}

// ============================================================================
// Task 2: loadTableEnumColumnsCtx cache, invalidation & tx-local isolation
// ============================================================================

func TestW10_2_LoadTableEnumColumnsCacheInvalidationAndTxIsolation(t *testing.T) {
	ctx := context.Background()
	db, mgr, cleanup := w10_2_openDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w10_2_enum_plain (id BIGINT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE plain: %v", err)
	}

	// 1. Negative cache hit (no _treedb_sql_types collection) must be 0 allocs/op,
	// both with context.Background() and with SessionParamLookup attached.
	if cols, err := loadTableEnumColumnsCtx(ctx, mgr, "w10_2_enum_plain"); err != nil || len(cols) != 0 {
		t.Fatalf("warm negative load: cols=%v err=%v", cols, err)
	}
	allocsNoSess := testing.AllocsPerRun(200, func() {
		cols, err := loadTableEnumColumnsCtx(ctx, mgr, "w10_2_enum_plain")
		if err != nil || len(cols) != 0 {
			t.Fatalf("negative hit failed: cols=%v err=%v", cols, err)
		}
	})
	if allocsNoSess != 0 {
		t.Fatalf("negative cache hit allocs/op (no session) = %.1f, want 0", allocsNoSess)
	}

	sessCtx := WithSessionParamLookup(ctx, func(string) (string, bool) { return "", false })
	// Warm lookup key cache once.
	if cols, err := loadTableEnumColumnsCtx(sessCtx, mgr, "w10_2_enum_plain"); err != nil || len(cols) != 0 {
		t.Fatalf("warm negative load with session: cols=%v err=%v", cols, err)
	}
	allocsWithSess := testing.AllocsPerRun(200, func() {
		cols, err := loadTableEnumColumnsCtx(sessCtx, mgr, "w10_2_enum_plain")
		if err != nil || len(cols) != 0 {
			t.Fatalf("negative hit with session failed: cols=%v err=%v", cols, err)
		}
	})
	if allocsWithSess != 0 {
		t.Fatalf("negative cache hit allocs/op (with session lookup) = %.1f, want 0", allocsWithSess)
	}

	// 2. CREATE TYPE + CREATE TABLE invalidates negative cache.
	if _, err := db.ExecContext(ctx, `CREATE TYPE w10_2_mood AS ENUM ('happy', 'sad')`); err != nil {
		t.Fatalf("CREATE TYPE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN w10_2_posint AS BIGINT CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE w10_2_typed (id BIGINT PRIMARY KEY, mood w10_2_mood, qty w10_2_posint)`); err != nil {
		t.Fatalf("CREATE TABLE typed: %v", err)
	}
	cols, err := loadTableEnumColumnsCtx(ctx, mgr, "w10_2_typed")
	if err != nil {
		t.Fatalf("loadTableEnumColumnsCtx typed: %v", err)
	}
	if len(cols) != 2 || cols["mood"] == nil || cols["qty"] == nil {
		t.Fatalf("typed enumCols = %v, want mood + qty", cols)
	}
	if !slices.Equal(cols["mood"].EnumLabels, []string{"happy", "sad"}) {
		t.Fatalf("mood labels = %v, want [happy sad]", cols["mood"].EnumLabels)
	}

	// Positive cache hit must also be 0 allocs/op.
	allocsPos := testing.AllocsPerRun(200, func() {
		c, err := loadTableEnumColumnsCtx(ctx, mgr, "w10_2_typed")
		if err != nil || len(c) != 2 {
			t.Fatalf("positive hit failed: cols=%v err=%v", c, err)
		}
	})
	if allocsPos != 0 {
		t.Fatalf("positive cache hit allocs/op = %.1f, want 0", allocsPos)
	}

	// 3. ALTER TYPE ... ADD VALUE invalidates cache immediately.
	if _, err := db.ExecContext(ctx, `ALTER TYPE w10_2_mood ADD VALUE 'ecstatic'`); err != nil {
		t.Fatalf("ALTER TYPE ADD VALUE: %v", err)
	}
	cols, err = loadTableEnumColumnsCtx(ctx, mgr, "w10_2_typed")
	if err != nil {
		t.Fatalf("loadTableEnumColumnsCtx after ALTER TYPE: %v", err)
	}
	if !slices.Equal(cols["mood"].EnumLabels, []string{"happy", "sad", "ecstatic"}) {
		t.Fatalf("mood labels after ALTER TYPE = %v, want [happy sad ecstatic]", cols["mood"].EnumLabels)
	}

	// 4. Tx-local SessionParamLookupFromContext override takes precedence over
	// committed cache WITHOUT polluting the committed cache for other contexts.
	txOverrideCtx := WithSessionParamLookup(ctx, func(k string) (string, bool) {
		if k == typeTxColLookupPrefix+"w10_2_typed" {
			return "", true // simulate uncommitted tx dropping all user-typed cols
		}
		return "", false
	})
	txCols, err := loadTableEnumColumnsCtx(txOverrideCtx, mgr, "w10_2_typed")
	if err != nil || len(txCols) != 0 {
		t.Fatalf("tx override empty load = (%v, %v), want (nil, nil)", txCols, err)
	}
	txOverrideOnlyMoodCtx := WithSessionParamLookup(ctx, func(k string) (string, bool) {
		if k == typeTxColLookupPrefix+"w10_2_typed" {
			return `{"mood":"w10_2_mood"}`, true
		}
		return "", false
	})
	txMoodCols, err := loadTableEnumColumnsCtx(txOverrideOnlyMoodCtx, mgr, "w10_2_typed")
	if err != nil || len(txMoodCols) != 1 || txMoodCols["mood"] == nil {
		t.Fatalf("tx override mood-only = (%v, %v), want mood only", txMoodCols, err)
	}
	// Committed cache must still report both columns!
	committedCols, err := loadTableEnumColumnsCtx(ctx, mgr, "w10_2_typed")
	if err != nil || len(committedCols) != 2 {
		t.Fatalf("committed cache polluted by tx override: %v, err=%v", committedCols, err)
	}

	// 5. ALTER TABLE DROP COLUMN + DROP TYPE CASCADE invalidate cache.
	if _, err := db.ExecContext(ctx, `ALTER TABLE w10_2_typed DROP COLUMN qty`); err != nil {
		t.Fatalf("ALTER TABLE DROP COLUMN: %v", err)
	}
	cols, err = loadTableEnumColumnsCtx(ctx, mgr, "w10_2_typed")
	if err != nil || len(cols) != 1 || cols["mood"] == nil {
		t.Fatalf("after DROP COLUMN qty: cols=%v err=%v", cols, err)
	}
	if _, err := db.ExecContext(ctx, `DROP TYPE w10_2_mood CASCADE`); err != nil {
		t.Fatalf("DROP TYPE CASCADE: %v", err)
	}
	cols, err = loadTableEnumColumnsCtx(ctx, mgr, "w10_2_typed")
	if err != nil || len(cols) != 0 {
		t.Fatalf("after DROP TYPE CASCADE: cols=%v err=%v", cols, err)
	}
}

// ============================================================================
// Task 3: Zero-alloc analyzePKFastShape & Direct PK Point-Lookup Parity
// ============================================================================

func TestW10_2_DirectPKPointLookupParity(t *testing.T) {
	ctx := context.Background()
	db, mgr, cleanup := w10_2_openDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE w10_2_pk_parity (
			id BIGINT PRIMARY KEY,
			balance BIGINT,
			tag TEXT,
			flag BOOLEAN,
			raw_bin BYTEA
		)
	`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE w10_2_pk_gen (
			id BIGINT PRIMARY KEY,
			a BIGINT NOT NULL,
			dbl BIGINT GENERATED ALWAYS AS (a * 2) STORED
		)
	`); err != nil {
		t.Fatalf("CREATE TABLE gen: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		INSERT INTO w10_2_pk_parity (id, balance, tag, flag, raw_bin) VALUES
		(1, 100, 'alpha', true, '\xdeadbeef'),
		(2, NULL, NULL, false, NULL),
		(3, 300, 'gamma', true, '\x0102')
	`); err != nil {
		t.Fatalf("INSERT parity: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w10_2_pk_gen (id, a) VALUES (1, 21)`); err != nil {
		t.Fatalf("INSERT gen: %v", err)
	}

	// 1. Zero-alloc analyzePKFastShape on ineligible queries, 1 alloc on <=4 cols / <=2 preds.
	ineligStmt, err := Parse(`SELECT COUNT(*) FROM w10_2_pk_parity WHERE tag = 'alpha'`)
	if err != nil {
		t.Fatalf("Parse inelig: %v", err)
	}
	eligStmt, err := Parse(`SELECT balance, tag FROM w10_2_pk_parity WHERE id = $1`)
	if err != nil {
		t.Fatalf("Parse elig: %v", err)
	}
	ineligAllocs := testing.AllocsPerRun(200, func() {
		s := analyzePKFastShape(ineligStmt.(*SelectStmt))
		if s.eligible {
			t.Fatal("expected ineligible")
		}
	})
	if ineligAllocs != 0 {
		t.Fatalf("analyzePKFastShape ineligible allocs/op = %.1f, want 0", ineligAllocs)
	}
	eligAllocs := testing.AllocsPerRun(200, func() {
		s := analyzePKFastShape(eligStmt.(*SelectStmt))
		if !s.eligible {
			t.Fatal("expected eligible")
		}
	})
	if eligAllocs > 1 {
		t.Fatalf("analyzePKFastShape eligible (<=4 cols, <=2 preds) allocs/op = %.1f, want <= 1", eligAllocs)
	}

	// 2. Parity matrix inside a Read Committed transaction.
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	beforeDirect := txDirectPKPointFastPathHits.Load()
	beforeElide := txPKFilterElidedHits.Load()

	// 2a. Single column + alias + qualified col + ORDER BY id DESC.
	var bal int64
	var lbl string
	var flg bool
	var bin []byte
	rows, err := tx.QueryContext(ctx, `SELECT p.balance AS bal_alias, p.tag, p.flag, p.raw_bin FROM w10_2_pk_parity p WHERE p.id = 1 ORDER BY p.id DESC`)
	if err != nil {
		t.Fatalf("query 1: %v", err)
	}
	colNames, _ := rows.Columns()
	if !slices.Equal(colNames, []string{"bal_alias", "p.tag", "p.flag", "p.raw_bin"}) {
		_ = rows.Close()
		t.Fatalf("columns = %v", colNames)
	}
	if !rows.Next() {
		_ = rows.Close()
		t.Fatalf("expected 1 row")
	}
	if err := rows.Scan(&bal, &lbl, &flg, &bin); err != nil {
		_ = rows.Close()
		t.Fatalf("Scan: %v", err)
	}
	_ = rows.Close()
	if bal != 100 || lbl != "alpha" || !flg || !bytes.Equal(bin, []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("row 1 mismatch: bal=%d lbl=%q flg=%v bin=%x", bal, lbl, flg, bin)
	}

	// 2b. NULL values.
	var nBal stdsql.NullInt64
	var nTag stdsql.NullString
	var nFlg bool
	if err := tx.QueryRowContext(ctx, `SELECT balance, tag, flag FROM w10_2_pk_parity WHERE id = $1`, int64(2)).Scan(&nBal, &nTag, &nFlg); err != nil {
		t.Fatalf("NULL row scan: %v", err)
	}
	if nBal.Valid || nTag.Valid || nFlg {
		t.Fatalf("NULL row mismatch: bal=%+v tag=%+v flag=%v", nBal, nTag, nFlg)
	}

	// 2c. _id projection (WHERE id = 1 and WHERE _id = $1).
	var docID string
	if err := tx.QueryRowContext(ctx, `SELECT _id, balance FROM w10_2_pk_parity WHERE id = 1`).Scan(&docID, &bal); err != nil {
		t.Fatalf("_id proj scan: %v", err)
	}
	if docID == "" || bal != 100 {
		t.Fatalf("_id proj got (%q, %d)", docID, bal)
	}
	var docID2 string
	var bal2 int64
	if err := tx.QueryRowContext(ctx, `SELECT _id AS k, balance FROM w10_2_pk_parity WHERE _id = $1`, docID).Scan(&docID2, &bal2); err != nil {
		t.Fatalf("WHERE _id = $1 scan: %v", err)
	}
	if docID2 != docID || bal2 != 100 {
		t.Fatalf("WHERE _id got (%q, %d), want (%q, 100)", docID2, bal2, docID)
	}

	// 2d. LIMIT 0, OFFSET 1, missing row.
	for _, q := range []string{
		`SELECT balance FROM w10_2_pk_parity WHERE id = 1 LIMIT 0`,
		`SELECT balance FROM w10_2_pk_parity WHERE id = 1 OFFSET 1`,
		`SELECT balance FROM w10_2_pk_parity WHERE id = 9999`,
	} {
		rs, err := tx.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if rs.Next() {
			_ = rs.Close()
			t.Fatalf("%s unexpectedly returned a row", q)
		}
		_ = rs.Close()
	}

	// 2e. stagedTemplateJSON RYOW (uncommitted INSERT + uncommitted UPDATE in same tx).
	if _, err := tx.ExecContext(ctx, `INSERT INTO w10_2_pk_parity (id, balance, tag, flag) VALUES (77, 777, 'ryow-ins', true)`); err != nil {
		t.Fatalf("RYOW INSERT: %v", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT balance, tag FROM w10_2_pk_parity WHERE id = 77`).Scan(&bal, &lbl); err != nil {
		t.Fatalf("RYOW SELECT after INSERT: %v", err)
	}
	if bal != 777 || lbl != "ryow-ins" {
		t.Fatalf("RYOW INSERT got (%d, %q), want (777, 'ryow-ins')", bal, lbl)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE w10_2_pk_parity SET balance = 888, tag = 'ryow-upd' WHERE id = 77`); err != nil {
		t.Fatalf("RYOW UPDATE: %v", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT balance, tag FROM w10_2_pk_parity WHERE id = 77`).Scan(&bal, &lbl); err != nil {
		t.Fatalf("RYOW SELECT after UPDATE: %v", err)
	}
	if bal != 888 || lbl != "ryow-upd" {
		t.Fatalf("RYOW UPDATE got (%d, %q), want (888, 'ryow-upd')", bal, lbl)
	}

	if got := txDirectPKPointFastPathHits.Load() - beforeDirect; got < 7 {
		t.Fatalf("txDirectPKPointFastPathHits delta = %d, want >= 7", got)
	}
	if got := txPKFilterElidedHits.Load() - beforeElide; got < 7 {
		t.Fatalf("txPKFilterElidedHits delta = %d, want >= 7", got)
	}

	// 3. Fail-closed cases must NOT increment txDirectPKPointFastPathHits and must still produce exact results.
	beforeFailClosed := txDirectPKPointFastPathHits.Load()
	var genVal int64
	if err := tx.QueryRowContext(ctx, `SELECT dbl FROM w10_2_pk_gen WHERE id = 1`).Scan(&genVal); err != nil || genVal != 42 {
		t.Fatalf("generated col query = (%d, %v), want (42, nil)", genVal, err)
	}
	var plusOne int64
	if err := tx.QueryRowContext(ctx, `SELECT balance + 1 FROM w10_2_pk_parity WHERE id = 1`).Scan(&plusOne); err != nil || plusOne != 101 {
		t.Fatalf("expr query = (%d, %v), want (101, nil)", plusOne, err)
	}
	var nonPK int64
	if err := tx.QueryRowContext(ctx, `SELECT id FROM w10_2_pk_parity WHERE balance = 300`).Scan(&nonPK); err != nil || nonPK != 3 {
		t.Fatalf("non-PK query = (%d, %v), want (3, nil)", nonPK, err)
	}
	rsNull, err := tx.QueryContext(ctx, `SELECT balance FROM w10_2_pk_parity WHERE id = $1`, nil)
	if err != nil {
		t.Fatalf("id = NULL query: %v", err)
	}
	if rsNull.Next() {
		_ = rsNull.Close()
		t.Fatalf("id = NULL returned a row")
	}
	_ = rsNull.Close()
	if delta := txDirectPKPointFastPathHits.Load() - beforeFailClosed; delta != 0 {
		t.Fatalf("fail-closed queries hit direct PK fast path %d times, want 0", delta)
	}
	_ = tx.Rollback()

	// 4. FOR UPDATE Read Committed refresh, SKIP LOCKED, NOWAIT, and deleted-during-wait.
	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx1 BeginTx: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()
	if _, err := tx1.ExecContext(ctx, `UPDATE w10_2_pk_parity SET balance = 555 WHERE id = 1`); err != nil {
		t.Fatalf("tx1 UPDATE id=1: %v", err)
	}

	// 4a. SKIP LOCKED sees 0 rows.
	txSkip, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("txSkip BeginTx: %v", err)
	}
	rsSkip, err := txSkip.QueryContext(ctx, `SELECT balance FROM w10_2_pk_parity WHERE id = 1 FOR UPDATE SKIP LOCKED`)
	if err != nil {
		_ = txSkip.Rollback()
		t.Fatalf("SKIP LOCKED query: %v", err)
	}
	if rsSkip.Next() {
		_ = rsSkip.Close()
		_ = txSkip.Rollback()
		t.Fatalf("SKIP LOCKED unexpectedly returned locked row")
	}
	_ = rsSkip.Close()
	_ = txSkip.Rollback()

	// 4b. NOWAIT returns lock-unavailable error.
	txNoWait, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("txNoWait BeginTx: %v", err)
	}
	if _, err := txNoWait.QueryContext(ctx, `SELECT balance FROM w10_2_pk_parity WHERE id = 1 FOR UPDATE NOWAIT`); err == nil {
		_ = txNoWait.Rollback()
		t.Fatalf("NOWAIT unexpectedly succeeded on locked row")
	}
	_ = txNoWait.Rollback()

	// 4c. Concurrent FOR UPDATE waiter refreshes to committed balance=555!
	type waitRes struct {
		bal int64
		err error
	}
	resCh := make(chan waitRes, 1)
	go func() {
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			resCh <- waitRes{err: err}
			return
		}
		defer func() { _ = tx2.Rollback() }()
		var b int64
		if err := tx2.QueryRowContext(ctx, `SELECT balance FROM w10_2_pk_parity WHERE id = 1 FOR UPDATE`).Scan(&b); err != nil {
			resCh <- waitRes{err: err}
			return
		}
		resCh <- waitRes{bal: b}
	}()
	time.Sleep(30 * time.Millisecond)
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 Commit: %v", err)
	}
	wr := <-resCh
	if wr.err != nil || wr.bal != 555 {
		t.Fatalf("RC FOR UPDATE refresh = (%d, %v), want (555, nil)", wr.bal, wr.err)
	}

	// 4d. Deleted-during-wait returns 0 rows cleanly.
	txDel, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("txDel BeginTx: %v", err)
	}
	if _, err := txDel.ExecContext(ctx, `DELETE FROM w10_2_pk_parity WHERE id = 3`); err != nil {
		_ = txDel.Rollback()
		t.Fatalf("txDel DELETE: %v", err)
	}
	delWaitCh := make(chan error, 1)
	go func() {
		txW, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			delWaitCh <- err
			return
		}
		defer func() { _ = txW.Rollback() }()
		rs, err := txW.QueryContext(ctx, `SELECT balance FROM w10_2_pk_parity WHERE id = 3 FOR UPDATE`)
		if err != nil {
			delWaitCh <- err
			return
		}
		hasRow := rs.Next()
		_ = rs.Close()
		if hasRow {
			delWaitCh <- fmt.Errorf("deleted-during-wait unexpectedly returned a row")
			return
		}
		delWaitCh <- nil
	}()
	time.Sleep(30 * time.Millisecond)
	if err := txDel.Commit(); err != nil {
		t.Fatalf("txDel Commit: %v", err)
	}
	if err := <-delWaitCh; err != nil {
		t.Fatalf("deleted-during-wait: %v", err)
	}
	_ = mgr
}

// ============================================================================
// Task 4: sqlConn stagedTemplateJSON reuse & savepoint/partition deep copy
// ============================================================================

func TestW10_2_StagedTemplateJSONConnReuseAndSavepointDeepCopy(t *testing.T) {
	ctx := context.Background()
	db, mgr, cleanup := w10_2_openDB(t)
	defer cleanup()

	// 1. Unit-test sqlConn reuse: 0 allocs/op after warm-up, no cross-tx bleed,
	// and bounded cap drop after bulk (>64 entries) insert.
	connector := NewConnector(mgr)
	rawConn, err := connector.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	sc := rawConn.(*sqlConn)
	defer func() { _ = sc.Close() }()

	id1 := []byte("0000000000000001")
	raw1 := []byte(`{"id":1,"v":"tx1"}`)
	id2 := []byte("0000000000000002")
	raw2 := []byte(`{"id":2,"v":"tx2"}`)

	// Warm once.
	sc.setStagedTemplateJSON("acct", id1, raw1)
	if got, ok := lookupStagedTemplateJSON(sc.stagedTemplateJSON, "acct", id1); !ok || string(got) != string(raw1) {
		t.Fatalf("warm lookup = (%q, %v)", got, ok)
	}
	sc.resetStagedTemplateJSON()
	if sc.stagedTemplateJSON != nil {
		t.Fatalf("expected stagedTemplateJSON == nil after reset")
	}
	if sc.stagedTemplateJSONReuse == nil {
		t.Fatalf("expected stagedTemplateJSONReuse retained after small tx")
	}

	// Steady-state single-row cycle must be 0 allocs/op.
	reuseAllocs := testing.AllocsPerRun(200, func() {
		sc.setStagedTemplateJSON("acct", id1, raw1)
		sc.resetStagedTemplateJSON()
	})
	if reuseAllocs != 0 {
		t.Fatalf("conn stagedTemplateJSON steady-state reuse allocs/op = %.1f, want 0", reuseAllocs)
	}

	// No cross-tx bleed: Tx 2 must not see Tx 1's key.
	sc.setStagedTemplateJSON("acct", id1, raw1)
	sc.resetStagedTemplateJSON()
	sc.setStagedTemplateJSON("acct", id2, raw2)
	if _, ok := lookupStagedTemplateJSON(sc.stagedTemplateJSON, "acct", id1); ok {
		t.Fatalf("cross-tx bleed: tx2 saw tx1 key")
	}
	if got, ok := lookupStagedTemplateJSON(sc.stagedTemplateJSON, "acct", id2); !ok || string(got) != string(raw2) {
		t.Fatalf("tx2 lookup = (%q, %v)", got, ok)
	}

	// Deep-copy isolation in cloneStagedTemplateJSON: resetting & overwriting conn's
	// slab MUST NOT mutate either map keys or []byte values in the cloned snapshot!
	snap := cloneStagedTemplateJSON(sc.stagedTemplateJSON)
	sc.resetStagedTemplateJSON()
	// Overwrite slab with completely different bytes in next tx.
	sc.setStagedTemplateJSON("acct", []byte("ZZZZZZZZZZZZZZZZ"), []byte(`{"id":999,"v":"OVERWRITTEN_SLAB_BYTES"}`))
	sc.resetStagedTemplateJSON()

	if got, ok := lookupStagedTemplateJSON(snap, "acct", id2); !ok || string(got) != string(raw2) {
		t.Fatalf("cloneStagedTemplateJSON aliased conn slab: got (%q, %v), want (%q, true)", got, ok, raw2)
	}

	// Bounded cap drop after >64 entries in one table.
	for i := 0; i < 80; i++ {
		k := []byte(fmt.Sprintf("k%04d", i))
		v := []byte(fmt.Sprintf(`{"id":%d}`, i))
		sc.setStagedTemplateJSON("bulk_tbl", k, v)
	}
	sc.resetStagedTemplateJSON()
	if sc.stagedTemplateJSONReuse != nil {
		if _, kept := sc.stagedTemplateJSONReuse["bulk_tbl"]; kept {
			t.Fatalf("oversized inner map (>64 entries) was retained instead of dropped")
		}
	}

	// 2. End-to-end SQL SAVEPOINT rollback + subsequent insert + RYOW verification.
	if _, err := db.ExecContext(ctx, `CREATE TABLE w10_2_sp (id BIGINT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE sp: %v", err)
	}
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx sp: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO w10_2_sp (id, val) VALUES (1, 'before-sp')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("INSERT before sp: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `SAVEPOINT sp1`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("SAVEPOINT sp1: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO w10_2_sp (id, val) VALUES (2, 'inside-sp')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("INSERT inside sp: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ROLLBACK TO SAVEPOINT: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO w10_2_sp (id, val) VALUES (3, 'after-rollback-overwrite-slab')`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("INSERT after rollback: %v", err)
	}
	var v1, v3 string
	if err := tx.QueryRowContext(ctx, `SELECT val FROM w10_2_sp WHERE id = 1`).Scan(&v1); err != nil || v1 != "before-sp" {
		_ = tx.Rollback()
		t.Fatalf("id=1 after sp rollback = (%q, %v), want ('before-sp', nil)", v1, err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT val FROM w10_2_sp WHERE id = 3`).Scan(&v3); err != nil || v3 != "after-rollback-overwrite-slab" {
		_ = tx.Rollback()
		t.Fatalf("id=3 after sp rollback = (%q, %v)", v3, err)
	}
	rs2, err := tx.QueryContext(ctx, `SELECT val FROM w10_2_sp WHERE id = 2`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("SELECT id=2: %v", err)
	}
	if rs2.Next() {
		_ = rs2.Close()
		_ = tx.Rollback()
		t.Fatalf("rolled back row id=2 still visible")
	}
	_ = rs2.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit sp tx: %v", err)
	}

	// 3. Partitioned table rollback isolation (withPartitionTxSavepoint).
	if _, err := db.ExecContext(ctx, `CREATE TABLE w10_2_part (id BIGINT PRIMARY KEY, val TEXT) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE partitioned parent: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE w10_2_part_p1 PARTITION OF w10_2_part FOR VALUES FROM (1) TO (100)`); err != nil {
		t.Fatalf("CREATE partition p1: %v", err)
	}
	txP, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx part: %v", err)
	}
	if _, err := txP.ExecContext(ctx, `INSERT INTO w10_2_part (id, val) VALUES (10, 'keep-me')`); err != nil {
		_ = txP.Rollback()
		t.Fatalf("INSERT valid part row: %v", err)
	}
	// Out-of-range insert triggers partition savepoint rollback; row 10 must remain intact.
	if _, err := txP.ExecContext(ctx, `INSERT INTO w10_2_part (id, val) VALUES (20, 'discard'), (500, 'oob')`); err == nil {
		_ = txP.Rollback()
		t.Fatalf("expected out-of-range partition insert to fail")
	}
	var pv string
	if err := txP.QueryRowContext(ctx, `SELECT val FROM w10_2_part WHERE id = 10`).Scan(&pv); err != nil || pv != "keep-me" {
		_ = txP.Rollback()
		t.Fatalf("partition row 10 after rollback = (%q, %v), want ('keep-me', nil)", pv, err)
	}
	if err := txP.Commit(); err != nil {
		t.Fatalf("Commit part tx: %v", err)
	}
}

func TestW10_2_DirectPKPointSelectIDPoolNoAliasingOnInsertSelect(t *testing.T) {
	ctx := context.Background()
	db, mgr, cleanup := w10_2_openDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w10_2_idpool_src (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL)`); err != nil {
		t.Fatalf("CREATE src: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE w10_2_idpool_dst (id BIGSERIAL PRIMARY KEY, src_id TEXT NOT NULL, balance BIGINT NOT NULL)`); err != nil {
		t.Fatalf("CREATE dst: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE w10_2_idpool_dst_only (id BIGSERIAL PRIMARY KEY, src_id TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE dst_only: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w10_2_idpool_src (id, balance) VALUES (1, 100), (2, 200)`); err != nil {
		t.Fatalf("seed src: %v", err)
	}

	var wantID1, wantID2 string
	if err := db.QueryRowContext(ctx, `SELECT _id FROM w10_2_idpool_src WHERE id = 1`).Scan(&wantID1); err != nil {
		t.Fatalf("read wantID1: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT _id FROM w10_2_idpool_src WHERE id = 2`).Scan(&wantID2); err != nil {
		t.Fatalf("read wantID2: %v", err)
	}
	if wantID1 == "" || wantID2 == "" || wantID1 == wantID2 {
		t.Fatalf("unexpected source _ids: id1=%q id2=%q", wantID1, wantID2)
	}

	// 1. White-box pool aliasing check: Values[i].Bytes for _id must NOT alias
	// pooled txPointSelectResult.idBuf across release + reuse by another PK lookup.
	col, err := mgr.OpenCollection("w10_2_idpool_src")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	mvccTx, err := mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = mvccTx.Abort() }()

	for _, sqlStr := range []string{
		`SELECT _id, balance FROM w10_2_idpool_src WHERE id = $1`,
		`SELECT _id FROM w10_2_idpool_src WHERE id = $1`,
	} {
		parsed, err := Parse(sqlStr)
		if err != nil {
			t.Fatalf("Parse(%s): %v", sqlStr, err)
		}
		sel := parsed.(*SelectStmt)
		_, res1, rel1, err := executeSelectInTxWithPool(ctx, col, mgr, mvccTx, nil, sel, []ParamValue{{Val: query.Int64Value(1)}}, query.QueryOptions{}, true)
		if err != nil || len(res1.Rows) != 1 {
			t.Fatalf("%s id=1: err=%v rows=%d", sqlStr, err, len(res1.Rows))
		}
		idVal1 := res1.Rows[0].Values[0]
		if string(idVal1.Bytes) != wantID1 {
			t.Fatalf("%s id=1 got %q, want %q", sqlStr, string(idVal1.Bytes), wantID1)
		}
		if len(idVal1.Bytes) > 0 && len(res1.Rows[0].ID) > 0 && &idVal1.Bytes[0] == &res1.Rows[0].ID[0] {
			t.Fatalf("%s: Values[0].Bytes aliased pooled Row.ID buffer", sqlStr)
		}
		if rel1 != nil {
			rel1()
		}
		// Immediately execute pooled lookup for id=2 so txPointSelectResultPool
		// reuses the same pooled struct and overwrites pr.idBuf.
		_, res2, rel2, err := executeSelectInTxWithPool(ctx, col, mgr, mvccTx, nil, sel, []ParamValue{{Val: query.Int64Value(2)}}, query.QueryOptions{}, true)
		if err != nil || len(res2.Rows) != 1 {
			t.Fatalf("%s id=2: err=%v rows=%d", sqlStr, err, len(res2.Rows))
		}
		if rel2 != nil {
			rel2()
		}
		if string(idVal1.Bytes) != wantID1 {
			t.Fatalf("%s: id=1 Value bytes corrupted after pool reuse: got %q, want %q", sqlStr, string(idVal1.Bytes), wantID1)
		}
	}

	// 2. Belt-and-suspenders check on materializeNativeQueryColValue cloning slice-backed values.
	backing := []byte("original-id-bytes")
	clonedV, err := materializeNativeQueryColValue(&queryRows{docColIdx: -1}, 0, query.Value{Kind: query.KindString, Bytes: backing})
	if err != nil {
		t.Fatalf("materializeNativeQueryColValue: %v", err)
	}
	copy(backing, "OVERWRITTEN-BYTES")
	if string(clonedV.Bytes) != "original-id-bytes" {
		t.Fatalf("materializeNativeQueryColValue aliased input bytes: got %q", string(clonedV.Bytes))
	}

	// 3. End-to-end SQL tx: INSERT INTO dst SELECT _id, ... FROM src WHERE id = $1
	// followed by pooled point SELECTs for id = 2 in the same transaction.
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO w10_2_idpool_dst (src_id, balance) SELECT _id, balance FROM w10_2_idpool_src WHERE id = $1`, int64(1)); err != nil {
		_ = tx.Rollback()
		t.Fatalf("INSERT SELECT _id, balance: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO w10_2_idpool_dst_only (src_id) SELECT _id FROM w10_2_idpool_src WHERE id = $1`, int64(1)); err != nil {
		_ = tx.Rollback()
		t.Fatalf("INSERT SELECT _id: %v", err)
	}
	// Hammer pooled point SELECTs for id=2 to overwrite recycled txPointSelectResult.idBuf.
	for i := 0; i < 8; i++ {
		var b int64
		if err := tx.QueryRowContext(ctx, `SELECT balance FROM w10_2_idpool_src WHERE id = 2`).Scan(&b); err != nil || b != 200 {
			_ = tx.Rollback()
			t.Fatalf("pooled SELECT id=2: (%d, %v)", b, err)
		}
	}
	var gotSrcID string
	var gotBal int64
	if err := tx.QueryRowContext(ctx, `SELECT src_id, balance FROM w10_2_idpool_dst WHERE id = 1`).Scan(&gotSrcID, &gotBal); err != nil {
		_ = tx.Rollback()
		t.Fatalf("RYOW dst scan: %v", err)
	}
	if gotSrcID != wantID1 || gotBal != 100 {
		_ = tx.Rollback()
		t.Fatalf("RYOW dst got (%q, %d), want (%q, 100)", gotSrcID, gotBal, wantID1)
	}
	var gotOnlyID string
	if err := tx.QueryRowContext(ctx, `SELECT src_id FROM w10_2_idpool_dst_only WHERE id = 1`).Scan(&gotOnlyID); err != nil {
		_ = tx.Rollback()
		t.Fatalf("RYOW dst_only scan: %v", err)
	}
	if gotOnlyID != wantID1 {
		_ = tx.Rollback()
		t.Fatalf("RYOW dst_only got %q, want %q", gotOnlyID, wantID1)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT src_id, balance FROM w10_2_idpool_dst WHERE id = 1`).Scan(&gotSrcID, &gotBal); err != nil || gotSrcID != wantID1 || gotBal != 100 {
		t.Fatalf("post-commit dst = (%q, %d, %v), want (%q, 100, nil)", gotSrcID, gotBal, err, wantID1)
	}
}

func TestW10_2_StagedTemplateJSONOversizedGrowThenShrinkDropsMap(t *testing.T) {
	ctx := context.Background()
	db, mgr, cleanup := w10_2_openDB(t)
	defer cleanup()

	connector := NewConnector(mgr)
	rawConn, err := connector.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	sc := rawConn.(*sqlConn)
	defer func() { _ = sc.Close() }()

	// Case A: Insert 200 rows via sqlConn, delete 195 before reset (final len=5 <= 64).
	// Peak oversized growth must still cause resetStagedTemplateJSON to drop the map!
	for i := 0; i < 200; i++ {
		sc.setStagedTemplateJSON("shrink_tbl", []byte(fmt.Sprintf("k%04d", i)), []byte(fmt.Sprintf(`{"id":%d}`, i)))
	}
	if !sc.stagedTemplateJSONOversized {
		t.Fatalf("expected stagedTemplateJSONOversized=true after 200 staged entries")
	}
	for i := 5; i < 200; i++ {
		deleteStagedTemplateJSON(sc.stagedTemplateJSON, "shrink_tbl", []byte(fmt.Sprintf("k%04d", i)))
	}
	if gotLen := len(sc.stagedTemplateJSON["shrink_tbl"]); gotLen != 5 {
		t.Fatalf("len after 195 deletes = %d, want 5", gotLen)
	}
	sc.resetStagedTemplateJSON()
	if sc.stagedTemplateJSONReuse != nil {
		t.Fatalf("expected stagedTemplateJSONReuse == nil after peak oversized tx shrunk to 5 entries")
	}
	if sc.stagedTemplateJSONOversized {
		t.Fatalf("expected stagedTemplateJSONOversized reset to false")
	}

	// Subsequent small tx cleanly re-establishes reuse.
	sc.setStagedTemplateJSON("shrink_tbl", []byte("k0001"), []byte(`{"id":1}`))
	sc.resetStagedTemplateJSON()
	if sc.stagedTemplateJSONReuse == nil {
		t.Fatalf("expected stagedTemplateJSONReuse restored after small tx")
	}

	// Case B: External mutator (e.g. setStagedTemplateJSONBatch / stagedSlab.set) grows
	// an inner map to 200 entries, then deleteStagedTemplateJSON shrinks it below 64 ->
	// deleteStagedTemplateJSON must replace the oversized map backing with a compact copy.
	var extMap map[string]map[string][]byte
	extIDs := make([][]byte, 200)
	extRaws := make([][]byte, 200)
	for i := 0; i < 200; i++ {
		extIDs[i] = []byte(fmt.Sprintf("e%04d", i))
		extRaws[i] = []byte(fmt.Sprintf(`{"id":%d}`, i))
	}
	setStagedTemplateJSONBatch(&extMap, "ext_tbl", extIDs, extRaws)
	origPtr := reflect.ValueOf(extMap["ext_tbl"]).Pointer()
	for i := 5; i < 200; i++ {
		deleteStagedTemplateJSON(extMap, "ext_tbl", extIDs[i])
	}
	if gotLen := len(extMap["ext_tbl"]); gotLen != 5 {
		t.Fatalf("extMap len = %d, want 5", gotLen)
	}
	afterPtr := reflect.ValueOf(extMap["ext_tbl"]).Pointer()
	if afterPtr == origPtr {
		t.Fatalf("deleteStagedTemplateJSON retained oversized map backing after shrinking 200 -> 5")
	}
	for i := 0; i < 5; i++ {
		if raw, ok := lookupStagedTemplateJSON(extMap, "ext_tbl", extIDs[i]); !ok || string(raw) != string(extRaws[i]) {
			t.Fatalf("surviving entry %d corrupted: got (%q, %v)", i, raw, ok)
		}
	}

	// Case C: End-to-end SQL tx inserting 200 rows then deleting 195 before commit.
	if _, err := db.ExecContext(ctx, `CREATE TABLE w10_2_grow_shrink (id BIGINT PRIMARY KEY, val TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE grow_shrink: %v", err)
	}
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	for i := 1; i <= 200; i++ {
		if _, err := tx.ExecContext(ctx, `INSERT INTO w10_2_grow_shrink (id, val) VALUES ($1, $2)`, int64(i), fmt.Sprintf("v%d", i)); err != nil {
			_ = tx.Rollback()
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM w10_2_grow_shrink WHERE id > 5`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("DELETE > 5: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	var cnt int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM w10_2_grow_shrink`).Scan(&cnt); err != nil || cnt != 5 {
		t.Fatalf("post-commit count = (%d, %v), want (5, nil)", cnt, err)
	}
}

func TestW10_2_DirectPKPointLookupAmbiguousOrderByAliasErrors(t *testing.T) {
	ctx := context.Background()
	db, _, cleanup := w10_2_openDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w10_2_ambig_ob (id BIGINT PRIMARY KEY, a BIGINT NOT NULL, b BIGINT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w10_2_ambig_ob (id, a, b) VALUES (1, 10, 20)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	var docID string
	if err := db.QueryRowContext(ctx, `SELECT _id FROM w10_2_ambig_ob WHERE id = 1`).Scan(&docID); err != nil {
		t.Fatalf("SELECT _id: %v", err)
	}

	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	beforeDirect := txDirectPKPointFastPathHits.Load()
	if _, err := tx.QueryContext(ctx, `SELECT a AS id, b AS id FROM w10_2_ambig_ob WHERE id = 1 ORDER BY id`); err == nil {
		t.Fatalf("expected ambiguous ORDER BY alias error for PK point lookup")
	}
	if _, err := tx.QueryContext(ctx, `SELECT a AS _id, b AS _id FROM w10_2_ambig_ob WHERE _id = $1 ORDER BY _id`, docID); err == nil {
		t.Fatalf("expected ambiguous ORDER BY alias error for _id point lookup")
	}
	if delta := txDirectPKPointFastPathHits.Load() - beforeDirect; delta != 0 {
		t.Fatalf("ambiguous ORDER BY queries hit direct PK fast path %d times, want 0", delta)
	}
}

func TestW10_2_PKFastShapeOutColsImmutableAcrossCallerMutations(t *testing.T) {
	ctx := context.Background()
	db, mgr, cleanup := w10_2_openDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w10_2_outcols (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w10_2_outcols (id, balance) VALUES (1, 42)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	const q = `SELECT balance FROM w10_2_outcols WHERE id = $1`
	parsed, err := Parse(q)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	sel := parsed.(*SelectStmt)
	connector := NewConnector(mgr)

	// 1. Mutating cols inside validateCols AND mutating returned cols from StreamSelectParams
	// must NOT corrupt cached pkSelectFastShape.colNames or outCols.
	var gotVal int64
	cols1, ok, err := connector.StreamSelectParams(
		ctx,
		sel,
		[]ParamValue{{Val: query.Int64Value(1)}},
		func(cols []string, _ *collections.RowSchema) bool {
			if len(cols) != 1 || cols[0] != "balance" {
				t.Errorf("validateCols got %v, want [balance]", cols)
				return false
			}
			cols[0] = "MUTATED_IN_VALIDATE"
			return true
		},
		func(row []query.Value) error {
			gotVal = row[0].I64
			return nil
		},
	)
	if err != nil || !ok || gotVal != 42 || len(cols1) != 1 || cols1[0] != "balance" {
		t.Fatalf("StreamSelectParams #1 = (cols=%v ok=%v val=%d err=%v)", cols1, ok, gotVal, err)
	}
	cols1[0] = "MUTATED_BY_CALLER"

	// Second execution must still observe pristine ["balance"] and extract value 42.
	gotVal = 0
	cols2, ok, err := connector.StreamSelectParams(
		ctx,
		sel,
		[]ParamValue{{Val: query.Int64Value(1)}},
		nil,
		func(row []query.Value) error {
			gotVal = row[0].I64
			return nil
		},
	)
	if err != nil || !ok || gotVal != 42 || len(cols2) != 1 || cols2[0] != "balance" {
		t.Fatalf("StreamSelectParams #2 after mutation = (cols=%v ok=%v val=%d err=%v)", cols2, ok, gotVal, err)
	}

	// 2. Transactional direct PK point-lookup: mutating rows.Columns() must NOT corrupt
	// cached sel.pkFast.outCols / colNames for subsequent queries.
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	rs1, err := tx.QueryContext(ctx, q, int64(1))
	if err != nil {
		t.Fatalf("tx Query #1: %v", err)
	}
	txCols1, err := rs1.Columns()
	if err != nil || len(txCols1) != 1 || txCols1[0] != "balance" {
		_ = rs1.Close()
		t.Fatalf("txCols1 = (%v, %v), want [balance]", txCols1, err)
	}
	txCols1[0] = "MUTATED_TX_COL"
	_ = rs1.Close()

	rs2, err := tx.QueryContext(ctx, q, int64(1))
	if err != nil {
		t.Fatalf("tx Query #2: %v", err)
	}
	txCols2, err := rs2.Columns()
	if err != nil || len(txCols2) != 1 || txCols2[0] != "balance" {
		_ = rs2.Close()
		t.Fatalf("txCols2 after mutation = (%v, %v), want [balance]", txCols2, err)
	}
	if !rs2.Next() {
		_ = rs2.Close()
		t.Fatalf("tx Query #2 returned no rows")
	}
	var bal int64
	if err := rs2.Scan(&bal); err != nil || bal != 42 {
		_ = rs2.Close()
		t.Fatalf("tx Query #2 scan = (%d, %v), want (42, nil)", bal, err)
	}
	_ = rs2.Close()
}

func TestW10_2_TypesCacheEvictionStopsCleanupAndIdentityGuards(t *testing.T) {
	_, mgr, cleanup := w10_2_openDB(t)
	defer cleanup()

	key, dbPtr, cmPtr, ok := makeTypesCacheKey(mgr)
	if !ok {
		t.Fatalf("makeTypesCacheKey returned ok=false")
	}
	entry1 := getOrCreateTypesManagerCacheEntry(key, dbPtr, cmPtr)
	typesCacheMu.Lock()
	if !entry1.hasCleanup {
		typesCacheMu.Unlock()
		t.Fatalf("expected entry1.hasCleanup=true after registration")
	}
	// Simulate cap eviction of live entry1 and verify its cleanup is stopped cleanly.
	stopTypesCacheEntryCleanupLocked(entry1)
	if entry1.hasCleanup {
		typesCacheMu.Unlock()
		t.Fatalf("expected entry1.hasCleanup=false after stop")
	}
	delete(typesCacheMap, key)
	publishTypesCacheSnapLocked()
	typesCacheMu.Unlock()

	// Re-register a fresh entry2 under the same live key.
	entry2 := getOrCreateTypesManagerCacheEntry(key, dbPtr, cmPtr)
	if entry2 == entry1 {
		t.Fatalf("expected fresh cache entry after eviction")
	}
	// Firing an older cleanup callback for (key, entry1) must NOT delete entry2!
	cleanupTypesCacheEntry(typesCacheCleanupArg{key: key, entry: entry1})

	typesCacheMu.Lock()
	cur := typesCacheMap[key]
	typesCacheMu.Unlock()
	if cur != entry2 {
		t.Fatalf("stale cleanup callback deleted replacement entry2: got %p, want %p", cur, entry2)
	}
}

// ============================================================================
// A/B Microbenchmarks
// ============================================================================

func BenchmarkW10_2_NextSerialValueParallel64(b *testing.B) {
	ctx := context.Background()
	db, mgr, cleanup := w10_2_openDB(b)
	defer cleanup()

	const tbl = "w10_2_bench_serial"
	if _, err := db.ExecContext(ctx, `CREATE TABLE `+tbl+` (id BIGSERIAL PRIMARY KEY, payload TEXT)`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	col, err := mgr.OpenCollection(tbl)
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	if _, err := nextSerialValue(ctx, mgr, col, tbl, "id"); err != nil {
		b.Fatalf("warm nextSerialValue: %v", err)
	}

	procs := runtime.GOMAXPROCS(0)
	if procs < 1 {
		procs = 1
	}
	par := 64 / procs
	if par < 1 {
		par = 1
	}
	b.SetParallelism(par)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := nextSerialValue(ctx, mgr, col, tbl, "id"); err != nil {
				b.Errorf("nextSerialValue: %v", err)
				return
			}
		}
	})
}

func BenchmarkW10_2_LoadTableEnumColumnsCtx(b *testing.B) {
	ctx := context.Background()
	b.Run("NoTypesCollection", func(b *testing.B) {
		db, mgr, cleanup := w10_2_openDB(b)
		defer cleanup()
		if _, err := db.ExecContext(ctx, `CREATE TABLE w10_2_plain (id BIGINT PRIMARY KEY, val BIGINT)`); err != nil {
			b.Fatalf("CREATE TABLE: %v", err)
		}
		if cols, err := loadTableEnumColumnsCtx(ctx, mgr, "w10_2_plain"); err != nil || len(cols) != 0 {
			b.Fatalf("warm loadTableEnumColumnsCtx: cols=%v err=%v", cols, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			cols, err := loadTableEnumColumnsCtx(ctx, mgr, "w10_2_plain")
			if err != nil || len(cols) != 0 {
				b.Fatalf("loadTableEnumColumnsCtx: cols=%v err=%v", cols, err)
			}
		}
	})

	b.Run("NoTypesCollection_WithSessionLookup", func(b *testing.B) {
		db, mgr, cleanup := w10_2_openDB(b)
		defer cleanup()
		if _, err := db.ExecContext(ctx, `CREATE TABLE w10_2_plain_sess (id BIGINT PRIMARY KEY, val BIGINT)`); err != nil {
			b.Fatalf("CREATE TABLE: %v", err)
		}
		sessCtx := WithSessionParamLookup(ctx, func(string) (string, bool) { return "", false })
		if cols, err := loadTableEnumColumnsCtx(sessCtx, mgr, "w10_2_plain_sess"); err != nil || len(cols) != 0 {
			b.Fatalf("warm loadTableEnumColumnsCtx: cols=%v err=%v", cols, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			cols, err := loadTableEnumColumnsCtx(sessCtx, mgr, "w10_2_plain_sess")
			if err != nil || len(cols) != 0 {
				b.Fatalf("loadTableEnumColumnsCtx: cols=%v err=%v", cols, err)
			}
		}
	})

	b.Run("WithEnumTable", func(b *testing.B) {
		db, mgr, cleanup := w10_2_openDB(b)
		defer cleanup()
		if _, err := db.ExecContext(ctx, `CREATE TYPE w10_2_status AS ENUM ('open', 'closed')`); err != nil {
			b.Fatalf("CREATE TYPE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE TABLE w10_2_enum_tbl (id BIGINT PRIMARY KEY, status w10_2_status)`); err != nil {
			b.Fatalf("CREATE TABLE: %v", err)
		}
		if cols, err := loadTableEnumColumnsCtx(ctx, mgr, "w10_2_enum_tbl"); err != nil || len(cols) != 1 {
			b.Fatalf("warm loadTableEnumColumnsCtx: cols=%v err=%v", cols, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			cols, err := loadTableEnumColumnsCtx(ctx, mgr, "w10_2_enum_tbl")
			if err != nil || len(cols) != 1 {
				b.Fatalf("loadTableEnumColumnsCtx: cols=%v err=%v", cols, err)
			}
		}
	})
}

func BenchmarkW10_2_SinglePKPointSelectForUpdateInTx(b *testing.B) {
	ctx := context.Background()
	db, mgr, cleanup := w10_2_openDB(b)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE w10_2_accounts (
			id BIGINT PRIMARY KEY,
			balance BIGINT NOT NULL,
			tag TEXT NOT NULL
		)
	`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w10_2_accounts (id, balance, tag) VALUES (42, 1000, 'acct-42')`); err != nil {
		b.Fatalf("INSERT: %v", err)
	}

	col, err := mgr.OpenCollection("w10_2_accounts")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}

	parsedLit, err := Parse(`SELECT balance FROM w10_2_accounts WHERE id = 42 FOR UPDATE`)
	if err != nil {
		b.Fatalf("Parse lit: %v", err)
	}
	selLit := parsedLit.(*SelectStmt)

	parsedParam, err := Parse(`SELECT balance, tag FROM w10_2_accounts WHERE id = $1 FOR UPDATE`)
	if err != nil {
		b.Fatalf("Parse param: %v", err)
	}
	selParam := parsedParam.(*SelectStmt)
	params42 := []ParamValue{{Val: query.Int64Value(42)}}

	parsedInelig, err := Parse(`SELECT COUNT(*) FROM w10_2_accounts WHERE tag = 'acct-42'`)
	if err != nil {
		b.Fatalf("Parse inelig: %v", err)
	}
	selInelig := parsedInelig.(*SelectStmt)

	b.Run("DirectExec_LitForUpdate", func(b *testing.B) {
		tx, err := mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, res, rel, err := executeSelectInTxWithPool(ctx, col, mgr, tx, nil, selLit, nil, query.QueryOptions{}, true)
			if err != nil || len(res.Rows) != 1 {
				b.Fatalf("executeSelectInTxWithPool: err=%v rows=%d", err, len(res.Rows))
			}
			if rel != nil {
				rel()
			}
		}
	})

	b.Run("DirectExec_ParamForUpdate_2Cols", func(b *testing.B) {
		tx, err := mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			b.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, res, rel, err := executeSelectInTxWithPool(ctx, col, mgr, tx, nil, selParam, params42, query.QueryOptions{}, true)
			if err != nil || len(res.Rows) != 1 {
				b.Fatalf("executeSelectInTxWithPool: err=%v rows=%d", err, len(res.Rows))
			}
			if rel != nil {
				rel()
			}
		}
	})

	b.Run("AnalyzePKFastShape_Ineligible", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			s := analyzePKFastShape(selInelig)
			if s.eligible {
				b.Fatalf("expected ineligible")
			}
		}
	})

	b.Run("AnalyzePKFastShape_Eligible", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			s := analyzePKFastShape(selParam)
			if !s.eligible {
				b.Fatalf("expected eligible")
			}
		}
	})
}

func BenchmarkW10_2_SingleRowInsertStagedTemplateJSON(b *testing.B) {
	ctx := context.Background()
	db, mgr, cleanup := w10_2_openDB(b)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE w10_2_transfers (
			id BIGINT PRIMARY KEY,
			source_id BIGINT NOT NULL,
			dest_id BIGINT NOT NULL,
			amount BIGINT NOT NULL
		)
	`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}

	conn := NewConnector(mgr)
	rawConn, err := conn.Connect(ctx)
	if err != nil {
		b.Fatalf("Connect: %v", err)
	}
	sc := rawConn.(*sqlConn)
	defer func() { _ = sc.Close() }()

	stmtParsed, err := Parse(`INSERT INTO w10_2_transfers (id, source_id, dest_id, amount) VALUES ($1, $2, $3, $4)`)
	if err != nil {
		b.Fatalf("Parse: %v", err)
	}
	insStmt := stmtParsed.(*InsertStmt)

	b.Run("SingleRowTxInsertAndReset", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx, err := mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
			if err != nil {
				b.Fatalf("BeginTransaction: %v", err)
			}
			sc.activeTx = tx
			params := []ParamValue{
				{Val: query.Int64Value(int64(i + 1))},
				{Val: query.Int64Value(1)},
				{Val: query.Int64Value(2)},
				{Val: query.Int64Value(50)},
			}
			n, err := execInsertInTx(ctx, sc, mgr, tx, &sc.stagedTemplateJSON, insStmt, params, -1)
			if err != nil || n != 1 {
				_ = tx.Abort()
				sc.clearActiveTx(tx)
				b.Fatalf("execInsertInTx: n=%d err=%v", n, err)
			}
			sc.clearActiveTx(tx)
			if err := tx.Abort(); err != nil {
				b.Fatalf("tx.Abort: %v", err)
			}
		}
	})

	b.Run("ConnStagedMapCycle_SingleRow", func(b *testing.B) {
		id := []byte(fmt.Sprintf("%016x", uint64(1)^(uint64(1)<<63)))
		raw := []byte(`{"id":1,"source_id":1,"dest_id":2,"amount":50}`)
		sc.setStagedTemplateJSON("w10_2_transfers", id, raw)
		sc.resetStagedTemplateJSON()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			sc.setStagedTemplateJSON("w10_2_transfers", id, raw)
			sc.resetStagedTemplateJSON()
		}
	})
}
