package sql

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/collections"
)

func w22_1_openTestDB(t testing.TB) (*Connector, *stdsql.DB) {
	t.Helper()
	dc, err := (&treedbDriver{}).OpenConnector(t.TempDir())
	if err != nil {
		t.Fatalf("OpenConnector: %v", err)
	}
	conn := dc.(*Connector)
	db := stdsql.OpenDB(conn)
	t.Cleanup(func() {
		_ = db.Close()
		_ = conn.Close()
	})
	return conn, db
}

func w22_1_buildUpdateFromValuesSQL(table string, startID, count, delta int) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "UPDATE %s AS t SET val = t.val + v.d FROM (VALUES ", table)
	for i := 0; i < count; i++ {
		if i > 0 {
			sb.WriteString(", ")
		}
		fmt.Fprintf(&sb, "(%d, %d)", startID+i, delta)
	}
	sb.WriteString(") AS v(id, d) WHERE t.id = v.id")
	return sb.String()
}

func w22_1_buildDeleteUsingValuesSQL(table string, startID, count int) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "DELETE FROM %s AS t USING (VALUES ", table)
	for i := 0; i < count; i++ {
		if i > 0 {
			sb.WriteString(", ")
		}
		fmt.Fprintf(&sb, "(%d)", startID+i)
	}
	sb.WriteString(") AS v(id) WHERE t.id = v.id")
	return sb.String()
}

func TestW22_1_AttachTxJoinResultBuffersSemantics(t *testing.T) {
	conn, _ := w22_1_openTestDB(t)
	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// First join result: 1 pooledMatchedIDs + 1 pooledIDChunk (fast-path slot0).
	ids1, idsH1 := getPooledMatchedIDs(32)
	chunk1, chunkH1 := getPooledIDChunk(idChunkPoolClass4K)
	chunk1 = append(chunk1, "row-1"...)
	k1 := chunk1[:len(chunk1):len(chunk1)]
	ids1 = append(ids1, k1)
	jr1 := &multiDMLJoinResult{
		matchedIDs:       ids1,
		pooledMatchedIDs: idsH1,
		pooledIDChunks:   []*[]byte{chunkH1},
	}

	attachTxJoinResultBuffers(tx, jr1)

	// Ownership moved to tx; joinRes.matchedIDs must remain intact for stageDeltaRebases,
	// while pooledMatchedIDs/pooledIDChunks are cleared so local defers are no-ops.
	if jr1.pooledMatchedIDs != nil || len(jr1.pooledIDChunks) != 0 {
		t.Fatalf("attachTxJoinResultBuffers did not clear joinRes pool handles: pooledMatchedIDs=%v pooledIDChunks=%d", jr1.pooledMatchedIDs, len(jr1.pooledIDChunks))
	}
	if len(jr1.matchedIDs) != 1 || string(jr1.matchedIDs[0]) != "row-1" {
		t.Fatalf("attachTxJoinResultBuffers corrupted matchedIDs: %q", jr1.matchedIDs)
	}

	// Local release calls must now be no-ops and keep matchedIDs/k1 intact until releaseTxUpdateOpsLeases(tx).
	jr1.releaseMatchedIDs()
	jr1.releaseIDChunks()
	if len(jr1.matchedIDs) != 1 || string(jr1.matchedIDs[0]) != "row-1" {
		t.Fatalf("post-attach local release clobbered matchedIDs: %q", jr1.matchedIDs)
	}

	// Second join result on the same tx spills into pooledMatchedIDsMore and pooledIDChunksMore.
	ids2, idsH2 := getPooledMatchedIDs(64)
	chunk2a, chunkH2a := getPooledIDChunk(idChunkPoolClass4K)
	chunk2b, chunkH2b := getPooledIDChunk(idChunkPoolClass4K)
	chunk2a = append(chunk2a, "row-2a"...)
	chunk2b = append(chunk2b, "row-2b"...)
	ids2 = append(ids2, chunk2a[:len(chunk2a):len(chunk2a)], chunk2b[:len(chunk2b):len(chunk2b)])
	jr2 := &multiDMLJoinResult{
		matchedIDs:       ids2,
		pooledMatchedIDs: idsH2,
		pooledIDChunks:   []*[]byte{chunkH2a, chunkH2b},
	}
	attachTxJoinResultBuffers(tx, jr2)
	if jr2.pooledMatchedIDs != nil || len(jr2.pooledIDChunks) != 0 {
		t.Fatalf("second attachTxJoinResultBuffers did not clear joinRes handles")
	}

	// Verify registry holds the entry until releaseTxUpdateOpsLeases(tx).
	sh := &txUpdateOpsRegistry[txRegistryShardIdx(tx)]
	sh.mu.Lock()
	entry, ok := sh.entries[tx]
	sh.mu.Unlock()
	if !ok {
		t.Fatalf("expected tx entry in txUpdateOpsRegistry")
	}
	if entry.pooledMatchedIDs0 != idsH1 || len(entry.pooledMatchedIDsMore) != 1 || entry.pooledMatchedIDsMore[0] != idsH2 {
		t.Fatalf("unexpected pooledMatchedIDs attachment state: slot0=%v more=%d", entry.pooledMatchedIDs0 != nil, len(entry.pooledMatchedIDsMore))
	}
	if entry.pooledIDChunk0 != chunkH1 || len(entry.pooledIDChunksMore) != 2 {
		t.Fatalf("unexpected pooledIDChunks attachment state: slot0=%v more=%d", entry.pooledIDChunk0 != nil, len(entry.pooledIDChunksMore))
	}

	// Release strictly after tx ends; entry is removed and pooledMatchedIDs backing slices cleared.
	releaseTxUpdateOpsLeases(tx)
	sh.mu.Lock()
	_, stillPresent := sh.entries[tx]
	sh.mu.Unlock()
	if stillPresent {
		t.Fatalf("tx entry remained in txUpdateOpsRegistry after releaseTxUpdateOpsLeases")
	}
	for i, b := range (*idsH1)[:cap(*idsH1)] {
		if b != nil {
			t.Fatalf("idsH1[%d] not cleared on release: %v", i, b)
		}
	}
	for i, b := range (*idsH2)[:cap(*idsH2)] {
		if b != nil {
			t.Fatalf("idsH2[%d] not cleared on release: %v", i, b)
		}
	}

	// Nil tx detaches cleanly without panicking.
	ids3, idsH3 := getPooledMatchedIDs(16)
	jr3 := &multiDMLJoinResult{matchedIDs: ids3, pooledMatchedIDs: idsH3}
	attachTxJoinResultBuffers(nil, jr3)
	if jr3.pooledMatchedIDs != nil {
		t.Fatalf("attachTxJoinResultBuffers(nil, jr3) did not clear pooledMatchedIDs")
	}
}

func TestW22_1_TxUpdateFromRCDeltaRebaseAndConflictRace(t *testing.T) {
	ctx := context.Background()
	_, db := w22_1_openTestDB(t)
	db.SetMaxOpenConns(16)

	if _, err := db.ExecContext(ctx, `CREATE TABLE w22_rc_rebase (id INT PRIMARY KEY, val INT, tag TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	const nRows = 64
	var ins strings.Builder
	ins.WriteString(`INSERT INTO w22_rc_rebase (id, val, tag) VALUES `)
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			ins.WriteString(", ")
		}
		fmt.Fprintf(&ins, "(%d, 1000, 't-%03d')", i, i)
	}
	if _, err := db.ExecContext(ctx, ins.String()); err != nil {
		t.Fatalf("seed rows: %v", err)
	}

	rcOpts := &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted}
	updPlus5 := w22_1_buildUpdateFromValuesSQL("w22_rc_rebase", 1, nRows, 5)
	updPlus7 := w22_1_buildUpdateFromValuesSQL("w22_rc_rebase", 1, nRows, 7)

	// 1. Deterministic concurrent RC conflict triggering commit-time rebase:
	//    tx1 stages +5 on rows 1..64; tx2 stages and commits +7 on rows 1..64;
	//    then tx1 commits, executing commit-time rebase against tx2's committed rows.
	beforeHits := sqlReadCommittedDeltaRebaseBatchHits.Load()
	tx1, err := db.BeginTx(ctx, rcOpts)
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, updPlus5); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("tx1 update: %v", err)
	}

	tx2, err := db.BeginTx(ctx, rcOpts)
	if err != nil {
		_ = tx1.Rollback()
		t.Fatalf("begin tx2: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, updPlus7); err != nil {
		_ = tx2.Rollback()
		_ = tx1.Rollback()
		t.Fatalf("tx2 update: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("tx2 commit: %v", err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 commit (RC conflict rebase): %v", err)
	}
	if got := sqlReadCommittedDeltaRebaseBatchHits.Load() - beforeHits; got < 2 {
		t.Fatalf("expected >= 2 RC delta-rebase batch hits, got %d", got)
	}

	// Verify all rows reflect 1000 + 5 + 7 = 1012.
	for i := 1; i <= nRows; i++ {
		var val int
		if err := db.QueryRowContext(ctx, `SELECT val FROM w22_rc_rebase WHERE id = $1`, i).Scan(&val); err != nil {
			t.Fatalf("select id=%d: %v", i, err)
		}
		if val != 1012 {
			t.Fatalf("id=%d val=%d, want 1012", i, val)
		}
	}

	// 2. Rollback path must release tx-attached buffers cleanly without applying changes.
	txRb, err := db.BeginTx(ctx, rcOpts)
	if err != nil {
		t.Fatalf("begin txRb: %v", err)
	}
	if _, err := txRb.ExecContext(ctx, updPlus5); err != nil {
		_ = txRb.Rollback()
		t.Fatalf("txRb update: %v", err)
	}
	if err := txRb.Rollback(); err != nil {
		t.Fatalf("txRb rollback: %v", err)
	}

	// 3. Multi-goroutine -race stress test on concurrent RC delta-rebase commits.
	const workers = 4
	const iters = 15
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for it := 0; it < iters; it++ {
				tx, err := db.BeginTx(ctx, rcOpts)
				if err != nil {
					errCh <- fmt.Errorf("begin: %w", err)
					return
				}
				if _, err := tx.ExecContext(ctx, updPlus5); err != nil {
					_ = tx.Rollback()
					errCh <- fmt.Errorf("exec: %w", err)
					return
				}
				if err := tx.Commit(); err != nil {
					errCh <- fmt.Errorf("commit: %w", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent RC rebase worker error: %v", err)
	}

	wantFinal := 1012 + workers*iters*5
	for i := 1; i <= nRows; i++ {
		var val int
		if err := db.QueryRowContext(ctx, `SELECT val FROM w22_rc_rebase WHERE id = $1`, i).Scan(&val); err != nil {
			t.Fatalf("final select id=%d: %v", i, err)
		}
		if val != wantFinal {
			t.Fatalf("final id=%d val=%d, want %d", i, val, wantFinal)
		}
	}
	if got := txUpdateOpsRegistryLen(); got != 0 {
		t.Fatalf("txUpdateOpsRegistryLen() = %d after all txs completed, want 0", got)
	}
}

func TestW22_1_SpeculativeCheckViolationFallbackAndRollback(t *testing.T) {
	ctx := context.Background()
	_, db := w22_1_openTestDB(t)
	db.SetMaxOpenConns(8)

	if _, err := db.ExecContext(ctx, `CREATE TABLE w22_acct (id INT PRIMARY KEY, val INT CHECK (val >= 0))`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	const nRows = 32
	var ins strings.Builder
	ins.WriteString(`INSERT INTO w22_acct (id, val) VALUES `)
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			ins.WriteString(", ")
		}
		fmt.Fprintf(&ins, "(%d, 2000)", i)
	}
	if _, err := db.ExecContext(ctx, ins.String()); err != nil {
		t.Fatalf("seed rows: %v", err)
	}

	rcOpts := &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted}
	overdraftSQL := w22_1_buildUpdateFromValuesSQL("w22_acct", 1, nRows, -2500)
	validDebitSQL := w22_1_buildUpdateFromValuesSQL("w22_acct", 1, nRows, -100)

	// 1. Overdraft triggers speculative CHECK violation -> fallback to lock-and-refresh -> 23514 error.
	//    Following valid statement in same tx + commit must succeed cleanly with zero leaked locks or buffers.
	tx, err := db.BeginTx(ctx, rcOpts)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, overdraftSQL); err == nil {
		_ = tx.Rollback()
		t.Fatalf("expected CHECK violation on overdraft, got nil")
	}
	if _, err := tx.ExecContext(ctx, validDebitSQL); err != nil {
		_ = tx.Rollback()
		t.Fatalf("valid debit after failed overdraft: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit after fallback: %v", err)
	}

	// 2. Overdraft followed by explicit tx.Rollback() must clean up all tx-attached buffers.
	tx2, err := db.BeginTx(ctx, rcOpts)
	if err != nil {
		t.Fatalf("begin tx2: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, overdraftSQL); err == nil {
		_ = tx2.Rollback()
		t.Fatalf("expected CHECK violation on second overdraft, got nil")
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatalf("rollback tx2: %v", err)
	}

	for i := 1; i <= nRows; i++ {
		var val int
		if err := db.QueryRowContext(ctx, `SELECT val FROM w22_acct WHERE id = $1`, i).Scan(&val); err != nil {
			t.Fatalf("select id=%d: %v", i, err)
		}
		if val != 1900 {
			t.Fatalf("id=%d val=%d, want 1900", i, val)
		}
	}
	if got := txUpdateOpsRegistryLen(); got != 0 {
		t.Fatalf("txUpdateOpsRegistryLen() = %d after fallback+rollback, want 0", got)
	}
}

func TestW22_1_TxUpdateFromNonRebaseAndDeleteUsingRace(t *testing.T) {
	ctx := context.Background()
	_, db := w22_1_openTestDB(t)
	db.SetMaxOpenConns(16)

	if _, err := db.ExecContext(ctx, `CREATE TABLE w22_nonrebase (id INT PRIMARY KEY, val INT, tag TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	const nRows = 64
	var ins strings.Builder
	ins.WriteString(`INSERT INTO w22_nonrebase (id, val, tag) VALUES `)
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			ins.WriteString(", ")
		}
		fmt.Fprintf(&ins, "(%d, %d, 'init-%03d')", i, i*10, i)
	}
	if _, err := db.ExecContext(ctx, ins.String()); err != nil {
		t.Fatalf("seed rows: %v", err)
	}

	rcOpts := &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted}

	// 1. SELECT ... FOR UPDATE forces anyExclLocked=true -> bypasses speculative delta-rebase
	//    and exercises non-rebase execUpdateInTx path with lockTracker + joinRes release.
	tx1, err := db.BeginTx(ctx, rcOpts)
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	rows, err := tx1.QueryContext(ctx, `SELECT id FROM w22_nonrebase WHERE id <= 16 FOR UPDATE`)
	if err != nil {
		_ = tx1.Rollback()
		t.Fatalf("select for update: %v", err)
	}
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			_ = tx1.Rollback()
			t.Fatalf("scan: %v", err)
		}
	}
	_ = rows.Close()
	if _, err := tx1.ExecContext(ctx, w22_1_buildUpdateFromValuesSQL("w22_nonrebase", 1, 16, 100)); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("non-rebase update after FOR UPDATE: %v", err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("commit tx1: %v", err)
	}

	// 2. Trigger evalMultiDMLJoinWithRCLock refresh retry via testBeforeMultiDMLRCLock
	//    with a concurrent txHolder holding the row lock on id=17 so lockIDsSorted
	//    blocks, refreshes its RC snapshot upon txHolder.Commit(), and retries the join.
	txHolder, err := db.BeginTx(ctx, rcOpts)
	if err != nil {
		t.Fatalf("begin txHolder: %v", err)
	}
	if _, err := txHolder.ExecContext(ctx, `UPDATE w22_nonrebase SET val = val + 1 WHERE id = 17`); err != nil {
		_ = txHolder.Rollback()
		t.Fatalf("holder update id=17: %v", err)
	}

	initialJoinDone := make(chan struct{})
	var hookOnce sync.Once
	hookFn := func() {
		hookOnce.Do(func() { close(initialJoinDone) })
	}
	prevHook := testBeforeMultiDMLRCLock.Swap(&hookFn)
	defer testBeforeMultiDMLRCLock.Store(prevHook)

	tx2, err := db.BeginTx(ctx, rcOpts)
	if err != nil {
		_ = txHolder.Rollback()
		t.Fatalf("begin tx2: %v", err)
	}
	// Update tag (non-int-delta) so it enters the lock-and-refresh evalMultiDMLJoinWithRCLock path directly.
	var updTag strings.Builder
	updTag.WriteString("UPDATE w22_nonrebase AS t SET tag = v.tag FROM (VALUES ")
	for i := 17; i <= 32; i++ {
		if i > 17 {
			updTag.WriteString(", ")
		}
		fmt.Fprintf(&updTag, "(%d, 'updated-%03d')", i, i)
	}
	updTag.WriteString(") AS v(id, tag) WHERE t.id = v.id")

	updDone := make(chan error, 1)
	go func() {
		_, err := tx2.ExecContext(ctx, updTag.String())
		updDone <- err
	}()
	select {
	case <-initialJoinDone:
	case err := <-updDone:
		_ = txHolder.Rollback()
		_ = tx2.Rollback()
		t.Fatalf("tx2 finished before entering RC lock acquisition: %v", err)
	}
	if err := txHolder.Commit(); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("commit txHolder: %v", err)
	}
	if err := <-updDone; err != nil {
		_ = tx2.Rollback()
		t.Fatalf("update tag with RC refresh retry: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("commit tx2: %v", err)
	}
	testBeforeMultiDMLRCLock.Store(prevHook)

	var val17 int
	var tag17 string
	if err := db.QueryRowContext(ctx, `SELECT val, tag FROM w22_nonrebase WHERE id = 17`).Scan(&val17, &tag17); err != nil {
		t.Fatalf("select id=17: %v", err)
	}
	if val17 != 171 || tag17 != "updated-017" {
		t.Fatalf("id=17 got (val=%d, tag=%q), want (171, \"updated-017\")", val17, tag17)
	}

	// 3. Transactional DELETE ... USING (VALUES ...) under READ COMMITTED.
	txDel, err := db.BeginTx(ctx, rcOpts)
	if err != nil {
		t.Fatalf("begin txDel: %v", err)
	}
	res, err := txDel.ExecContext(ctx, w22_1_buildDeleteUsingValuesSQL("w22_nonrebase", 33, 32))
	if err != nil {
		_ = txDel.Rollback()
		t.Fatalf("delete using: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 32 {
		_ = txDel.Rollback()
		t.Fatalf("delete using affected=%d, want 32", n)
	}
	if err := txDel.Commit(); err != nil {
		t.Fatalf("commit txDel: %v", err)
	}

	var remaining int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM w22_nonrebase`).Scan(&remaining); err != nil {
		t.Fatalf("count remaining: %v", err)
	}
	if remaining != 32 {
		t.Fatalf("remaining=%d, want 32", remaining)
	}
}

func TestW22_1_TxReturningExcludesIDChunkRelease(t *testing.T) {
	ctx := context.Background()
	_, db := w22_1_openTestDB(t)
	db.SetMaxOpenConns(16)

	if _, err := db.ExecContext(ctx, `CREATE TABLE w22_ret (id INT PRIMARY KEY, val INT, tag TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	const nRows = 64
	var ins strings.Builder
	ins.WriteString(`INSERT INTO w22_ret (id, val, tag) VALUES `)
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			ins.WriteString(", ")
		}
		fmt.Fprintf(&ins, "(%d, %d, 'tag-%03d')", i, i, i)
	}
	if _, err := db.ExecContext(ctx, ins.String()); err != nil {
		t.Fatalf("seed rows: %v", err)
	}

	rcOpts := &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted}
	// Run transactional UPDATE ... RETURNING and DELETE ... RETURNING while a
	// background goroutine churns pooledIDChunks on non-RETURNING UPDATEs.
	stopCh := make(chan struct{})
	var bgWG sync.WaitGroup
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		churnSQL := w22_1_buildUpdateFromValuesSQL("w22_ret", 33, 32, 1)
		for {
			select {
			case <-stopCh:
				return
			default:
			}
			tx, err := db.BeginTx(ctx, rcOpts)
			if err != nil {
				return
			}
			_, _ = tx.ExecContext(ctx, churnSQL)
			_ = tx.Commit()
		}
	}()

	tx, err := db.BeginTx(ctx, rcOpts)
	if err != nil {
		close(stopCh)
		bgWG.Wait()
		t.Fatalf("begin tx: %v", err)
	}
	updRetSQL := w22_1_buildUpdateFromValuesSQL("w22_ret", 1, 32, 10) + " RETURNING t.id, t.val, t.tag"
	rows, err := tx.QueryContext(ctx, updRetSQL)
	if err != nil {
		_ = tx.Rollback()
		close(stopCh)
		bgWG.Wait()
		t.Fatalf("update returning: %v", err)
	}
	seenUpd := 0
	for rows.Next() {
		var id, val int
		var tag string
		if err := rows.Scan(&id, &val, &tag); err != nil {
			_ = rows.Close()
			_ = tx.Rollback()
			close(stopCh)
			bgWG.Wait()
			t.Fatalf("scan update returning: %v", err)
		}
		if val != id+10 || tag != fmt.Sprintf("tag-%03d", id) {
			_ = rows.Close()
			_ = tx.Rollback()
			close(stopCh)
			bgWG.Wait()
			t.Fatalf("corrupted update returning row: id=%d val=%d tag=%q", id, val, tag)
		}
		seenUpd++
	}
	_ = rows.Close()
	if seenUpd != 32 {
		_ = tx.Rollback()
		close(stopCh)
		bgWG.Wait()
		t.Fatalf("update returning count=%d, want 32", seenUpd)
	}

	delRetSQL := w22_1_buildDeleteUsingValuesSQL("w22_ret", 1, 32) + " RETURNING t.id, t.val, t.tag"
	delRows, err := tx.QueryContext(ctx, delRetSQL)
	if err != nil {
		_ = tx.Rollback()
		close(stopCh)
		bgWG.Wait()
		t.Fatalf("delete returning: %v", err)
	}
	seenDel := 0
	for delRows.Next() {
		var id, val int
		var tag string
		if err := delRows.Scan(&id, &val, &tag); err != nil {
			_ = delRows.Close()
			_ = tx.Rollback()
			close(stopCh)
			bgWG.Wait()
			t.Fatalf("scan delete returning: %v", err)
		}
		if val != id+10 || tag != fmt.Sprintf("tag-%03d", id) {
			_ = delRows.Close()
			_ = tx.Rollback()
			close(stopCh)
			bgWG.Wait()
			t.Fatalf("corrupted delete returning row: id=%d val=%d tag=%q", id, val, tag)
		}
		seenDel++
	}
	_ = delRows.Close()
	if err := tx.Commit(); err != nil {
		close(stopCh)
		bgWG.Wait()
		t.Fatalf("commit returning tx: %v", err)
	}
	close(stopCh)
	bgWG.Wait()
	if seenDel != 32 {
		t.Fatalf("delete returning count=%d, want 32", seenDel)
	}
}

func BenchmarkW22_1_TxUpdateFromValues(b *testing.B) {
	ctx := context.Background()
	rcOpts := &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted}
	for _, n := range []int{256, 1024} {
		b.Run(fmt.Sprintf("RCRebase_N=%d", n), func(b *testing.B) {
			_, db := w22_1_openTestDB(b)
			if _, err := db.ExecContext(ctx, `CREATE TABLE w22_bench (id INT PRIMARY KEY, val INT)`); err != nil {
				b.Fatalf("create table: %v", err)
			}
			var ins strings.Builder
			ins.WriteString(`INSERT INTO w22_bench (id, val) VALUES `)
			for i := 1; i <= n; i++ {
				if i > 1 {
					ins.WriteString(", ")
				}
				fmt.Fprintf(&ins, "(%d, 0)", i)
			}
			if _, err := db.ExecContext(ctx, ins.String()); err != nil {
				b.Fatalf("seed rows: %v", err)
			}
			updSQL := w22_1_buildUpdateFromValuesSQL("w22_bench", 1, n, 1)

			// Warm up pools.
			tx, err := db.BeginTx(ctx, rcOpts)
			if err != nil {
				b.Fatalf("warmup begin: %v", err)
			}
			if _, err := tx.ExecContext(ctx, updSQL); err != nil {
				_ = tx.Rollback()
				b.Fatalf("warmup exec: %v", err)
			}
			if err := tx.Commit(); err != nil {
				b.Fatalf("warmup commit: %v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := db.BeginTx(ctx, rcOpts)
				if err != nil {
					b.Fatalf("begin: %v", err)
				}
				if _, err := tx.ExecContext(ctx, updSQL); err != nil {
					_ = tx.Rollback()
					b.Fatalf("exec: %v", err)
				}
				if err := tx.Commit(); err != nil {
					b.Fatalf("commit: %v", err)
				}
			}
		})
	}
}
