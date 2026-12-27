package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func w21_4_openTestDB(t testing.TB) (*Connector, *stdsql.DB) {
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

func w21_4_buildUpdateFromValuesSQL(table string, startID, count, delta int) string {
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

func TestW21_4_MemTablePoolReleaseSemantics(t *testing.T) {
	// 1. releaseOwnedSlab must NOT early-return when pooledSlab == nil;
	//    it must still clear and return pooledRows while leaving pooledIDChunks untouched.
	rows, rowsHandle := getPooledMemTableRows(32)
	if rowsHandle == nil || cap(rows) != 32 {
		t.Fatalf("getPooledMemTableRows(32) cap=%d handle=%v, want 32/non-nil", cap(rows), rowsHandle)
	}
	chunk, chunkHandle := getPooledIDChunk(idChunkPoolClass4K)
	if chunkHandle == nil || cap(chunk) != idChunkPoolClass4K {
		t.Fatalf("getPooledIDChunk(4K) cap=%d handle=%v, want 4096/non-nil", cap(chunk), chunkHandle)
	}
	chunk = append(chunk, "key-001"...)
	keySlice := chunk[:len(chunk):len(chunk)]

	tbl := newMemTable([]string{"_id", "val"})
	tbl.rows = append(rows, []query.Value{query.StringBytesValue(keySlice), query.Int64Value(7)})
	tbl.pooledRows = rowsHandle
	tbl.pooledIDChunks = []*[]byte{chunkHandle}

	// cloneWithAlias must not duplicate ownership of pooledRows or pooledIDChunks.
	cloned := tbl.cloneWithAlias("a", "t")
	if cloned.pooledRows != nil || len(cloned.pooledIDChunks) != 0 {
		t.Fatalf("cloneWithAlias duplicated pool ownership: pooledRows=%v pooledIDChunks=%d", cloned.pooledRows, len(cloned.pooledIDChunks))
	}
	cloned.releaseOwnedSlab()
	cloned.releaseOwnedIDChunks()
	if tbl.pooledRows == nil || len(tbl.pooledIDChunks) != 1 || len(tbl.rows) != 1 {
		t.Fatalf("clone release mutated original memTable")
	}

	// releaseOwnedSlab releases pooledRows even when pooledSlab == nil,
	// clears (*rowsHandle)[:cap(*rowsHandle)], and does NOT release pooledIDChunks.
	tbl.releaseOwnedSlab()
	if tbl.pooledRows != nil || tbl.rows != nil {
		t.Fatalf("releaseOwnedSlab did not clear pooledRows/rows: pooledRows=%v rows=%v", tbl.pooledRows, tbl.rows)
	}
	for i, r := range (*rowsHandle)[:cap(*rowsHandle)] {
		if r != nil {
			t.Fatalf("pooledRows backing slot %d not cleared: %+v", i, r)
		}
	}
	if len(tbl.pooledIDChunks) != 1 {
		t.Fatalf("releaseOwnedSlab MUST NOT release pooledIDChunks, got len=%d", len(tbl.pooledIDChunks))
	}
	if string(keySlice) != "key-001" {
		t.Fatalf("keySlice corrupted after releaseOwnedSlab: got %q, want %q", string(keySlice), "key-001")
	}

	// Separate explicit releaseOwnedIDChunks releases chunks and is idempotent.
	tbl.releaseOwnedIDChunks()
	if len(tbl.pooledIDChunks) != 0 {
		t.Fatalf("releaseOwnedIDChunks did not clear pooledIDChunks")
	}
	tbl.releaseOwnedSlab()
	tbl.releaseOwnedIDChunks()

	// 2. detachPooledSlabToExact must touch ONLY pooledSlab and leave pooledRows/pooledIDChunks intact.
	slab, slabHandle := getPooledValuesSlab(16)
	rows2, rowsHandle2 := getPooledMemTableRows(16)
	chunk2, chunkHandle2 := getPooledIDChunk(idChunkPoolClass4K)
	_ = chunk2
	tbl2 := newMemTable([]string{"_id", "val"})
	r0 := slab[0:2:2]
	r0[0] = query.StringValue("id1")
	r0[1] = query.Int64Value(99)
	tbl2.rows = append(rows2, r0)
	tbl2.pooledSlab = slabHandle
	tbl2.pooledRows = rowsHandle2
	tbl2.pooledIDChunks = []*[]byte{chunkHandle2}

	tbl2.detachPooledSlabToExact()
	if tbl2.pooledSlab != nil {
		t.Fatalf("detachPooledSlabToExact did not clear pooledSlab")
	}
	if tbl2.pooledRows != rowsHandle2 || len(tbl2.pooledIDChunks) != 1 {
		t.Fatalf("detachPooledSlabToExact touched pooledRows or pooledIDChunks")
	}
	if len(tbl2.rows) != 1 || tbl2.rows[0][1].I64 != 99 {
		t.Fatalf("detachPooledSlabToExact corrupted row data: %+v", tbl2.rows)
	}
	tbl2.releaseOwnedSlab()
	tbl2.releaseOwnedIDChunks()

	// 3. Oversized requests bypass pools cleanly.
	bigRows, bigRowsH := getPooledMemTableRows(maxPooledMemTableRowsCap + 1)
	if bigRowsH != nil || cap(bigRows) != maxPooledMemTableRowsCap+1 {
		t.Fatalf("oversized getPooledMemTableRows should be unpooled")
	}
	bigIDs, bigIDsH := getPooledMatchedIDs(maxPooledMatchedIDsCap + 1)
	if bigIDsH != nil || cap(bigIDs) != maxPooledMatchedIDsCap+1 {
		t.Fatalf("oversized getPooledMatchedIDs should be unpooled")
	}
	bigChunk, bigChunkH := getPooledIDChunk(idChunkPoolClass64K + 1)
	if bigChunkH != nil || cap(bigChunk) != idChunkPoolClass64K+1 {
		t.Fatalf("oversized getPooledIDChunk should be unpooled")
	}
}

func TestW21_4_OmitDocPoolingVsReturningUnpooled(t *testing.T) {
	ctx := context.Background()
	conn, db := w21_4_openTestDB(t)

	if _, err := db.ExecContext(ctx, `CREATE TABLE w21_pool (id INT PRIMARY KEY, val INT, tag TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	const nRows = 64
	var ins strings.Builder
	ins.WriteString(`INSERT INTO w21_pool (id, val, tag) VALUES `)
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			ins.WriteString(", ")
		}
		fmt.Fprintf(&ins, "(%d, %d, 'tag-%03d')", i, i*10, i)
	}
	if _, err := db.ExecContext(ctx, ins.String()); err != nil {
		t.Fatalf("seed rows: %v", err)
	}

	col, err := conn.mgr.OpenCollection("w21_pool")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	pkCol, ok := rowSchemaPKCol(col.Meta().Options.RowSchema)
	if !ok {
		t.Fatalf("missing PK column")
	}
	ids := make([][]byte, nRows)
	for i := 0; i < nRows; i++ {
		enc, err := collections.EncodeRowPrimaryKeyID(pkCol, collections.RowInt64(int64(i+1)))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID: %v", err)
		}
		ids[i] = enc
	}

	// 1. Direct loadCollectionRowsByIDsWithOptions: omitDoc=true vs omitDoc=false.
	tblPooled, err := loadCollectionRowsByIDsWithOptions(withMultiDMLOmitDoc(ctx), col, nil, nil, "w21_pool", "t", ids, newMemBudget(query.QueryOptions{}), false)
	if err != nil {
		t.Fatalf("loadCollectionRowsByIDsWithOptions(omitDoc=true): %v", err)
	}
	if tblPooled.pooledRows == nil {
		t.Fatalf("expected pooledRows != nil when multiDMLOmitDocFromCtx is true")
	}
	if len(tblPooled.pooledIDChunks) == 0 {
		t.Fatalf("expected pooledIDChunks > 0 for %d rows when multiDMLOmitDocFromCtx is true", nRows)
	}
	tblPooled.releaseOwnedSlab()
	if tblPooled.pooledRows != nil || len(tblPooled.pooledIDChunks) == 0 {
		t.Fatalf("releaseOwnedSlab must clear pooledRows and keep pooledIDChunks")
	}
	tblPooled.releaseOwnedIDChunks()

	tblUnpooled, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "w21_pool", "t", ids, newMemBudget(query.QueryOptions{}), true)
	if err != nil {
		t.Fatalf("loadCollectionRowsByIDsWithOptions(omitDoc=false): %v", err)
	}
	if tblUnpooled.pooledRows != nil || len(tblUnpooled.pooledIDChunks) != 0 {
		t.Fatalf("expected unpooled rows/idChunks when multiDMLOmitDocFromCtx is false: pooledRows=%v chunks=%d", tblUnpooled.pooledRows, len(tblUnpooled.pooledIDChunks))
	}
	tblUnpooled.releaseOwnedSlab()

	// 2. evalMultiDMLJoin with omitDoc=true: pooled joinedRows, matchedIDs, idChunks.
	parsed, err := Parse(w21_4_buildUpdateFromValuesSQL("w21_pool", 1, nRows, 5))
	if err != nil {
		t.Fatalf("parse update: %v", err)
	}
	uStmt := parsed.(*UpdateStmt)

	resPooled, err := evalMultiDMLJoin(withMultiDMLOmitDoc(ctx), conn.mgr, uStmt.Table, uStmt.Alias, uStmt.From, uStmt.FromJoins, uStmt.Where, nil, query.QueryOptions{}, newMemBudget(query.QueryOptions{}), nil)
	if err != nil {
		t.Fatalf("evalMultiDMLJoin(omitDoc=true): %v", err)
	}
	if !resPooled.usedPKFastPath {
		t.Fatalf("expected usedPKFastPath=true")
	}
	if resPooled.joinedTbl.pooledRows == nil {
		t.Fatalf("expected joinedTbl.pooledRows != nil on omitDoc=true")
	}
	if resPooled.pooledMatchedIDs == nil {
		t.Fatalf("expected res.pooledMatchedIDs != nil on omitDoc=true")
	}
	if len(resPooled.pooledIDChunks) == 0 {
		t.Fatalf("expected res.pooledIDChunks > 0 on omitDoc=true")
	}

	// Snapshot matchedIDs before releaseJoinedSlab() and verify releaseJoinedSlab()
	// does NOT invalidate matchedIDs or pooledIDChunks.
	wantIDs := make([][]byte, len(resPooled.matchedIDs))
	for i, id := range resPooled.matchedIDs {
		wantIDs[i] = append([]byte(nil), id...)
	}
	matchedHandle := resPooled.pooledMatchedIDs

	resPooled.releaseJoinedSlab()
	if resPooled.joinedTbl.pooledRows != nil || resPooled.joinedTbl.rows != nil {
		t.Fatalf("releaseJoinedSlab did not clear joinedTbl.pooledRows/rows")
	}
	if len(resPooled.matchedIDs) != nRows || len(resPooled.pooledIDChunks) == 0 {
		t.Fatalf("releaseJoinedSlab must preserve matchedIDs and pooledIDChunks")
	}
	for i := range wantIDs {
		if !bytes.Equal(resPooled.matchedIDs[i], wantIDs[i]) {
			t.Fatalf("matchedIDs[%d] corrupted after releaseJoinedSlab: got %x want %x", i, resPooled.matchedIDs[i], wantIDs[i])
		}
	}

	resPooled.releaseMatchedIDs()
	if resPooled.pooledMatchedIDs != nil || resPooled.matchedIDs != nil {
		t.Fatalf("releaseMatchedIDs did not clear pooledMatchedIDs/matchedIDs")
	}
	for i, b := range (*matchedHandle)[:cap(*matchedHandle)] {
		if b != nil {
			t.Fatalf("pooledMatchedIDs slot %d not cleared: %x", i, b)
		}
	}
	if len(resPooled.pooledIDChunks) == 0 {
		t.Fatalf("releaseMatchedIDs must not clear pooledIDChunks")
	}
	resPooled.releaseIDChunks()
	if len(resPooled.pooledIDChunks) != 0 {
		t.Fatalf("releaseIDChunks did not clear pooledIDChunks")
	}
	// Idempotent second calls.
	resPooled.releaseMatchedIDs()
	resPooled.releaseIDChunks()

	// 3. evalMultiDMLJoin with omitDoc=false (RETURNING path): must stay unpooled.
	retParsed, err := Parse(w21_4_buildUpdateFromValuesSQL("w21_pool", 1, 16, 1) + " RETURNING t.id, t.val, t.tag")
	if err != nil {
		t.Fatalf("parse update returning: %v", err)
	}
	retStmt := retParsed.(*UpdateStmt)
	resRet, err := evalMultiDMLJoin(ctx, conn.mgr, retStmt.Table, retStmt.Alias, retStmt.From, retStmt.FromJoins, retStmt.Where, nil, query.QueryOptions{}, newMemBudget(query.QueryOptions{}), nil)
	if err != nil {
		t.Fatalf("evalMultiDMLJoin(RETURNING): %v", err)
	}
	if resRet.joinedTbl.pooledSlab != nil || resRet.joinedTbl.pooledRows != nil || resRet.pooledMatchedIDs != nil || len(resRet.pooledIDChunks) != 0 {
		t.Fatalf("RETURNING path must not carry pooled buffers: slab=%v rows=%v ids=%v chunks=%d",
			resRet.joinedTbl.pooledSlab, resRet.joinedTbl.pooledRows, resRet.pooledMatchedIDs, len(resRet.pooledIDChunks))
	}

	// Execute end-to-end UPDATE ... FROM ... RETURNING and verify returned rows.
	qRows, err := db.QueryContext(ctx, w21_4_buildUpdateFromValuesSQL("w21_pool", 1, 8, 1)+" RETURNING t.id, t.val, t.tag")
	if err != nil {
		t.Fatalf("exec UPDATE RETURNING: %v", err)
	}
	defer func() { _ = qRows.Close() }()
	gotRet := 0
	for qRows.Next() {
		var id, val int
		var tag string
		if err := qRows.Scan(&id, &val, &tag); err != nil {
			t.Fatalf("scan returning row: %v", err)
		}
		if val != id*10+1 || tag != fmt.Sprintf("tag-%03d", id) {
			t.Fatalf("returning row id=%d: got val=%d tag=%q, want val=%d tag=%q", id, val, tag, id*10+1, fmt.Sprintf("tag-%03d", id))
		}
		gotRet++
	}
	if err := qRows.Err(); err != nil {
		t.Fatalf("returning rows err: %v", err)
	}
	if gotRet != 8 {
		t.Fatalf("returning row count = %d, want 8", gotRet)
	}
}

func TestW21_4_LifetimeNonAliasingAndConcurrentRace(t *testing.T) {
	ctx := context.Background()
	conn, db := w21_4_openTestDB(t)

	const (
		workers       = 4
		rowsPerWorker = 48
		totalRows     = workers * rowsPerWorker
		rounds        = 6
	)
	if _, err := db.ExecContext(ctx, `CREATE TABLE w21_race (id INT PRIMARY KEY, val INT, tag TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	var ins strings.Builder
	ins.WriteString(`INSERT INTO w21_race (id, val, tag) VALUES `)
	for i := 1; i <= totalRows; i++ {
		if i > 1 {
			ins.WriteString(", ")
		}
		fmt.Fprintf(&ins, "(%d, 0, 'orig-%04d')", i, i)
	}
	if _, err := db.ExecContext(ctx, ins.String()); err != nil {
		t.Fatalf("seed rows: %v", err)
	}

	// 1. Verify evalMultiUpdateOpsCore releases joinedTbl while keeping matchedIDs
	//    and compiledUpdateOp.Val.Bytes (referencing target row strings in idChunk)
	//    intact until releaseMatchedIDs() + releaseIDChunks() are called.
	tagSQL := "UPDATE w21_race AS t SET val = t.val + v.d, tag = t.tag FROM (VALUES (1, 1), (2, 1), (3, 1), (4, 1)) AS v(id, d) WHERE t.id = v.id"
	parsed, err := Parse(tagSQL)
	if err != nil {
		t.Fatalf("parse tagSQL: %v", err)
	}
	uStmt := parsed.(*UpdateStmt)
	col, err := conn.mgr.OpenCollection("w21_race")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	joinRes, err := evalMultiDMLJoin(withMultiDMLOmitDoc(ctx), conn.mgr, uStmt.Table, uStmt.Alias, uStmt.From, uStmt.FromJoins, uStmt.Where, nil, query.QueryOptions{}, newMemBudget(query.QueryOptions{}), nil)
	if err != nil {
		t.Fatalf("evalMultiDMLJoin: %v", err)
	}
	allOps, opsLease, err := evalMultiUpdateOpsCore(joinRes, uStmt.Assignments, nil, col.Meta().Options.RowSchema, true)
	if err != nil {
		joinRes.releaseMatchedIDs()
		joinRes.releaseIDChunks()
		t.Fatalf("evalMultiUpdateOpsCore: %v", err)
	}
	if len(joinRes.matchedIDs) != 4 {
		t.Fatalf("evalMultiUpdateOpsCore must not clear matchedIDs, got len=%d", len(joinRes.matchedIDs))
	}
	if len(joinRes.pooledIDChunks) == 0 {
		t.Fatalf("evalMultiUpdateOpsCore must not clear pooledIDChunks")
	}
	for i, ops := range allOps {
		wantTag := fmt.Sprintf("orig-%04d", i+1)
		if gotTag := ops[1].Val.AsString(); gotTag != wantTag {
			t.Fatalf("row %d compiledUpdateOp tag = %q, want %q", i, gotTag, wantTag)
		}
	}
	opsLease.release()
	joinRes.releaseMatchedIDs()
	joinRes.releaseIDChunks()

	// 2. Concurrent UPDATE ... FROM (VALUES ...) across disjoint key ranges under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			startID := w*rowsPerWorker + 1
			sqlStr := w21_4_buildUpdateFromValuesSQL("w21_race", startID, rowsPerWorker, 1)
			for r := 0; r < rounds; r++ {
				res, err := db.ExecContext(ctx, sqlStr)
				if err != nil {
					errCh <- fmt.Errorf("worker %d round %d update: %w", w, r, err)
					return
				}
				aff, err := res.RowsAffected()
				if err != nil || aff != rowsPerWorker {
					errCh <- fmt.Errorf("worker %d round %d affected=%d err=%v want %d", w, r, aff, err, rowsPerWorker)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Verify exact final values and untouched tag strings.
	rows, err := db.QueryContext(ctx, `SELECT id, val, tag FROM w21_race ORDER BY id`)
	if err != nil {
		t.Fatalf("verify query: %v", err)
	}
	defer func() { _ = rows.Close() }()
	seen := 0
	for rows.Next() {
		var id, val int
		var tag string
		if err := rows.Scan(&id, &val, &tag); err != nil {
			t.Fatalf("scan: %v", err)
		}
		if val != rounds || tag != fmt.Sprintf("orig-%04d", id) {
			t.Fatalf("row id=%d: got val=%d tag=%q, want val=%d tag=%q", id, val, tag, rounds, fmt.Sprintf("orig-%04d", id))
		}
		seen++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	if seen != totalRows {
		t.Fatalf("seen=%d, want %d", seen, totalRows)
	}

	// 3. Concurrent DELETE ... USING (VALUES ...) across disjoint key ranges under -race.
	delErrCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			startID := w*rowsPerWorker + 1
			var sb strings.Builder
			sb.WriteString("DELETE FROM w21_race AS t USING (VALUES ")
			for i := 0; i < rowsPerWorker; i++ {
				if i > 0 {
					sb.WriteString(", ")
				}
				fmt.Fprintf(&sb, "(%d)", startID+i)
			}
			sb.WriteString(") AS v(id) WHERE t.id = v.id")
			res, err := db.ExecContext(ctx, sb.String())
			if err != nil {
				delErrCh <- fmt.Errorf("worker %d delete: %w", w, err)
				return
			}
			aff, err := res.RowsAffected()
			if err != nil || aff != rowsPerWorker {
				delErrCh <- fmt.Errorf("worker %d delete affected=%d err=%v want %d", w, aff, err, rowsPerWorker)
				return
			}
		}()
	}
	wg.Wait()
	close(delErrCh)
	for err := range delErrCh {
		t.Fatal(err)
	}

	var rem int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM w21_race`).Scan(&rem); err != nil {
		t.Fatalf("count remaining: %v", err)
	}
	if rem != 0 {
		t.Fatalf("remaining rows after DELETE USING = %d, want 0", rem)
	}
}

func TestW21_4_ErrorPathsReleaseCleanly(t *testing.T) {
	ctx := context.Background()
	conn, db := w21_4_openTestDB(t)

	if _, err := db.ExecContext(ctx, `CREATE TABLE w21_err (id INT PRIMARY KEY, val INT, tag TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	const nRows = 64
	var ins strings.Builder
	ins.WriteString(`INSERT INTO w21_err (id, val, tag) VALUES `)
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			ins.WriteString(", ")
		}
		fmt.Fprintf(&ins, "(%d, %d, 'payload-%04d')", i, i, i)
	}
	if _, err := db.ExecContext(ctx, ins.String()); err != nil {
		t.Fatalf("seed rows: %v", err)
	}

	col, err := conn.mgr.OpenCollection("w21_err")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	pkCol, ok := rowSchemaPKCol(col.Meta().Options.RowSchema)
	if !ok {
		t.Fatalf("missing PK column")
	}
	ids := make([][]byte, nRows)
	for i := 0; i < nRows; i++ {
		enc, err := collections.EncodeRowPrimaryKeyID(pkCol, collections.RowInt64(int64(i+1)))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID: %v", err)
		}
		ids[i] = enc
	}

	// 1. Canceled context on loadCollectionRowsByIDsWithOptions and evalMultiDMLJoin.
	cancelCtx, cancel := context.WithCancel(withMultiDMLOmitDoc(ctx))
	cancel()
	if _, err := loadCollectionRowsByIDsWithOptions(cancelCtx, col, nil, nil, "w21_err", "t", ids, newMemBudget(query.QueryOptions{}), false); !errors.Is(err, context.Canceled) {
		t.Fatalf("loadCollectionRowsByIDsWithOptions canceled: got %v, want context.Canceled", err)
	}
	parsed, err := Parse(w21_4_buildUpdateFromValuesSQL("w21_err", 1, nRows, 1))
	if err != nil {
		t.Fatalf("parse update: %v", err)
	}
	uStmt := parsed.(*UpdateStmt)
	if _, err := evalMultiDMLJoin(cancelCtx, conn.mgr, uStmt.Table, uStmt.Alias, uStmt.From, uStmt.FromJoins, uStmt.Where, nil, query.QueryOptions{}, newMemBudget(query.QueryOptions{}), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("evalMultiDMLJoin canceled: got %v, want context.Canceled", err)
	}

	// 2. Tight MaxMemoryBytes -> ErrMemoryLimitExceeded must release all borrowed pools cleanly.
	tightOpts := query.QueryOptions{MaxMemoryBytes: 512}
	if _, err := loadCollectionRowsByIDsWithOptions(withMultiDMLOmitDoc(ctx), col, nil, nil, "w21_err", "t", ids, newMemBudget(tightOpts), false); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("loadCollectionRowsByIDsWithOptions tight budget: got %v, want ErrMemoryLimitExceeded", err)
	}
	if _, err := evalMultiDMLJoin(withMultiDMLOmitDoc(ctx), conn.mgr, uStmt.Table, uStmt.Alias, uStmt.From, uStmt.FromJoins, uStmt.Where, nil, tightOpts, newMemBudget(tightOpts), nil); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("evalMultiDMLJoin tight budget: got %v, want ErrMemoryLimitExceeded", err)
	}

	// 3. Subsequent normal execution succeeds cleanly with intact results.
	res, err := db.ExecContext(ctx, w21_4_buildUpdateFromValuesSQL("w21_err", 1, nRows, 3))
	if err != nil {
		t.Fatalf("post-error update: %v", err)
	}
	aff, err := res.RowsAffected()
	if err != nil || aff != nRows {
		t.Fatalf("post-error affected=%d err=%v, want %d", aff, err, nRows)
	}
}

func BenchmarkW21_4_UpdateFromValues(b *testing.B) {
	for _, n := range []int{256, 1024} {
		b.Run(fmt.Sprintf("ExecUpdate/N=%d", n), func(b *testing.B) {
			ctx := context.Background()
			_, db := w21_4_openTestDB(b)
			if _, err := db.ExecContext(ctx, `CREATE TABLE w21_bench (id INT PRIMARY KEY, val INT, tag TEXT)`); err != nil {
				b.Fatalf("create table: %v", err)
			}
			var ins strings.Builder
			ins.WriteString(`INSERT INTO w21_bench (id, val, tag) VALUES `)
			for i := 1; i <= n; i++ {
				if i > 1 {
					ins.WriteString(", ")
				}
				fmt.Fprintf(&ins, "(%d, %d, 'row-%05d')", i, i, i)
			}
			if _, err := db.ExecContext(ctx, ins.String()); err != nil {
				b.Fatalf("seed rows: %v", err)
			}
			sqlStr := w21_4_buildUpdateFromValuesSQL("w21_bench", 1, n, 1)
			if _, err := db.ExecContext(ctx, sqlStr); err != nil {
				b.Fatalf("warmup update: %v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := db.ExecContext(ctx, sqlStr); err != nil {
					b.Fatalf("exec update: %v", err)
				}
			}
		})

		b.Run(fmt.Sprintf("EvalMultiDMLJoin/N=%d", n), func(b *testing.B) {
			ctx := context.Background()
			conn, db := w21_4_openTestDB(b)
			if _, err := db.ExecContext(ctx, `CREATE TABLE w21_bench_join (id INT PRIMARY KEY, val INT, tag TEXT)`); err != nil {
				b.Fatalf("create table: %v", err)
			}
			var ins strings.Builder
			ins.WriteString(`INSERT INTO w21_bench_join (id, val, tag) VALUES `)
			for i := 1; i <= n; i++ {
				if i > 1 {
					ins.WriteString(", ")
				}
				fmt.Fprintf(&ins, "(%d, %d, 'row-%05d')", i, i, i)
			}
			if _, err := db.ExecContext(ctx, ins.String()); err != nil {
				b.Fatalf("seed rows: %v", err)
			}
			parsed, err := Parse(w21_4_buildUpdateFromValuesSQL("w21_bench_join", 1, n, 1))
			if err != nil {
				b.Fatalf("parse: %v", err)
			}
			stmt := parsed.(*UpdateStmt)
			joinCtx := withMultiDMLOmitDoc(ctx)

			warm, err := evalMultiDMLJoin(joinCtx, conn.mgr, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Where, nil, query.QueryOptions{}, newMemBudget(query.QueryOptions{}), nil)
			if err != nil {
				b.Fatalf("warm evalMultiDMLJoin: %v", err)
			}
			warm.releaseJoinedSlab()
			warm.releaseMatchedIDs()
			warm.releaseIDChunks()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := evalMultiDMLJoin(joinCtx, conn.mgr, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Where, nil, query.QueryOptions{}, newMemBudget(query.QueryOptions{}), nil)
				if err != nil {
					b.Fatalf("evalMultiDMLJoin: %v", err)
				}
				res.releaseJoinedSlab()
				res.releaseMatchedIDs()
				res.releaseIDChunks()
			}
		})
	}
}
