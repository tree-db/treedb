package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func createDocAccountsCollectionForW32(t *testing.T, conn *Connector, name string, format collections.DocumentFormat) *collections.Collection {
	t.Helper()
	meta := collections.CollectionMeta{
		Name: name,
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: format,
			DocumentConstraints: &collections.DocumentConstraints{
				OrderedPrimaryKeyIDs: true,
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, NotNull: true},
					{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
				},
			},
		},
	}
	if _, _, err := conn.mgr.CreateCollectionWithStatus(meta); err != nil {
		t.Fatalf("CreateCollectionWithStatus(%s,%v): %v", name, format, err)
	}
	col, err := conn.mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", name, err)
	}
	return col
}

func buildValuesUpdateSQL(table string, ids []int64, deltas []int64, withGuard bool) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "UPDATE %s SET balance = balance + v.delta FROM (VALUES ", table)
	for i := range ids {
		if i > 0 {
			sb.WriteString(", ")
		}
		fmt.Fprintf(&sb, "(%d, %d)", ids[i], deltas[i])
	}
	fmt.Fprintf(&sb, ") AS v(id, delta) WHERE %s.id = v.id", table)
	if withGuard {
		sb.WriteString(" AND balance + v.delta >= 0")
	}
	return sb.String()
}

func TestUpdateFromValues_PreloadedDocs_GuardedRebaseFormats(t *testing.T) {
	formats := []struct {
		name   string
		format collections.DocumentFormat
	}{
		{name: "json", format: collections.DocumentFormatJSON},
		{name: "template-v1", format: collections.DocumentFormatTemplateV1},
	}

	for _, fc := range formats {
		t.Run(fc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			db, conn, cleanup := openDocRebaseTestDB(t)
			defer cleanup()

			col := createDocAccountsCollectionForW32(t, conn, "accounts", fc.format)
			if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 100), (2, 10), (3, 50), (4, 5), (5, 200)`); err != nil {
				t.Fatalf("INSERT: %v", err)
			}

			// Verify evalValuesJoinNoLockInTx with withMultiDMLCaptureRawDocs captures
			// raw docs aligned 1:1 with matchedIDs and matching tx.Get.
			rawTx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			stmtAny, err := Parse(buildValuesUpdateSQL("accounts", []int64{4, 1, 3, 2, 5}, []int64{-10, -25, -50, -20, 7}, true))
			if err != nil {
				_ = rawTx.Abort()
				t.Fatalf("Parse: %v", err)
			}
			uStmt := stmtAny.(*UpdateStmt)
			meta, err := rawTx.MetaView("accounts")
			if err != nil {
				_ = rawTx.Abort()
				t.Fatalf("MetaView: %v", err)
			}
			pkCol, _ := orderedPrimaryKeyColumn(meta)
			pkJoinWhere, _, okSplit := splitPureTargetPKJoinAndGuard(uStmt.Where, uStmt.Table, uStmt.Alias, pkCol.Name, collectionDeclaredColumnNames(meta), nil)
			if !okSplit {
				_ = rawTx.Abort()
				t.Fatalf("expected splitPureTargetPKJoinAndGuard=true")
			}
			joinRes, usedPKFast, _, jErr := evalValuesJoinNoLockInTx(
				withMultiDMLCaptureRawDocs(withMultiDMLOmitDoc(ctx)),
				conn.mgr, rawTx, nil, uStmt.Table, uStmt.Alias, uStmt.From, uStmt.FromJoins, pkJoinWhere, nil, query.QueryOptions{},
			)
			if jErr != nil {
				_ = rawTx.Abort()
				t.Fatalf("evalValuesJoinNoLockInTx: %v", jErr)
			}
			if !usedPKFast {
				joinRes.releaseJoinedSlab()
				joinRes.releaseMatchedIDs()
				joinRes.releaseIDChunks()
				_ = rawTx.Abort()
				t.Fatalf("expected usedPKFast=true")
			}
			if len(joinRes.matchedRawDocs) != len(joinRes.matchedIDs) || len(joinRes.matchedIDs) != 5 {
				joinRes.releaseJoinedSlab()
				joinRes.releaseMatchedIDs()
				joinRes.releaseIDChunks()
				_ = rawTx.Abort()
				t.Fatalf("matchedRawDocs len=%d matchedIDs len=%d, want 5", len(joinRes.matchedRawDocs), len(joinRes.matchedIDs))
			}
			for i, id := range joinRes.matchedIDs {
				wantDoc, gErr := rawTx.Get("accounts", id)
				if gErr != nil || wantDoc == nil {
					_ = rawTx.Abort()
					t.Fatalf("rawTx.Get(%q): docNil=%v err=%v", id, wantDoc == nil, gErr)
				}
				if !bytes.Equal(joinRes.matchedRawDocs[i], wantDoc) {
					_ = rawTx.Abort()
					t.Fatalf("matchedRawDocs[%d] mismatch for id=%q", i, id)
				}
			}
			// Releasing joinedSlab must NOT invalidate matchedRawDocs (backed by pooledIDChunks).
			joinRes.releaseJoinedSlab()
			for i, id := range joinRes.matchedIDs {
				wantDoc, _ := rawTx.Get("accounts", id)
				if !bytes.Equal(joinRes.matchedRawDocs[i], wantDoc) {
					_ = rawTx.Abort()
					t.Fatalf("matchedRawDocs[%d] mutated after releaseJoinedSlab for id=%q", i, id)
				}
			}
			joinRes.releaseMatchedIDs()
			joinRes.releaseIDChunks()
			_ = rawTx.Abort()

			// End-to-end SQL UPDATE ... FROM (VALUES ...) with partial guard filtering.
			// id=1: 100-25=75 (pass), id=2: 10-20=-10 (fail), id=3: 50-50=0 (pass),
			// id=4: 5-10=-5 (fail), id=5: 200+7=207 (pass).
			beforeBatch := sqlReadCommittedDeltaRebaseBatchHits.Load()
			tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			sqlText := buildValuesUpdateSQL("accounts", []int64{4, 1, 3, 2, 5}, []int64{-10, -25, -50, -20, 7}, true)
			res, err := tx.ExecContext(ctx, sqlText)
			if err != nil {
				_ = tx.Rollback()
				t.Fatalf("ExecContext: %v", err)
			}
			if aff, _ := res.RowsAffected(); aff != 3 {
				_ = tx.Rollback()
				t.Fatalf("RowsAffected = %d, want 3", aff)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			if got := sqlReadCommittedDeltaRebaseBatchHits.Load() - beforeBatch; got != 1 {
				t.Fatalf("%s: sqlReadCommittedDeltaRebaseBatchHits delta=%d, want 1", fc.name, got)
			}

			wantBalances := map[int64]int64{1: 75, 2: 10, 3: 0, 4: 5, 5: 207}
			rows, err := db.QueryContext(ctx, `SELECT id, balance FROM accounts ORDER BY id`)
			if err != nil {
				t.Fatalf("SELECT: %v", err)
			}
			defer rows.Close()
			gotCount := 0
			for rows.Next() {
				var id, bal int64
				if err := rows.Scan(&id, &bal); err != nil {
					t.Fatalf("Scan: %v", err)
				}
				if bal != wantBalances[id] {
					t.Fatalf("%s id=%d balance=%d, want %d", fc.name, id, bal, wantBalances[id])
				}
				gotCount++
			}
			if gotCount != len(wantBalances) {
				t.Fatalf("got %d rows, want %d", gotCount, len(wantBalances))
			}
			_ = col
		})
	}
}

func requireMultiCPUForParallelTest(t *testing.T) {
	t.Helper()
	if prev := runtime.GOMAXPROCS(0); prev < 2 {
		runtime.GOMAXPROCS(2)
		t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
	}
}

func pooledIDChunkTotalCap(chunks []*[]byte) int {
	total := 0
	for _, h := range chunks {
		if h != nil {
			total += cap(*h)
		}
	}
	return total
}

func TestUpdateFromValues_PreloadedDocs_ParallelBatch(t *testing.T) {
	requireMultiCPUForParallelTest(t)
	const numRows = 1200 // >= collections.SortedBatchParallelMinIDs (1024)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	col := createDocAccountsCollectionForW32(t, conn, "accounts", collections.DocumentFormatTemplateV1)

	var ins strings.Builder
	ins.WriteString("INSERT INTO accounts (id, balance) VALUES ")
	for i := 0; i < numRows; i++ {
		if i > 0 {
			ins.WriteString(", ")
		}
		fmt.Fprintf(&ins, "(%d, %d)", i+1, int64((i%5)*10+10))
	}
	if _, err := db.ExecContext(ctx, ins.String()); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	rawTx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = rawTx.Abort() }()

	sortedIDs := make([][]byte, numRows)
	unsortedIDs := make([][]byte, numRows)
	for i := 0; i < numRows; i++ {
		enc := encodeOrderedUint64Hex(uint64(i+1) ^ (uint64(1) << 63))
		sortedIDs[i] = enc
	}
	for i := 0; i < numRows; i++ {
		// Deterministic permutation hitting unsorted perm != nil merge path.
		srcIdx := (i*73 + 17) % numRows
		unsortedIDs[i] = sortedIDs[srcIdx]
	}

	for _, tc := range []struct {
		name string
		ids  [][]byte
	}{
		{name: "sorted_perm_nil", ids: sortedIDs},
		{name: "unsorted_perm_non_nil", ids: unsortedIDs},
	} {
		t.Run(tc.name, func(t *testing.T) {
			beforePar := sortedBatchParallelBatches.Load()
			tbl, err := loadCollectionRowsByIDsWithOptions(
				withMultiDMLCaptureRawDocs(withMultiDMLOmitDoc(ctx)),
				col, rawTx, nil, "accounts", "accounts", tc.ids, nil, false,
			)
			if err != nil {
				t.Fatalf("loadCollectionRowsByIDsWithOptions: %v", err)
			}
			defer tbl.releaseOwnedIDChunks()
			defer tbl.releaseOwnedSlab()

			if got := sortedBatchParallelBatches.Load() - beforePar; got < 1 {
				t.Fatalf("%s: expected parallel batch hit (delta >= 1), got %d", tc.name, got)
			}
			if len(tbl.rows) != numRows || len(tbl.rawDocs) != numRows {
				t.Fatalf("%s: len(rows)=%d len(rawDocs)=%d, want %d", tc.name, len(tbl.rows), len(tbl.rawDocs), numRows)
			}
			idSlot := tbl.colIndex["_id"]
			for i := 0; i < numRows; i++ {
				rowID := tbl.rows[i][idSlot].Bytes
				if !bytes.Equal(rowID, tc.ids[i]) {
					t.Fatalf("%s: row[%d] id mismatch: got %x want %x", tc.name, i, rowID, tc.ids[i])
				}
				wantDoc, gErr := rawTx.Get("accounts", rowID)
				if gErr != nil || wantDoc == nil {
					t.Fatalf("%s: rawTx.Get(%x): docNil=%v err=%v", tc.name, rowID, wantDoc == nil, gErr)
				}
				if !bytes.Equal(tbl.rawDocs[i], wantDoc) {
					t.Fatalf("%s: rawDocs[%d] mismatch for id=%x", tc.name, i, rowID)
				}
			}
		})
	}

	// End-to-end parallel UPDATE ... FROM (VALUES ...) with partial guard filtering
	// and unsorted PKs.
	ids := make([]int64, numRows)
	deltas := make([]int64, numRows)
	expected := make(map[int64]int64, numRows)
	wantAffected := int64(0)
	for i := 0; i < numRows; i++ {
		idx := (i*73 + 17) % numRows
		id := int64(idx + 1)
		baseBal := int64((idx%5)*10 + 10) // 10,20,30,40,50
		delta := int64(-25)
		if idx%2 == 0 {
			delta = 15
		}
		ids[i] = id
		deltas[i] = delta
		if baseBal+delta >= 0 {
			expected[id] = baseBal + delta
			wantAffected++
		} else {
			expected[id] = baseBal
		}
	}

	beforePar := sortedBatchParallelBatches.Load()
	beforeBatch := sqlReadCommittedDeltaRebaseBatchHits.Load()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	res, err := tx.ExecContext(ctx, buildValuesUpdateSQL("accounts", ids, deltas, true))
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("ExecContext: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != wantAffected {
		_ = tx.Rollback()
		t.Fatalf("RowsAffected=%d, want %d", aff, wantAffected)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := sortedBatchParallelBatches.Load() - beforePar; got < 1 {
		t.Fatalf("end-to-end parallel: expected sortedBatchParallelBatches delta >= 1, got %d", got)
	}
	if got := sqlReadCommittedDeltaRebaseBatchHits.Load() - beforeBatch; got != 1 {
		t.Fatalf("end-to-end parallel: sqlReadCommittedDeltaRebaseBatchHits delta=%d, want 1", got)
	}

	rows, err := db.QueryContext(ctx, `SELECT id, balance FROM accounts ORDER BY id`)
	if err != nil {
		t.Fatalf("SELECT: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, bal int64
		if err := rows.Scan(&id, &bal); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		if bal != expected[id] {
			t.Fatalf("id=%d balance=%d, want %d", id, bal, expected[id])
		}
	}
}

func TestUpdateFromValues_PreloadedDocs_StagedWriteWins(t *testing.T) {
	formats := []struct {
		name   string
		format collections.DocumentFormat
	}{
		{name: "json", format: collections.DocumentFormatJSON},
		{name: "template-v1", format: collections.DocumentFormatTemplateV1},
	}

	for _, fc := range formats {
		t.Run(fc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			db, conn, cleanup := openDocRebaseTestDB(t)
			defer cleanup()

			col := createDocAccountsCollectionForW32(t, conn, "accounts", fc.format)
			if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 100), (2, 100), (3, 100)`); err != nil {
				t.Fatalf("INSERT: %v", err)
			}

			// Verify stagedTemplateJSON rows leave rawDocs[i] == nil on template-v1.
			if fc.format == collections.DocumentFormatTemplateV1 {
				rawTx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
				if err != nil {
					t.Fatalf("BeginTransaction: %v", err)
				}
				id1 := encodeOrderedUint64Hex(uint64(1) ^ (uint64(1) << 63))
				id2 := encodeOrderedUint64Hex(uint64(2) ^ (uint64(1) << 63))
				staged := map[string]map[string][]byte{
					"accounts": {
						string(id1): []byte(`{"id":1,"balance":500}`),
					},
				}
				tbl, err := loadCollectionRowsByIDsWithOptions(
					withMultiDMLCaptureRawDocs(withMultiDMLOmitDoc(ctx)),
					col, rawTx, staged, "accounts", "accounts", [][]byte{id1, id2}, nil, false,
				)
				if err != nil {
					_ = rawTx.Abort()
					t.Fatalf("loadCollectionRowsByIDsWithOptions: %v", err)
				}
				if len(tbl.rawDocs) != 2 {
					tbl.releaseOwnedIDChunks()
					tbl.releaseOwnedSlab()
					_ = rawTx.Abort()
					t.Fatalf("len(rawDocs)=%d, want 2", len(tbl.rawDocs))
				}
				if tbl.rawDocs[0] != nil {
					tbl.releaseOwnedIDChunks()
					tbl.releaseOwnedSlab()
					_ = rawTx.Abort()
					t.Fatalf("expected stagedTemplateJSON row rawDocs[0]==nil, got %d bytes", len(tbl.rawDocs[0]))
				}
				if len(tbl.rawDocs[1]) == 0 {
					tbl.releaseOwnedIDChunks()
					tbl.releaseOwnedSlab()
					_ = rawTx.Abort()
					t.Fatalf("expected non-staged row rawDocs[1] populated")
				}
				tbl.releaseOwnedIDChunks()
				tbl.releaseOwnedSlab()
				_ = rawTx.Abort()
			}

			// End-to-end: prior staged UPDATE inside same tx MUST win over preloaded doc.
			tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			// Raise id=1 from 100 -> 150, drop id=2 from 100 -> 5 (so -20 guard now fails!).
			if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = 150 WHERE id = 1`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("staged UPDATE id=1: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = 5 WHERE id = 2`); err != nil {
				_ = tx.Rollback()
				t.Fatalf("staged UPDATE id=2: %v", err)
			}
			// id=1: 150+10=160 (pass), id=2: 5-20=-15 (fail), id=3: 100+25=125 (pass).
			res, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, 10), (2, -20), (3, 25)) AS v(id, delta) WHERE accounts.id = v.id AND balance + v.delta >= 0`)
			if err != nil {
				_ = tx.Rollback()
				t.Fatalf("UPDATE FROM VALUES: %v", err)
			}
			if aff, _ := res.RowsAffected(); aff != 2 {
				_ = tx.Rollback()
				t.Fatalf("RowsAffected=%d, want 2", aff)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("Commit: %v", err)
			}

			want := map[int64]int64{1: 160, 2: 5, 3: 125}
			rows, err := db.QueryContext(ctx, `SELECT id, balance FROM accounts ORDER BY id`)
			if err != nil {
				t.Fatalf("SELECT: %v", err)
			}
			defer rows.Close()
			for rows.Next() {
				var id, bal int64
				if err := rows.Scan(&id, &bal); err != nil {
					t.Fatalf("Scan: %v", err)
				}
				if bal != want[id] {
					t.Fatalf("%s id=%d balance=%d, want %d", fc.name, id, bal, want[id])
				}
			}
		})
	}
}

func TestUpdateFromValues_PreloadedDocs_TightMemoryBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	t.Run("serial_budget_miss_leaves_raw_nil", func(t *testing.T) {
		db, conn, cleanup := openDocRebaseTestDB(t)
		defer cleanup()

		col := createDocAccountsCollectionForW32(t, conn, "accounts", collections.DocumentFormatJSON)
		if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 100), (2, 200), (3, 300), (4, 400)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}
		rawTx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = rawTx.Abort() }()

		ids := make([][]byte, 4)
		for i := 0; i < 4; i++ {
			ids[i] = encodeOrderedUint64Hex(uint64(i+1) ^ (uint64(1) << 63))
		}

		// Measure exact budget used WITHOUT raw-doc capture.
		baseBudget := &memBudget{limit: 1 << 20}
		baseTbl, err := loadCollectionRowsByIDsWithOptions(
			withMultiDMLOmitDoc(ctx),
			col, rawTx, nil, "accounts", "accounts", ids, baseBudget, false,
		)
		if err != nil {
			t.Fatalf("baseline load: %v", err)
		}
		baseUsed := baseBudget.used
		baseChunkCap := pooledIDChunkTotalCap(baseTbl.pooledIDChunks)
		baseTbl.releaseOwnedIDChunks()
		baseTbl.releaseOwnedSlab()

		// Now set limit = baseUsed (zero headroom for optional rawDocs).
		// Must succeed without ErrMemoryLimitExceeded, leave budget.used <= limit,
		// and leave tbl.rawDocs empty with no dropped raw chunks retained.
		tightBudget := &memBudget{limit: baseUsed}
		tightTbl, err := loadCollectionRowsByIDsWithOptions(
			withMultiDMLCaptureRawDocs(withMultiDMLOmitDoc(ctx)),
			col, rawTx, nil, "accounts", "accounts", ids, tightBudget, false,
		)
		if err != nil {
			t.Fatalf("tight serial load failed (must best-effort skip rawDocs): %v", err)
		}
		defer tightTbl.releaseOwnedIDChunks()
		defer tightTbl.releaseOwnedSlab()

		if tightBudget.used > tightBudget.limit {
			t.Fatalf("tight serial budget.used=%d > limit=%d", tightBudget.used, tightBudget.limit)
		}
		if len(tightTbl.rawDocs) != 0 {
			t.Fatalf("tight serial len(rawDocs)=%d, want 0 (no wasted all-nil slice or dropped raw docs)", len(tightTbl.rawDocs))
		}
		if gotChunkCap := pooledIDChunkTotalCap(tightTbl.pooledIDChunks); gotChunkCap > baseChunkCap {
			t.Fatalf("tight serial pooledIDChunks cap=%d > baseline=%d (dropped raw chunks leaked into pooledIDChunks)", gotChunkCap, baseChunkCap)
		}

		// Also verify tight end-to-end SQL UPDATE ... FROM (VALUES ...) succeeds
		// for both guarded and unguarded queries.
		baseSQLBudget := &memBudget{limit: 1 << 20}
		jr, _, _, jErr := evalValuesJoinNoLockInTx(
			withMultiDMLOmitDoc(ctx), conn.mgr, rawTx, nil, "accounts", "",
			&TableRef{Alias: "v", ColumnAliases: []string{"id", "delta"}, Subquery: &SelectStmt{Values: [][]Expr{
				{&LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(5)}},
				{&LiteralExpr{Val: query.Int64Value(2)}, &LiteralExpr{Val: query.Int64Value(5)}},
				{&LiteralExpr{Val: query.Int64Value(3)}, &LiteralExpr{Val: query.Int64Value(5)}},
				{&LiteralExpr{Val: query.Int64Value(4)}, &LiteralExpr{Val: query.Int64Value(5)}},
			}}},
			nil,
			&BinaryExpr{Op: query.OpEq, Left: &IdentExpr{Parts: []string{"accounts", "id"}}, Right: &IdentExpr{Parts: []string{"v", "id"}}},
			nil,
			query.QueryOptions{MaxMemoryBytes: baseSQLBudget.limit},
		)
		if jErr != nil {
			t.Fatalf("baseline evalValuesJoinNoLockInTx: %v", jErr)
		}
		exactLimit := jr.ec.budget.used
		jr.releaseJoinedSlab()
		jr.releaseMatchedIDs()
		jr.releaseIDChunks()

		tightOpts := query.QueryOptions{MaxMemoryBytes: exactLimit}
		tightParsed, err := Parse(`UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, 5), (2, 5), (3, 5), (4, 5)) AS v(id, delta) WHERE accounts.id = v.id`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		uStmt := tightParsed.(*UpdateStmt)
		tightTx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		sc := &sqlConn{connector: conn, activeTx: tightTx}
		var staged map[string]map[string][]byte
		aff, err := execUpdateInTx(ctx, sc, conn.mgr, tightTx, &staged, uStmt, nil, tightOpts)
		if err != nil {
			_ = tightTx.Abort()
			t.Fatalf("tight unguarded UPDATE FROM VALUES failed: %v", err)
		}
		if aff != 4 {
			_ = tightTx.Abort()
			t.Fatalf("RowsAffected=%d, want 4", aff)
		}
		if err := tightTx.Commit(ctx); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	})

	t.Run("parallel_budget_miss_leaves_raw_nil", func(t *testing.T) {
		requireMultiCPUForParallelTest(t)
		const numRows = 1200
		db, conn, cleanup := openDocRebaseTestDB(t)
		defer cleanup()

		col := createDocAccountsCollectionForW32(t, conn, "accounts", collections.DocumentFormatJSON)
		var ins strings.Builder
		ins.WriteString("INSERT INTO accounts (id, balance) VALUES ")
		for i := 0; i < numRows; i++ {
			if i > 0 {
				ins.WriteString(", ")
			}
			fmt.Fprintf(&ins, "(%d, %d)", i+1, int64(i+10))
		}
		if _, err := db.ExecContext(ctx, ins.String()); err != nil {
			t.Fatalf("INSERT: %v", err)
		}
		rawTx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = rawTx.Abort() }()

		ids := make([][]byte, numRows)
		for i := 0; i < numRows; i++ {
			ids[i] = encodeOrderedUint64Hex(uint64(i+1) ^ (uint64(1) << 63))
		}

		// Measure exact budget used WITHOUT raw-doc capture.
		baseBudget := &memBudget{limit: 64 << 20}
		baseTbl, err := loadCollectionRowsByIDsWithOptions(
			withMultiDMLOmitDoc(ctx),
			col, rawTx, nil, "accounts", "accounts", ids, baseBudget, false,
		)
		if err != nil {
			t.Fatalf("parallel baseline load: %v", err)
		}
		baseUsed := baseBudget.used
		baseChunkCap := pooledIDChunkTotalCap(baseTbl.pooledIDChunks)
		baseTbl.releaseOwnedIDChunks()
		baseTbl.releaseOwnedSlab()

		// Allow room for all mandatory rows plus only ~100 bytes (enough for only a handful of raw docs).
		beforePar := sortedBatchParallelBatches.Load()
		tightBudget := &memBudget{limit: baseUsed + 100}
		tightTbl, err := loadCollectionRowsByIDsWithOptions(
			withMultiDMLCaptureRawDocs(withMultiDMLOmitDoc(ctx)),
			col, rawTx, nil, "accounts", "accounts", ids, tightBudget, false,
		)
		if err != nil {
			if errors.Is(err, query.ErrMemoryLimitExceeded) {
				t.Fatalf("tight parallel load returned ErrMemoryLimitExceeded: %v", err)
			}
			t.Fatalf("tight parallel load: %v", err)
		}
		defer tightTbl.releaseOwnedIDChunks()
		defer tightTbl.releaseOwnedSlab()

		if got := sortedBatchParallelBatches.Load() - beforePar; got < 1 {
			t.Fatalf("expected parallel batch hit (delta >= 1), got %d", got)
		}
		if tightBudget.used > tightBudget.limit {
			t.Fatalf("tight parallel budget.used=%d > limit=%d", tightBudget.used, tightBudget.limit)
		}
		if len(tightTbl.rows) != numRows {
			t.Fatalf("len(rows)=%d, want %d", len(tightTbl.rows), numRows)
		}
		if len(tightTbl.rawDocs) != 0 {
			t.Fatalf("tight parallel len(rawDocs)=%d, want 0 (dropped raw docs must be released)", len(tightTbl.rawDocs))
		}
		if gotChunkCap := pooledIDChunkTotalCap(tightTbl.pooledIDChunks); gotChunkCap > baseChunkCap {
			t.Fatalf("tight parallel pooledIDChunks cap=%d > baseline=%d (dropped raw chunks leaked into pooledIDChunks)", gotChunkCap, baseChunkCap)
		}
	})
}

func TestFilterGuardedCandidatesWithDocs_Alignment(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	makeJoinedFixture := func() (*multiDMLJoinResult, [][]byte, [][]compiledUpdateOp, *sqlRCGuardSpec) {
		slab, slabHandle := getPooledValuesSlab(9)
		// row 0: id=1, balance=100, delta=-10
		slab[0], slab[1], slab[2] = query.Int64Value(1), query.Int64Value(100), query.Int64Value(-10)
		// row 1: id=2, balance=5, delta=-10
		slab[3], slab[4], slab[5] = query.Int64Value(2), query.Int64Value(5), query.Int64Value(-10)
		// row 2: id=3, balance=50, delta=-20
		slab[6], slab[7], slab[8] = query.Int64Value(3), query.Int64Value(50), query.Int64Value(-20)
		rows, rowsHandle := getPooledMemTableRows(3)
		rows = rows[:3]
		rows[0], rows[1], rows[2] = slab[0:3], slab[3:6], slab[6:9]
		joinedTbl := &memTable{
			columns:    []string{"id", "balance", "delta"},
			colIndex:   map[string]int{"accounts.id": 0, "accounts.balance": 1, "v.delta": 2, "id": 0, "balance": 1, "delta": 2},
			rows:       rows,
			pooledSlab: slabHandle,
			pooledRows: rowsHandle,
		}
		rawDocs := [][]byte{[]byte(`{"id":1,"balance":100}`), []byte(`{"id":2,"balance":5}`), []byte(`{"id":3,"balance":50}`)}
		ids := [][]byte{[]byte("k1"), []byte("k2"), []byte("k3")}
		ops := [][]compiledUpdateOp{
			{{Path: "balance", Kind: updateOpInc, Val: query.Int64Value(-10)}},
			{{Path: "balance", Kind: updateOpInc, Val: query.Int64Value(-10)}},
			{{Path: "balance", Kind: updateOpInc, Val: query.Int64Value(-20)}},
		}
		guardSpec := &sqlRCGuardSpec{
			tableName:        "accounts",
			simpleIntCol:     "balance",
			simpleIntColName: "balance",
			perRowGuards: []Expr{
				&LiteralExpr{Val: query.BoolValue(true)},
				&LiteralExpr{Val: query.BoolValue(true)},
				&LiteralExpr{Val: query.BoolValue(true)},
			},
			simpleIntGuards: []sqlSimpleIntGuard{
				{op: query.OpGte, addend: -10, rhs: 0},
				{op: query.OpGte, addend: -10, rhs: 0},
				{op: query.OpGte, addend: -20, rhs: 0},
			},
		}
		return &multiDMLJoinResult{joinedTbl: joinedTbl, nTarget: 2, matchedIDs: ids, matchedRawDocs: rawDocs}, rawDocs, ops, guardSpec
	}

	// 1. Joined fast path: all-pass, partial-pass, zero-pass.
	t.Run("joined_fastpath", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			rhs     []int64
			wantIDs []string
		}{
			{name: "all_pass", rhs: []int64{0, -100, 0}, wantIDs: []string{"k1", "k2", "k3"}},
			{name: "partial_pass", rhs: []int64{0, 0, 0}, wantIDs: []string{"k1", "k3"}},
			{name: "zero_pass", rhs: []int64{1000, 1000, 1000}, wantIDs: nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				jr, rawDocs, ops, gs := makeJoinedFixture()
				defer jr.releaseJoinedSlab()
				for i := range gs.simpleIntGuards {
					gs.simpleIntGuards[i].rhs = tc.rhs[i]
				}
				before := sqlFilterGuardedJoinedFastPathHits.Load()
				keptIDs, keptRawDocs, keptOps, keptGuards, keptSG, err := filterGuardedCandidatesWithDocs(
					ctx, nil, "accounts", nil, jr.matchedIDs, rawDocs, ops, gs, jr.joinedTbl, jr.nTarget,
				)
				if err != nil {
					t.Fatalf("filterGuardedCandidatesWithDocs: %v", err)
				}
				if got := sqlFilterGuardedJoinedFastPathHits.Load() - before; got != 1 {
					t.Fatalf("expected joined fast path hit delta=1, got %d", got)
				}
				if len(keptIDs) != len(tc.wantIDs) {
					t.Fatalf("len(keptIDs)=%d, want %d", len(keptIDs), len(tc.wantIDs))
				}
				if len(tc.wantIDs) == 0 {
					if keptRawDocs != nil || keptOps != nil || keptGuards != nil || keptSG != nil {
						t.Fatalf("expected all nil slices on zero-pass")
					}
					return
				}
				if len(keptRawDocs) != len(keptIDs) || len(keptOps) != len(keptIDs) || len(keptGuards) != len(keptIDs) || len(keptSG) != len(keptIDs) {
					t.Fatalf("misaligned lengths: ids=%d raw=%d ops=%d guards=%d sg=%d", len(keptIDs), len(keptRawDocs), len(keptOps), len(keptGuards), len(keptSG))
				}
				wantIdx := map[string]int{"k1": 0, "k2": 1, "k3": 2}
				for k, id := range keptIDs {
					if string(id) != tc.wantIDs[k] {
						t.Fatalf("keptIDs[%d]=%q, want %q", k, id, tc.wantIDs[k])
					}
					orig := wantIdx[string(id)]
					if !bytes.Equal(keptRawDocs[k], rawDocs[orig]) {
						t.Fatalf("keptRawDocs[%d]=%q, want %q", k, keptRawDocs[k], rawDocs[orig])
					}
					if keptOps[k][0].Val.I64 != ops[orig][0].Val.I64 {
						t.Fatalf("keptOps[%d].I64=%d, want %d", k, keptOps[k][0].Val.I64, ops[orig][0].Val.I64)
					}
				}
			})
		}
	})

	// 2. Slow tx.GetInto fallback path: all-pass, partial-pass, zero-pass.
	t.Run("slow_fallback_path", func(t *testing.T) {
		db, conn, cleanup := openDocRebaseTestDB(t)
		defer cleanup()

		col := createDocAccountsCollectionForW32(t, conn, "accounts", collections.DocumentFormatJSON)
		if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 100), (2, 5), (3, 50)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}
		rawTx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = rawTx.Abort() }()

		meta, err := rawTx.MetaView("accounts")
		if err != nil {
			t.Fatalf("MetaView: %v", err)
		}
		ids := [][]byte{
			encodeOrderedUint64Hex(uint64(1) ^ (uint64(1) << 63)),
			encodeOrderedUint64Hex(uint64(2) ^ (uint64(1) << 63)),
			encodeOrderedUint64Hex(uint64(3) ^ (uint64(1) << 63)),
		}
		rawDocs := make([][]byte, 3)
		for i, id := range ids {
			d, gErr := rawTx.Get("accounts", id)
			if gErr != nil || d == nil {
				t.Fatalf("rawTx.Get(%d): docNil=%v err=%v", i+1, d == nil, gErr)
			}
			rawDocs[i] = d
		}
		ops := [][]compiledUpdateOp{
			{{Path: "balance", Kind: updateOpInc, Val: query.Int64Value(-10)}},
			{{Path: "balance", Kind: updateOpInc, Val: query.Int64Value(-10)}},
			{{Path: "balance", Kind: updateOpInc, Val: query.Int64Value(-20)}},
		}

		for _, tc := range []struct {
			name    string
			rhs     []int64
			wantIdx []int
		}{
			{name: "all_pass", rhs: []int64{0, -100, 0}, wantIdx: []int{0, 1, 2}},
			{name: "partial_pass", rhs: []int64{0, 0, 0}, wantIdx: []int{0, 2}},
			{name: "zero_pass", rhs: []int64{1000, 1000, 1000}, wantIdx: nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				gs := &sqlRCGuardSpec{
					ctx:              ctx,
					col:              col,
					meta:             meta,
					tableName:        "accounts",
					simpleIntCol:     "balance",
					simpleIntColName: "balance",
					perRowGuards: []Expr{
						&LiteralExpr{Val: query.BoolValue(true)},
						&LiteralExpr{Val: query.BoolValue(true)},
						&LiteralExpr{Val: query.BoolValue(true)},
					},
					simpleIntGuards: []sqlSimpleIntGuard{
						{op: query.OpGte, addend: -10, rhs: tc.rhs[0]},
						{op: query.OpGte, addend: -10, rhs: tc.rhs[1]},
						{op: query.OpGte, addend: -20, rhs: tc.rhs[2]},
					},
				}
				// joinedTbl=nil forces slow tx.GetInto fallback branch.
				before := sqlFilterGuardedJoinedFastPathHits.Load()
				keptIDs, keptRawDocs, keptOps, keptGuards, keptSG, err := filterGuardedCandidatesWithDocs(
					ctx, rawTx, "accounts", nil, ids, rawDocs, ops, gs, nil, 0,
				)
				if err != nil {
					t.Fatalf("filterGuardedCandidatesWithDocs: %v", err)
				}
				if got := sqlFilterGuardedJoinedFastPathHits.Load() - before; got != 0 {
					t.Fatalf("expected joined fast path bypassed (delta=0), got %d", got)
				}
				if len(keptIDs) != len(tc.wantIdx) {
					t.Fatalf("len(keptIDs)=%d, want %d", len(keptIDs), len(tc.wantIdx))
				}
				if len(tc.wantIdx) == 0 {
					if keptRawDocs != nil || keptOps != nil || keptGuards != nil || keptSG != nil {
						t.Fatalf("expected nil slices on zero-pass")
					}
					return
				}
				for k, orig := range tc.wantIdx {
					if !bytes.Equal(keptIDs[k], ids[orig]) {
						t.Fatalf("keptIDs[%d] mismatch", k)
					}
					if !bytes.Equal(keptRawDocs[k], rawDocs[orig]) {
						t.Fatalf("keptRawDocs[%d] mismatch", k)
					}
					if keptOps[k][0].Val.I64 != ops[orig][0].Val.I64 {
						t.Fatalf("keptOps[%d] mismatch", k)
					}
				}
			})
		}
	})

	// 3. Wrapper parity and mismatched rawDocs length fail-closed to nil.
	t.Run("wrapper_and_mismatched_rawdocs", func(t *testing.T) {
		jr, _, ops, gs := makeJoinedFixture()
		defer jr.releaseJoinedSlab()
		gs.simpleIntGuards[1].rhs = 0
		kIDs, kRaw, kOps, _, _, err := filterGuardedCandidatesWithDocs(ctx, nil, "accounts", nil, jr.matchedIDs, [][]byte{[]byte("only-one")}, ops, gs, jr.joinedTbl, jr.nTarget)
		if err != nil {
			t.Fatalf("mismatched rawDocs: %v", err)
		}
		if len(kIDs) != 2 || len(kOps) != 2 || kRaw != nil {
			t.Fatalf("expected misaligned rawDocs ignored (nil), got len(ids)=%d len(raw)=%d", len(kIDs), len(kRaw))
		}
		wIDs, wOps, _, _, wErr := filterGuardedCandidates(ctx, nil, "accounts", nil, jr.matchedIDs, ops, gs, jr.joinedTbl, jr.nTarget)
		if wErr != nil || len(wIDs) != 2 || len(wOps) != 2 {
			t.Fatalf("wrapper filterGuardedCandidates: lenIDs=%d lenOps=%d err=%v", len(wIDs), len(wOps), wErr)
		}
	})

	// 4. General (non-PK fast path) loop in evalMultiDMLJoin propagates rawDocs 1:1.
	t.Run("evalMultiDMLJoin_general_loop_rawdocs", func(t *testing.T) {
		_, conn, cleanup := openDocRebaseTestDB(t)
		defer cleanup()
		raw0 := []byte(`{"id":1,"balance":10}`)
		raw1 := []byte(`{"id":2,"balance":20}`)
		raw2 := []byte(`{"id":3,"balance":30}`)
		loader := func(_ context.Context, _ *collections.Collection, _, alias string, _ *memBudget) (*memTable, error) {
			tbl := newAliasedMemTable([]string{"_id", "balance"}, alias, "accounts")
			tbl.rows = [][]query.Value{
				{query.StringValue("id1"), query.Int64Value(10)},
				{query.StringValue("id2"), query.Int64Value(20)},
				{query.StringValue("id3"), query.Int64Value(30)},
			}
			tbl.rawDocs = [][]byte{raw0, raw1, raw2}
			return tbl, nil
		}
		fromRef := &TableRef{
			Alias:         "v",
			ColumnAliases: []string{"bal"},
			Subquery: &SelectStmt{Values: [][]Expr{
				{&LiteralExpr{Val: query.Int64Value(30)}},
				{&LiteralExpr{Val: query.Int64Value(10)}},
			}},
		}
		where := &BinaryExpr{
			Op:    query.OpEq,
			Left:  &IdentExpr{Parts: []string{"accounts", "balance"}},
			Right: &IdentExpr{Parts: []string{"v", "bal"}},
		}
		jr, err := evalMultiDMLJoin(ctx, conn.mgr, "accounts", "", fromRef, nil, where, nil, query.QueryOptions{}, newMemBudget(query.QueryOptions{}), loader)
		if err != nil {
			t.Fatalf("evalMultiDMLJoin: %v", err)
		}
		if jr.usedPKFastPath {
			t.Fatalf("expected general loop (usedPKFastPath=false)")
		}
		if len(jr.matchedIDs) != 2 || len(jr.matchedRawDocs) != 2 {
			t.Fatalf("matchedIDs=%d matchedRawDocs=%d, want 2", len(jr.matchedIDs), len(jr.matchedRawDocs))
		}
		if string(jr.matchedIDs[0]) != "id1" || !bytes.Equal(jr.matchedRawDocs[0], raw0) {
			t.Fatalf("row 0 mismatch: id=%q raw=%q", jr.matchedIDs[0], jr.matchedRawDocs[0])
		}
		if string(jr.matchedIDs[1]) != "id3" || !bytes.Equal(jr.matchedRawDocs[1], raw2) {
			t.Fatalf("row 1 mismatch: id=%q raw=%q", jr.matchedIDs[1], jr.matchedRawDocs[1])
		}
	})
}
