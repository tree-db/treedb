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

	"treedb.dev/collections"
	"treedb.dev/query"
)

func w28_seedTable(t testing.TB, db *stdsql.DB, conn *Connector, table, engineSpec string, totalRows int) (*collections.Collection, [][]byte) {
	t.Helper()
	ctx := context.Background()
	ddl := fmt.Sprintf(`CREATE TABLE %s (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, label TEXT, status BIGINT NOT NULL) %s`, table, engineSpec)
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE %s (%s): %v", table, engineSpec, err)
	}
	const chunk = 512
	for start := 1; start <= totalRows; start += chunk {
		end := start + chunk - 1
		if end > totalRows {
			end = totalRows
		}
		var sb strings.Builder
		fmt.Fprintf(&sb, "INSERT INTO %s (id, balance, label, status) VALUES ", table)
		for i := start; i <= end; i++ {
			if i > start {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d, %d, 'acct_%05d', %d)", i, i*100, i, i%3)
		}
		if _, err := db.ExecContext(ctx, sb.String()); err != nil {
			t.Fatalf("INSERT %s [%d..%d]: %v", table, start, end, err)
		}
	}
	col, err := conn.mgr.OpenCollection(table)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", table, err)
	}
	pkCol, ok := orderedPrimaryKeyColumn(col.MetaView())
	if !ok {
		t.Fatalf("orderedPrimaryKeyColumn(%s) returned false", table)
	}
	ids := make([][]byte, totalRows)
	for i := 0; i < totalRows; i++ {
		idBytes, ok := encodePKQueryValueForSeek(pkCol, query.Int64Value(int64(i+1)))
		if !ok {
			t.Fatalf("encodePKQueryValueForSeek(%d) failed", i+1)
		}
		ids[i] = bytes.Clone(idBytes)
	}
	return col, ids
}

func w28_buildInListSQL(table string, n int) string {
	var sb strings.Builder
	sb.Grow(64 + n*8)
	fmt.Fprintf(&sb, "SELECT id, balance FROM %s WHERE id IN (", table)
	for i := 1; i <= n; i++ {
		if i > 1 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "%d", i)
	}
	sb.WriteByte(')')
	return sb.String()
}

func TestLoadCollectionRowsByIDs_SortedCursorAndParallel4096Parity(t *testing.T) {
	engines := []struct {
		name string
		spec string
		tpl  bool
	}{
		{name: "row", spec: "ENGINE = row"},
		{name: "document_json", spec: "ENGINE = document"},
		{name: "document_template_v1", spec: "ENGINE = document WITH (DOCUMENT_FORMAT = 'template-v1')", tpl: true},
	}

	for _, eng := range engines {
		t.Run(eng.name, func(t *testing.T) {
			conn, db := w12_4_openTestDB(t)
			ctx := context.Background()
			const totalRows = 4096
			table := "w28_acct_" + eng.name
			col, allIDs := w28_seedTable(t, db, conn, table, eng.spec, totalRows)

			// 1. b = 254 must execute strictly inline (0 parallel worker claims).
			for _, includeDoc := range []bool{false, true} {
				sortedBatchParallelBatches.Store(0)
				sortedBatchParallelWorkers.Store(0)
				tbl, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, table, "a", allIDs[:254], newMemBudget(query.QueryOptions{}), includeDoc)
				if err != nil {
					t.Fatalf("b=254 includeDoc=%v: %v", includeDoc, err)
				}
				if got := sortedBatchParallelBatches.Load(); got != 0 {
					t.Fatalf("b=254 must use 0 parallel batches, got %d", got)
				}
				if got := sortedBatchParallelWorkers.Load(); got != 0 {
					t.Fatalf("b=254 must use 0 parallel workers, got %d", got)
				}
				if len(tbl.rows) != 254 {
					t.Fatalf("b=254 rows=%d want 254", len(tbl.rows))
				}
				balIdx := tbl.colIndex["balance"]
				idIdx := tbl.colIndex["id"]
				for i, row := range tbl.rows {
					wantID := int64(i + 1)
					if row[idIdx].I64 != wantID || row[balIdx].I64 != wantID*100 {
						t.Fatalf("b=254 row %d mismatch: id=%d bal=%d", i, row[idIdx].I64, row[balIdx].I64)
					}
				}
				tbl.releaseOwnedSlab()
			}

			// 2. b = 4096 autocommit exercises parallel fan-out when GOMAXPROCS >= 2,
			//    including includeDoc=false (D4 _doc-omission mode) and unsorted input order.
			prevProcs := runtime.GOMAXPROCS(0)
			if prevProcs < 2 {
				runtime.GOMAXPROCS(2)
				defer runtime.GOMAXPROCS(prevProcs)
			}
			for _, includeDoc := range []bool{false, true} {
				sortedBatchParallelBatches.Store(0)
				sortedBatchParallelWorkers.Store(0)
				tbl, err := loadCollectionRowsByIDsWithOptions(withMultiDMLOmitDoc(ctx), col, nil, nil, table, "a", allIDs, newMemBudget(query.QueryOptions{}), includeDoc)
				if err != nil {
					t.Fatalf("b=4096 includeDoc=%v: %v", includeDoc, err)
				}
				if sortedBatchParallelBatches.Load() == 0 || sortedBatchParallelWorkers.Load() < 2 {
					t.Fatalf("b=4096 expected parallel fan-out, batches=%d workers=%d",
						sortedBatchParallelBatches.Load(), sortedBatchParallelWorkers.Load())
				}
				if len(tbl.rows) != totalRows {
					t.Fatalf("b=4096 rows=%d want %d", len(tbl.rows), totalRows)
				}
				idIdx := tbl.colIndex["id"]
				balIdx := tbl.colIndex["balance"]
				docIdx := tbl.colIndex["_doc"]
				for i, row := range tbl.rows {
					wantID := int64(i + 1)
					if row[idIdx].I64 != wantID || row[balIdx].I64 != wantID*100 {
						t.Fatalf("b=4096 row %d mismatch: id=%d bal=%d", i, row[idIdx].I64, row[balIdx].I64)
					}
					if !includeDoc && row[docIdx].Kind != query.KindNull {
						t.Fatalf("b=4096 includeDoc=false row %d _doc=%+v want NULL", i, row[docIdx])
					}
					if includeDoc && (row[docIdx].Kind != query.KindBytes || len(row[docIdx].Bytes) == 0) {
						t.Fatalf("b=4096 includeDoc=true row %d _doc=%+v want non-empty bytes", i, row[docIdx])
					}
				}
				tbl.releaseOwnedSlab()
			}

			// Unsorted input IDs preserve exact input order under parallel execution.
			unsorted := make([][]byte, totalRows)
			for i := range allIDs {
				unsorted[i] = allIDs[totalRows-1-i]
			}
			uTbl, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, table, "a", unsorted, newMemBudget(query.QueryOptions{}), false)
			if err != nil {
				t.Fatalf("b=4096 unsorted: %v", err)
			}
			if len(uTbl.rows) != totalRows {
				t.Fatalf("unsorted rows=%d want %d", len(uTbl.rows), totalRows)
			}
			idIdx := uTbl.colIndex["id"]
			for i, row := range uTbl.rows {
				wantID := int64(totalRows - i)
				if row[idIdx].I64 != wantID {
					t.Fatalf("unsorted row %d id=%d want %d", i, row[idIdx].I64, wantID)
				}
			}
			uTbl.releaseOwnedSlab()

			// 3. Transaction RYOW overlay (staged puts/deletes + stagedTemplateJSON) + SI read tracking!
			tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationSerializable})
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			defer func() { _ = tx.Abort() }()

			deletedID := allIDs[10]
			updatedID := allIDs[200]
			stagedDoc := []byte(`{"id":201,"balance":777777,"label":"staged_201","status":9}`)
			if _, err := tx.Delete(table, deletedID); err != nil {
				t.Fatalf("tx.Delete: %v", err)
			}
			var stagedMap map[string]map[string][]byte
			if docFormatForTx(col, col.MetaView()) == collections.DocumentFormatTemplateV1 {
				stagedMap = map[string]map[string][]byte{
					table: {string(updatedID): stagedDoc},
				}
			} else {
				if _, err := tx.Replace(table, updatedID, stagedDoc); err != nil {
					t.Fatalf("tx.Replace: %v", err)
				}
			}

			sortedBatchParallelBatches.Store(0)
			txTbl, err := loadCollectionRowsByIDsWithOptions(ctx, col, tx, stagedMap, table, "a", allIDs, newMemBudget(query.QueryOptions{}), true)
			if err != nil {
				t.Fatalf("tx b=4096 load: %v", err)
			}
			if sortedBatchParallelBatches.Load() == 0 {
				t.Fatalf("tx b=4096 expected parallel fan-out")
			}
			if len(txTbl.rows) != totalRows-1 {
				t.Fatalf("tx b=4096 rows=%d want %d (1 deleted)", len(txTbl.rows), totalRows-1)
			}
			seenDel := false
			seenUpd := false
			txIDIdx := txTbl.colIndex["id"]
			txBalIdx := txTbl.colIndex["balance"]
			for _, row := range txTbl.rows {
				if row[txIDIdx].I64 == 11 {
					seenDel = true
				}
				if row[txIDIdx].I64 == 201 {
					seenUpd = true
					if row[txBalIdx].I64 != 777777 {
						t.Fatalf("tx staged overwrite mismatch: bal=%d want 777777", row[txBalIdx].I64)
					}
				}
			}
			if seenDel || !seenUpd {
				t.Fatalf("tx overlay visibility failed: seenDel=%v seenUpd=%v", seenDel, seenUpd)
			}

			// Verify SI read dependency tracking recorded the reads performed by the sorted batch loader:
			// a concurrent commit touching row 3000 must cause tx.Commit to fail with ErrTxnConflict.
			tx2, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationSerializable})
			if err != nil {
				t.Fatalf("BeginTransaction tx2: %v", err)
			}
			if _, err := tx2.Delete(table, allIDs[2999]); err != nil {
				_ = tx2.Abort()
				t.Fatalf("tx2.Delete: %v", err)
			}
			if err := tx2.Commit(ctx); err != nil {
				t.Fatalf("tx2.Commit: %v", err)
			}
			if err := tx.Commit(ctx); !errors.Is(err, collections.ErrTxnConflict) {
				t.Fatalf("expected ErrTxnConflict from SI read tracking on row 3000, got %v", err)
			}

			// 4. End-to-end SQL SELECT ... WHERE id IN (...) and UPDATE ... FROM (VALUES ...) at b=254 and b=4096.
			// Note: tx2 committed a DELETE of row 3000 above, so b=4096 has 4095 live rows.
			for _, n := range []int{254, 4096} {
				wantCount := n
				if n >= 3000 {
					wantCount = n - 1
				}
				sortedBatchParallelBatches.Store(0)
				rows, err := db.QueryContext(ctx, w28_buildInListSQL(table, n))
				if err != nil {
					t.Fatalf("SELECT IN(%d): %v", n, err)
				}
				cnt := 0
				for rows.Next() {
					var id, bal int64
					if err := rows.Scan(&id, &bal); err != nil {
						_ = rows.Close()
						t.Fatalf("scan: %v", err)
					}
					cnt++
				}
				if err := rows.Close(); err != nil {
					t.Fatalf("rows.Close: %v", err)
				}
				if cnt != wantCount {
					t.Fatalf("SELECT IN(%d) count=%d want %d", n, cnt, wantCount)
				}

				sortedBatchParallelBatches.Store(0)
				updSQL := w12_4_buildValuesUpdateSQL(table, "a", n, 5)
				res, err := db.ExecContext(ctx, updSQL)
				if err != nil {
					t.Fatalf("UPDATE VALUES(%d): %v", n, err)
				}
				aff, _ := res.RowsAffected()
				if aff != int64(wantCount) {
					t.Fatalf("UPDATE VALUES(%d) affected=%d want %d", n, aff, wantCount)
				}
				if n == 254 && sortedBatchParallelBatches.Load() != 0 {
					t.Fatalf("UPDATE VALUES(254) must stay inline, got %d parallel batches", sortedBatchParallelBatches.Load())
				}
			}
		})
	}

	t.Run("sparse_parallel_max_memory_bytes", func(t *testing.T) {
		prevProcs := runtime.GOMAXPROCS(0)
		if prevProcs < 2 {
			runtime.GOMAXPROCS(2)
			defer runtime.GOMAXPROCS(prevProcs)
		}
		conn, db := w12_4_openTestDB(t)
		ctx := context.Background()
		const table = "w28_sparse_budget"
		col, liveIDs := w28_seedTable(t, db, conn, table, "ENGINE = row", 64)
		pkCol, ok := orderedPrimaryKeyColumn(col.MetaView())
		if !ok {
			t.Fatalf("orderedPrimaryKeyColumn(%s) failed", table)
		}

		// Build 4096 sorted IDs: first 64 exist, remaining 4032 are missing.
		sparseIDs := make([][]byte, 4096)
		copy(sparseIDs, liveIDs)
		for i := 64; i < 4096; i++ {
			idBytes, encOK := encodePKQueryValueForSeek(pkCol, query.Int64Value(int64(100000+i)))
			if !encOK {
				t.Fatalf("encodePKQueryValueForSeek(%d) failed", 100000+i)
			}
			sparseIDs[i] = bytes.Clone(idBytes)
		}

		// Case A: tight MaxMemoryBytes must fail closed with ErrMemoryLimitExceeded
		// and leave budget.used unchanged on error.
		tightBudget := newMemBudget(query.QueryOptions{MaxMemoryBytes: 4096})
		sortedBatchParallelBatches.Store(0)
		_, err := loadCollectionRowsByIDsWithOptions(withMultiDMLOmitDoc(ctx), col, nil, nil, table, "a", sparseIDs, tightBudget, false)
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on sparse b=4096 tight budget, got %v", err)
		}
		if sortedBatchParallelBatches.Load() == 0 {
			t.Fatalf("expected sparse b=4096 lookup to exercise parallel path")
		}
		if tightBudget.used != 0 {
			t.Fatalf("expected budget.used==0 after ErrMemoryLimitExceeded rollback, got %d", tightBudget.used)
		}

		// Case B: budget sized tightly for the 64 surviving rows (far below a
		// 4096-row candidate slab ~786 KiB) must succeed without aborting on
		// unused slab capacity or pool rounding slack.
		tightSurvivingBudget := newMemBudget(query.QueryOptions{MaxMemoryBytes: 64 << 10})
		sortedBatchParallelBatches.Store(0)
		tbl, err := loadCollectionRowsByIDsWithOptions(withMultiDMLOmitDoc(ctx), col, nil, nil, table, "a", sparseIDs, tightSurvivingBudget, false)
		if err != nil {
			t.Fatalf("sparse b=4096 tight surviving budget: %v", err)
		}
		if sortedBatchParallelBatches.Load() == 0 {
			t.Fatalf("expected sparse b=4096 tight-surviving-budget lookup to exercise parallel path")
		}
		if len(tbl.rows) != 64 {
			t.Fatalf("sparse b=4096 rows=%d want 64", len(tbl.rows))
		}
		if tightSurvivingBudget.used <= 0 || tightSurvivingBudget.used > (64<<10) {
			t.Fatalf("expected sparse surviving budget usage within limit, got budget.used=%d", tightSurvivingBudget.used)
		}
		tbl.releaseOwnedSlab()
		tbl.releaseOwnedIDChunks()

		// Case C: 0-hit parallel lookup (all 4096 IDs missing) must refund
		// retainedSlabCharge and pooled slab so zeroBudget.used == 0.
		missIDs := make([][]byte, 4096)
		for i := range missIDs {
			idBytes, encOK := encodePKQueryValueForSeek(pkCol, query.Int64Value(int64(200000+i)))
			if !encOK {
				t.Fatalf("encodePKQueryValueForSeek(%d) failed", 200000+i)
			}
			missIDs[i] = bytes.Clone(idBytes)
		}
		zeroBudget := newMemBudget(query.QueryOptions{MaxMemoryBytes: 16 << 20})
		sortedBatchParallelBatches.Store(0)
		missTbl, err := loadCollectionRowsByIDsWithOptions(withMultiDMLOmitDoc(ctx), col, nil, nil, table, "a", missIDs, zeroBudget, false)
		if err != nil {
			t.Fatalf("0-hit b=4096 parallel lookup: %v", err)
		}
		if sortedBatchParallelBatches.Load() == 0 || len(missTbl.rows) != 0 {
			t.Fatalf("0-hit lookup batches=%d rows=%d, want >0 batches and 0 rows", sortedBatchParallelBatches.Load(), len(missTbl.rows))
		}
		if zeroBudget.used != 0 {
			t.Fatalf("expected zeroBudget.used==0 after 0-hit b=4096 parallel lookup, got %d", zeroBudget.used)
		}
		missTbl.releaseOwnedSlab()
		missTbl.releaseOwnedIDChunks()
	})

	t.Run("parallel_fallback_honors_cancelled_ctx", func(t *testing.T) {
		prevProcs := runtime.GOMAXPROCS(0)
		if prevProcs < 2 {
			runtime.GOMAXPROCS(2)
			defer runtime.GOMAXPROCS(prevProcs)
		}
		conn, db := w12_4_openTestDB(t)
		ctx := context.Background()
		const table = "w28_cancel_fallback"
		col, liveIDs := w28_seedTable(t, db, conn, table, "ENGINE = row", 64)
		pkCol, ok := orderedPrimaryKeyColumn(col.MetaView())
		if !ok {
			t.Fatalf("orderedPrimaryKeyColumn(%s) failed", table)
		}
		// Build 1024 sorted IDs where most are missing.
		ids := make([][]byte, 1024)
		copy(ids, liveIDs)
		for i := 64; i < len(ids); i++ {
			idBytes, encOK := encodePKQueryValueForSeek(pkCol, query.Int64Value(int64(300000+i)))
			if !encOK {
				t.Fatalf("encodePKQueryValueForSeek(%d) failed", 300000+i)
			}
			ids[i] = bytes.Clone(idBytes)
		}
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		meta := col.MetaView()
		tbl := &memTable{columns: []string{"a.id"}}
		_, err := loadCollectionRowsByIDsParallel(
			withMultiDMLOmitDoc(canceledCtx),
			col,
			nil,
			mustOpenReadView(t, col),
			meta,
			meta.Options.DocumentFormat,
			nil,
			table,
			ids,
			nil,
			[]string{"a.id"},
			[]int{-1},
			nil,
			nil,
			0,
			-1,
			false,
			nil,
			nil,
			newMemBudget(query.QueryOptions{}),
			tbl,
			2,
		)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled from parallel loader with canceled ctx, got %v", err)
		}
	})
}

func mustOpenReadView(t *testing.T, col *collections.Collection) *collections.CollectionReadView {
	t.Helper()
	rv, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("OpenCollectionReadView: %v", err)
	}
	t.Cleanup(func() { _ = rv.Close() })
	return rv
}

func BenchmarkLoadCollectionRowsByIDs(b *testing.B) {
	engines := []struct {
		name string
		spec string
	}{
		{name: "row", spec: "ENGINE = row"},
		{name: "document_json", spec: "ENGINE = document"},
		{name: "document_template_v1", spec: "ENGINE = document WITH (DOCUMENT_FORMAT = 'template-v1')"},
	}
	for _, eng := range engines {
		for _, n := range []int{254, 4096} {
			b.Run(fmt.Sprintf("%s/N=%d", eng.name, n), func(b *testing.B) {
				conn, db := w12_4_openTestDB(b)
				ctx := context.Background()
				table := "bench_w28_" + eng.name
				col, allIDs := w28_seedTable(b, db, conn, table, eng.spec, 4096)
				ids := allIDs[:n]
				for _, includeDoc := range []bool{false, true} {
					b.Run(fmt.Sprintf("includeDoc=%v", includeDoc), func(b *testing.B) {
						warm, err := loadCollectionRowsByIDsWithOptions(withMultiDMLOmitDoc(ctx), col, nil, nil, table, "a", ids, newMemBudget(query.QueryOptions{}), includeDoc)
						if err != nil {
							b.Fatal(err)
						}
						warm.releaseOwnedSlab()
						b.ReportAllocs()
						b.ResetTimer()
						for i := 0; i < b.N; i++ {
							tbl, err := loadCollectionRowsByIDsWithOptions(withMultiDMLOmitDoc(ctx), col, nil, nil, table, "a", ids, newMemBudget(query.QueryOptions{}), includeDoc)
							if err != nil {
								b.Fatal(err)
							}
							if len(tbl.rows) != n {
								b.Fatalf("rows=%d want %d", len(tbl.rows), n)
							}
							tbl.releaseOwnedSlab()
						}
					})
				}
			})
		}
	}
}
