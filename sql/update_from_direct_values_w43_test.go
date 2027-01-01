package sql

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"unsafe"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestW43_2436_BudgetChargesActualCompiledUpdateOp(t *testing.T) {
	ctx := context.Background()
	opSize := int64(unsafe.Sizeof(compiledUpdateOp{}))
	if opSize <= 48 {
		t.Fatalf("unexpected compiledUpdateOp size=%d (expected > 48)", opSize)
	}

	pre, survMeta, opsPerRow := directValuesNonOpsPerRowBytes(2, true)
	est := directValuesEstPerRow(2, true)
	if est != pre+survMeta+opsPerRow {
		t.Fatalf("est=%d != pre(%d)+survMeta(%d)+opsPerRow(%d)", est, pre, survMeta, opsPerRow)
	}
	if opsPerRow != 2*opSize {
		t.Fatalf("opsPerRow=%d != 2*sizeof(compiledUpdateOp)(%d)", opsPerRow, 2*opSize)
	}
	if est <= int64(96+48*2+24) {
		t.Fatalf("new est=%d should exceed legacy underestimate %d", est, 96+48*2+24)
	}

	// Open a real collection and verify a budget between legacy estimate and
	// actual compiledUpdateOp-aware estimate falls back cleanly.
	_, mgr, _, db := w10_4_openNativeCOWDB(t)
	execW40_1Must(t, db, ctx, "CREATE TABLE w43_budget (id BIGINT PRIMARY KEY, b1 BIGINT NOT NULL, b2 BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')")
	execW40_1Must(t, db, ctx, "INSERT INTO w43_budget (id, b1, b2) VALUES (1, 10, 20), (2, 30, 40)")

	col, err := mgr.OpenCollectionShared("w43_budget")
	if err != nil {
		t.Fatalf("Collection: %v", err)
	}
	meta := col.Meta()
	effSchema := docConstraintsEffectiveRowSchema(meta.Options.DocumentConstraints)
	pkCol, ok := orderedPrimaryKeyColumn(meta)
	if !ok {
		t.Fatal("missing pkCol")
	}
	schemaCols := collectionDeclaredColumnNames(meta)

	pStmt, err := Parse("UPDATE w43_budget SET b1 = b1 + v.d1, b2 = b2 + v.d2 FROM (VALUES (1, 1, 2), (2, 3, 4)) AS v(vid, d1, d2) WHERE w43_budget.id = v.vid")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	upd := pStmt.(*UpdateStmt)

	tx, err := mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Budget comfortably exceeds legacy 2*(96+48*2+24)=432 bytes, but is below
	// actual 2*directValuesEstPerRow(2, false).
	tightLimit := 2*directValuesEstPerRow(2, false) - 1
	if tightLimit <= 2*int64(96+48*2+24) {
		t.Fatalf("tightLimit=%d not above legacy estimate", tightLimit)
	}
	stageCalled := false
	_, handled, err := tryExecDirectValuesIntDeltaRebaseUpdate(
		ctx, nil, mgr, tx, col, meta, meta.Options.DocumentFormat, effSchema, pkCol, schemaCols,
		upd, nil, query.QueryOptions{MaxMemoryBytes: tightLimit},
		func(_ [][]byte, _ [][]byte, _ []compiledUpdateOp, _ [][]compiledUpdateOp, _ *sqlRCGuardSpec) (int64, error) {
			stageCalled = true
			return 0, nil
		},
	)
	if err != nil || handled || stageCalled {
		t.Fatalf("tight budget: got (handled=%v, err=%v, stageCalled=%v), want (false, nil, false)", handled, err, stageCalled)
	}

	// Single row with large unused string exceeding MaxMemoryBytes must fail
	// closed so the general path enforces query.ErrMemoryLimitExceeded.
	bigStr := strings.Repeat("x", 8192)
	bigStmt, err := Parse(fmt.Sprintf("UPDATE w43_budget SET b1 = b1 + v.d1 FROM (VALUES (999, 1, '%s')) AS v(vid, d1, unused) WHERE w43_budget.id = v.vid", bigStr))
	if err != nil {
		t.Fatalf("Parse bigStmt: %v", err)
	}
	_, handled, err = tryExecDirectValuesIntDeltaRebaseUpdate(
		ctx, nil, mgr, tx, col, meta, meta.Options.DocumentFormat, effSchema, pkCol, schemaCols,
		bigStmt.(*UpdateStmt), nil, query.QueryOptions{MaxMemoryBytes: 4096},
		func(_ [][]byte, _ [][]byte, _ []compiledUpdateOp, _ [][]compiledUpdateOp, _ *sqlRCGuardSpec) (int64, error) {
			stageCalled = true
			return 0, nil
		},
	)
	if err != nil || handled || stageCalled {
		t.Fatalf("oversized unused VALUES string: got (handled=%v, err=%v, stageCalled=%v), want (false, nil, false)", handled, err, stageCalled)
	}
}

func TestW43_2436_WidthMismatchBeforeAliasUniquenessAndFold(t *testing.T) {
	if got, ok := directValuesFoldAlias("lower"); !ok || got != "lower" {
		t.Fatalf("lowercase fold: got (%q, %v)", got, ok)
	}
	if got, ok := directValuesFoldAlias("MiXeD_1"); !ok || got != "mixed_1" {
		t.Fatalf("mixed fold: got (%q, %v)", got, ok)
	}
	if _, ok := directValuesFoldAlias("café"); ok {
		t.Fatal("expected non-ASCII alias to return ok=false")
	}

	// Lowercase ASCII folding must allocate zero bytes.
	if allocs := testing.AllocsPerRun(100, func() {
		_, _ = directValuesFoldAlias("delta_amount")
	}); allocs != 0 {
		t.Fatalf("directValuesFoldAlias lowercase allocs=%v, want 0", allocs)
	}

	// Build a 1-cell VALUES row paired with 512 distinct aliases. The width
	// check must fail closed BEFORE allocating alias/column maps.
	manyAliases := make([]string, 512)
	for i := range manyAliases {
		manyAliases[i] = fmt.Sprintf("col_%d", i)
	}
	widthStmt := &UpdateStmt{
		Table:       "t",
		Assignments: []Assignment{{Column: "b"}},
		From: &TableRef{
			Alias:         "v",
			ColumnAliases: manyAliases,
			Subquery:      &SelectStmt{Values: [][]Expr{{&LiteralExpr{Val: query.Int64Value(1)}}}},
		},
	}
	tx := &collections.Transaction{}
	col := &collections.Collection{}
	schema := &collections.RowSchema{}
	pkCol := collections.RowColumnDef{Name: "id", Type: collections.RowColInt64}
	colNames := []string{"id", "b"}
	allocs := testing.AllocsPerRun(50, func() {
		_, handled, err := tryExecDirectValuesIntDeltaRebaseUpdate(
			context.Background(), nil, nil, tx, col, collections.CollectionMeta{},
			collections.DocumentFormatJSON, schema, pkCol, colNames,
			widthStmt, nil, query.QueryOptions{}, nil,
		)
		if err != nil || handled {
			t.Fatalf("width mismatch: got (handled=%v, err=%v), want (false, nil)", handled, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("width mismatch allocated %v times (expected 0 before alias map alloc)", allocs)
	}

	// Case-insensitive duplicate aliases and non-ASCII aliases must both fail closed.
	for _, tc := range []struct {
		name    string
		aliases []string
	}{
		{"case_dup", []string{"id", "d", "D"}},
		{"non_ascii", []string{"id", "d", "café"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vals := make([]Expr, len(tc.aliases))
			for i := range vals {
				vals[i] = &LiteralExpr{Val: query.Int64Value(int64(i))}
			}
			_, handled, err := tryExecDirectValuesIntDeltaRebaseUpdate(
				context.Background(), nil, nil, tx, col, collections.CollectionMeta{},
				collections.DocumentFormatJSON, schema, pkCol, colNames,
				&UpdateStmt{
					Table:       "t",
					Assignments: []Assignment{{Column: "b"}},
					From: &TableRef{
						Alias:         "v",
						ColumnAliases: tc.aliases,
						Subquery:      &SelectStmt{Values: [][]Expr{vals}},
					},
				},
				nil, query.QueryOptions{}, nil,
			)
			if err != nil || handled {
				t.Fatalf("%s: got (handled=%v, err=%v), want (false, nil)", tc.name, handled, err)
			}
		})
	}
}

func TestW43_2436_PreScanExclusiveLockAndOverlaySlotBudget(t *testing.T) {
	if directValuesOverlaySlotEstBytes < int64(unsafe.Sizeof([]byte(nil))+8) {
		t.Fatalf("directValuesOverlaySlotEstBytes=%d too small", directValuesOverlaySlotEstBytes)
	}

	ctx := context.Background()
	_, mgr, _, db := w10_4_openNativeCOWDB(t)
	execW40_1Must(t, db, ctx, "CREATE TABLE w43_lock (id BIGINT PRIMARY KEY, b BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')")
	execW40_1Must(t, db, ctx, "INSERT INTO w43_lock (id, b) VALUES (1, 10), (2, 20)")

	col, err := mgr.OpenCollectionShared("w43_lock")
	if err != nil {
		t.Fatalf("Collection: %v", err)
	}
	meta := col.Meta()
	effSchema := docConstraintsEffectiveRowSchema(meta.Options.DocumentConstraints)
	pkCol, ok := orderedPrimaryKeyColumn(meta)
	if !ok {
		t.Fatal("missing pkCol")
	}
	schemaCols := collectionDeclaredColumnNames(meta)

	pStmt, err := Parse("UPDATE w43_lock SET b = b + v.d FROM (VALUES (1, 5), (2, 7)) AS v(vid, d) WHERE w43_lock.id = v.vid")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}

	tx, err := mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	var hexBuf [16]byte
	id1 := encodeInt64PKIDInto(&hexBuf, 1)
	if locked, err := tx.LockKey(ctx, "w43_lock", id1, collections.RowLockModeUpdate, false, false); err != nil || !locked {
		t.Fatalf("LockKey: locked=%v err=%v", locked, err)
	}
	stageCalled := false
	_, handled, err := tryExecDirectValuesIntDeltaRebaseUpdate(
		ctx, nil, mgr, tx, col, meta, meta.Options.DocumentFormat, effSchema, pkCol, schemaCols,
		pStmt.(*UpdateStmt), nil, query.QueryOptions{},
		func(_ [][]byte, _ [][]byte, _ []compiledUpdateOp, _ [][]compiledUpdateOp, _ *sqlRCGuardSpec) (int64, error) {
			stageCalled = true
			return 0, nil
		},
	)
	if err != nil || handled || stageCalled {
		t.Fatalf("exclusive lock pre-scan check: got (handled=%v, err=%v, stageCalled=%v), want (false, nil, false)", handled, err, stageCalled)
	}
}

func TestW43_2436_RawDocLifecycleReleasedAfterStagingAndGuardParamsNil(t *testing.T) {
	ctx := context.Background()
	_, mgr, _, db := w10_4_openNativeCOWDB(t)
	execW40_1Must(t, db, ctx, "CREATE TABLE w43_life (id BIGINT PRIMARY KEY, b BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')")
	execW40_1Must(t, db, ctx, "INSERT INTO w43_life (id, b) VALUES (1, 100), (2, 200), (3, 300)")

	col, err := mgr.OpenCollectionShared("w43_life")
	if err != nil {
		t.Fatalf("Collection: %v", err)
	}
	meta := col.Meta()
	effSchema := docConstraintsEffectiveRowSchema(meta.Options.DocumentConstraints)
	pkCol, ok := orderedPrimaryKeyColumn(meta)
	if !ok {
		t.Fatal("missing pkCol")
	}
	schemaCols := collectionDeclaredColumnNames(meta)

	// Include a large unused bind parameter to prove guardSpec.params is left nil.
	largeParam := strings.Repeat("p", 4096)
	params := []ParamValue{
		{Val: query.Int64Value(10)},
		{Val: query.StringValue(largeParam)},
	}
	pStmt, err := Parse("UPDATE w43_life SET b = b - v.d FROM (VALUES (1, $1, $2), (2, $1, $2)) AS v(vid, d, unused) WHERE w43_life.id = v.vid AND w43_life.b - v.d >= 0")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	upd := pStmt.(*UpdateStmt)

	tx, err := mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	conn := &sqlConn{activeTx: tx, txStartMicros: 1}
	defer func() {
		releaseTxUpdateOpsLeases(tx)
		_ = tx.Abort()
	}()

	var (
		capturedDocs   [][]byte
		capturedGuard  *sqlRCGuardSpec
		copiedSnapshot [][]byte
	)
	aff, handled, err := tryExecDirectValuesIntDeltaRebaseUpdate(
		ctx, conn, mgr, tx, col, meta, meta.Options.DocumentFormat, effSchema, pkCol, schemaCols,
		upd, params, query.QueryOptions{},
		func(targetIDs [][]byte, preloadedDocs [][]byte, _ []compiledUpdateOp, perRow [][]compiledUpdateOp, guardSpec *sqlRCGuardSpec) (int64, error) {
			if len(targetIDs) != 2 || len(preloadedDocs) != 2 || len(perRow) != 2 {
				return 0, fmt.Errorf("unexpected lengths: ids=%d docs=%d ops=%d", len(targetIDs), len(preloadedDocs), len(perRow))
			}
			capturedDocs = preloadedDocs
			capturedGuard = guardSpec
			for _, d := range preloadedDocs {
				copiedSnapshot = append(copiedSnapshot, append([]byte(nil), d...))
			}
			return int64(len(targetIDs)), nil
		},
	)
	if err != nil || !handled || aff != 2 {
		t.Fatalf("tryExec: got (aff=%d, handled=%v, err=%v), want (2, true, nil)", aff, handled, err)
	}
	if capturedGuard == nil || capturedGuard.params != nil {
		t.Fatalf("expected guardSpec.params == nil for literal-only int guard, got %#v", capturedGuard)
	}
	if len(copiedSnapshot) != 2 || len(copiedSnapshot[0]) == 0 || len(copiedSnapshot[1]) == 0 {
		t.Fatalf("expected non-empty preloaded docs during staging, got %v", copiedSnapshot)
	}
	_ = capturedDocs

	// Verify txUpdateOpsRegistry attached ONLY survIDsH (pooledMatchedIDs0) and
	// NOT survRawDocsH (pooledMatchedIDsMore must stay empty!).
	sh := &txUpdateOpsRegistry[txRegistryShardIdx(tx)]
	sh.mu.Lock()
	entry := sh.entries[tx]
	sh.mu.Unlock()
	if entry.pooledMatchedIDs0 == nil {
		t.Fatal("expected survIDsH to be attached to tx")
	}
	if len(entry.pooledMatchedIDsMore) != 0 {
		t.Fatalf("expected survRawDocsH NOT to be attached to tx, got %d extra matchedIDs handles", len(entry.pooledMatchedIDsMore))
	}

	// Verify raw-doc slab chunks were returned to the GC-surviving strong pool
	// immediately after staging (before tx commit/abort).
	sqlPatchDocSlabStrongPools.mu.Lock()
	strongBytesBeforeGC := sqlPatchDocSlabStrongPools.totalBytes
	sqlPatchDocSlabStrongPools.mu.Unlock()
	if strongBytesBeforeGC == 0 {
		t.Fatal("expected raw-doc chunk to be returned to sqlPatchDocSlabStrongPools after staging")
	}
	runtime.GC()
	sqlPatchDocSlabStrongPools.mu.Lock()
	strongBytesAfterGC := sqlPatchDocSlabStrongPools.totalBytes
	sqlPatchDocSlabStrongPools.mu.Unlock()
	if strongBytesAfterGC < strongBytesBeforeGC {
		t.Fatalf("expected strong pool chunks to survive GC: before=%d after=%d", strongBytesBeforeGC, strongBytesAfterGC)
	}
}

func TestW43_2436_MultiStmtTxDoesNotAccumulateRawDocHandlesAndParallelSafe(t *testing.T) {
	ctx := context.Background()
	_, _, _, db := w10_4_openNativeCOWDB(t)
	const nRows = 1200 // >= collections.SortedBatchParallelMinIDs
	execW40_1Must(t, db, ctx, "CREATE TABLE w43_par (id BIGINT PRIMARY KEY, b BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')")

	var ins strings.Builder
	ins.WriteString("INSERT INTO w43_par (id, b) VALUES ")
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			ins.WriteByte(',')
		}
		fmt.Fprintf(&ins, "(%d, 0)", i)
	}
	execW40_1Must(t, db, ctx, ins.String())

	var upd strings.Builder
	upd.WriteString("UPDATE w43_par SET b = b + v.d FROM (VALUES ")
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			upd.WriteByte(',')
		}
		fmt.Fprintf(&upd, "(%d, 1)", i)
	}
	upd.WriteString(") AS v(vid, d) WHERE w43_par.id = v.vid AND w43_par.b >= 0")
	updSQL := upd.String()

	// Run 5 sequential updates inside ONE explicit RC transaction and verify
	// final state matches exactly (no premature release or aliasing of ids/ops/raw docs).
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	for iter := 0; iter < 5; iter++ {
		res, err := tx.ExecContext(ctx, updSQL)
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("iter %d exec: %v", iter, err)
		}
		if aff, _ := res.RowsAffected(); aff != nRows {
			_ = tx.Rollback()
			t.Fatalf("iter %d aff=%d, want %d", iter, aff, nRows)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	var cnt, sum int64
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*), SUM(b) FROM w43_par").Scan(&cnt, &sum); err != nil {
		t.Fatalf("verify: %v", err)
	}
	if cnt != nRows || sum != nRows*5 {
		t.Fatalf("got (cnt=%d, sum=%d), want (%d, %d)", cnt, sum, nRows, nRows*5)
	}
}

func TestW43_2436_CombinedBudgetFallbackDoesNotLeakWorkers(t *testing.T) {
	requireMultiCPUForParallelTest(t)
	ctx := context.Background()
	_, mgr, _, db := w10_4_openNativeCOWDB(t)
	execW40_1Must(t, db, ctx, "CREATE TABLE w43_wleak (id BIGINT PRIMARY KEY, b BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')")

	col, err := mgr.OpenCollectionShared("w43_wleak")
	if err != nil {
		t.Fatalf("OpenCollectionShared: %v", err)
	}
	meta := col.Meta()
	effSchema := docConstraintsEffectiveRowSchema(meta.Options.DocumentConstraints)
	pkCol, ok := orderedPrimaryKeyColumn(meta)
	if !ok {
		t.Fatal("missing pkCol")
	}
	schemaCols := collectionDeclaredColumnNames(meta)

	const nRows = 1200 // >= collections.SortedBatchParallelMinIDs
	pad := strings.Repeat("z", 256)
	var b strings.Builder
	b.WriteString("UPDATE w43_wleak SET b = b + v.d FROM (VALUES ")
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%d, 1, '%s')", i, pad)
	}
	b.WriteString(") AS v(vid, d, unused) WHERE w43_wleak.id = v.vid")
	pStmt, err := Parse(b.String())
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	upd := pStmt.(*UpdateStmt)

	// Pick limit so BOTH upfront checks pass individually, yet
	// baseReserve + valuesExtra > limit (triggers combined budget fallback).
	baseReserve := int64(nRows) * directValuesEstPerRow(1, false)
	valuesRowBase := 24 + 3*int64(unsafe.Sizeof(query.Value{}))
	valuesBytes := int64(nRows) * (valuesRowBase + int64(len(pad)))
	parsedRowSize := int64(unsafe.Sizeof(directValuesParsedRow{}))
	valuesExtra := valuesBytes - int64(nRows)*parsedRowSize
	limit := baseReserve
	if valuesBytes > limit {
		limit = valuesBytes
	}
	limit += 1024
	if valuesExtra <= limit-baseReserve {
		t.Fatalf("test setup invalid: valuesExtra=%d <= limit(%d)-baseReserve(%d)=%d", valuesExtra, limit, baseReserve, limit-baseReserve)
	}

	tx, err := mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Repeat more times than GOMAXPROCS so even a single leaked token per call
	// would exhaust activeBatchReadWorkers.
	iters := runtime.GOMAXPROCS(0) * 4
	if iters < 8 {
		iters = 8
	}
	for i := 0; i < iters; i++ {
		_, handled, err := tryExecDirectValuesIntDeltaRebaseUpdate(
			ctx, nil, mgr, tx, col, meta, meta.Options.DocumentFormat, effSchema, pkCol, schemaCols,
			upd, nil, query.QueryOptions{MaxMemoryBytes: limit},
			func(_ [][]byte, _ [][]byte, _ []compiledUpdateOp, _ [][]compiledUpdateOp, _ *sqlRCGuardSpec) (int64, error) {
				t.Fatal("unexpected staging call on combined budget fallback")
				return 0, nil
			},
		)
		if err != nil || handled {
			t.Fatalf("iter %d: got (handled=%v, err=%v), want (false, nil)", i, handled, err)
		}
	}

	// Verify all batch worker tokens remain available.
	w := collections.AcquireSortedBatchWorkers(nRows)
	if w <= 1 {
		t.Fatalf("AcquireSortedBatchWorkers(%d) = %d after %d combined-budget fallbacks (worker tokens leaked!)", nRows, w, iters)
	}
	collections.ReleaseSortedBatchWorkers(w)
}

func TestW43_2436_RawDocSlabCapacityBudgeted(t *testing.T) {
	ctx := context.Background()
	_, mgr, _, db := w10_4_openNativeCOWDB(t)
	execW40_1Must(t, db, ctx, "CREATE TABLE w43_slabcap (id BIGINT PRIMARY KEY, b BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')")
	execW40_1Must(t, db, ctx, "INSERT INTO w43_slabcap (id, b) VALUES (1, 10)")

	col, err := mgr.OpenCollectionShared("w43_slabcap")
	if err != nil {
		t.Fatalf("OpenCollectionShared: %v", err)
	}
	meta := col.Meta()
	effSchema := docConstraintsEffectiveRowSchema(meta.Options.DocumentConstraints)
	pkCol, ok := orderedPrimaryKeyColumn(meta)
	if !ok {
		t.Fatal("missing pkCol")
	}
	schemaCols := collectionDeclaredColumnNames(meta)

	pStmt, err := Parse("UPDATE w43_slabcap SET b = b + v.d FROM (VALUES (1, 5)) AS v(vid, d) WHERE w43_slabcap.id = v.vid")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	upd := pStmt.(*UpdateStmt)

	tx, err := mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	baseReserve := directValuesEstPerRow(1, false)
	valuesRowBase := 24 + 2*int64(unsafe.Sizeof(query.Value{}))
	valuesExtra := valuesRowBase - int64(unsafe.Sizeof(directValuesParsedRow{}))
	if valuesExtra < 0 {
		valuesExtra = 0
	}

	// 512 bytes covers len(doc) (~16B) but NOT the minimum 4 KiB slab bucket.
	underLimit := baseReserve + valuesExtra + 512
	_, handled, err := tryExecDirectValuesIntDeltaRebaseUpdate(
		ctx, nil, mgr, tx, col, meta, meta.Options.DocumentFormat, effSchema, pkCol, schemaCols,
		upd, nil, query.QueryOptions{MaxMemoryBytes: underLimit},
		func(_ [][]byte, _ [][]byte, _ []compiledUpdateOp, _ [][]compiledUpdateOp, _ *sqlRCGuardSpec) (int64, error) {
			t.Fatal("unexpected staging call when 4 KiB raw-doc slab exceeds remaining budget")
			return 0, nil
		},
	)
	if err != nil || handled {
		t.Fatalf("under slab bucket limit: got (handled=%v, err=%v), want (false, nil)", handled, err)
	}

	// Exact 4 KiB bucket headroom succeeds cleanly.
	exactLimit := baseReserve + valuesExtra + sqlPatchDocSlabMinBytes
	aff, handled, err := tryExecDirectValuesIntDeltaRebaseUpdate(
		ctx, nil, mgr, tx, col, meta, meta.Options.DocumentFormat, effSchema, pkCol, schemaCols,
		upd, nil, query.QueryOptions{MaxMemoryBytes: exactLimit},
		func(ids [][]byte, docs [][]byte, _ []compiledUpdateOp, _ [][]compiledUpdateOp, _ *sqlRCGuardSpec) (int64, error) {
			if len(ids) != 1 || len(docs) != 1 {
				return 0, fmt.Errorf("unexpected staged lengths ids=%d docs=%d", len(ids), len(docs))
			}
			return 1, nil
		},
	)
	if err != nil || !handled || aff != 1 {
		t.Fatalf("exact slab bucket limit: got (aff=%d, handled=%v, err=%v), want (1, true, nil)", aff, handled, err)
	}
}
