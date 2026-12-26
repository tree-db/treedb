package sql

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"strings"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func w12_1_buildUpdateValuesSQL(table string, ids []int, deltas []int64) string {
	var b strings.Builder
	b.Grow(64 + len(ids)*16)
	fmt.Fprintf(&b, `UPDATE %s SET val = val + v.delta FROM (VALUES `, table)
	for i := range ids {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%d,%d)", ids[i], deltas[i])
	}
	fmt.Fprintf(&b, `) AS v(id, delta) WHERE %s.id = v.id`, table)
	return b.String()
}

func TestW12_1_RCCommitRebaseReusesSingleMaterializer(t *testing.T) {
	owner, mgr, _, db := w10_4_openNativeCOWDB(t)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w12_1_items (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, note TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE w12_1_audit (id BIGINT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE w12_1_audit: %v", err)
	}

	const rowCount = 256
	ids := make([]int, rowCount)
	deltas1 := make([]int64, rowCount)
	deltas2 := make([]int64, rowCount)
	seedTx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("seed BeginTx: %v", err)
	}
	for i := 0; i < rowCount; i++ {
		id := i + 1
		ids[i] = id
		deltas1[i] = 7
		deltas2[i] = 13
		if _, err := seedTx.ExecContext(ctx, `INSERT INTO w12_1_items (id, val, note) VALUES ($1, $2, $3)`, id, 1000, "seed"); err != nil {
			_ = seedTx.Rollback()
			t.Fatalf("seed INSERT %d: %v", id, err)
		}
	}
	if err := seedTx.Commit(); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	t.Run("Concurrent256RowRebase", func(t *testing.T) {
		baseActiveCuts := w10_4_cowStatUint64(t, owner, "treedb.cache.cow.active_cuts")
		q1 := w12_1_buildUpdateValuesSQL("w12_1_items", ids, deltas1)
		q2 := w12_1_buildUpdateValuesSQL("w12_1_items", ids, deltas2)

		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 BeginTx: %v", err)
		}
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			_ = tx1.Rollback()
			t.Fatalf("tx2 BeginTx: %v", err)
		}
		if _, err := tx1.ExecContext(ctx, q1); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx1 UPDATE: %v", err)
		}
		if _, err := tx2.ExecContext(ctx, q2); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx2 UPDATE: %v", err)
		}
		if err := tx1.Commit(); err != nil {
			_ = tx2.Rollback()
			t.Fatalf("tx1 Commit: %v", err)
		}
		// Run a 2nd statement in tx2 (as in multi-statement READ COMMITTED
		// transactions), triggering tx2.RefreshSnapshot() which closes tx2's
		// borrowed materializer on w12_1_items before tx2.Commit() rebases.
		if _, err := tx2.ExecContext(ctx, `INSERT INTO w12_1_audit (id) VALUES (1)`); err != nil {
			_ = tx2.Rollback()
			t.Fatalf("tx2 INSERT audit: %v", err)
		}

		matOpensBefore := sqlRCCommitRebaseMaterializerOpens.Load()
		matReusesBefore := sqlRCCommitRebaseMaterializerReuses.Load()
		matClosesBefore := sqlRCCommitRebaseMaterializerCloses.Load()
		projOpensBefore := sqlRCCommitRebaseProjectorOpens.Load()

		if err := tx2.Commit(); err != nil {
			t.Fatalf("tx2 Commit (must rebase cleanly with 0 40001): %v", err)
		}

		matOpensDelta := sqlRCCommitRebaseMaterializerOpens.Load() - matOpensBefore
		matReusesDelta := sqlRCCommitRebaseMaterializerReuses.Load() - matReusesBefore
		matClosesDelta := sqlRCCommitRebaseMaterializerCloses.Load() - matClosesBefore
		projOpensDelta := sqlRCCommitRebaseProjectorOpens.Load() - projOpensBefore

		if matOpensDelta != 1 {
			t.Fatalf("commitMat opens=%d want 1 (must open once and reuse across all %d rebased rows)", matOpensDelta, rowCount)
		}
		if matReusesDelta != rowCount-1 {
			t.Fatalf("commitMat reuses=%d want %d", matReusesDelta, rowCount-1)
		}
		if matClosesDelta != matOpensDelta {
			t.Fatalf("commitMat closes=%d != opens=%d (leak!)", matClosesDelta, matOpensDelta)
		}
		if projOpensDelta != 1 {
			t.Fatalf("commitProj opens=%d want 1", projOpensDelta)
		}
		if views := w10_4_cowStatUint64(t, owner, "treedb.cache.cow.views"); views != 0 {
			t.Fatalf("post-commit cow.views=%d want 0", views)
		}
		if activeCuts := w10_4_cowStatUint64(t, owner, "treedb.cache.cow.active_cuts"); activeCuts != baseActiveCuts {
			t.Fatalf("post-commit cow.active_cuts=%d want %d", activeCuts, baseActiveCuts)
		}
		if regLen := txMatRegistryLen(); regLen != 0 {
			t.Fatalf("post-commit txMatRegistryLen=%d want 0", regLen)
		}
		for _, id := range ids {
			var got int64
			if err := db.QueryRowContext(ctx, `SELECT val FROM w12_1_items WHERE id = $1`, id).Scan(&got); err != nil {
				t.Fatalf("SELECT id=%d: %v", id, err)
			}
			if got != 1020 {
				t.Fatalf("id=%d val=%d want 1020", id, got)
			}
		}
	})

	t.Run("CommitMatTemplateNotFoundRefreshWithoutProjector", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE w12_1_mat_refresh (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, note TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE w12_1_mat_refresh: %v", err)
		}
		col, err := mgr.OpenCollection("w12_1_mat_refresh")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		schema := col.Meta().Options.RowSchema
		pkCol, _, _ := rowSchemaPKColWithIndex(schema)
		valCol, _ := rowSchemaColumnByName(schema, "val")
		id1, err := EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: 1})
		if err != nil {
			t.Fatal(err)
		}
		id2, err := EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: 2})
		if err != nil {
			t.Fatal(err)
		}
		id3, err := EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: 3})
		if err != nil {
			t.Fatal(err)
		}
		for _, pair := range []struct {
			id  []byte
			num int64
		}{{id1, 1}, {id2, 2}, {id3, 3}} {
			seedDoc, encErr := collections.EncodeTemplateV1Document([]string{"id", "val"}, []any{pair.num, int64(100)})
			if encErr != nil {
				t.Fatalf("EncodeTemplateV1Document(%d): %v", pair.num, encErr)
			}
			if _, insErr := col.Insert(pair.id, seedDoc); insErr != nil {
				t.Fatalf("col.Insert(%d): %v", pair.num, insErr)
			}
		}
		doc1, found, err := col.GetInto(id1, nil)
		if err != nil || !found {
			t.Fatalf("GetInto id1: found=%v err=%v", found, err)
		}

		// Use a $set op (no $inc, so commitProj == nil) with ownStmtMat=true so ONLY
		// commitMat is opened and refreshed on template-v1-not-found!
		state := &sqlRCRebaseBatchState{
			rebaseCtx: ctx,
			mgr:       mgr,
			col:       col,
			schema:    schema,
			tableName: "w12_1_mat_refresh",
			targetIDs: [][]byte{id1, id2, id3},
			single: []compiledUpdateOp{{
				Path:   "val",
				Kind:   updateOpSet,
				Val:    query.Int64Value(777),
				RowCol: &valCol,
			}},
			format:     collections.DocumentFormatTemplateV1,
			ownStmtMat: true,
		}
		defer state.closeCommitResources()

		opensBefore := sqlRCCommitRebaseMaterializerOpens.Load()
		reusesBefore := sqlRCCommitRebaseMaterializerReuses.Load()
		refreshesBefore := sqlRCCommitRebaseMaterializerRefreshes.Load()
		closesBefore := sqlRCCommitRebaseMaterializerCloses.Load()

		// Row 0 opens commitMat at snapshot T1 (2-field template).
		repl0, chg0, err := state.applyCommitRebase(0, doc1)
		if err != nil || !chg0 || len(repl0) == 0 {
			t.Fatalf("applyCommitRebase(0): chg=%v len=%d err=%v", chg0, len(repl0), err)
		}
		if state.commitMat == nil || state.commitProj != nil {
			t.Fatalf("expected commitMat != nil and commitProj == nil")
		}

		// Replace rows 2 and 3 with a brand-new 3-field root template AFTER commitMat opened.
		for _, pair := range []struct {
			id  []byte
			num int64
		}{{id2, 2}, {id3, 3}} {
			newDoc, encErr := collections.EncodeTemplateV1Document(
				[]string{"id", "val", "note"},
				[]any{pair.num, int64(200), "new-shape"},
			)
			if encErr != nil {
				t.Fatalf("EncodeTemplateV1Document(%d): %v", pair.num, encErr)
			}
			if _, repErr := col.Replace(pair.id, newDoc); repErr != nil {
				t.Fatalf("col.Replace(%d): %v", pair.num, repErr)
			}
		}
		doc2New, found, err := col.GetInto(id2, nil)
		if err != nil || !found {
			t.Fatalf("GetInto id2: found=%v err=%v", found, err)
		}
		doc3New, found, err := col.GetInto(id3, nil)
		if err != nil || !found {
			t.Fatalf("GetInto id3: found=%v err=%v", found, err)
		}

		// Row 1 hits template-not-found on stale commitMat -> closes & refreshes ONCE.
		repl1, chg1, err := state.applyCommitRebase(1, doc2New)
		if err != nil || !chg1 || len(repl1) == 0 {
			t.Fatalf("applyCommitRebase(1): chg=%v len=%d err=%v", chg1, len(repl1), err)
		}
		// Row 2 reuses the refreshed commitMat without another open or refresh!
		repl2, chg2, err := state.applyCommitRebase(2, doc3New)
		if err != nil || !chg2 || len(repl2) == 0 {
			t.Fatalf("applyCommitRebase(2): chg=%v len=%d err=%v", chg2, len(repl2), err)
		}

		if got := sqlRCCommitRebaseMaterializerRefreshes.Load() - refreshesBefore; got != 1 {
			t.Fatalf("commitMat refreshes=%d want 1", got)
		}
		if got := sqlRCCommitRebaseMaterializerOpens.Load() - opensBefore; got != 2 {
			t.Fatalf("commitMat opens=%d want 2 (initial + 1 refresh)", got)
		}
		if got := sqlRCCommitRebaseMaterializerReuses.Load() - reusesBefore; got != 2 {
			t.Fatalf("commitMat reuses=%d want 2 (row 1 initial + row 2 refreshed)", got)
		}
		if got := sqlRCCommitRebaseMaterializerCloses.Load() - closesBefore; got != 1 {
			t.Fatalf("commitMat closes=%d want 1 before closeCommitResources", got)
		}
		if regLen := txMatRegistryLen(); regLen != 0 {
			t.Fatalf("commitMat must not register in txMatRegistry, got len=%d", regLen)
		}

		for idx, pair := range []struct {
			id   []byte
			repl []byte
		}{{id2, repl1}, {id3, repl2}} {
			nt, err := extractSchemaTupleFromTxDoc(col, collections.DocumentFormatTemplateV1, pair.repl, nil, false, pair.id, schema)
			if err != nil {
				t.Fatalf("extractSchemaTupleFromTxDoc(%d): %v", idx, err)
			}
			if nt[1].I64 != 777 {
				t.Fatalf("row %d val=%d want 777", idx, nt[1].I64)
			}
		}

		state.closeCommitResources()
		if state.commitMat != nil {
			t.Fatalf("closeCommitResources left non-nil commitMat")
		}
		if got := sqlRCCommitRebaseMaterializerCloses.Load() - closesBefore; got != 2 {
			t.Fatalf("commitMat closes after closeCommitResources=%d want 2", got)
		}
		// Idempotent second close must be a no-op.
		state.closeCommitResources()
		if got := sqlRCCommitRebaseMaterializerCloses.Load() - closesBefore; got != 2 {
			t.Fatalf("second closeCommitResources incremented closes to %d", got)
		}
	})

	t.Run("CommitMatNotOpenedOnNullIncNoOp", func(t *testing.T) {
		// Regression test for PR #1515 autoreview finding: when a concurrent
		// update sets an incremented field to NULL before commit rebase runs,
		// filterTemplateV1IncOpsForRawDocWithProj turns the row into a no-op
		// without eagerly opening a budget-charged commitMat.
		if _, err := db.ExecContext(ctx, `CREATE TABLE w12_1_null_inc (id BIGINT PRIMARY KEY, val BIGINT, note TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE w12_1_null_inc: %v", err)
		}
		col, err := mgr.OpenCollection("w12_1_null_inc")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		schema := col.Meta().Options.RowSchema
		pkCol, _, _ := rowSchemaPKColWithIndex(schema)
		valCol, _ := rowSchemaColumnByName(schema, "val")
		id1, err := EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: 1})
		if err != nil {
			t.Fatal(err)
		}
		id2, err := EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: 2})
		if err != nil {
			t.Fatal(err)
		}
		nullDoc, err := collections.EncodeTemplateV1Document([]string{"id", "val", "note"}, []any{int64(1), nil, "became-null"})
		if err != nil {
			t.Fatalf("EncodeTemplateV1Document(null): %v", err)
		}
		liveDoc, err := collections.EncodeTemplateV1Document([]string{"id", "val", "note"}, []any{int64(2), int64(50), "non-null"})
		if err != nil {
			t.Fatalf("EncodeTemplateV1Document(live): %v", err)
		}
		if _, err := col.Insert(id1, nullDoc); err != nil {
			t.Fatalf("Insert id1: %v", err)
		}
		if _, err := col.Insert(id2, liveDoc); err != nil {
			t.Fatalf("Insert id2: %v", err)
		}
		storedNull, found, err := col.GetInto(id1, nil)
		if err != nil || !found {
			t.Fatalf("GetInto id1: found=%v err=%v", found, err)
		}
		storedLive, found, err := col.GetInto(id2, nil)
		if err != nil || !found {
			t.Fatalf("GetInto id2: found=%v err=%v", found, err)
		}

		state := &sqlRCRebaseBatchState{
			rebaseCtx: ctx,
			mgr:       mgr,
			col:       col,
			schema:    schema,
			tableName: "w12_1_null_inc",
			targetIDs: [][]byte{id1, id2},
			single: []compiledUpdateOp{{
				Path:     "val",
				Kind:     updateOpInc,
				DeltaI64: 5,
				RowCol:   &valCol,
			}},
			format:     collections.DocumentFormatTemplateV1,
			ownStmtMat: true,
			incPaths:   []string{"val"},
		}
		defer state.closeCommitResources()

		opensBefore := sqlRCCommitRebaseMaterializerOpens.Load()
		repl0, chg0, err := state.applyCommitRebase(0, storedNull)
		if err != nil || chg0 || repl0 != nil {
			t.Fatalf("applyCommitRebase(null row) = (len=%d, chg=%v, err=%v), want (0, false, nil)", len(repl0), chg0, err)
		}
		if state.commitMat != nil || sqlRCCommitRebaseMaterializerOpens.Load() != opensBefore {
			t.Fatalf("expected commitMat NOT opened for NULL $inc no-op: commitMat=%v opensDelta=%d",
				state.commitMat != nil, sqlRCCommitRebaseMaterializerOpens.Load()-opensBefore)
		}

		// Subsequent non-NULL row opens commitMat lazily once and patches cleanly.
		repl1, chg1, err := state.applyCommitRebase(1, storedLive)
		if err != nil || !chg1 || len(repl1) == 0 {
			t.Fatalf("applyCommitRebase(live row): chg=%v len=%d err=%v", chg1, len(repl1), err)
		}
		if state.commitMat == nil || sqlRCCommitRebaseMaterializerOpens.Load()-opensBefore != 1 {
			t.Fatalf("expected commitMat opened lazily once on non-NULL row: opensDelta=%d",
				sqlRCCommitRebaseMaterializerOpens.Load()-opensBefore)
		}
		nt1, err := extractSchemaTupleFromTxDoc(col, collections.DocumentFormatTemplateV1, repl1, nil, false, id2, schema)
		if err != nil {
			t.Fatalf("extractSchemaTupleFromTxDoc: %v", err)
		}
		if nt1[1].I64 != 55 {
			t.Fatalf("rebased id=2 val=%d want 55", nt1[1].I64)
		}
	})

	t.Run("SingleRowUpdateDstZeroAliasing", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE w12_1_single_alias (id BIGINT PRIMARY KEY, val BIGINT NOT NULL CHECK (val >= 0), tag TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE w12_1_single_alias: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE TABLE w12_1_single_plain (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, tag TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE w12_1_single_plain: %v", err)
		}
		for i := 1; i <= 16; i++ {
			if _, err := db.ExecContext(ctx, `INSERT INTO w12_1_single_alias (id, val, tag) VALUES ($1, $2, $3)`, i, i*10, fmt.Sprintf("init-%02d", i)); err != nil {
				t.Fatalf("insert alias %d: %v", i, err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO w12_1_single_plain (id, val, tag) VALUES ($1, $2, $3)`, i, i*10, fmt.Sprintf("init-%02d", i)); err != nil {
				t.Fatalf("insert plain %d: %v", i, err)
			}
		}

		// Execute multiple single-row UPDATE statements inside a single transaction on BOTH
		// constrained (tx.Replace path) and unconstrained (tx.Update path) tables to verify
		// pooled single-row dst buffers NEVER alias across rows.
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelSerializable})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		for i := 1; i <= 16; i++ {
			if _, err := tx.ExecContext(ctx, `UPDATE w12_1_single_plain SET val = $1, tag = $2 WHERE id = $3`, i*100+7, fmt.Sprintf("plain-%02d", i), i); err != nil {
				_ = tx.Rollback()
				t.Fatalf("UPDATE plain %d: %v", i, err)
			}
			if _, err := tx.ExecContext(ctx, `UPDATE w12_1_single_alias SET val = $1, tag = $2 WHERE id = $3`, i*200+9, fmt.Sprintf("alias-%02d", i), i); err != nil {
				_ = tx.Rollback()
				t.Fatalf("UPDATE alias %d: %v", i, err)
			}
		}
		// RYOW check before commit.
		for i := 1; i <= 16; i++ {
			var v int64
			var tag string
			if err := tx.QueryRowContext(ctx, `SELECT val, tag FROM w12_1_single_plain WHERE id = $1`, i).Scan(&v, &tag); err != nil {
				_ = tx.Rollback()
				t.Fatalf("RYOW plain %d: %v", i, err)
			}
			if v != int64(i*100+7) || tag != fmt.Sprintf("plain-%02d", i) {
				_ = tx.Rollback()
				t.Fatalf("RYOW plain %d = (%d, %q), want (%d, plain-%02d)", i, v, tag, i*100+7, i)
			}
			if err := tx.QueryRowContext(ctx, `SELECT val, tag FROM w12_1_single_alias WHERE id = $1`, i).Scan(&v, &tag); err != nil {
				_ = tx.Rollback()
				t.Fatalf("RYOW alias %d: %v", i, err)
			}
			if v != int64(i*200+9) || tag != fmt.Sprintf("alias-%02d", i) {
				_ = tx.Rollback()
				t.Fatalf("RYOW alias %d = (%d, %q), want (%d, alias-%02d)", i, v, tag, i*200+9, i)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		// Post-commit verification.
		for i := 1; i <= 16; i++ {
			var v int64
			var tag string
			if err := db.QueryRowContext(ctx, `SELECT val, tag FROM w12_1_single_plain WHERE id = $1`, i).Scan(&v, &tag); err != nil {
				t.Fatalf("post plain %d: %v", i, err)
			}
			if v != int64(i*100+7) || tag != fmt.Sprintf("plain-%02d", i) {
				t.Fatalf("post plain %d = (%d, %q)", i, v, tag)
			}
			if err := db.QueryRowContext(ctx, `SELECT val, tag FROM w12_1_single_alias WHERE id = $1`, i).Scan(&v, &tag); err != nil {
				t.Fatalf("post alias %d: %v", i, err)
			}
			if v != int64(i*200+9) || tag != fmt.Sprintf("alias-%02d", i) {
				t.Fatalf("post alias %d = (%d, %q)", i, v, tag)
			}
		}
	})
}

func TestW12_1_RCCommitRebaseGeneratedColumnRefreshesAndReusesCommitMat(t *testing.T) {
	owner, mgr, _, db := w10_4_openNativeCOWDB(t)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w12_1_gen_refresh (
		id BIGINT PRIMARY KEY,
		val BIGINT NOT NULL,
		extra BIGINT,
		doubled BIGINT GENERATED ALWAYS AS (val * 2) STORED,
		note TEXT,
		extra_tag TEXT
	)`); err != nil {
		t.Fatalf("CREATE TABLE w12_1_gen_refresh: %v", err)
	}

	col, err := mgr.OpenCollection("w12_1_gen_refresh")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	schema := col.Meta().Options.RowSchema
	pkCol, _, _ := rowSchemaPKColWithIndex(schema)
	valCol, _ := rowSchemaColumnByName(schema, "val")
	extraCol, _ := rowSchemaColumnByName(schema, "extra")
	doubledIdx := -1
	valIdx := -1
	for i, c := range schema.Columns {
		switch c.Name {
		case "val":
			valIdx = i
		case "doubled":
			doubledIdx = i
		}
	}
	if valIdx < 0 || doubledIdx < 0 {
		t.Fatalf("expected val/doubled columns in schema, got valIdx=%d doubledIdx=%d", valIdx, doubledIdx)
	}

	encodeID := func(n int64) []byte {
		t.Helper()
		b, encErr := EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: n})
		if encErr != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(%d): %v", n, encErr)
		}
		return b
	}

	t.Run("Pass1TemplateNotFoundRefreshesAndReusesCommitMat", func(t *testing.T) {
		id1, id2, id3 := encodeID(1), encodeID(2), encodeID(3)
		for _, pair := range []struct {
			id  []byte
			num int64
		}{{id1, 1}, {id2, 2}, {id3, 3}} {
			seedDoc, encErr := collections.EncodeTemplateV1Document(
				[]string{"id", "val", "extra", "doubled"},
				[]any{pair.num, int64(10), nil, int64(20)},
			)
			if encErr != nil {
				t.Fatalf("EncodeTemplateV1Document(%d): %v", pair.num, encErr)
			}
			if _, insErr := col.Insert(pair.id, seedDoc); insErr != nil {
				t.Fatalf("col.Insert(%d): %v", pair.num, insErr)
			}
		}
		doc1, found, err := col.GetInto(id1, nil)
		if err != nil || !found {
			t.Fatalf("GetInto id1: found=%v err=%v", found, err)
		}

		state := &sqlRCRebaseBatchState{
			rebaseCtx: ctx,
			mgr:       mgr,
			col:       col,
			schema:    schema,
			tableName: "w12_1_gen_refresh",
			targetIDs: [][]byte{id1, id2, id3},
			single: []compiledUpdateOp{{
				Path:   "val",
				Kind:   updateOpSet,
				Val:    query.Int64Value(777),
				RowCol: &valCol,
			}},
			format:          collections.DocumentFormatTemplateV1,
			ownStmtMat:      true,
			commitPatchSlab: newSQLPatchDocSlab(3),
		}
		defer state.closeCommitResources()

		opensBefore := sqlRCCommitRebaseMaterializerOpens.Load()
		reusesBefore := sqlRCCommitRebaseMaterializerReuses.Load()
		refreshesBefore := sqlRCCommitRebaseMaterializerRefreshes.Load()
		closesBefore := sqlRCCommitRebaseMaterializerCloses.Load()

		// Row 0 opens commitMat at snapshot T1 (4-field template) and patches val + doubled.
		repl0, chg0, err := state.applyCommitRebase(0, doc1)
		if err != nil || !chg0 || len(repl0) == 0 {
			t.Fatalf("applyCommitRebase(0): chg=%v len=%d err=%v", chg0, len(repl0), err)
		}
		if state.commitMat == nil {
			t.Fatalf("expected commitMat != nil after row 0")
		}

		// Replace rows 2 and 3 with a brand-new 5-field template (adding note) AFTER commitMat opened.
		for _, pair := range []struct {
			id  []byte
			num int64
		}{{id2, 2}, {id3, 3}} {
			newDoc, encErr := collections.EncodeTemplateV1Document(
				[]string{"id", "val", "extra", "doubled", "note"},
				[]any{pair.num, int64(25), nil, int64(50), "new-shape-p1"},
			)
			if encErr != nil {
				t.Fatalf("EncodeTemplateV1Document(%d): %v", pair.num, encErr)
			}
			if _, repErr := col.Replace(pair.id, newDoc); repErr != nil {
				t.Fatalf("col.Replace(%d): %v", pair.num, repErr)
			}
		}
		doc2New, found, err := col.GetInto(id2, nil)
		if err != nil || !found {
			t.Fatalf("GetInto id2: found=%v err=%v", found, err)
		}
		doc3New, found, err := col.GetInto(id3, nil)
		if err != nil || !found {
			t.Fatalf("GetInto id3: found=%v err=%v", found, err)
		}

		// Row 1 hits template-not-found on stale commitMat in Pass 1 -> refreshes commitMat ONCE.
		repl1, chg1, err := state.applyCommitRebase(1, doc2New)
		if err != nil || !chg1 || len(repl1) == 0 {
			t.Fatalf("applyCommitRebase(1): chg=%v len=%d err=%v", chg1, len(repl1), err)
		}
		// Row 2 MUST reuse the refreshed commitMat without another open or refresh!
		repl2, chg2, err := state.applyCommitRebase(2, doc3New)
		if err != nil || !chg2 || len(repl2) == 0 {
			t.Fatalf("applyCommitRebase(2): chg=%v len=%d err=%v", chg2, len(repl2), err)
		}

		if got := sqlRCCommitRebaseMaterializerRefreshes.Load() - refreshesBefore; got != 1 {
			t.Fatalf("Pass1 commitMat refreshes=%d want 1", got)
		}
		if got := sqlRCCommitRebaseMaterializerOpens.Load() - opensBefore; got != 2 {
			t.Fatalf("Pass1 commitMat opens=%d want 2 (initial + 1 refresh)", got)
		}
		if got := sqlRCCommitRebaseMaterializerReuses.Load() - reusesBefore; got != 2 {
			t.Fatalf("Pass1 commitMat reuses=%d want 2 (row 1 stale attempt + row 2 refreshed reuse)", got)
		}
		if got := sqlRCCommitRebaseMaterializerCloses.Load() - closesBefore; got != 1 {
			t.Fatalf("Pass1 commitMat closes=%d want 1 before releaseCommitReaders", got)
		}

		// Releasing commit readers before write replay must close commitMat while
		// leaving slab-backed returned document bytes 100% valid.
		state.releaseCommitReaders()
		if state.commitMat != nil {
			t.Fatalf("releaseCommitReaders left non-nil commitMat")
		}
		if got := sqlRCCommitRebaseMaterializerCloses.Load() - closesBefore; got != 2 {
			t.Fatalf("Pass1 commitMat closes after releaseCommitReaders=%d want 2", got)
		}
		for idx, pair := range []struct {
			id   []byte
			repl []byte
		}{{id1, repl0}, {id2, repl1}, {id3, repl2}} {
			nt, err := extractSchemaTupleFromTxDoc(col, collections.DocumentFormatTemplateV1, pair.repl, nil, false, pair.id, schema)
			if err != nil {
				t.Fatalf("extractSchemaTupleFromTxDoc(%d): %v", idx, err)
			}
			if nt[valIdx].I64 != 777 || nt[doubledIdx].I64 != 1554 {
				t.Fatalf("row %d = (val=%d, doubled=%d), want (777, 1554)", idx, nt[valIdx].I64, nt[doubledIdx].I64)
			}
		}
	})

	t.Run("Pass2TemplateNotFoundRefreshesAndReusesCommitMat", func(t *testing.T) {
		// Pass 1 is a NULL $inc no-op on nullable `extra`, leaving baseDoc as the
		// raw stored document so Pass 2 (generated column update for `doubled`)
		// directly encounters template-not-found on the stale commitMat.
		id1, id2, id3 := encodeID(101), encodeID(102), encodeID(103)
		for _, pair := range []struct {
			id  []byte
			num int64
			val int64
		}{{id1, 101, 11}, {id2, 102, 22}, {id3, 103, 33}} {
			seedDoc, encErr := collections.EncodeTemplateV1Document(
				[]string{"id", "val", "extra", "doubled"},
				[]any{pair.num, pair.val, nil, int64(0)},
			)
			if encErr != nil {
				t.Fatalf("EncodeTemplateV1Document(%d): %v", pair.num, encErr)
			}
			if _, insErr := col.Insert(pair.id, seedDoc); insErr != nil {
				t.Fatalf("col.Insert(%d): %v", pair.num, insErr)
			}
		}
		doc1, found, err := col.GetInto(id1, nil)
		if err != nil || !found {
			t.Fatalf("GetInto id1: found=%v err=%v", found, err)
		}

		state := &sqlRCRebaseBatchState{
			rebaseCtx: ctx,
			mgr:       mgr,
			col:       col,
			schema:    schema,
			tableName: "w12_1_gen_refresh",
			targetIDs: [][]byte{id1, id2, id3},
			single: []compiledUpdateOp{{
				Path:     "extra",
				Kind:     updateOpInc,
				DeltaI64: 5,
				RowCol:   &extraCol,
			}},
			format:          collections.DocumentFormatTemplateV1,
			ownStmtMat:      true,
			commitPatchSlab: newSQLPatchDocSlab(3),
		}
		defer state.closeCommitResources()

		opensBefore := sqlRCCommitRebaseMaterializerOpens.Load()
		reusesBefore := sqlRCCommitRebaseMaterializerReuses.Load()
		refreshesBefore := sqlRCCommitRebaseMaterializerRefreshes.Load()
		closesBefore := sqlRCCommitRebaseMaterializerCloses.Load()

		// Row 0: Pass 1 skips NULL $inc without opening commitMat; Pass 2 lazily
		// opens commitMat at snapshot T1 and updates doubled = 22.
		repl0, chg0, err := state.applyCommitRebase(0, doc1)
		if err != nil || !chg0 || len(repl0) == 0 {
			t.Fatalf("Pass2 applyCommitRebase(0): chg=%v len=%d err=%v", chg0, len(repl0), err)
		}
		if state.commitMat == nil {
			t.Fatalf("expected commitMat != nil after Pass 2 on row 0")
		}

		// Replace rows 102 and 103 with a brand-new 6-field template AFTER commitMat opened.
		for _, pair := range []struct {
			id  []byte
			num int64
			val int64
		}{{id2, 102, 41}, {id3, 103, 52}} {
			newDoc, encErr := collections.EncodeTemplateV1Document(
				[]string{"id", "val", "extra", "doubled", "note", "extra_tag"},
				[]any{pair.num, pair.val, nil, int64(0), "new-shape-p2", "v2"},
			)
			if encErr != nil {
				t.Fatalf("EncodeTemplateV1Document(%d): %v", pair.num, encErr)
			}
			if _, repErr := col.Replace(pair.id, newDoc); repErr != nil {
				t.Fatalf("col.Replace(%d): %v", pair.num, repErr)
			}
		}
		doc2New, found, err := col.GetInto(id2, nil)
		if err != nil || !found {
			t.Fatalf("GetInto id2: found=%v err=%v", found, err)
		}
		doc3New, found, err := col.GetInto(id3, nil)
		if err != nil || !found {
			t.Fatalf("GetInto id3: found=%v err=%v", found, err)
		}

		// Row 1: Pass 1 is a NULL $inc no-op; Pass 2 hits template-not-found on stale
		// commitMat -> propagates -> applyCommitRebase refreshes commitMat ONCE!
		repl1, chg1, err := state.applyCommitRebase(1, doc2New)
		if err != nil || !chg1 || len(repl1) == 0 {
			t.Fatalf("Pass2 applyCommitRebase(1): chg=%v len=%d err=%v", chg1, len(repl1), err)
		}
		// Row 2: Pass 2 MUST reuse the refreshed commitMat!
		repl2, chg2, err := state.applyCommitRebase(2, doc3New)
		if err != nil || !chg2 || len(repl2) == 0 {
			t.Fatalf("Pass2 applyCommitRebase(2): chg=%v len=%d err=%v", chg2, len(repl2), err)
		}

		if got := sqlRCCommitRebaseMaterializerRefreshes.Load() - refreshesBefore; got != 1 {
			t.Fatalf("Pass2 commitMat refreshes=%d want 1", got)
		}
		if got := sqlRCCommitRebaseMaterializerOpens.Load() - opensBefore; got != 2 {
			t.Fatalf("Pass2 commitMat opens=%d want 2", got)
		}
		if got := sqlRCCommitRebaseMaterializerReuses.Load() - reusesBefore; got != 2 {
			t.Fatalf("Pass2 commitMat reuses=%d want 2", got)
		}
		if got := sqlRCCommitRebaseMaterializerCloses.Load() - closesBefore; got != 1 {
			t.Fatalf("Pass2 commitMat closes=%d want 1 before closeCommitResources", got)
		}

		for idx, pair := range []struct {
			id          []byte
			repl        []byte
			wantDoubled int64
		}{{id1, repl0, 22}, {id2, repl1, 82}, {id3, repl2, 104}} {
			nt, err := extractSchemaTupleFromTxDoc(col, collections.DocumentFormatTemplateV1, pair.repl, nil, false, pair.id, schema)
			if err != nil {
				t.Fatalf("extractSchemaTupleFromTxDoc(%d): %v", idx, err)
			}
			if nt[doubledIdx].I64 != pair.wantDoubled {
				t.Fatalf("row %d doubled=%d want %d", idx, nt[doubledIdx].I64, pair.wantDoubled)
			}
		}

		state.closeCommitResources()
		if got := sqlRCCommitRebaseMaterializerCloses.Load() - closesBefore; got != 2 {
			t.Fatalf("Pass2 commitMat closes after closeCommitResources=%d want 2", got)
		}
	})

	t.Run("EndToEndSQLUnindexedGeneratedColumnRCCommitRebase", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE w12_1_gen_e2e (
			id BIGINT PRIMARY KEY,
			val BIGINT NOT NULL,
			doubled BIGINT GENERATED ALWAYS AS (val * 2) STORED,
			note TEXT
		)`); err != nil {
			t.Fatalf("CREATE TABLE w12_1_gen_e2e: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE TABLE w12_1_gen_audit (id BIGINT PRIMARY KEY)`); err != nil {
			t.Fatalf("CREATE TABLE w12_1_gen_audit: %v", err)
		}
		const n = 16
		ids := make([]int, n)
		d1 := make([]int64, n)
		d2 := make([]int64, n)
		for i := 0; i < n; i++ {
			ids[i] = i + 1
			d1[i] = 3
			d2[i] = 7
			if _, err := db.ExecContext(ctx, `INSERT INTO w12_1_gen_e2e (id, val, note) VALUES ($1, $2, $3)`, i+1, 100, "seed"); err != nil {
				t.Fatalf("seed %d: %v", i+1, err)
			}
		}

		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 BeginTx: %v", err)
		}
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			_ = tx1.Rollback()
			t.Fatalf("tx2 BeginTx: %v", err)
		}
		// Partial conflict: tx1 updates only the first half of the batch, while tx2 updates all rows.
		if _, err := tx1.ExecContext(ctx, w12_1_buildUpdateValuesSQL("w12_1_gen_e2e", ids[:n/2], d1[:n/2])); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx1 UPDATE: %v", err)
		}
		if _, err := tx2.ExecContext(ctx, w12_1_buildUpdateValuesSQL("w12_1_gen_e2e", ids, d2)); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx2 UPDATE: %v", err)
		}
		if err := tx1.Commit(); err != nil {
			_ = tx2.Rollback()
			t.Fatalf("tx1 Commit: %v", err)
		}
		// 2nd statement triggers RefreshSnapshot() so tx2.Commit() uses batch-owned commitMat.
		if _, err := tx2.ExecContext(ctx, `INSERT INTO w12_1_gen_audit (id) VALUES (1)`); err != nil {
			_ = tx2.Rollback()
			t.Fatalf("tx2 INSERT audit: %v", err)
		}

		opensBefore := sqlRCCommitRebaseMaterializerOpens.Load()
		reusesBefore := sqlRCCommitRebaseMaterializerReuses.Load()
		closesBefore := sqlRCCommitRebaseMaterializerCloses.Load()

		if err := tx2.Commit(); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}

		if got := sqlRCCommitRebaseMaterializerOpens.Load() - opensBefore; got != 1 {
			t.Fatalf("e2e gen commitMat opens=%d want 1", got)
		}
		if got := sqlRCCommitRebaseMaterializerReuses.Load() - reusesBefore; got != n/2-1 {
			t.Fatalf("e2e gen commitMat reuses=%d want %d", got, n/2-1)
		}
		if got := sqlRCCommitRebaseMaterializerCloses.Load() - closesBefore; got != 1 {
			t.Fatalf("e2e gen commitMat closes=%d want 1", got)
		}
		if views := w10_4_cowStatUint64(t, owner, "treedb.cache.cow.views"); views != 0 {
			t.Fatalf("post-commit cow.views=%d want 0", views)
		}
		for i, id := range ids {
			var gotVal, gotDoubled int64
			if err := db.QueryRowContext(ctx, `SELECT val, doubled FROM w12_1_gen_e2e WHERE id = $1`, id).Scan(&gotVal, &gotDoubled); err != nil {
				t.Fatalf("SELECT id=%d: %v", id, err)
			}
			wantVal := int64(107)
			if i < n/2 {
				wantVal = 110
			}
			if gotVal != wantVal || gotDoubled != wantVal*2 {
				t.Fatalf("id=%d got (%d, %d) want (%d, %d)", id, gotVal, gotDoubled, wantVal, wantVal*2)
			}
		}
	})
}
