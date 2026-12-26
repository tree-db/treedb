package sql

import (
	"context"
	stdsql "database/sql"
	"testing"

	"treedb.dev/collections"
)

func BenchmarkW12_1_RCCommitRebaseBatch1024(b *testing.B) {
	_, mgr, _, db := w10_4_openNativeCOWDB(b)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w12_1_bench_rc (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, tag TEXT)`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	col, err := mgr.OpenCollection("w12_1_bench_rc")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	schema := col.Meta().Options.RowSchema
	pkCol, _, _ := rowSchemaPKColWithIndex(schema)
	valCol, _ := rowSchemaColumnByName(schema, "val")

	const batchSize = 1024
	targetIDs := make([][]byte, batchSize)
	docs := make([][]byte, batchSize)
	seedTx, err := db.BeginTx(ctx, nil)
	if err != nil {
		b.Fatalf("seed BeginTx: %v", err)
	}
	for i := 0; i < batchSize; i++ {
		id := int64(i + 1)
		if _, err := seedTx.ExecContext(ctx, `INSERT INTO w12_1_bench_rc (id, val, tag) VALUES ($1, $2, $3)`, id, 1000, "bench"); err != nil {
			_ = seedTx.Rollback()
			b.Fatalf("seed INSERT %d: %v", id, err)
		}
	}
	if err := seedTx.Commit(); err != nil {
		b.Fatalf("seed Commit: %v", err)
	}
	for i := 0; i < batchSize; i++ {
		rawID, encErr := EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: int64(i + 1)})
		if encErr != nil {
			b.Fatalf("EncodeRowPrimaryKeyID(%d): %v", i+1, encErr)
		}
		doc, found, getErr := col.GetInto(rawID, nil)
		if getErr != nil || !found {
			b.Fatalf("GetInto(%d): found=%v err=%v", i+1, found, getErr)
		}
		targetIDs[i] = rawID
		docs[i] = doc
	}

	singleOps := []compiledUpdateOp{{
		Path:     "val",
		Kind:     updateOpInc,
		DeltaI64: 1,
		RowCol:   &valCol,
	}}
	incPaths := []string{"val"}

	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		state := &sqlRCRebaseBatchState{
			rebaseCtx:       ctx,
			mgr:             mgr,
			col:             col,
			schema:          schema,
			tableName:       "w12_1_bench_rc",
			targetIDs:       targetIDs,
			single:          singleOps,
			format:          collections.DocumentFormatTemplateV1,
			ownStmtMat:      true,
			incPaths:        incPaths,
			commitPatchSlab: newSQLPatchDocSlab(batchSize),
		}
		for i := 0; i < batchSize; i++ {
			repl, chg, aErr := state.applyCommitRebase(i, docs[i])
			if aErr != nil || !chg || len(repl) == 0 {
				state.closeCommitResources()
				b.Fatalf("applyCommitRebase(%d): chg=%v len=%d err=%v", i, chg, len(repl), aErr)
			}
		}
		state.closeCommitResources()
	}
}

func BenchmarkW12_1_SingleRowTemplateV1Patch(b *testing.B) {
	_, _, _, db := w10_4_openNativeCOWDB(b)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w12_1_bench_single (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, tag TEXT)`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	const numRows = 256
	seedTx, err := db.BeginTx(ctx, nil)
	if err != nil {
		b.Fatalf("seed BeginTx: %v", err)
	}
	for i := 1; i <= numRows; i++ {
		if _, err := seedTx.ExecContext(ctx, `INSERT INTO w12_1_bench_single (id, val, tag) VALUES ($1, $2, $3)`, i, 1000, "bench"); err != nil {
			_ = seedTx.Rollback()
			b.Fatalf("seed INSERT %d: %v", i, err)
		}
	}
	if err := seedTx.Commit(); err != nil {
		b.Fatalf("seed Commit: %v", err)
	}

	b.Run("ReadCommittedPointInc", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			id := (i % numRows) + 1
			tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				b.Fatalf("BeginTx: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `UPDATE w12_1_bench_single SET val = val + 1 WHERE id = $1`, id); err != nil {
				_ = tx.Rollback()
				b.Fatalf("UPDATE: %v", err)
			}
			if err := tx.Commit(); err != nil {
				b.Fatalf("Commit: %v", err)
			}
		}
	})

	b.Run("SerializablePointSet", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			id := (i % numRows) + 1
			tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelSerializable})
			if err != nil {
				b.Fatalf("BeginTx: %v", err)
			}
			if _, err := tx.ExecContext(ctx, `UPDATE w12_1_bench_single SET val = $1 WHERE id = $2`, int64(1000+i), id); err != nil {
				_ = tx.Rollback()
				b.Fatalf("UPDATE: %v", err)
			}
			if err := tx.Commit(); err != nil {
				b.Fatalf("Commit: %v", err)
			}
		}
	})
}
