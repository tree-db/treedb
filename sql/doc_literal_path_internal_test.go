package sql

import (
	"context"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestDocLiteralPath_RowSchemaTxConstraintAndReloadEncodeBackslashColumn(t *testing.T) {
	ctx := context.Background()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open native owner: %v", err)
	}
	t.Cleanup(func() { _ = owner.Close() })
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	t.Cleanup(func() { _ = mgr.Close() })

	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: `a\b`, Type: collections.RowColString},
		},
	}
	meta, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "bs_row_parent",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineRow,
			DocumentFormat: collections.DocumentFormatTemplateV1,
			RowSchema:      schema,
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// 1. Directly exercise extractSchemaTupleFromTxDoc with a staged TemplateV1
	// JSON document containing literal backslash column `a\b` (as reached during
	// transactional FK/CHECK validation of staged rows).
	stagedJSON := []byte(`{"id":1,"a\\b":"parent_val"}`)
	tuple, err := extractSchemaTupleFromTxDoc(col, collections.DocumentFormatTemplateV1, nil, stagedJSON, true, []byte("1"), schema)
	if err != nil {
		t.Fatalf("extractSchemaTupleFromTxDoc(staged TemplateV1): %v", err)
	}
	if len(tuple) != 2 || tuple[0].I64 != 1 || string(tuple[1].Bytes) != "parent_val" {
		t.Fatalf("extractSchemaTupleFromTxDoc staged tuple = %+v, want (1, parent_val)", tuple)
	}

	// 2. Also verify extractRowSchemaValuesFromTx on a staged TemplateV1 row inside a native tx.
	tx, err := mgr.BeginTransaction(collections.TransactionOptions{})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()
	if _, err := tx.Insert(meta.Name, []byte("1"), stagedJSON); err != nil {
		t.Fatalf("tx.Insert: %v", err)
	}
	stagedMap := map[string]map[string][]byte{
		meta.Name: {"1": stagedJSON},
	}
	ids, rows, err := extractRowSchemaValuesFromTx(ctx, col, tx, stagedMap, meta.Name, *meta)
	if err != nil {
		t.Fatalf("extractRowSchemaValuesFromTx: %v", err)
	}
	if len(ids) != 1 || len(rows) != 1 || len(rows[0]) != 2 || rows[0][1].String != "parent_val" {
		t.Fatalf("extractRowSchemaValuesFromTx = ids:%d rows:%+v, want 1 row with a\\b=parent_val", len(ids), rows)
	}
}
