package sql

import (
	"context"
	"fmt"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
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

func TestDocLiteralPath_ArrowChainPathBytesScaleLinearly(t *testing.T) {
	measurePathBytes := func(depth int) int {
		var b strings.Builder
		b.WriteString("SELECT payload")
		for i := 0; i < depth; i++ {
			fmt.Fprintf(&b, "->'k%03d'", i)
		}
		b.WriteString("->>'leaf' FROM items")
		stmt, err := Parse(b.String())
		if err != nil {
			t.Fatalf("Parse(depth=%d): %v", depth, err)
		}
		sel := stmt.(*SelectStmt)
		c := &selectCompiler{
			stmt: sel,
			meta: collections.CollectionMeta{Name: "items"},
		}
		expr, err := c.lowerExpr(sel.Select[0].Expr, false)
		if err != nil {
			t.Fatalf("lowerExpr(depth=%d): %v", depth, err)
		}
		var totalBytes int
		var walk func(e *query.Expr)
		walk = func(e *query.Expr) {
			if e == nil {
				return
			}
			totalBytes += len(e.Path)
			if e.Lit.Kind == query.KindString {
				totalBytes += len(e.Lit.Bytes)
			}
			walk(e.Left)
			walk(e.Right)
			for _, a := range e.Args {
				walk(a)
			}
		}
		walk(expr)
		return totalBytes
	}

	b16 := measurePathBytes(16)
	b128 := measurePathBytes(128)
	// 8x chain length must scale linearly (~8x), nowhere near quadratic (~64x).
	if b128 > b16*12 {
		t.Fatalf("lowered arrow chain path bytes grew super-linearly: depth=16 -> %d bytes, depth=128 -> %d bytes (ratio %.1fx)", b16, b128, float64(b128)/float64(b16))
	}
}
