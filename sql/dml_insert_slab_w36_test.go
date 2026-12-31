package sql

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestW36_InsertInTxPooledSlabIsolationAndOversized(t *testing.T) {
	ctx := context.Background()

	for _, fm := range docPKTestFormats {
		if fm.docFmt == collections.DocumentFormatBSON {
			continue
		}
		t.Run(fm.name, func(t *testing.T) {
			db, conn, cleanup := openDocPKTestDB(t)
			defer cleanup()

			ddl := fmt.Sprintf(`CREATE TABLE w36_items (id BIGINT PRIMARY KEY, body TEXT NOT NULL, amt BIGINT NOT NULL) ENGINE = document%s`, fm.withOpt)
			if _, err := db.ExecContext(ctx, ddl); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}

			// Batch 1: multi-row insert mixing tiny, medium, and oversized (>4096 B) docs.
			bodies1 := []string{
				"a",
				"second-row",
				strings.Repeat("m", 3000),
				strings.Repeat("L", 5000),
				"tail-row",
			}
			tx1, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx 1: %v", err)
			}
			var sb strings.Builder
			sb.WriteString("INSERT INTO w36_items (id, body, amt) VALUES ")
			for i, b := range bodies1 {
				if i > 0 {
					sb.WriteByte(',')
				}
				fmt.Fprintf(&sb, "(%d, '%s', %d)", i+1, b, (i+1)*10)
			}
			if _, err := tx1.ExecContext(ctx, sb.String()); err != nil {
				_ = tx1.Rollback()
				t.Fatalf("INSERT batch 1: %v", err)
			}
			// Second INSERT inside the SAME tx must not mutate staged rows from batch 1.
			if _, err := tx1.ExecContext(ctx, "INSERT INTO w36_items (id, body, amt) VALUES (101, 'same-tx-1', 1010), (102, 'same-tx-2', 1020)"); err != nil {
				_ = tx1.Rollback()
				t.Fatalf("INSERT batch 1b: %v", err)
			}
			if err := tx1.Commit(); err != nil {
				t.Fatalf("Commit 1: %v", err)
			}

			// Batch 2: overwrite slab contents in a second transaction with different lengths.
			tx2, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx 2: %v", err)
			}
			bodies2 := []string{
				strings.Repeat("z", 120),
				strings.Repeat("q", 4500),
				"short-after-big",
			}
			sb.Reset()
			sb.WriteString("INSERT INTO w36_items (id, body, amt) VALUES ")
			for i, b := range bodies2 {
				if i > 0 {
					sb.WriteByte(',')
				}
				fmt.Fprintf(&sb, "(%d, '%s', %d)", i+201, b, (i+201)*10)
			}
			if _, err := tx2.ExecContext(ctx, sb.String()); err != nil {
				_ = tx2.Rollback()
				t.Fatalf("INSERT batch 2: %v", err)
			}
			if err := tx2.Commit(); err != nil {
				t.Fatalf("Commit 2: %v", err)
			}

			// Batch 3: trigger a constraint error mid-batch (NOT NULL violation) and roll back;
			// subsequent commit must still observe a clean slab.
			tx3, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx 3: %v", err)
			}
			if _, err := tx3.ExecContext(ctx, "INSERT INTO w36_items (id, body, amt) VALUES (301, 'ok', 1), (302, NULL, 2)"); err == nil {
				_ = tx3.Rollback()
				t.Fatalf("expected NOT NULL error on batch 3")
			}
			_ = tx3.Rollback()

			if _, err := db.ExecContext(ctx, "INSERT INTO w36_items (id, body, amt) VALUES (401, 'after-err-1', 41), (402, 'after-err-2', 42)"); err != nil {
				t.Fatalf("INSERT batch 4: %v", err)
			}

			// Verify every single committed row matches exactly.
			want := map[int64]struct {
				body string
				amt  int64
			}{
				101: {"same-tx-1", 1010},
				102: {"same-tx-2", 1020},
				401: {"after-err-1", 41},
				402: {"after-err-2", 42},
			}
			for i, b := range bodies1 {
				want[int64(i+1)] = struct {
					body string
					amt  int64
				}{b, int64((i + 1) * 10)}
			}
			for i, b := range bodies2 {
				want[int64(i+201)] = struct {
					body string
					amt  int64
				}{b, int64((i + 201) * 10)}
			}

			rows, err := db.QueryContext(ctx, "SELECT id, body, amt FROM w36_items ORDER BY id")
			if err != nil {
				t.Fatalf("SELECT w36_items: %v", err)
			}
			defer rows.Close()
			gotCount := 0
			for rows.Next() {
				var id, amt int64
				var body string
				if err := rows.Scan(&id, &body, &amt); err != nil {
					t.Fatalf("Scan: %v", err)
				}
				w, ok := want[id]
				if !ok {
					t.Fatalf("unexpected row id=%d bodyLen=%d amt=%d", id, len(body), amt)
				}
				if body != w.body || amt != w.amt {
					t.Fatalf("row id=%d mismatch: got (len=%d, amt=%d), want (len=%d, amt=%d)",
						id, len(body), amt, len(w.body), w.amt)
				}
				gotCount++
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows.Err: %v", err)
			}
			if gotCount != len(want) {
				t.Fatalf("got %d rows, want %d", gotCount, len(want))
			}

			// Concurrent transactional multi-row inserts under -race.
			const (
				workers     = 4
				txPerWorker = 6
				rowsPerTx   = 8
			)
			var wg sync.WaitGroup
			errCh := make(chan error, workers)
			for w := range workers {
				wg.Add(1)
				go func(wid int) {
					defer wg.Done()
					for it := range txPerWorker {
						tx, err := db.BeginTx(ctx, nil)
						if err != nil {
							errCh <- fmt.Errorf("w%d it%d begin: %w", wid, it, err)
							return
						}
						var q strings.Builder
						q.WriteString("INSERT INTO w36_items (id, body, amt) VALUES ")
						base := 10000 + wid*1000 + it*100
						for r := range rowsPerTx {
							if r > 0 {
								q.WriteByte(',')
							}
							fmt.Fprintf(&q, "(%d, 'w%d_i%d_r%d', %d)", base+r, wid, it, r, base+r)
						}
						if _, err := tx.ExecContext(ctx, q.String()); err != nil {
							_ = tx.Rollback()
							errCh <- fmt.Errorf("w%d it%d exec: %w", wid, it, err)
							return
						}
						if err := tx.Commit(); err != nil {
							errCh <- fmt.Errorf("w%d it%d commit: %w", wid, it, err)
							return
						}
					}
				}(w)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("concurrent insert failed: %v", err)
			}

			// Confirm raw collection still exists and count matches.
			col, err := conn.mgr.OpenCollection("w36_items")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			var total int
			if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM w36_items").Scan(&total); err != nil {
				t.Fatalf("COUNT(*): %v", err)
			}
			wantTotal := len(want) + workers*txPerWorker*rowsPerTx
			if total != wantTotal {
				t.Fatalf("total rows = %d, want %d (format=%s)", total, wantTotal, col.StorageLayoutSummary().DocumentFormat)
			}
		})
	}
}

func TestW36_ReleasePooledInsertDocsSlabClearingAndCaps(t *testing.T) {
	dummyUT := &persistedUserType{Name: "my_enum", Kind: UserTypeEnum}

	// Retained path: all capacities within bounds, pointer/slice fields cleared.
	s := &pooledInsertDocsSlab{
		ids:                [][]byte{[]byte("id1"), []byte("id2")},
		docs:               [][]byte{[]byte(`{"a":1}`), []byte(`{"a":2}`)},
		usedRows:           2,
		docSlab:            make([]byte, 128, 1024),
		idSlab:             make([]byte, 32, 256),
		colDefs:            []collections.RowColumnDef{{Name: "a", Type: collections.RowColInt64}},
		colEnum:            []*persistedUserType{dummyUT},
		colMissingRequired: []bool{true},
		resolvedCols:       []string{"a"},
		insertToDC:         []int{0},
		nestedToDC:         []int{-1},
		provided:           []bool{true},
		nestedProvided:     []bool{false},
		directFields:       []docDirectField{{colIdx: 0, key: "a", jsonPrefix: `"a":`}},
		cells:              []collections.RowValue{collections.RowString("secret")},
		assigned:           []bool{true},
		scratch:            make([]byte, 64, 512),
	}
	releasePooledInsertDocsSlab(s)
	if s.usedRows != 0 {
		t.Fatalf("usedRows = %d, want 0", s.usedRows)
	}
	if len(s.ids) != 0 || cap(s.ids) != 2 || len(s.docs) != 0 || cap(s.docs) != 2 {
		t.Fatalf("ids/docs not retained at len 0: ids=(%d,%d) docs=(%d,%d)", len(s.ids), cap(s.ids), len(s.docs), cap(s.docs))
	}
	for i, b := range s.ids[:2] {
		if b != nil {
			t.Fatalf("ids[%d] not cleared: %v", i, b)
		}
	}
	for i, b := range s.docs[:2] {
		if b != nil {
			t.Fatalf("docs[%d] not cleared: %v", i, b)
		}
	}
	if s.colDefs[:1][0].Name != "" || s.colEnum[:1][0] != nil || s.resolvedCols[:1][0] != "" ||
		s.directFields[:1][0].key != "" || s.directFields[:1][0].jsonPrefix != "" || s.cells[:1][0].String != "" {
		t.Fatalf("retained metadata slices were not cleared")
	}
	if len(s.docSlab) != 0 || cap(s.docSlab) != 1024 || len(s.idSlab) != 0 || cap(s.idSlab) != 256 || len(s.scratch) != 0 || cap(s.scratch) != 512 {
		t.Fatalf("byte slabs not retained at len 0")
	}

	// Oversized path: every cap above threshold is dropped to nil.
	over := &pooledInsertDocsSlab{
		ids:                make([][]byte, 1, 8193),
		docs:               make([][]byte, 1, 8193),
		usedRows:           1,
		docSlab:            make([]byte, 0, (512<<10)+1),
		idSlab:             make([]byte, 0, (128<<10)+1),
		colDefs:            make([]collections.RowColumnDef, 1, 129),
		colEnum:            make([]*persistedUserType, 1, 129),
		colMissingRequired: make([]bool, 1, 129),
		provided:           make([]bool, 1, 129),
		nestedProvided:     make([]bool, 1, 129),
		directFields:       make([]docDirectField, 1, 129),
		cells:              make([]collections.RowValue, 1, 129),
		assigned:           make([]bool, 1, 129),
		resolvedCols:       make([]string, 1, 129),
		insertToDC:         make([]int, 1, 129),
		nestedToDC:         make([]int, 1, 129),
		scratch:            make([]byte, 0, (64<<10)+1),
	}
	releasePooledInsertDocsSlab(over)
	if over.ids != nil || over.docs != nil || over.docSlab != nil || over.idSlab != nil ||
		over.colDefs != nil || over.colEnum != nil || over.colMissingRequired != nil ||
		over.provided != nil || over.nestedProvided != nil || over.directFields != nil ||
		over.cells != nil || over.assigned != nil || over.resolvedCols != nil ||
		over.insertToDC != nil || over.nestedToDC != nil || over.scratch != nil {
		t.Fatalf("expected all oversized slices to be dropped to nil")
	}

	// Nil safety.
	releasePooledInsertDocsSlab(nil)
}

func TestW36_PrepareInsertDocsWithMetaPooledAllocsAndParity(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openDocEncodeTestManager(t)
	defer cleanup()

	dc := &collections.DocumentConstraints{
		Columns: []collections.DocumentColumnConstraint{
			{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true, NotNull: true},
			{Name: "body", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
			{Name: "amt", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
		},
	}
	meta := collections.CollectionMeta{
		Name: "w36_alloc_cmp",
		Options: collections.CollectionOptions{
			Engine:              "document",
			DocumentFormat:      collections.DocumentFormatJSON,
			DocumentConstraints: dc,
		},
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const nRows = 64
	rows := make([][]Expr, nRows)
	for i := range nRows {
		rows[i] = []Expr{
			&LiteralExpr{Val: query.Int64Value(int64(i + 1))},
			&LiteralExpr{Val: query.StringValue("transfer-payload-w36")},
			&LiteralExpr{Val: query.Int64Value(int64(100 + i))},
		}
	}
	stmt := &InsertStmt{
		Table:         meta.Name,
		Columns:       []string{"id", "body", "amt"},
		ColumnsQuoted: []bool{true, true, true},
		Rows:          rows,
	}

	unpooledIDs, unpooledDocs, err := prepareInsertDocsWithMeta(ctx, mgr, col, meta, stmt, nil, collections.DocumentFormatJSON, -1, -1)
	if err != nil {
		t.Fatalf("unpooled prepare: %v", err)
	}
	pooledIDs, pooledDocs, release, err := prepareInsertDocsWithMetaPooled(ctx, mgr, col, meta, stmt, nil, collections.DocumentFormatJSON, -1, -1)
	if err != nil {
		t.Fatalf("pooled prepare: %v", err)
	}
	if len(pooledIDs) != len(unpooledIDs) || len(pooledDocs) != len(unpooledDocs) {
		t.Fatalf("len mismatch")
	}
	for i := range nRows {
		if !bytes.Equal(pooledIDs[i], unpooledIDs[i]) || !bytes.Equal(pooledDocs[i], unpooledDocs[i]) {
			t.Fatalf("row %d mismatch", i)
		}
		if cap(pooledIDs[i]) != len(pooledIDs[i]) || cap(pooledDocs[i]) != len(pooledDocs[i]) {
			t.Fatalf("row %d missing 3-index clamp: id=(%d,%d) doc=(%d,%d)",
				i, len(pooledIDs[i]), cap(pooledIDs[i]), len(pooledDocs[i]), cap(pooledDocs[i]))
		}
		var doc map[string]any
		if err := json.Unmarshal(pooledDocs[i], &doc); err != nil {
			t.Fatalf("row %d json.Unmarshal: %v", i, err)
		}
	}
	release()

	// Warm pool, then measure allocations of pooled vs unpooled.
	unpooledAllocs := testing.AllocsPerRun(50, func() {
		_, _, err := prepareInsertDocsWithMeta(ctx, mgr, col, meta, stmt, nil, collections.DocumentFormatJSON, -1, -1)
		if err != nil {
			t.Fatal(err)
		}
	})
	pooledAllocs := testing.AllocsPerRun(50, func() {
		_, _, rel, err := prepareInsertDocsWithMetaPooled(ctx, mgr, col, meta, stmt, nil, collections.DocumentFormatJSON, -1, -1)
		if err != nil {
			t.Fatal(err)
		}
		rel()
	})
	if pooledAllocs >= unpooledAllocs {
		t.Fatalf("expected pooled allocs (%.1f) < unpooled allocs (%.1f)", pooledAllocs, unpooledAllocs)
	}
	t.Logf("prepareInsertDocsWithMeta(%d rows): unpooled=%.1f allocs/run, pooled=%.1f allocs/run", nRows, unpooledAllocs, pooledAllocs)
}

func TestW36_ValuesHasDuplicateJoinKeysPureAscAndPool(t *testing.T) {
	// Direct purity predicate coverage.
	var (
		nilLit   *LiteralExpr
		nilParam *ParamExpr
		nilUnary *UnaryExpr
	)
	if !isPureRepeatableJoinKeyExpr(&LiteralExpr{Val: query.Int64Value(1)}) ||
		!isPureRepeatableJoinKeyExpr(&ParamExpr{Index: 0}) ||
		!isPureRepeatableJoinKeyExpr(&UnaryExpr{Op: query.OpNeg, Child: &LiteralExpr{Val: query.Int64Value(5)}}) ||
		!isPureRepeatableJoinKeyExpr(&UnaryExpr{Op: query.OpNeg, Child: &ParamExpr{Index: 0}}) ||
		!isPureRepeatableJoinKeyExpr(&UnaryExpr{Op: query.OpNeg, Child: &UnaryExpr{Op: query.OpNeg, Child: &LiteralExpr{Val: query.Int64Value(7)}}}) {
		t.Fatalf("expected pure literal/param/unary expressions to be repeatable")
	}
	if isPureRepeatableJoinKeyExpr(nil) ||
		isPureRepeatableJoinKeyExpr(nilLit) ||
		isPureRepeatableJoinKeyExpr(nilParam) ||
		isPureRepeatableJoinKeyExpr(nilUnary) ||
		isPureRepeatableJoinKeyExpr(&FuncExpr{Name: "RANDOM"}) ||
		isPureRepeatableJoinKeyExpr(&UnaryExpr{Op: query.OpNeg, Child: &FuncExpr{Name: "ABS", Args: []Expr{&LiteralExpr{Val: query.Int64Value(-1)}}}}) ||
		isPureRepeatableJoinKeyExpr(&BinaryExpr{Op: query.OpAdd, Left: &LiteralExpr{Val: query.Int64Value(1)}, Right: &LiteralExpr{Val: query.Int64Value(2)}}) ||
		isPureRepeatableJoinKeyExpr(&CastExpr{Expr: &LiteralExpr{Val: query.StringValue("1")}, TargetType: "BIGINT"}) ||
		isPureRepeatableJoinKeyExpr(&IdentExpr{Parts: []string{"x"}}) {
		t.Fatalf("expected non-pure or nil expressions to be rejected")
	}

	pkCol := collections.RowColumnDef{Name: "id", Type: collections.RowColInt64, PrimaryKey: true}
	targetCols := []string{"id", "balance"}
	pkJoinWhere := &BinaryExpr{
		Op:    query.OpEq,
		Left:  &IdentExpr{Parts: []string{"accounts", "id"}},
		Right: &IdentExpr{Parts: []string{"v", "id"}},
	}
	makeFrom := func(rows [][]Expr) *TableRef {
		return &TableRef{
			Alias:         "v",
			ColumnAliases: []string{"id"},
			Subquery:      &SelectStmt{Values: rows},
		}
	}

	cases := []struct {
		name    string
		rows    [][]Expr
		params  []ParamValue
		wantDup bool
		wantOK  bool
	}{
		{
			name: "pure_asc_with_unary_and_param",
			rows: [][]Expr{
				{&UnaryExpr{Op: query.OpNeg, Child: &LiteralExpr{Val: query.Int64Value(10)}}},
				{&ParamExpr{Index: 0}},
				{&LiteralExpr{Val: query.Int64Value(5)}},
				{&LiteralExpr{Val: query.Int64Value(20)}},
			},
			params:  []ParamValue{{Val: query.Int64Value(-2)}},
			wantDup: false,
			wantOK:  true,
		},
		{
			name: "pure_asc_adjacent_dup",
			rows: [][]Expr{
				{&LiteralExpr{Val: query.Int64Value(1)}},
				{&LiteralExpr{Val: query.Int64Value(2)}},
				{&LiteralExpr{Val: query.Int64Value(2)}},
				{&LiteralExpr{Val: query.Int64Value(3)}},
			},
			wantDup: true,
			wantOK:  true,
		},
		{
			name: "pure_unsorted_unique_backfills_map",
			rows: [][]Expr{
				{&LiteralExpr{Val: query.Int64Value(10)}},
				{&LiteralExpr{Val: query.Int64Value(2)}},
				{&LiteralExpr{Val: query.Int64Value(7)}},
				{&LiteralExpr{Val: query.Int64Value(1)}},
			},
			wantDup: false,
			wantOK:  true,
		},
		{
			name: "pure_unsorted_dup_backfills_map",
			rows: [][]Expr{
				{&LiteralExpr{Val: query.Int64Value(10)}},
				{&LiteralExpr{Val: query.Int64Value(2)}},
				{&LiteralExpr{Val: query.Int64Value(7)}},
				{&LiteralExpr{Val: query.Int64Value(2)}},
			},
			wantDup: true,
			wantOK:  true,
		},
		{
			name: "null_interleaved_asc_dup",
			rows: [][]Expr{
				{&LiteralExpr{Val: query.NullValue()}},
				{&LiteralExpr{Val: query.Int64Value(5)}},
				{&LiteralExpr{Val: query.NullValue()}},
				{&LiteralExpr{Val: query.Int64Value(5)}},
			},
			wantDup: true,
			wantOK:  true,
		},
		{
			name: "null_interleaved_unsorted_unique",
			rows: [][]Expr{
				{&LiteralExpr{Val: query.Int64Value(9)}},
				{&LiteralExpr{Val: query.NullValue()}},
				{&LiteralExpr{Val: query.Int64Value(3)}},
				{&LiteralExpr{Val: query.NullValue()}},
				{&LiteralExpr{Val: query.Int64Value(6)}},
			},
			wantDup: false,
			wantOK:  true,
		},
		{
			name: "non_pure_func_expr_unique_int64",
			rows: [][]Expr{
				{&FuncExpr{Name: "ABS", Args: []Expr{&LiteralExpr{Val: query.Int64Value(-10)}}}},
				{&FuncExpr{Name: "ABS", Args: []Expr{&LiteralExpr{Val: query.Int64Value(-5)}}}},
				{&LiteralExpr{Val: query.Int64Value(1)}},
			},
			wantDup: false,
			wantOK:  true,
		},
		{
			name: "non_pure_func_expr_dup_int64",
			rows: [][]Expr{
				{&LiteralExpr{Val: query.Int64Value(1)}},
				{&FuncExpr{Name: "ABS", Args: []Expr{&LiteralExpr{Val: query.Int64Value(-10)}}}},
				{&FuncExpr{Name: "ABS", Args: []Expr{&LiteralExpr{Val: query.Int64Value(-5)}}}},
				{&LiteralExpr{Val: query.Int64Value(10)}},
			},
			wantDup: true,
			wantOK:  true,
		},
		{
			name: "volatile_random_falls_back_cleanly",
			rows: [][]Expr{
				{&FuncExpr{Name: "RANDOM"}},
				{&LiteralExpr{Val: query.Int64Value(1)}},
			},
			wantDup: false,
			wantOK:  false,
		},
		{
			name: "mixed_int64_and_string_falls_back",
			rows: [][]Expr{
				{&LiteralExpr{Val: query.Int64Value(1)}},
				{&LiteralExpr{Val: query.StringValue("2")}},
			},
			wantDup: false,
			wantOK:  false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotDup, gotOK := valuesHasDuplicateJoinKeys(makeFrom(tc.rows), pkJoinWhere, "accounts", "", pkCol, targetCols, tc.params, 1<<20)
			if gotDup != tc.wantDup || gotOK != tc.wantOK {
				t.Fatalf("got (%v, %v), want (%v, %v)", gotDup, gotOK, tc.wantDup, tc.wantOK)
			}
		})
	}

	// Strictly-ascending pure int64 fast path must be O(1) allocs independent of row count
	// (no map[int64]struct{} allocation for seenI64).
	buildAsc := func(n int) *TableRef {
		rows := make([][]Expr, n)
		for i := range n {
			rows[i] = []Expr{&LiteralExpr{Val: query.Int64Value(int64(i + 1))}}
		}
		return makeFrom(rows)
	}
	smallFrom := buildAsc(4)
	largeFrom := buildAsc(512)
	var sinkBool bool
	smallAllocs := testing.AllocsPerRun(50, func() {
		dup, ok := valuesHasDuplicateJoinKeys(smallFrom, pkJoinWhere, "accounts", "", pkCol, targetCols, nil, 1<<20)
		if !ok || dup {
			t.Fatalf("small asc: dup=%v ok=%v", dup, ok)
		}
		sinkBool = dup
	})
	largeAllocs := testing.AllocsPerRun(50, func() {
		dup, ok := valuesHasDuplicateJoinKeys(largeFrom, pkJoinWhere, "accounts", "", pkCol, targetCols, nil, 1<<20)
		if !ok || dup {
			t.Fatalf("large asc: dup=%v ok=%v", dup, ok)
		}
		sinkBool = dup
	})
	_ = sinkBool
	if largeAllocs != smallAllocs {
		t.Fatalf("expected O(1) allocs on strictly-ascending pure fast path: small=%.1f large=%.1f", smallAllocs, largeAllocs)
	}
	t.Logf("valuesHasDuplicateJoinKeys ascending pure: small=%.1f allocs, large=%.1f allocs", smallAllocs, largeAllocs)
}

func TestW36_PooledUpdateOpsSlabRowSlicesReuseAndClear(t *testing.T) {
	colDef := &collections.RowColumnDef{Name: "balance", Type: collections.RowColInt64}

	// Normal usedRows-bounded clear and retention.
	_, h := getPooledUpdateOpsSlab(32)
	if h == nil || cap(h.buf) != 32 {
		t.Fatalf("unexpected handle: %+v", h)
	}
	h.rowSlices = make([][]compiledUpdateOp, 8)
	for i := range h.rowSlices {
		h.rowSlices[i] = []compiledUpdateOp{{Path: "balance", Kind: updateOpInc, DeltaI64: int64(i + 1), RowCol: colDef}}
	}
	h.usedRows = 8
	putPooledUpdateOpsSlab(h)
	if h.usedRows != 0 {
		t.Fatalf("usedRows = %d, want 0", h.usedRows)
	}
	if len(h.rowSlices) != 0 || cap(h.rowSlices) != 8 {
		t.Fatalf("expected rowSlices retained at len=0 cap=8, got len=%d cap=%d", len(h.rowSlices), cap(h.rowSlices))
	}
	for i, s := range h.rowSlices[:8] {
		if s != nil {
			t.Fatalf("rowSlices[%d] not cleared: %+v", i, s)
		}
	}

	// Defensive full-slice fallback clearing when usedRows is 0, -1, or > len(rowSlices).
	for _, badUsedRows := range []int{0, -1, 10} {
		_, hf := getPooledUpdateOpsSlab(32)
		hf.rowSlices = make([][]compiledUpdateOp, 6)
		for i := range hf.rowSlices {
			hf.rowSlices[i] = []compiledUpdateOp{{Path: "dirty", Kind: updateOpSet, RowCol: colDef}}
		}
		hf.usedRows = badUsedRows
		putPooledUpdateOpsSlab(hf)
		if hf.usedRows != 0 {
			t.Fatalf("badUsedRows=%d: usedRows not reset: %d", badUsedRows, hf.usedRows)
		}
		for i, s := range hf.rowSlices[:6] {
			if s != nil {
				t.Fatalf("badUsedRows=%d: slot %d not cleared: %+v", badUsedRows, i, s)
			}
		}
	}

	// Oversized rowSlices (> classCap) must be dropped to nil.
	_, ho := getPooledUpdateOpsSlab(16)
	ho.rowSlices = make([][]compiledUpdateOp, 17)
	ho.rowSlices[0] = []compiledUpdateOp{{Path: "big", Kind: updateOpInc, RowCol: colDef}}
	ho.usedRows = 17
	putPooledUpdateOpsSlab(ho)
	if ho.rowSlices != nil || ho.usedRows != 0 {
		t.Fatalf("expected oversized rowSlices dropped to nil, got cap=%d usedRows=%d", cap(ho.rowSlices), ho.usedRows)
	}

	// End-to-end tryCompileMultiUpdateIntDeltaOpsCore reuse + 3-index clamp + lease release.
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "balance", Type: collections.RowColInt64},
		},
	}
	const nRows = 16
	jRows := make([][]query.Value, nRows)
	for i := range nRows {
		jRows[i] = []query.Value{
			query.Int64Value(int64(i + 1)),
			query.Int64Value(100),
			query.Int64Value(int64(i + 1)),
			query.Int64Value(int64(i + 5)),
		}
	}
	tbl := &memTable{
		columns: []string{"id", "balance", "v.id", "v.delta"},
		colIndex: map[string]int{
			"id":      0,
			"balance": 1,
			"v.id":    2,
			"v.delta": 3,
		},
		rows: jRows,
	}
	joinRes := &multiDMLJoinResult{
		ec:        &extendedExecCtx{ctx: context.Background()},
		joinedTbl: tbl,
		nTarget:   2,
	}
	assigns := []Assignment{
		{
			Column: "balance",
			Value: &BinaryExpr{
				Op:    query.OpAdd,
				Left:  &IdentExpr{Parts: []string{"balance"}},
				Right: &IdentExpr{Parts: []string{"v", "delta"}},
			},
		},
	}
	ops, lease, ok, err := tryCompileMultiUpdateIntDeltaOpsCore(joinRes, assigns, nil, schema, true, true)
	if err != nil || !ok || len(ops) != nRows || cap(ops) != nRows {
		t.Fatalf("tryCompileMultiUpdateIntDeltaOpsCore: ok=%v len=%d cap=%d err=%v", ok, len(ops), cap(ops), err)
	}
	for i, rowOps := range ops {
		if len(rowOps) != 1 || rowOps[0].Kind != updateOpInc || rowOps[0].DeltaI64 != int64(i+5) {
			t.Fatalf("row %d ops mismatch: %+v", i, rowOps)
		}
	}
	lease.release()

	// Ensure a second compile reuses pooled rowSlices cleanly without stale state.
	runtime.GC()
	ops2, lease2, ok2, err2 := tryCompileMultiUpdateIntDeltaOpsCore(joinRes, assigns, nil, schema, true, true)
	if err2 != nil || !ok2 || len(ops2) != nRows || cap(ops2) != nRows {
		t.Fatalf("second tryCompileMultiUpdateIntDeltaOpsCore: ok=%v len=%d cap=%d err=%v", ok2, len(ops2), cap(ops2), err2)
	}
	for i, rowOps := range ops2 {
		if len(rowOps) != 1 || rowOps[0].DeltaI64 != int64(i+5) {
			t.Fatalf("second row %d ops mismatch: %+v", i, rowOps)
		}
	}
	lease2.release()
}
