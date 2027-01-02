package sql

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func openW46BenchTable(b *testing.B, name string, dc *collections.DocumentConstraints, format collections.DocumentFormat) (*collections.CollectionManager, *collections.Collection, collections.CollectionMeta, func()) {
	b.Helper()
	mgr, cleanup := openDocEncodeTestManager(b)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: name,
		Options: collections.CollectionOptions{
			Engine:              "document",
			DocumentFormat:      format,
			DocumentConstraints: dc,
		},
	}); err != nil {
		cleanup()
		b.Fatalf("CreateCollection %s: %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		cleanup()
		b.Fatalf("OpenCollection %s: %v", name, err)
	}
	return mgr, col, col.Meta(), cleanup
}

func makeW46IntOnlyDC() *collections.DocumentConstraints {
	return &collections.DocumentConstraints{
		OrderedPrimaryKeyIDs: true,
		Columns: []collections.DocumentColumnConstraint{
			{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true, NotNull: true},
			{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
			{Name: "version", Type: collections.RowColInt64, DeclaredType: "INTEGER", NotNull: true},
			{Name: "shard", Type: collections.RowColInt64, DeclaredType: "SMALLINT", NotNull: true},
		},
	}
}

func makeW46MixedStringDC() *collections.DocumentConstraints {
	return &collections.DocumentConstraints{
		OrderedPrimaryKeyIDs: true,
		Columns: []collections.DocumentColumnConstraint{
			{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true, NotNull: true},
			{Name: "from_acct", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
			{Name: "to_acct", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
			{Name: "amount", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
			{Name: "memo", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
			{Name: "tag", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
		},
	}
}

func makeW46MixedNullableDC() *collections.DocumentConstraints {
	return &collections.DocumentConstraints{
		OrderedPrimaryKeyIDs: true,
		Columns: []collections.DocumentColumnConstraint{
			{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true, NotNull: true},
			{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
			{Name: "note", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: false},
			{Name: "kind", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true, DefaultExpr: "'std'"},
		},
	}
}

func makeW46IntRows(n int) [][]Expr {
	rows := make([][]Expr, n)
	for i := range n {
		rows[i] = []Expr{
			&LiteralExpr{Val: query.Int64Value(int64(i + 1))},
			&LiteralExpr{Val: query.Int64Value(int64(10000 + i*7))},
			&LiteralExpr{Val: query.Int64Value(int64(i % 100))},
			&LiteralExpr{Val: query.Int64Value(int64(i % 16))},
		}
	}
	return rows
}

func makeW46MixedRows(n int, escaped bool) [][]Expr {
	rows := make([][]Expr, n)
	for i := range n {
		memo := fmt.Sprintf("transfer-%06d-settlement", i)
		tag := "clearing"
		if escaped {
			memo = fmt.Sprintf("tx\"%04d\" <ok> & line\nend\\done", i)
			tag = "edge\tcase"
		}
		rows[i] = []Expr{
			&LiteralExpr{Val: query.Int64Value(int64(i + 1))},
			&LiteralExpr{Val: query.Int64Value(int64(i%500 + 1))},
			&LiteralExpr{Val: query.Int64Value(int64((i+17)%500 + 1))},
			&LiteralExpr{Val: query.Int64Value(int64(50 + i%2000))},
			&LiteralExpr{Val: query.StringValue(memo)},
			&LiteralExpr{Val: query.StringValue(tag)},
		}
	}
	return rows
}

func BenchmarkW46_PrepareInsertDocs(b *testing.B) {
	ctx := context.Background()

	runCase := func(b *testing.B, name string, dc *collections.DocumentConstraints, cols []string, rows [][]Expr, params []ParamValue, pooled bool) {
		b.Run(name, func(b *testing.B) {
			mgr, col, meta, cleanup := openW46BenchTable(b, "w46_"+name, dc, collections.DocumentFormatJSON)
			defer cleanup()
			quoted := make([]bool, len(cols))
			stmt := &InsertStmt{
				Table:         meta.Name,
				Columns:       cols,
				ColumnsQuoted: quoted,
				Rows:          rows,
			}
			// Warm caches and pool.
			ids, docs, rel, err := prepareInsertDocsWithMetaPooled(ctx, mgr, col, meta, stmt, params, collections.DocumentFormatJSON, -1, -1)
			if err != nil {
				b.Fatalf("warmup: %v", err)
			}
			if len(ids) != len(rows) || len(docs) != len(rows) {
				rel()
				b.Fatalf("unexpected row count: %d/%d want %d", len(ids), len(docs), len(rows))
			}
			rel()

			b.ReportAllocs()
			b.ResetTimer()
			var sink int
			for i := 0; i < b.N; i++ {
				if pooled {
					ids, docs, rel, err := prepareInsertDocsWithMetaPooled(ctx, mgr, col, meta, stmt, params, collections.DocumentFormatJSON, -1, -1)
					if err != nil {
						b.Fatalf("prepare: %v", err)
					}
					sink += len(ids) + len(docs[0])
					rel()
				} else {
					ids, docs, err := prepareInsertDocsWithMeta(ctx, mgr, col, meta, stmt, params, collections.DocumentFormatJSON, -1, -1)
					if err != nil {
						b.Fatalf("prepare: %v", err)
					}
					sink += len(ids) + len(docs[0])
				}
			}
			_ = sink
		})
	}

	intCols := []string{"id", "balance", "version", "shard"}
	mixedCols := []string{"id", "from_acct", "to_acct", "amount", "memo", "tag"}
	intDC := makeW46IntOnlyDC()
	mixedDC := makeW46MixedStringDC()
	nullDC := makeW46MixedNullableDC()

	runCase(b, "IntOnly_4096_Pooled", intDC, intCols, makeW46IntRows(4096), nil, true)
	runCase(b, "IntOnly_4096_Unpooled", intDC, intCols, makeW46IntRows(4096), nil, false)
	runCase(b, "IntOnly_256_Pooled", intDC, intCols, makeW46IntRows(256), nil, true)
	runCase(b, "IntOnly_1_Pooled", intDC, intCols, makeW46IntRows(1), nil, true)
	runCase(b, "IntOnly_1_Unpooled", intDC, intCols, makeW46IntRows(1), nil, false)

	// Parameterized single-row and 256-row int-only inserts.
	paramRow := []Expr{
		&ParamExpr{Index: 0},
		&ParamExpr{Index: 1},
		&ParamExpr{Index: 2},
		&ParamExpr{Index: 3},
	}
	intParams := []ParamValue{
		{Val: query.Int64Value(42)},
		{Val: query.Int64Value(999999)},
		{Val: query.Int64Value(7)},
		{Val: query.Int64Value(3)},
	}
	paramRows256 := make([][]Expr, 256)
	for i := range paramRows256 {
		paramRows256[i] = paramRow
	}
	runCase(b, "IntParams_1_Pooled", intDC, intCols, [][]Expr{paramRow}, intParams, true)
	runCase(b, "IntParams_256_Pooled", intDC, intCols, paramRows256, intParams, true)

	runCase(b, "MixedString_4096_Pooled", mixedDC, mixedCols, makeW46MixedRows(4096, false), nil, true)
	runCase(b, "MixedString_256_Pooled", mixedDC, mixedCols, makeW46MixedRows(256, false), nil, true)
	runCase(b, "MixedString_1_Pooled", mixedDC, mixedCols, makeW46MixedRows(1, false), nil, true)
	runCase(b, "MixedEscaped_256_Pooled", mixedDC, mixedCols, makeW46MixedRows(256, true), nil, true)

	nullRows := make([][]Expr, 256)
	for i := range nullRows {
		var note Expr = &LiteralExpr{Val: query.NullValue()}
		if i%2 == 0 {
			note = &LiteralExpr{Val: query.StringValue("ok")}
		}
		nullRows[i] = []Expr{
			&LiteralExpr{Val: query.Int64Value(int64(i + 1))},
			&LiteralExpr{Val: query.Int64Value(int64(500 + i))},
			note,
		}
	}
	runCase(b, "MixedNullableDefault_256_Pooled", nullDC, []string{"id", "balance", "note"}, nullRows, nil, true)
}

func TestW46_AppendRowSchemaJSONStringBytesParity(t *testing.T) {
	samples := []string{
		"",
		"a",
		"ab",
		"abc",
		"abcd",
		"abcde",
		"plain-ascii-0123456789-settlement-memo",
		`"`,
		`\`,
		`<`,
		`>`,
		`&`,
		"\b\f\n\r\t",
		"prefix\"mid\\<tag>&\n\r\t\b\fsuffix",
		"café 日本語 🚀",
		"before\u2028between\u2029after",
		string([]byte{0xff, 0xfe, 'a', 0xc2, 0xe0, 0xa0, 0xf0, 0x90, 0x80}),
		"aaaa\"bbbb",
		"aa<b",
	}
	for b := 0; b <= 0xff; b++ {
		samples = append(samples, string([]byte{byte(b)}))
		samples = append(samples, string([]byte{'x', byte(b), 'y'}))
	}
	for _, s := range samples {
		want := appendRowSchemaJSONString(nil, s)
		got := appendRowSchemaJSONStringBytes(nil, []byte(s))
		if !bytes.Equal(got, want) {
			t.Fatalf("mismatch for %q (%x): got %q want %q", s, []byte(s), got, want)
		}
	}
}

func TestW46_AppendOrderedUint64HexIDParity(t *testing.T) {
	intCol := collections.RowColumnDef{Name: "id", Type: collections.RowColInt64, PrimaryKey: true}
	for _, v := range []int64{math.MinInt64, math.MinInt32, -1, 0, 1, math.MaxInt32, math.MaxInt64} {
		want, err := collections.EncodeRowPrimaryKeyID(intCol, collections.RowInt64(v))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(%d): %v", v, err)
		}
		_, got := appendOrderedUint64HexID(nil, uint64(v)^(uint64(1)<<63))
		if !bytes.Equal(got, want) {
			t.Fatalf("int64 %d: got %q want %q", v, got, want)
		}
		if cap(got) != 16 || len(got) != 16 {
			t.Fatalf("int64 %d: len=%d cap=%d want 16/16", v, len(got), cap(got))
		}
	}
	uintCol := collections.RowColumnDef{Name: "id", Type: collections.RowColUint64, PrimaryKey: true}
	for _, v := range []uint64{0, 1, math.MaxInt64, math.MaxInt64 + 1, math.MaxUint64} {
		want, err := collections.EncodeRowPrimaryKeyID(uintCol, collections.RowUint64(v))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(%d): %v", v, err)
		}
		_, got := appendOrderedUint64HexID(nil, v)
		if !bytes.Equal(got, want) {
			t.Fatalf("uint64 %d: got %q want %q", v, got, want)
		}
		if cap(got) != 16 || len(got) != 16 {
			t.Fatalf("uint64 %d: len=%d cap=%d want 16/16", v, len(got), cap(got))
		}
	}
	// Shared slab 3-index clamping.
	var slab []byte
	slab, id1 := appendOrderedUint64HexID(slab, 1)
	slab, id2 := appendOrderedUint64HexID(slab, 2)
	if cap(id1) != 16 || cap(id2) != 16 || !bytes.Equal(id1, []byte("0000000000000001")) || !bytes.Equal(id2, []byte("0000000000000002")) {
		t.Fatalf("slab ids mismatch: id1=%q(cap=%d) id2=%q(cap=%d) slab=%d", id1, cap(id1), id2, cap(id2), len(slab))
	}
}

func TestW46_FlatFastPathParity(t *testing.T) {
	ctx := context.Background()

	assertParity := func(t *testing.T, tblName string, dc *collections.DocumentConstraints, format collections.DocumentFormat, cols []string, quoted []bool, rows [][]Expr, params []ParamValue, wantDocs []string) {
		t.Helper()
		mgr, cleanup := openDocEncodeTestManager(t)
		defer cleanup()
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: tblName,
			Options: collections.CollectionOptions{
				Engine:              "document",
				DocumentFormat:      format,
				DocumentConstraints: dc,
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection(tblName)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		meta := col.Meta()
		stmt := &InsertStmt{Table: tblName, Columns: cols, ColumnsQuoted: quoted, Rows: rows}
		uIDs, uDocs, err := prepareInsertDocsWithMeta(ctx, mgr, col, meta, stmt, params, format, -1, -1)
		if err != nil {
			t.Fatalf("unpooled prepare: %v", err)
		}
		pIDs, pDocs, rel, err := prepareInsertDocsWithMetaPooled(ctx, mgr, col, meta, stmt, params, format, -1, -1)
		if err != nil {
			t.Fatalf("pooled prepare: %v", err)
		}
		defer rel()
		if len(pIDs) != len(uIDs) || len(pDocs) != len(uDocs) {
			t.Fatalf("len mismatch: pooled=%d/%d unpooled=%d/%d", len(pIDs), len(pDocs), len(uIDs), len(uDocs))
		}
		for i := range pIDs {
			if !bytes.Equal(pIDs[i], uIDs[i]) {
				t.Fatalf("row %d id mismatch: pooled=%x unpooled=%x", i, pIDs[i], uIDs[i])
			}
			if !bytes.Equal(pDocs[i], uDocs[i]) {
				t.Fatalf("row %d doc mismatch: pooled=%q unpooled=%q", i, pDocs[i], uDocs[i])
			}
			if cap(pIDs[i]) != len(pIDs[i]) || cap(pDocs[i]) != len(pDocs[i]) {
				t.Fatalf("row %d 3-index clamp violated: id=(%d,%d) doc=(%d,%d)", i, len(pIDs[i]), cap(pIDs[i]), len(pDocs[i]), cap(pDocs[i]))
			}
			if wantDocs != nil && string(pDocs[i]) != wantDocs[i] {
				t.Fatalf("row %d doc=%q want %q", i, pDocs[i], wantDocs[i])
			}
		}
	}

	t.Run("int_only_single_and_multi_with_unary_and_params", func(t *testing.T) {
		dc := makeW46IntOnlyDC()
		cols := []string{"shard", "id", "version", "balance"} // out-of-order vs dc & sorted JSON
		rows := [][]Expr{
			{
				&UnaryExpr{Op: query.OpNeg, Child: &LiteralExpr{Val: query.Int64Value(32768)}},
				&LiteralExpr{Val: query.Int64Value(10)},
				&UnaryExpr{Op: query.OpNeg, Child: &LiteralExpr{Val: query.Int64Value(2147483648)}},
				&ParamExpr{Index: 0},
			},
			{
				&LiteralExpr{Val: query.Int64Value(32767)},
				&ParamExpr{Index: 1},
				&LiteralExpr{Val: query.Int64Value(2147483647)},
				&UnaryExpr{Op: query.OpNeg, Child: &LiteralExpr{Val: query.Int64Value(math.MinInt64)}}, // fallback path
			},
		}
		params := []ParamValue{
			{Val: query.Int64Value(math.MinInt64)},
			{Val: query.Uint64Value(42)},
		}
		// Second row triggers UnaryExpr(-MinInt64) fallback; test valid mix with BinaryExpr fallback instead.
		rows[1][3] = &BinaryExpr{Op: query.OpAdd, Left: &LiteralExpr{Val: query.Int64Value(100)}, Right: &LiteralExpr{Val: query.Int64Value(23)}}
		assertParity(t, "w46_int_mix", dc, collections.DocumentFormatJSON, cols, []bool{false, false, false, false}, rows, params, []string{
			`{"balance":-9223372036854775808,"id":10,"shard":-32768,"version":-2147483648}`,
			`{"balance":123,"id":42,"shard":32767,"version":2147483647}`,
		})
		// Single row pooled (verifies idSlab + docSlab single-row 3-index clamp).
		assertParity(t, "w46_int_one", dc, collections.DocumentFormatJSON, []string{"id", "balance", "version", "shard"}, nil, makeW46IntRows(1), nil, []string{
			`{"balance":10000,"id":1,"shard":0,"version":0}`,
		})
	})

	t.Run("mixed_all_flat_types_nulls_escapes_and_case_folding", func(t *testing.T) {
		dc := &collections.DocumentConstraints{
			OrderedPrimaryKeyIDs: true,
			Columns: []collections.DocumentColumnConstraint{
				{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true, NotNull: true},
				{Name: "u", Type: collections.RowColUint64, DeclaredType: "UBIGINT", NotNull: false},
				{Name: "f", Type: collections.RowColFloat64, DeclaredType: "DOUBLE", NotNull: false},
				{Name: "b", Type: collections.RowColBool, DeclaredType: "BOOL", NotNull: false},
				{Name: "s", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: false},
			},
		}
		rows := [][]Expr{
			{
				&LiteralExpr{Val: query.Int64Value(1)},
				&LiteralExpr{Val: query.Uint64Value(math.MaxUint64)},
				&LiteralExpr{Val: query.Float64Value(3.5)},
				&LiteralExpr{Val: query.BoolValue(true)},
				&LiteralExpr{Val: query.StringValue("hi\"\\<>&\n\t\r\b\f\u0001\u2028é")},
			},
			{
				&LiteralExpr{Val: query.Int64Value(2)},
				&LiteralExpr{Val: query.NullValue()},
				&LiteralExpr{Val: query.Int64Value(-7)},
				&LiteralExpr{Val: query.BoolValue(false)},
				&LiteralExpr{Val: query.StringValue("")},
			},
			{
				&LiteralExpr{Val: query.Int64Value(3)},
				&LiteralExpr{Val: query.Int64Value(99)},
				&LiteralExpr{Val: query.NullValue()},
				&LiteralExpr{Val: query.NullValue()},
				&LiteralExpr{Val: query.NullValue()},
			},
		}
		assertParity(t, "w46_all_flat", dc, collections.DocumentFormatJSON, []string{"ID", "u", "f", "b", "s"}, []bool{false, false, false, false, false}, rows, nil, []string{
			`{"b":true,"f":3.5,"id":1,"s":"hi\"\\\u003c\u003e\u0026\n\t\r\b\f\u0001\u2028é","u":18446744073709551615}`,
			`{"b":false,"f":-7,"id":2,"s":"","u":null}`,
			`{"b":null,"f":null,"id":3,"s":null,"u":99}`,
		})
	})

	t.Run("string_pk_and_uint64_pk", func(t *testing.T) {
		strDC := &collections.DocumentConstraints{
			Columns: []collections.DocumentColumnConstraint{
				{Name: "k", Type: collections.RowColString, DeclaredType: "TEXT", PrimaryKey: true, NotNull: true},
				{Name: "v", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
			},
		}
		rows := [][]Expr{
			{&LiteralExpr{Val: query.StringValue("alpha")}, &LiteralExpr{Val: query.Int64Value(1)}},
			{&LiteralExpr{Val: query.StringValue("beta")}, &LiteralExpr{Val: query.Int64Value(2)}},
		}
		assertParity(t, "w46_str_pk", strDC, collections.DocumentFormatJSON, []string{"k", "v"}, nil, rows[:1], nil, []string{`{"k":"alpha","v":1}`})
		assertParity(t, "w46_str_pk_multi", strDC, collections.DocumentFormatJSON, []string{"k", "v"}, nil, rows, nil, []string{`{"k":"alpha","v":1}`, `{"k":"beta","v":2}`})

		uDC := &collections.DocumentConstraints{
			OrderedPrimaryKeyIDs: true,
			Columns: []collections.DocumentColumnConstraint{
				{Name: "k", Type: collections.RowColUint64, DeclaredType: "UBIGINT", PrimaryKey: true, NotNull: true},
				{Name: "v", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
			},
		}
		uRows := [][]Expr{
			{&LiteralExpr{Val: query.Uint64Value(math.MaxUint64)}, &LiteralExpr{Val: query.StringValue("max")}},
		}
		assertParity(t, "w46_u64_pk", uDC, collections.DocumentFormatJSON, []string{"k", "v"}, nil, uRows, nil, []string{`{"k":18446744073709551615,"v":"max"}`})
	})

	t.Run("wide_schema_over_16_cols", func(t *testing.T) {
		cols := make([]collections.DocumentColumnConstraint, 20)
		names := make([]string, 20)
		row := make([]Expr, 20)
		for i := range 20 {
			name := fmt.Sprintf("c%02d", i)
			names[i] = name
			cols[i] = collections.DocumentColumnConstraint{
				Name:         name,
				Type:         collections.RowColInt64,
				DeclaredType: "BIGINT",
				PrimaryKey:   i == 0,
				NotNull:      true,
			}
			row[i] = &LiteralExpr{Val: query.Int64Value(int64(i * 10))}
		}
		dc := &collections.DocumentConstraints{OrderedPrimaryKeyIDs: true, Columns: cols}
		assertParity(t, "w46_wide", dc, collections.DocumentFormatJSON, names, nil, [][]Expr{row, row}, nil, nil)
	})
}

func TestW46_InvalidInputsAndEndToEndConstraints(t *testing.T) {
	ctx := context.Background()

	assertSQLStateErr := func(t *testing.T, err error, wantCode string, desc string) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: expected SQLSTATE %s, got nil", desc, wantCode)
		}
		var se *SQLStateError
		if !errors.As(err, &se) || se.Code != wantCode {
			t.Fatalf("%s: got err=%v (%T), want SQLSTATE %s", desc, err, err, wantCode)
		}
	}

	t.Run("direct_prepare_errors", func(t *testing.T) {
		mgr, cleanup := openDocEncodeTestManager(t)
		defer cleanup()
		dc := &collections.DocumentConstraints{
			OrderedPrimaryKeyIDs: true,
			Columns: []collections.DocumentColumnConstraint{
				{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true, NotNull: true},
				{Name: "s", Type: collections.RowColInt64, DeclaredType: "SMALLINT", NotNull: true},
				{Name: "i", Type: collections.RowColInt64, DeclaredType: "INTEGER", NotNull: true},
				{Name: "f", Type: collections.RowColFloat64, DeclaredType: "DOUBLE", NotNull: false},
				{Name: "u", Type: collections.RowColUint64, DeclaredType: "UBIGINT", NotNull: false},
			},
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "w46_errs",
			Options: collections.CollectionOptions{
				Engine:              "document",
				DocumentFormat:      collections.DocumentFormatJSON,
				DocumentConstraints: dc,
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("w46_errs")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		meta := col.Meta()
		baseCols := []string{"id", "s", "i", "f", "u"}

		prep := func(cols []string, rows [][]Expr, params []ParamValue) error {
			_, _, rel, err := prepareInsertDocsWithMetaPooled(ctx, mgr, col, meta, &InsertStmt{
				Table: "w46_errs", Columns: cols, Rows: rows,
			}, params, collections.DocumentFormatJSON, -1, -1)
			if rel != nil {
				rel()
			}
			return err
		}

		// Duplicate columns (<=16 inline check, including case-folded duplicate).
		assertSQLStateErr(t, prep([]string{"id", "s", "S"}, nil, nil), "42701", "dup col folded")
		// Missing required column.
		assertSQLStateErr(t, prep([]string{"id", "s"}, [][]Expr{{&LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(2)}}}, nil), "23502", "missing NOT NULL col")
		// Explicit NULL literal & NULL param on NOT NULL column.
		assertSQLStateErr(t, prep(baseCols, [][]Expr{{&LiteralExpr{Val: query.NullValue()}, &LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.NullValue()}, &LiteralExpr{Val: query.NullValue()}}}, nil), "23502", "PK NULL")
		assertSQLStateErr(t, prep(baseCols, [][]Expr{{&LiteralExpr{Val: query.Int64Value(1)}, &ParamExpr{Index: 0}, &LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.NullValue()}, &LiteralExpr{Val: query.NullValue()}}}, []ParamValue{{Val: query.NullValue()}}), "23502", "param NULL")
		// SMALLINT & INTEGER bounds (positive, negative, unary neg).
		assertSQLStateErr(t, prep(baseCols, [][]Expr{{&LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(32768)}, &LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.NullValue()}, &LiteralExpr{Val: query.NullValue()}}}, nil), "22003", "smallint max+1")
		assertSQLStateErr(t, prep(baseCols, [][]Expr{{&LiteralExpr{Val: query.Int64Value(1)}, &UnaryExpr{Op: query.OpNeg, Child: &LiteralExpr{Val: query.Int64Value(32769)}}, &LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.NullValue()}, &LiteralExpr{Val: query.NullValue()}}}, nil), "22003", "smallint min-1")
		assertSQLStateErr(t, prep(baseCols, [][]Expr{{&LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(2147483648)}, &LiteralExpr{Val: query.NullValue()}, &LiteralExpr{Val: query.NullValue()}}}, nil), "22003", "int max+1")
		assertSQLStateErr(t, prep(baseCols, [][]Expr{{&LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(1)}, &UnaryExpr{Op: query.OpNeg, Child: &LiteralExpr{Val: query.Int64Value(2147483649)}}, &LiteralExpr{Val: query.NullValue()}, &LiteralExpr{Val: query.NullValue()}}}, nil), "22003", "int min-1")
		// BIGINT overflow via uint64 param.
		assertSQLStateErr(t, prep(baseCols, [][]Expr{{&ParamExpr{Index: 0}, &LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.NullValue()}, &LiteralExpr{Val: query.NullValue()}}}, []ParamValue{{Val: query.Uint64Value(uint64(math.MaxInt64) + 1)}}), "22003", "bigint uint64 overflow")
		// Negative int in uint64 column.
		if err := prep(baseCols, [][]Expr{{&LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.NullValue()}, &UnaryExpr{Op: query.OpNeg, Child: &LiteralExpr{Val: query.Int64Value(1)}}}}, nil); err == nil {
			t.Fatal("expected error for negative uint64")
		}
		// NaN float64.
		if err := prep(baseCols, [][]Expr{{&LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Float64Value(math.NaN())}, &LiteralExpr{Val: query.NullValue()}}}, nil); err == nil {
			t.Fatal("expected error for NaN float64")
		}
		// Too many expressions.
		if err := prep([]string{"id", "s", "i"}, [][]Expr{{&LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(1)}}}, nil); err == nil {
			t.Fatal("expected error for too many expressions")
		}
		// Empty string PK.
		strDC := &collections.DocumentConstraints{
			Columns: []collections.DocumentColumnConstraint{
				{Name: "k", Type: collections.RowColString, DeclaredType: "TEXT", PrimaryKey: true, NotNull: true},
			},
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "w46_empty_str_pk",
			Options: collections.CollectionOptions{Engine: "document", DocumentFormat: collections.DocumentFormatJSON, DocumentConstraints: strDC},
		}); err != nil {
			t.Fatalf("CreateCollection str pk: %v", err)
		}
		strCol, err := mgr.OpenCollection("w46_empty_str_pk")
		if err != nil {
			t.Fatalf("OpenCollection str pk: %v", err)
		}
		if _, _, rel, err := prepareInsertDocsWithMetaPooled(ctx, mgr, strCol, strCol.Meta(), &InsertStmt{
			Table: "w46_empty_str_pk", Columns: []string{"k"}, Rows: [][]Expr{{&LiteralExpr{Val: query.StringValue("")}}},
		}, nil, collections.DocumentFormatJSON, -1, -1); err == nil {
			rel()
			t.Fatal("expected error for empty string PK")
		}
		// >16 cols duplicate check (map path).
		dupCols := make([]string, 18)
		for i := range 17 {
			dupCols[i] = fmt.Sprintf("c%02d", i)
		}
		dupCols[17] = "c03"
		assertSQLStateErr(t, prep(dupCols, nil, nil), "42701", "dup col >16")
	})

	t.Run("e2e_sql_defaults_checks_nulls_escaped", func(t *testing.T) {
		db, _, cleanup := openTestSQLDB(t)
		defer cleanup()
		if _, err := db.ExecContext(ctx, `CREATE DOMAIN pos_amt AS BIGINT CHECK (VALUE > 0)`); err != nil {
			t.Fatalf("CREATE DOMAIN: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE TABLE w46_e2e (
			id BIGINT PRIMARY KEY,
			amt pos_amt NOT NULL,
			note TEXT,
			kind TEXT DEFAULT 'std'
		) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO w46_e2e (id, amt, note) VALUES (1, 100, 'a"b<c>&d'), (2, 200, NULL)`); err != nil {
			t.Fatalf("INSERT valid: %v", err)
		}
		_, err := db.ExecContext(ctx, `INSERT INTO w46_e2e (id, amt, note) VALUES (3, 0, 'bad')`)
		assertSQLStateErr(t, err, "23514", "CHECK violation")
		_, err = db.ExecContext(ctx, `INSERT INTO w46_e2e (id, amt, note) VALUES (4, NULL, 'bad')`)
		assertSQLStateErr(t, err, "23502", "NOT NULL violation")

		rows, err := db.QueryContext(ctx, `SELECT id, amt, note, kind FROM w46_e2e ORDER BY id`)
		if err != nil {
			t.Fatalf("SELECT: %v", err)
		}
		defer rows.Close()
		var got int
		for rows.Next() {
			var id, amt int64
			var note *string
			var kind string
			if err := rows.Scan(&id, &amt, &note, &kind); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got++
			if id == 1 && (amt != 100 || note == nil || *note != `a"b<c>&d` || kind != "std") {
				t.Fatalf("row 1 mismatch: id=%d amt=%d note=%v kind=%q", id, amt, note, kind)
			}
			if id == 2 && (amt != 200 || note != nil || kind != "std") {
				t.Fatalf("row 2 mismatch: id=%d amt=%d note=%v kind=%q", id, amt, note, kind)
			}
		}
		if got != 2 || rows.Err() != nil {
			t.Fatalf("got=%d err=%v", got, rows.Err())
		}
		if !strings.Contains(string(appendRowSchemaJSONStringBytes(nil, []byte("a<b"))), `\u003c`) {
			t.Fatal("expected HTML escape for '<'")
		}
	})
}
