package sql

import (
	"math"
	"testing"

	"treedb.dev/collections"
)

func w30_2_oracleCheckDocIntWidthBounds(col collections.RowColumnDef, v int64) error {
	switch TypeFromRowColumn(col).Kind {
	case SQLTypeInt2:
		if v < math.MinInt16 || v > math.MaxInt16 {
			return schemaErr("22003", "smallint out of range for column %q", col.Name)
		}
	case SQLTypeInt4:
		if v < math.MinInt32 || v > math.MaxInt32 {
			return schemaErr("22003", "integer out of range for column %q", col.Name)
		}
	}
	return nil
}

func TestCheckDocIntWidthBounds_ParityAndZeroAlloc(t *testing.T) {
	cols := []collections.RowColumnDef{
		{Name: "c_empty", Type: collections.RowColInt64, DeclaredType: ""},
		{Name: "c_ws", Type: collections.RowColInt64, DeclaredType: "   "},
		{Name: "c_bigint", Type: collections.RowColInt64, DeclaredType: "BIGINT"},
		{Name: "c_bigint_lo", Type: collections.RowColInt64, DeclaredType: "  bigint \t"},
		{Name: "c_int8", Type: collections.RowColInt64, DeclaredType: "int8"},
		{Name: "c_int64", Type: collections.RowColInt64, DeclaredType: "InT64"},
		{Name: "c_bigserial", Type: collections.RowColInt64, DeclaredType: "BIGSERIAL"},
		{Name: "c_int", Type: collections.RowColInt64, DeclaredType: "INT"},
		{Name: "c_integer", Type: collections.RowColInt64, DeclaredType: " integer "},
		{Name: "c_int4", Type: collections.RowColInt64, DeclaredType: "Int4"},
		{Name: "c_serial", Type: collections.RowColInt64, DeclaredType: "serial"},
		{Name: "c_smallint", Type: collections.RowColInt64, DeclaredType: "SMALLINT"},
		{Name: "c_int2", Type: collections.RowColInt64, DeclaredType: " int2 "},
		{Name: "c_smallserial", Type: collections.RowColInt64, DeclaredType: "SmallSerial"},
		// Must fall through to TypeFromRowColumn for exact parity (not mapped by resolveScalarCastTarget).
		{Name: "c_serial2", Type: collections.RowColInt64, DeclaredType: "SERIAL2"},
		{Name: "c_serial4", Type: collections.RowColInt64, DeclaredType: "SERIAL4"},
		{Name: "c_serial8", Type: collections.RowColInt64, DeclaredType: "SERIAL8"},
		// Legacy SQLIntegerBits (when DeclaredType is empty).
		{Name: "c_bits16", Type: collections.RowColInt64, SQLIntegerBits: 16},
		{Name: "c_bits32", Type: collections.RowColInt64, SQLIntegerBits: 32},
		// Arrays, domains, parameterized, non-RowColInt64 fallback.
		{Name: "c_arr_elem", Type: collections.RowColInt64, DeclaredType: "SMALLINT", ArrayElementType: "INT2"},
		{Name: "c_arr_decl", Type: collections.RowColInt64, DeclaredType: "INT[]"},
		{Name: "c_custom", Type: collections.RowColInt64, DeclaredType: "my_domain"},
		{Name: "c_param", Type: collections.RowColInt64, DeclaredType: "INT4(10)"},
		{Name: "c_non_i64_small", Type: collections.RowColString, DeclaredType: "smallint"},
		{Name: "c_non_i64_int", Type: collections.RowColFloat64, DeclaredType: "integer"},
		{Name: "c_uint64", Type: collections.RowColUint64, DeclaredType: "BIGINT"},
		{Name: "c_uint64_small", Type: collections.RowColUint64, DeclaredType: "smallint"},
	}

	vals := []int64{
		math.MinInt64,
		math.MinInt32 - 1,
		math.MinInt32,
		math.MinInt16 - 1,
		math.MinInt16,
		-1,
		0,
		1,
		math.MaxInt16,
		math.MaxInt16 + 1,
		math.MaxInt32,
		math.MaxInt32 + 1,
		math.MaxInt64,
	}

	for _, col := range cols {
		for _, v := range vals {
			got := checkDocIntWidthBounds(col, v)
			want := w30_2_oracleCheckDocIntWidthBounds(col, v)
			if (got == nil) != (want == nil) {
				t.Fatalf("col=%+v v=%d: got err=%v, want err=%v", col, v, got, want)
			}
			if got != nil && got.Error() != want.Error() {
				t.Fatalf("col=%+v v=%d: got err=%q, want err=%q", col, v, got.Error(), want.Error())
			}
		}
	}

	fastCols := []collections.RowColumnDef{
		{Name: "id", Type: collections.RowColInt64, DeclaredType: ""},
		{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT"},
		{Name: "id", Type: collections.RowColInt64, DeclaredType: "INT8"},
		{Name: "id", Type: collections.RowColInt64, DeclaredType: "INT64"},
		{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGSERIAL"},
		{Name: "id", Type: collections.RowColInt64, DeclaredType: "INT"},
		{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER"},
		{Name: "id", Type: collections.RowColInt64, DeclaredType: "INT4"},
		{Name: "id", Type: collections.RowColInt64, DeclaredType: "SERIAL"},
		{Name: "id", Type: collections.RowColInt64, DeclaredType: "SMALLINT"},
		{Name: "id", Type: collections.RowColInt64, DeclaredType: "INT2"},
		{Name: "id", Type: collections.RowColInt64, DeclaredType: "SMALLSERIAL"},
		{Name: "id", Type: collections.RowColInt64, DeclaredType: "  bigInt "},
		{Name: "id", Type: collections.RowColInt64, DeclaredType: "  smallint "},
	}
	for _, col := range fastCols {
		allocs := testing.AllocsPerRun(100, func() {
			if err := checkDocIntWidthBounds(col, 42); err != nil {
				t.Fatalf("unexpected error for col=%+v: %v", col, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("expected 0 allocs/run for col=%+v, got %.2f", col, allocs)
		}
	}
}

func BenchmarkCheckDocIntWidthBounds(b *testing.B) {
	cases := []struct {
		name string
		col  collections.RowColumnDef
		val  int64
	}{
		{"BIGINT", collections.RowColumnDef{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT"}, 1_000_000},
		{"INTEGER", collections.RowColumnDef{Name: "count", Type: collections.RowColInt64, DeclaredType: "INTEGER"}, 42},
		{"SMALLINT", collections.RowColumnDef{Name: "kind", Type: collections.RowColInt64, DeclaredType: "SMALLINT"}, 7},
		{"EMPTY", collections.RowColumnDef{Name: "id", Type: collections.RowColInt64, DeclaredType: ""}, 999},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if err := checkDocIntWidthBounds(tc.col, tc.val); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
