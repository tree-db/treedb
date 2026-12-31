package sql

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	"treedb.dev/collections"
)

func TestW40_5_DocIntWidthCheckKindParity(t *testing.T) {
	cases := []struct {
		col  collections.RowColumnDef
		want uint8
	}{
		{collections.RowColumnDef{Name: "c_empty", Type: collections.RowColInt64, DeclaredType: ""}, 0},
		{collections.RowColumnDef{Name: "c_ws", Type: collections.RowColInt64, DeclaredType: "  \t "}, 0},
		{collections.RowColumnDef{Name: "c_bigint", Type: collections.RowColInt64, DeclaredType: "BIGINT"}, 0},
		{collections.RowColumnDef{Name: "c_bigint_lo", Type: collections.RowColInt64, DeclaredType: " bigint \n"}, 0},
		{collections.RowColumnDef{Name: "c_int8", Type: collections.RowColInt64, DeclaredType: "InT8"}, 0},
		{collections.RowColumnDef{Name: "c_int64", Type: collections.RowColInt64, DeclaredType: "int64"}, 0},
		{collections.RowColumnDef{Name: "c_bigserial", Type: collections.RowColInt64, DeclaredType: " BigSerial "}, 0},
		{collections.RowColumnDef{Name: "c_int", Type: collections.RowColInt64, DeclaredType: "INT"}, 4},
		{collections.RowColumnDef{Name: "c_int4", Type: collections.RowColInt64, DeclaredType: " iNt4 "}, 4},
		{collections.RowColumnDef{Name: "c_integer", Type: collections.RowColInt64, DeclaredType: "integer"}, 4},
		{collections.RowColumnDef{Name: "c_serial", Type: collections.RowColInt64, DeclaredType: "SeRiAl"}, 4},
		{collections.RowColumnDef{Name: "c_smallint", Type: collections.RowColInt64, DeclaredType: "SMALLINT"}, 2},
		{collections.RowColumnDef{Name: "c_int2", Type: collections.RowColInt64, DeclaredType: " int2 "}, 2},
		{collections.RowColumnDef{Name: "c_smallserial", Type: collections.RowColInt64, DeclaredType: "smallserial"}, 2},
		// Fallthrough aliases & legacy SQLIntegerBits (SERIAL2/SERIAL4/SERIAL8 are
		// not mapped by resolveScalarCastTarget, so TypeFromRowColumn returns 0).
		{collections.RowColumnDef{Name: "c_serial2", Type: collections.RowColInt64, DeclaredType: "SERIAL2"}, 0},
		{collections.RowColumnDef{Name: "c_serial4", Type: collections.RowColInt64, DeclaredType: "SERIAL4"}, 0},
		{collections.RowColumnDef{Name: "c_serial8", Type: collections.RowColInt64, DeclaredType: "SERIAL8"}, 0},
		{collections.RowColumnDef{Name: "c_bits16", Type: collections.RowColInt64, SQLIntegerBits: 16}, 2},
		{collections.RowColumnDef{Name: "c_bits32", Type: collections.RowColInt64, SQLIntegerBits: 32}, 4},
		// Array columns must NOT apply scalar width checks.
		{collections.RowColumnDef{Name: "c_arr_elem", Type: collections.RowColInt64, DeclaredType: "SMALLINT", ArrayElementType: "INT2"}, 0},
		{collections.RowColumnDef{Name: "c_arr_decl", Type: collections.RowColInt64, DeclaredType: "INT[]"}, 0},
		// Non-RowColInt64 columns with declared integer types must preserve TypeFromRowColumn parity.
		{collections.RowColumnDef{Name: "c_str_small", Type: collections.RowColString, DeclaredType: "smallint"}, 2},
		{collections.RowColumnDef{Name: "c_f64_int", Type: collections.RowColFloat64, DeclaredType: "integer"}, 4},
		{collections.RowColumnDef{Name: "c_u64_big", Type: collections.RowColUint64, DeclaredType: "BIGINT"}, 0},
		{collections.RowColumnDef{Name: "c_u64_small", Type: collections.RowColUint64, DeclaredType: "smallint"}, 0},
	}

	for _, tc := range cases {
		got := docIntWidthCheckKind(tc.col)
		if got != tc.want {
			t.Fatalf("col=%s (type=%v decl=%q arr=%q): docIntWidthCheckKind=%d want %d",
				tc.col.Name, tc.col.Type, tc.col.DeclaredType, tc.col.ArrayElementType, got, tc.want)
		}
		for _, v := range []int64{math.MinInt32 - 1, math.MinInt32, math.MinInt16 - 1, math.MinInt16, 0, math.MaxInt16, math.MaxInt16 + 1, math.MaxInt32, math.MaxInt32 + 1} {
			err := checkDocIntWidthBounds(tc.col, v)
			wantErr := (tc.want == 2 && (v < math.MinInt16 || v > math.MaxInt16)) ||
				(tc.want == 4 && (v < math.MinInt32 || v > math.MaxInt32))
			if (err != nil) != wantErr {
				t.Fatalf("col=%s v=%d: err=%v wantErr=%v", tc.col.Name, v, err, wantErr)
			}
			if wantErr && !strings.Contains(err.Error(), "out of range") {
				t.Fatalf("col=%s v=%d: unexpected err=%v", tc.col.Name, v, err)
			}
		}
	}
}

func TestW40_5_DocInsertFastLiteralAndWidthBounds(t *testing.T) {
	ctx := context.Background()
	db, _, cleanup := openTestSQLDB(t)
	defer cleanup()

	execMust := func(stmt string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, stmt, args...); err != nil {
			t.Fatalf("exec %q: %v", stmt, err)
		}
	}
	assertState := func(stmt string, wantCode string, args ...any) {
		t.Helper()
		_, err := db.ExecContext(ctx, stmt, args...)
		if err == nil {
			t.Fatalf("expected SQLSTATE %s for %q, got nil", wantCode, stmt)
		}
		var sqlErr *SQLStateError
		if !errors.As(err, &sqlErr) || sqlErr.Code != wantCode {
			t.Fatalf("stmt %q: got err=%v (%T), want SQLSTATE %s", stmt, err, err, wantCode)
		}
	}

	execMust(`CREATE DOMAIN pos_bigint AS BIGINT CHECK (VALUE > 0)`)
	execMust(`CREATE TABLE w40_docs (
		id BIGSERIAL PRIMARY KEY,
		s SMALLINT NOT NULL,
		i INTEGER NOT NULL,
		b BIGINT NOT NULL,
		d pos_bigint NOT NULL,
		sd SMALLINT DEFAULT 100
	) ENGINE = document`)

	// Valid multi-row insert exercising explicit BIGSERIAL literal (observing serial),
	// auto-generated BIGSERIAL, positive int literals (fast path), negative unary exprs,
	// parameter ($1), domain over BIGINT, and default SMALLINT.
	execMust(`INSERT INTO w40_docs (id, s, i, b, d) VALUES
		(10, 32767, 2147483647, 9223372036854775807, 42),
		(DEFAULT, -32768, -2147483648, $1, 7)`,
		int64(math.MinInt64))

	// Next auto-generated BIGSERIAL must be > 10 (proving explicit literal observed serial).
	execMust(`INSERT INTO w40_docs (s, i, b, d) VALUES (1, 2, 3, 4)`)

	rows, err := db.QueryContext(ctx, `SELECT id, s, i, b, d, sd FROM w40_docs ORDER BY id`)
	if err != nil {
		t.Fatalf("select: %v", err)
	}
	defer rows.Close()
	type rowRec struct{ id, s, i, b, d, sd int64 }
	var got []rowRec
	for rows.Next() {
		var r rowRec
		if err := rows.Scan(&r.id, &r.s, &r.i, &r.b, &r.d, &r.sd); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("got %d rows, want 3", len(got))
	}
	if got[0] != (rowRec{10, math.MaxInt16, math.MaxInt32, math.MaxInt64, 42, 100}) {
		t.Fatalf("row[0]=%+v", got[0])
	}
	if got[1].id <= 10 || got[1].s != math.MinInt16 || got[1].i != math.MinInt32 || got[1].b != math.MinInt64 || got[1].d != 7 || got[1].sd != 100 {
		t.Fatalf("row[1]=%+v", got[1])
	}
	if got[2].id != got[1].id+1 {
		t.Fatalf("row[2] id=%d want %d", got[2].id, got[1].id+1)
	}

	// Out-of-range SMALLINT (fast *LiteralExpr int64 path) -> SQLSTATE 22003.
	assertState(`INSERT INTO w40_docs (s, i, b, d) VALUES (32768, 1, 1, 1)`, "22003")
	// Out-of-range INTEGER (fast *LiteralExpr int64 path) -> SQLSTATE 22003.
	assertState(`INSERT INTO w40_docs (s, i, b, d) VALUES (1, 2147483648, 1, 1)`, "22003")
	// Out-of-range via parameter ($1) -> SQLSTATE 22003.
	assertState(`INSERT INTO w40_docs (s, i, b, d) VALUES ($1, 1, 1, 1)`, "22003", int64(math.MinInt16-1))
	// Out-of-range via unary expression -> SQLSTATE 22003.
	assertState(`INSERT INTO w40_docs (s, i, b, d) VALUES (1, -2147483649, 1, 1)`, "22003")
	// Domain CHECK violation still enforced on fast int64 literal path.
	assertState(`INSERT INTO w40_docs (s, i, b, d) VALUES (1, 1, 1, 0)`, "23514")
	// NOT NULL violation still enforced.
	assertState(`INSERT INTO w40_docs (s, i, b, d) VALUES (NULL, 1, 1, 1)`, "23502")

	// Array INT[] column on an ENGINE = row table (array columns are disallowed
	// on ENGINE = document tables with document_constraints).
	execMust(`CREATE TABLE w40_docs_arr (
		id INT PRIMARY KEY,
		arr INT[]
	) ENGINE = row`)
	execMust(`INSERT INTO w40_docs_arr (id, arr) VALUES (1, ARRAY[1, 2]), (2, ARRAY[3, 4])`)

	// Default-value width bound check (post-default inline check on colIntWidth[di]).
	execMust(`CREATE TABLE w40_bad_default (
		id INT PRIMARY KEY,
		s SMALLINT DEFAULT 40000
	) ENGINE = document`)
	assertState(`INSERT INTO w40_bad_default (id) VALUES (1)`, "22003")
	assertState(`INSERT INTO w40_bad_default (id, s) VALUES (1, DEFAULT)`, "22003")
}
