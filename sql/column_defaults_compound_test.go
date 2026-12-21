package sql

import (
	"context"
	stdsql "database/sql"
	"regexp"
	"strings"
	"testing"

	"treedb.dev/collections"
)

func openColDefCompoundTestDB(t *testing.T) *stdsql.DB {
	t.Helper()
	db, err := stdsql.Open("treedb", t.TempDir())
	if err != nil {
		t.Fatalf("open treedb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestColumnDefaultsCompoundTemporalCoercion(t *testing.T) {
	sqlDB := openColDefCompoundTestDB(t)

	ctx := context.Background()
	dateRe := regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)
	tsRe := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d+)?$`)
	tstzRe := regexp.MustCompile(`^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d+)?([+-]\d{2}(:\d{2})?|Z)$`)

	ddl := `CREATE TABLE compound_temporal_defaults (
		id INT PRIMARY KEY,
		d DATE DEFAULT COALESCE(NOW(), NOW()),
		ts TIMESTAMP DEFAULT COALESCE(NOW(), NOW()),
		tz TIMESTAMPTZ DEFAULT COALESCE(NOW(), NOW()),
		d_vol DATE DEFAULT CASE WHEN RANDOM() >= 0 THEN NOW() ELSE NOW() END
	)`
	if _, err := sqlDB.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO compound_temporal_defaults (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT failed: %v", err)
	}
	var d, ts, tz, dVol string
	if err := sqlDB.QueryRowContext(ctx, `SELECT d, ts, tz, d_vol FROM compound_temporal_defaults WHERE id = 1`).Scan(&d, &ts, &tz, &dVol); err != nil {
		t.Fatalf("SELECT failed: %v", err)
	}
	if !dateRe.MatchString(d) {
		t.Fatalf("DATE DEFAULT COALESCE(NOW(), NOW()): got %q, want YYYY-MM-DD", d)
	}
	if !tsRe.MatchString(ts) {
		t.Fatalf("TIMESTAMP DEFAULT COALESCE(NOW(), NOW()): got %q, want YYYY-MM-DD HH:MM:SS[.fff] without timezone", ts)
	}
	if !tstzRe.MatchString(tz) {
		t.Fatalf("TIMESTAMPTZ DEFAULT COALESCE(NOW(), NOW()): got %q, want timestamp with timezone suffix", tz)
	}
	if !dateRe.MatchString(dVol) {
		t.Fatalf("DATE volatile CASE/NOW() default: got %q, want YYYY-MM-DD", dVol)
	}
}

func TestColumnDefaultsInferVolatileDefaultTypeDelegation(t *testing.T) {
	cases := []struct {
		expr    string
		wantOK  bool
		wantRow collections.RowColumnType
		wantDec string
	}{
		{"NULL", false, "", ""},
		{"123", true, collections.RowColInt64, ""},
		{"1.5", true, collections.RowColFloat64, ""},
		{"'abc'", true, collections.RowColString, ""},
		{"true", true, collections.RowColBool, ""},
		{"NULL IS NULL", true, collections.RowColBool, ""},
		{"1 IS NULL", true, collections.RowColBool, ""},
		{"1 IS NOT NULL", true, collections.RowColBool, ""},
		{"COALESCE(NULL, 'x')", true, collections.RowColString, ""},
		{"COALESCE(1, 2.5)", true, collections.RowColFloat64, ""},
		{"COALESCE(NOW(), NOW())", true, collections.RowColString, "TIMESTAMPTZ"},
		{"COALESCE(CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)", true, collections.RowColString, "TIMESTAMPTZ"},
		{"CURRENT_DATE", true, collections.RowColString, "DATE"},
		{"GEN_RANDOM_UUID()", true, collections.RowColString, "UUID"},
		{"RANDOM()", true, collections.RowColFloat64, ""},
		{"NEXTVAL('seq')", true, collections.RowColInt64, ""},
		{"TO_REGROLE('postgres')", true, collections.RowColInt64, ""},
		{"TO_REGROLE(NULL)", true, collections.RowColInt64, ""},
		{"TO_REGROLE(123)", false, "", ""},
		{"CAST('2026-01-01' AS DATE)", true, collections.RowColString, "DATE"},
		{"CAST('2026-01-01 12:00:00' AS TIMESTAMP)", true, collections.RowColString, "TIMESTAMP"},
		{"CAST('2026-01-01 12:00:00+00' AS TIMESTAMPTZ)", true, collections.RowColString, "TIMESTAMPTZ"},
		{"CAST('{}' AS JSONB)", true, collections.RowColJSON, ""},
	}
	for _, tc := range cases {
		t.Run(tc.expr, func(t *testing.T) {
			parsed, err := parseColumnDefaultExpr(tc.expr)
			if err != nil {
				t.Fatalf("parseColumnDefaultExpr(%q): %v", tc.expr, err)
			}
			got, ok := inferVolatileDefaultType(parsed)
			if ok != tc.wantOK {
				t.Fatalf("inferVolatileDefaultType(%q): ok=%v (%+v), want ok=%v", tc.expr, ok, got, tc.wantOK)
			}
			if !ok {
				return
			}
			if got.rowType != tc.wantRow || got.declaredType != tc.wantDec {
				t.Fatalf("inferVolatileDefaultType(%q): got (%q, %q), want (%q, %q)",
					tc.expr, got.rowType, got.declaredType, tc.wantRow, tc.wantDec)
			}
		})
	}
}

func TestColumnDefaultsUpdateZeroMatchNotNullDefaultNull(t *testing.T) {
	sqlDB := openColDefCompoundTestDB(t)

	ctx := context.Background()
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE upd_def_null (id INT PRIMARY KEY, x INT NOT NULL DEFAULT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO upd_def_null (id, x) VALUES (1, 10)`); err != nil {
		t.Fatalf("INSERT failed: %v", err)
	}

	res, err := sqlDB.ExecContext(ctx, `UPDATE upd_def_null SET x = DEFAULT WHERE false`)
	if err != nil {
		t.Fatalf("zero-match UPDATE SET x = DEFAULT failed: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 0 {
		t.Fatalf("zero-match UPDATE rows affected: got (%d, %v), want (0, nil)", n, err)
	}

	_, err = sqlDB.ExecContext(ctx, `UPDATE upd_def_null SET x = DEFAULT WHERE id = 1`)
	if err == nil {
		t.Fatal("expected matching UPDATE SET x = DEFAULT to fail with NOT NULL error")
	}
	if !strings.Contains(err.Error(), "NOT NULL") {
		t.Fatalf("expected NOT NULL in error, got: %v", err)
	}
}

func TestColumnDefaultsNullIfPreservesFirstArgType(t *testing.T) {
	sqlDB := openColDefCompoundTestDB(t)
	ctx := context.Background()

	// NULLIF returns arg0 unchanged when operands differ; a string arg0 must
	// still be rejected for a FLOAT column even when arg1 is RANDOM().
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_nullif_float (id INT PRIMARY KEY, f FLOAT DEFAULT NULLIF('not-a-number', RANDOM()))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_nullif_float to fail because NULLIF returns string arg0")
	}

	// Conversely, an int64 arg0 must remain accepted for BIGINT even when arg1 is float.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_nullif_bigint (id INT PRIMARY KEY, n BIGINT DEFAULT NULLIF(NEXTVAL('nullif_seq'), 0.5))`); err != nil {
		t.Fatalf("CREATE TABLE ok_nullif_bigint failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_nullif_bigint (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_nullif_bigint failed: %v", err)
	}
	var n int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT n FROM ok_nullif_bigint WHERE id = 1`).Scan(&n); err != nil {
		t.Fatalf("SELECT from ok_nullif_bigint failed: %v", err)
	}
	if n != 1 {
		t.Fatalf("ok_nullif_bigint.n: got %d, want 1", n)
	}

	// Also verify inferVolatileDefaultType directly (including nested inside COALESCE).
	for _, tc := range []struct {
		expr    string
		wantRow collections.RowColumnType
	}{
		{"NULLIF('not-a-number', RANDOM())", collections.RowColString},
		{"NULLIF(NEXTVAL('nullif_seq'), 0.5)", collections.RowColInt64},
		{"COALESCE(NULLIF(NEXTVAL('nullif_seq'), 0.5), 0)", collections.RowColInt64},
	} {
		parsed, err := parseColumnDefaultExpr(tc.expr)
		if err != nil {
			t.Fatalf("parseColumnDefaultExpr(%q): %v", tc.expr, err)
		}
		got, ok := inferVolatileDefaultType(parsed)
		if !ok || got.rowType != tc.wantRow {
			t.Fatalf("inferVolatileDefaultType(%q): got (%+v, ok=%v), want rowType=%q", tc.expr, got, ok, tc.wantRow)
		}
	}
}

func TestColumnDefaultsCastAndUUIDFallback(t *testing.T) {
	sqlDB := openColDefCompoundTestDB(t)
	ctx := context.Background()

	// Explicit CAST establishes the default's output type even when a nested
	// CASE mixes untyped string literals with typed numeric branches.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_cast_mixed_case (
		id INT PRIMARY KEY,
		t TEXT DEFAULT CAST(CASE WHEN RANDOM() > 0.5 THEN 'x' ELSE 1 END AS TEXT)
	)`); err != nil {
		t.Fatalf("CREATE TABLE ok_cast_mixed_case failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_cast_mixed_case (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_cast_mixed_case failed: %v", err)
	}
	var gotText string
	if err := sqlDB.QueryRowContext(ctx, `SELECT t FROM ok_cast_mixed_case WHERE id = 1`).Scan(&gotText); err != nil {
		t.Fatalf("SELECT from ok_cast_mixed_case failed: %v", err)
	}
	if gotText != "x" && gotText != "1" {
		t.Fatalf("ok_cast_mixed_case.t: got %q, want \"x\" or \"1\"", gotText)
	}

	// UUID defaults allow untyped string literal fallbacks alongside GEN_RANDOM_UUID().
	const fallbackUUID = "00000000-0000-0000-0000-000000000000"
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_uuid_coalesce_lit (
		id INT PRIMARY KEY,
		u UUID DEFAULT COALESCE(GEN_RANDOM_UUID(), '`+fallbackUUID+`')
	)`); err != nil {
		t.Fatalf("CREATE TABLE ok_uuid_coalesce_lit failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_uuid_coalesce_lit (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_uuid_coalesce_lit failed: %v", err)
	}
	var gotUUID string
	if err := sqlDB.QueryRowContext(ctx, `SELECT u FROM ok_uuid_coalesce_lit WHERE id = 1`).Scan(&gotUUID); err != nil {
		t.Fatalf("SELECT from ok_uuid_coalesce_lit failed: %v", err)
	}
	if len(gotUUID) != 36 {
		t.Fatalf("ok_uuid_coalesce_lit.u: got %q (len %d), want 36-char UUID", gotUUID, len(gotUUID))
	}
}

func TestColumnDefaultsFixedReturnAndNotOperandValidation(t *testing.T) {
	sqlDB := openColDefCompoundTestDB(t)
	ctx := context.Background()

	// Fixed-return operators/functions (||, CONCAT) determine their own output
	// type regardless of nested mixed CASE branches.
	for _, tc := range []struct {
		name string
		ddl  string
		tbl  string
	}{
		{
			name: "concat_op",
			ddl:  `CREATE TABLE ok_concat_op_case (id INT PRIMARY KEY, t TEXT DEFAULT ((CASE WHEN RANDOM() > 0.5 THEN 'x' ELSE 1 END) || ''))`,
			tbl:  "ok_concat_op_case",
		},
		{
			name: "concat_func",
			ddl:  `CREATE TABLE ok_concat_func_case (id INT PRIMARY KEY, t TEXT DEFAULT CONCAT('prefix-', CASE WHEN RANDOM() > 0.5 THEN 'x' ELSE 1 END))`,
			tbl:  "ok_concat_func_case",
		},
		{
			name: "uuid_coalesce_cast_text",
			ddl:  `CREATE TABLE ok_uuid_coalesce_text (id INT PRIMARY KEY, t TEXT DEFAULT COALESCE(GEN_RANDOM_UUID(), CAST('fallback' AS TEXT)))`,
			tbl:  "ok_uuid_coalesce_text",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := sqlDB.ExecContext(ctx, tc.ddl); err != nil {
				t.Fatalf("CREATE TABLE %s failed: %v", tc.tbl, err)
			}
			if _, err := sqlDB.ExecContext(ctx, `INSERT INTO `+tc.tbl+` (id) VALUES (1)`); err != nil {
				t.Fatalf("INSERT into %s failed: %v", tc.tbl, err)
			}
			var got string
			if err := sqlDB.QueryRowContext(ctx, `SELECT t FROM `+tc.tbl+` WHERE id = 1`).Scan(&got); err != nil {
				t.Fatalf("SELECT from %s failed: %v", tc.tbl, err)
			}
			if got == "" {
				t.Fatalf("%s.t: got empty string", tc.tbl)
			}
		})
	}

	// Unary NOT requires a boolean/NULL operand; NOT RANDOM() must be rejected.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_not_random (id INT PRIMARY KEY, b BOOLEAN DEFAULT (NOT RANDOM()))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_not_random to fail for non-boolean NOT operand")
	}

	// Top-level mixed untyped string literal + numeric CASE must still be rejected.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_top_case_mixed (id INT PRIMARY KEY, n INT DEFAULT CASE WHEN RANDOM() > 0.5 THEN 'x' ELSE 1 END)`); err == nil {
		t.Fatal("expected CREATE TABLE bad_top_case_mixed to fail for mixed CASE branches")
	}

	// Unary negation of mixed untyped string literal + numeric CASE must be rejected.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_neg_case_mixed (id INT PRIMARY KEY, n INT DEFAULT (-(CASE WHEN RANDOM() >= 0 THEN 'x' ELSE 1 END)))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_neg_case_mixed to fail for mixed CASE branches under unary negation")
	}

	// Unary negation and binary arithmetic must preserve NULLIF's arg0 type.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_neg_nullif_bigint (id INT PRIMARY KEY, n BIGINT DEFAULT (-NULLIF(NEXTVAL('seq_neg'), 0.5)))`); err != nil {
		t.Fatalf("CREATE TABLE ok_neg_nullif_bigint failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_neg_nullif_bigint (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_neg_nullif_bigint failed: %v", err)
	}
	var negN int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT n FROM ok_neg_nullif_bigint WHERE id = 1`).Scan(&negN); err != nil {
		t.Fatalf("SELECT from ok_neg_nullif_bigint failed: %v", err)
	}
	if negN != -1 {
		t.Fatalf("ok_neg_nullif_bigint.n: got %d, want -1", negN)
	}

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_add_nullif_bigint (id INT PRIMARY KEY, n BIGINT DEFAULT (NULLIF(NEXTVAL('seq_add'), 0.5) + 1))`); err != nil {
		t.Fatalf("CREATE TABLE ok_add_nullif_bigint failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_add_nullif_bigint (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_add_nullif_bigint failed: %v", err)
	}
	var addN int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT n FROM ok_add_nullif_bigint WHERE id = 1`).Scan(&addN); err != nil {
		t.Fatalf("SELECT from ok_add_nullif_bigint failed: %v", err)
	}
	if addN != 2 {
		t.Fatalf("ok_add_nullif_bigint.n: got %d, want 2", addN)
	}

	// RowColString-backed temporal + TEXT branches widen cleanly to TEXT.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_date_text_case (id INT PRIMARY KEY, t TEXT DEFAULT CASE WHEN RANDOM() > 0.5 THEN CAST('2026-01-01' AS DATE) ELSE CAST('fallback' AS TEXT) END)`); err != nil {
		t.Fatalf("CREATE TABLE ok_date_text_case failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_date_text_case (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_date_text_case failed: %v", err)
	}
	var dt string
	if err := sqlDB.QueryRowContext(ctx, `SELECT t FROM ok_date_text_case WHERE id = 1`).Scan(&dt); err != nil {
		t.Fatalf("SELECT from ok_date_text_case failed: %v", err)
	}
	if dt != "2026-01-01" && dt != "fallback" {
		t.Fatalf("ok_date_text_case.t: got %q, want \"2026-01-01\" or \"fallback\"", dt)
	}

	// Binary bitwise ops must recurse through inferDefaultSQLType so NULLIF's arg0
	// type is preserved.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_bitand_nullif_bigint (id INT PRIMARY KEY, n BIGINT DEFAULT (NULLIF(NEXTVAL('seq_bit'), 0.5) & 1))`); err != nil {
		t.Fatalf("CREATE TABLE ok_bitand_nullif_bigint failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_bitand_nullif_bigint (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_bitand_nullif_bigint failed: %v", err)
	}
	var bitN int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT n FROM ok_bitand_nullif_bigint WHERE id = 1`).Scan(&bitN); err != nil {
		t.Fatalf("SELECT from ok_bitand_nullif_bigint failed: %v", err)
	}
	if bitN != 1 {
		t.Fatalf("ok_bitand_nullif_bigint.n: got %d, want 1", bitN)
	}

	// ABS must require numeric/NULL operands and exact arity 1.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_abs_uuid (id INT PRIMARY KEY, t TEXT NOT NULL DEFAULT ABS(GEN_RANDOM_UUID()))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_abs_uuid to fail for non-numeric ABS operand")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_abs_arity (id INT PRIMARY KEY, f DOUBLE PRECISION NOT NULL DEFAULT ABS(RANDOM(), 1))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_abs_arity to fail for wrong ABS arity")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_abs_numeric (id INT PRIMARY KEY, n BIGINT DEFAULT ABS(NEXTVAL('seq_abs')), f DOUBLE PRECISION DEFAULT ABS(RANDOM()))`); err != nil {
		t.Fatalf("CREATE TABLE ok_abs_numeric failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_abs_numeric (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_abs_numeric failed: %v", err)
	}
	var absN int64
	var absF float64
	if err := sqlDB.QueryRowContext(ctx, `SELECT n, f FROM ok_abs_numeric WHERE id = 1`).Scan(&absN, &absF); err != nil {
		t.Fatalf("SELECT from ok_abs_numeric failed: %v", err)
	}
	if absN != 1 || absF < 0 {
		t.Fatalf("ok_abs_numeric: got (n=%d, f=%v), want (n=1, f>=0)", absN, absF)
	}

	// MOD (and other numeric-operand catalog functions) must reject non-numeric operands.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_mod_uuid (id INT PRIMARY KEY, n BIGINT DEFAULT MOD(GEN_RANDOM_UUID(), 2))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_mod_uuid to fail for non-numeric MOD operand")
	}

	// Temporal + invalid untyped string literal branches must widen to TEXT so
	// DATE/TIMESTAMP/TIMESTAMPTZ columns reject them, while valid date literals pass.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_date_case_lit (id INT PRIMARY KEY, d DATE DEFAULT CASE WHEN RANDOM() >= 0 THEN 'not-a-date' ELSE NOW() END)`); err == nil {
		t.Fatal("expected CREATE TABLE bad_date_case_lit to fail for invalid date literal branch")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_date_coalesce_lit (id INT PRIMARY KEY, d DATE DEFAULT COALESCE('not-a-date', NOW()))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_date_coalesce_lit to fail for invalid date literal branch")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_date_coalesce_lit (id INT PRIMARY KEY, d DATE DEFAULT COALESCE('2026-01-01', NOW()))`); err != nil {
		t.Fatalf("CREATE TABLE ok_date_coalesce_lit failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_date_coalesce_lit (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_date_coalesce_lit failed: %v", err)
	}
	var gotDate string
	if err := sqlDB.QueryRowContext(ctx, `SELECT d FROM ok_date_coalesce_lit WHERE id = 1`).Scan(&gotDate); err != nil {
		t.Fatalf("SELECT from ok_date_coalesce_lit failed: %v", err)
	}
	if gotDate != "2026-01-01" {
		t.Fatalf("ok_date_coalesce_lit.d: got %q, want %q", gotDate, "2026-01-01")
	}

	// ROUND on integer arg0 with omitted/non-negative int precision preserves
	// integer type; non-numeric ROUND operand is rejected.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_round_uuid (id INT PRIMARY KEY, f DOUBLE PRECISION NOT NULL DEFAULT ROUND(GEN_RANDOM_UUID()))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_round_uuid to fail for non-numeric ROUND operand")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_round_bitand (id INT PRIMARY KEY, n BIGINT DEFAULT (ROUND(NEXTVAL('seq_rnd')) & 1))`); err != nil {
		t.Fatalf("CREATE TABLE ok_round_bitand failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_round_bitand (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_round_bitand failed: %v", err)
	}
	var rndN int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT n FROM ok_round_bitand WHERE id = 1`).Scan(&rndN); err != nil {
		t.Fatalf("SELECT from ok_round_bitand failed: %v", err)
	}
	if rndN != 1 {
		t.Fatalf("ok_round_bitand.n: got %d, want 1", rndN)
	}

	// Deeply nested COALESCE(..., '2026-01-01') must infer in linear time.
	expr := "NOW()"
	for i := 0; i < 20; i++ {
		expr = "COALESCE(" + expr + ", '2026-01-01')"
	}
	parsedDeep, err := parseColumnDefaultExpr(expr)
	if err != nil {
		t.Fatalf("parseColumnDefaultExpr(deep COALESCE): %v", err)
	}
	gotDeep, ok := inferVolatileDefaultType(parsedDeep)
	if !ok || gotDeep.rowType != collections.RowColString || gotDeep.declaredType != "TIMESTAMPTZ" {
		t.Fatalf("inferVolatileDefaultType(deep COALESCE): got (%+v, ok=%v), want (string, TIMESTAMPTZ)", gotDeep, ok)
	}

	// GCD and LCM require integer-like/NULL operands (reject floating-point args).
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_gcd_float (id INT PRIMARY KEY, n BIGINT DEFAULT GCD(RANDOM(), 2))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_gcd_float to fail for float GCD operand")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_lcm_float (id INT PRIMARY KEY, n BIGINT DEFAULT LCM(RANDOM(), 2))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_lcm_float to fail for float LCM operand")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_gcd_lcm_int (id INT PRIMARY KEY, g BIGINT DEFAULT GCD(NEXTVAL('seq_gcd'), 6), l BIGINT DEFAULT LCM(NEXTVAL('seq_lcm'), 6))`); err != nil {
		t.Fatalf("CREATE TABLE ok_gcd_lcm_int failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_gcd_lcm_int (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_gcd_lcm_int failed: %v", err)
	}
	var gVal, lVal int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT g, l FROM ok_gcd_lcm_int WHERE id = 1`).Scan(&gVal, &lVal); err != nil {
		t.Fatalf("SELECT from ok_gcd_lcm_int failed: %v", err)
	}
	if gVal != 1 || lVal != 6 {
		t.Fatalf("ok_gcd_lcm_int: got (g=%d, l=%d), want (1, 6)", gVal, lVal)
	}

	// SQRT(RANDOM()) / 2 returns FLOAT8 cleanly.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_sqrt_div (id INT PRIMARY KEY, f DOUBLE PRECISION DEFAULT (SQRT(RANDOM()) / 2))`); err != nil {
		t.Fatalf("CREATE TABLE ok_sqrt_div failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_sqrt_div (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_sqrt_div failed: %v", err)
	}
	var sqrtF float64
	if err := sqlDB.QueryRowContext(ctx, `SELECT f FROM ok_sqrt_div WHERE id = 1`).Scan(&sqrtF); err != nil {
		t.Fatalf("SELECT from ok_sqrt_div failed: %v", err)
	}
	if sqrtF < 0 || sqrtF > 0.5 {
		t.Fatalf("ok_sqrt_div.f: got %v, want in [0, 0.5]", sqrtF)
	}

	// ROUND on integer arg0 with negative integer precision also preserves integer type.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_round_neg_bitand (id INT PRIMARY KEY, n BIGINT DEFAULT (ROUND(NEXTVAL('seq_rnd_neg'), -1) & 15))`); err != nil {
		t.Fatalf("CREATE TABLE ok_round_neg_bitand failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_round_neg_bitand (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_round_neg_bitand failed: %v", err)
	}
	var rndNegN int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT n FROM ok_round_neg_bitand WHERE id = 1`).Scan(&rndNegN); err != nil {
		t.Fatalf("SELECT from ok_round_neg_bitand failed: %v", err)
	}
	if rndNegN != 0 {
		t.Fatalf("ok_round_neg_bitand.n: got %d, want 0", rndNegN)
	}

	// Math function arity, computed integer ROUND precision, and WIDTH_BUCKET count validation.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_mod_arity (id INT PRIMARY KEY, f DOUBLE PRECISION DEFAULT MOD(RANDOM()))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_mod_arity to fail for wrong MOD arity")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_round_expr_prec (id INT PRIMARY KEY, n BIGINT DEFAULT ROUND(NEXTVAL('seq_rnd_expr'), 1 + 1))`); err != nil {
		t.Fatalf("CREATE TABLE ok_round_expr_prec failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_round_expr_prec (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_round_expr_prec failed: %v", err)
	}
	var rndExprN int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT n FROM ok_round_expr_prec WHERE id = 1`).Scan(&rndExprN); err != nil {
		t.Fatalf("SELECT from ok_round_expr_prec failed: %v", err)
	}
	if rndExprN != 1 {
		t.Fatalf("ok_round_expr_prec.n: got %d, want 1", rndExprN)
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_width_bucket_float (id INT PRIMARY KEY, n BIGINT DEFAULT WIDTH_BUCKET(1, 0, 10, RANDOM()))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_width_bucket_float to fail for float WIDTH_BUCKET count")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_width_bucket (id INT PRIMARY KEY, n BIGINT DEFAULT WIDTH_BUCKET(NEXTVAL('seq_wb'), 0, 10, 5))`); err != nil {
		t.Fatalf("CREATE TABLE ok_width_bucket failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_width_bucket (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_width_bucket failed: %v", err)
	}
	var wbN int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT n FROM ok_width_bucket WHERE id = 1`).Scan(&wbN); err != nil {
		t.Fatalf("SELECT from ok_width_bucket failed: %v", err)
	}
	if wbN != 1 {
		t.Fatalf("ok_width_bucket.n: got %d, want 1", wbN)
	}

	// TO_REGROLE validates its operand via inferDefaultSQLType (preserving NULLIF arg0).
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_to_regrole_nullif (id INT PRIMARY KEY, r BIGINT DEFAULT TO_REGROLE(NULLIF('postgres', 0.5)))`); err != nil {
		t.Fatalf("CREATE TABLE ok_to_regrole_nullif failed: %v", err)
	}

	// UUID columns reject temporal volatile defaults (e.g. CASE/NOW()).
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_uuid_temporal_case (id INT PRIMARY KEY, u UUID DEFAULT CASE WHEN RANDOM() >= 0 THEN NOW() ELSE NOW() END)`); err == nil {
		t.Fatal("expected CREATE TABLE bad_uuid_temporal_case to fail for temporal default on UUID column")
	}

	// Volatile ARRAY[...] defaults remain fail-closed instead of widening through RowColJSON.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_volatile_array (id INT PRIMARY KEY, b BOOLEAN[] DEFAULT ARRAY[RANDOM()])`); err == nil {
		t.Fatal("expected CREATE TABLE bad_volatile_array to fail for volatile ArrayExpr default")
	}

	// Array-returning functions and subscript expressions remain fail-closed.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_array_func_default (id INT PRIMARY KEY, j JSONB DEFAULT CURRENT_SCHEMAS(true))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_array_func_default to fail for SQLTypeArray default")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_subscript_default (id INT PRIMARY KEY, t TEXT DEFAULT (ARRAY['a', 'b'])[CASE WHEN RANDOM() >= 0 THEN 1 ELSE 2 END])`); err == nil {
		t.Fatal("expected CREATE TABLE bad_subscript_default to fail for volatile SubscriptExpr default")
	}

	// ABS and NULLIF enforce exact arity (including volatile operands).
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_abs_nextval_arity (id INT PRIMARY KEY, n BIGINT DEFAULT ABS(NEXTVAL('seq_abs_arity'), 1))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_abs_nextval_arity to fail for wrong ABS arity")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_nullif_arity (id INT PRIMARY KEY, n BIGINT DEFAULT NULLIF(NEXTVAL('seq_nullif_arity')))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_nullif_arity to fail for wrong NULLIF arity")
	}

	// IS NULL / IS NOT NULL propagate unknown operand type (fail closed).
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_is_null_unknown (id INT PRIMARY KEY, b BOOLEAN DEFAULT (ABS(GEN_RANDOM_UUID()) IS NULL))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_is_null_unknown to fail when operand type is unknown")
	}

	// ROUND on integer arg0 with float precision (e.g. 1.0) still preserves integer type.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_round_float_prec (id INT PRIMARY KEY, n BIGINT DEFAULT (ROUND(NEXTVAL('seq_rnd_flt'), 1.0) & 1))`); err != nil {
		t.Fatalf("CREATE TABLE ok_round_float_prec failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_round_float_prec (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_round_float_prec failed: %v", err)
	}
	var rndFltN int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT n FROM ok_round_float_prec WHERE id = 1`).Scan(&rndFltN); err != nil {
		t.Fatalf("SELECT from ok_round_float_prec failed: %v", err)
	}
	if rndFltN != 1 {
		t.Fatalf("ok_round_float_prec.n: got %d, want 1", rndFltN)
	}

	// UUID columns reject widened COALESCE/CASE expressions that contain any temporal branch,
	// while TEXT columns still accept them.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_uuid_coalesce_now (id INT PRIMARY KEY, u UUID DEFAULT COALESCE(NOW(), GEN_RANDOM_UUID()))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_uuid_coalesce_now to fail for temporal branch in UUID default")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_uuid_case_now (id INT PRIMARY KEY, u UUID DEFAULT CASE WHEN RANDOM() >= 0 THEN NOW() ELSE GEN_RANDOM_UUID() END)`); err == nil {
		t.Fatal("expected CREATE TABLE bad_uuid_case_now to fail for temporal branch in UUID default")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_text_coalesce_now_uuid (id INT PRIMARY KEY, t TEXT DEFAULT COALESCE(NOW(), GEN_RANDOM_UUID()))`); err != nil {
		t.Fatalf("CREATE TABLE ok_text_coalesce_now_uuid failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_text_coalesce_now_uuid (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_text_coalesce_now_uuid failed: %v", err)
	}
	var gotTextNowUUID string
	if err := sqlDB.QueryRowContext(ctx, `SELECT t FROM ok_text_coalesce_now_uuid WHERE id = 1`).Scan(&gotTextNowUUID); err != nil {
		t.Fatalf("SELECT from ok_text_coalesce_now_uuid failed: %v", err)
	}
	if gotTextNowUUID == "" {
		t.Fatal("ok_text_coalesce_now_uuid.t: got empty string")
	}

	// RowColUint64 widens to RowColFloat64 for volatile defaults.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_uint64_to_float_default (id INT PRIMARY KEY, f DOUBLE PRECISION DEFAULT CASE WHEN RANDOM() >= 0 THEN 9223372036854775808 ELSE 0 END)`); err != nil {
		t.Fatalf("CREATE TABLE ok_uint64_to_float_default failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_uint64_to_float_default (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_uint64_to_float_default failed: %v", err)
	}
	var gotF float64
	if err := sqlDB.QueryRowContext(ctx, `SELECT f FROM ok_uint64_to_float_default WHERE id = 1`).Scan(&gotF); err != nil {
		t.Fatalf("SELECT from ok_uint64_to_float_default failed: %v", err)
	}
	if gotF != 9223372036854775808.0 {
		t.Fatalf("ok_uint64_to_float_default.f: got %v, want 9223372036854775808", gotF)
	}

	// Mixed temporal + invalid-temporal untyped literal (e.g. UUID literal) must
	// preserve hasTemporalBranch so UUID columns still reject it while TEXT accepts.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_uuid_case_now_lit (id INT PRIMARY KEY, u UUID DEFAULT CASE WHEN RANDOM() >= 0 THEN NOW() ELSE '00000000-0000-0000-0000-000000000000' END)`); err == nil {
		t.Fatal("expected CREATE TABLE bad_uuid_case_now_lit to fail for temporal branch in UUID default")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_text_case_now_lit (id INT PRIMARY KEY, t TEXT DEFAULT CASE WHEN RANDOM() >= 0 THEN NOW() ELSE '00000000-0000-0000-0000-000000000000' END)`); err != nil {
		t.Fatalf("CREATE TABLE ok_text_case_now_lit failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_text_case_now_lit (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_text_case_now_lit failed: %v", err)
	}

	// Unlisted catalog functions (not in default allowlist) fail closed.
	for _, tc := range []struct {
		name string
		ddl  string
	}{
		{"split_part", `CREATE TABLE bad_split_part_default (id INT PRIMARY KEY, t TEXT DEFAULT SPLIT_PART(GEN_RANDOM_UUID(), '-'))`},
		{"pg_input_is_valid", `CREATE TABLE bad_pg_input_is_valid_default (id INT PRIMARY KEY, b BOOLEAN DEFAULT PG_INPUT_IS_VALID(GEN_RANDOM_UUID()))`},
		{"ascii", `CREATE TABLE bad_ascii_default (id INT PRIMARY KEY, n INT DEFAULT ASCII(GEN_RANDOM_UUID(), 1))`},
	} {
		t.Run("disallowed_"+tc.name, func(t *testing.T) {
			if _, err := sqlDB.ExecContext(ctx, tc.ddl); err == nil {
				t.Fatalf("expected %s to fail for non-allowlisted function", tc.ddl)
			}
		})
	}

	// Scalar JSONB accepts RowColUint64, and ROUND preserves SQLTypeUint64 so
	// BIGINT rejects uint64 results instead of silently widening through int8.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_jsonb_uint64_default (id INT PRIMARY KEY, j JSONB DEFAULT CASE WHEN RANDOM() >= 0 THEN 9223372036854775808 ELSE 0 END)`); err != nil {
		t.Fatalf("CREATE TABLE ok_jsonb_uint64_default failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_jsonb_uint64_default (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_jsonb_uint64_default failed: %v", err)
	}
	var gotJSON string
	if err := sqlDB.QueryRowContext(ctx, `SELECT j FROM ok_jsonb_uint64_default WHERE id = 1`).Scan(&gotJSON); err != nil {
		t.Fatalf("SELECT from ok_jsonb_uint64_default failed: %v", err)
	}
	if strings.TrimSpace(gotJSON) != "9223372036854775808" {
		t.Fatalf("ok_jsonb_uint64_default.j: got %q, want %q", gotJSON, "9223372036854775808")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_bigint_round_uint64 (id INT PRIMARY KEY, n BIGINT DEFAULT ROUND(CASE WHEN RANDOM() >= 0 THEN 9223372036854775808 ELSE 0 END))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_bigint_round_uint64 to fail for uint64 ROUND result on BIGINT column")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_bigint_div_uint64 (id INT PRIMARY KEY, n BIGINT DEFAULT DIV(CASE WHEN RANDOM() >= 0 THEN 9223372036854775808 ELSE 0 END, 1))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_bigint_div_uint64 to fail for uint64 DIV dividend on BIGINT column")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_float_div_uint64 (id INT PRIMARY KEY, f DOUBLE PRECISION DEFAULT DIV(CASE WHEN RANDOM() >= 0 THEN 9223372036854775808 ELSE 0 END, 1))`); err != nil {
		t.Fatalf("CREATE TABLE ok_float_div_uint64 failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_bigint_mod_uint64 (id INT PRIMARY KEY, n BIGINT DEFAULT MOD(CASE WHEN RANDOM() >= 0 THEN 9223372036854775808 ELSE 0 END, 18446744073709551615))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_bigint_mod_uint64 to fail for uint64 MOD result on BIGINT column")
	}
}
