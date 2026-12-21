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

	// Non-allowlisted volatile math functions (ABS, MOD, DIV, GCD, LCM,
	// WIDTH_BUCKET, ROUND, SQRT) fail closed (matching origin/main).
	for _, tc := range []struct {
		name string
		ddl  string
	}{
		{"abs", `CREATE TABLE bad_abs_default (id INT PRIMARY KEY, n BIGINT DEFAULT ABS(NEXTVAL('seq_abs')))`},
		{"mod", `CREATE TABLE bad_mod_default (id INT PRIMARY KEY, n BIGINT DEFAULT MOD(NEXTVAL('seq_mod'), 2))`},
		{"div", `CREATE TABLE bad_div_default (id INT PRIMARY KEY, n BIGINT DEFAULT DIV(NEXTVAL('seq_div'), 2))`},
		{"gcd", `CREATE TABLE bad_gcd_default (id INT PRIMARY KEY, n BIGINT DEFAULT GCD(NEXTVAL('seq_gcd'), 6))`},
		{"lcm", `CREATE TABLE bad_lcm_default (id INT PRIMARY KEY, n BIGINT DEFAULT LCM(NEXTVAL('seq_lcm'), 6))`},
		{"width_bucket", `CREATE TABLE bad_wb_default (id INT PRIMARY KEY, n BIGINT DEFAULT WIDTH_BUCKET(NEXTVAL('seq_wb'), 0, 10, 5))`},
		{"round", `CREATE TABLE bad_round_default (id INT PRIMARY KEY, n BIGINT DEFAULT ROUND(NEXTVAL('seq_rnd')))`},
		{"sqrt", `CREATE TABLE bad_sqrt_default (id INT PRIMARY KEY, f DOUBLE PRECISION DEFAULT SQRT(RANDOM()))`},
	} {
		t.Run("fail_closed_"+tc.name, func(t *testing.T) {
			if _, err := sqlDB.ExecContext(ctx, tc.ddl); err == nil {
				t.Fatalf("expected %s to fail closed", tc.ddl)
			}
		})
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

	// NULLIF enforces exact arity (including volatile operands).
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_nullif_arity (id INT PRIMARY KEY, n BIGINT DEFAULT NULLIF(NEXTVAL('seq_nullif_arity')))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_nullif_arity to fail for wrong NULLIF arity")
	}

	// IS NULL / IS NOT NULL propagate unknown operand type (fail closed).
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_is_null_unknown (id INT PRIMARY KEY, b BOOLEAN DEFAULT (ABS(GEN_RANDOM_UUID()) IS NULL))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_is_null_unknown to fail when operand type is unknown")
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

	// OpDiv / OpPow return FLOAT8 directly (matching origin/main) even when an
	// operand is a numeric function outside the top-level allowlist.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_random_div_abs (id INT PRIMARY KEY, f DOUBLE PRECISION DEFAULT (RANDOM() / ABS(2)))`); err != nil {
		t.Fatalf("CREATE TABLE ok_random_div_abs failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_random_div_abs (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_random_div_abs failed: %v", err)
	}
	var gotDivF float64
	if err := sqlDB.QueryRowContext(ctx, `SELECT f FROM ok_random_div_abs WHERE id = 1`).Scan(&gotDivF); err != nil {
		t.Fatalf("SELECT from ok_random_div_abs failed: %v", err)
	}
	if gotDivF < 0 || gotDivF >= 0.5 {
		t.Fatalf("ok_random_div_abs.f: got %v, want in [0, 0.5)", gotDivF)
	}

	// Binary bitwise ops fall back to InferExprType for non-allowlisted integer
	// operands (like ABS(1)), while keeping top-level ABS fail-closed.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_bitand_abs (id INT PRIMARY KEY, n BIGINT DEFAULT (NEXTVAL('seq_bit_abs') & ABS(1)))`); err != nil {
		t.Fatalf("CREATE TABLE ok_bitand_abs failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_bitand_abs (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_bitand_abs failed: %v", err)
	}
	var gotBitAbs int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT n FROM ok_bitand_abs WHERE id = 1`).Scan(&gotBitAbs); err != nil {
		t.Fatalf("SELECT from ok_bitand_abs failed: %v", err)
	}
	if gotBitAbs != 1 {
		t.Fatalf("ok_bitand_abs.n: got %d, want 1", gotBitAbs)
	}

	// TO_REGROLE preserves origin/main's constant-expression fallback (e.g. SPLIT_PART).
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_to_regrole_split_part (id INT PRIMARY KEY, r BIGINT DEFAULT TO_REGROLE(SPLIT_PART('postgres-x', '-', 1)))`); err != nil {
		t.Fatalf("CREATE TABLE ok_to_regrole_split_part failed: %v", err)
	}

	// Binary bitwise ops match origin/main even with non-allowlisted operands like ROUND(1).
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_bitand_round (id INT PRIMARY KEY, n BIGINT DEFAULT (NEXTVAL('seq_bit_round') & ROUND(1)))`); err != nil {
		t.Fatalf("CREATE TABLE ok_bitand_round failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_bitand_round (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_bitand_round failed: %v", err)
	}
	var gotBitRound int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT n FROM ok_bitand_round WHERE id = 1`).Scan(&gotBitRound); err != nil {
		t.Fatalf("SELECT from ok_bitand_round failed: %v", err)
	}
	if gotBitRound != 1 {
		t.Fatalf("ok_bitand_round.n: got %d, want 1", gotBitRound)
	}

	// IN list items and LIKE patterns must be static (reject volatile RHS),
	// while volatile LHS with static LIKE pattern remains accepted.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_like_volatile_pat (id INT PRIMARY KEY, b BOOLEAN DEFAULT ('abc' LIKE GEN_RANDOM_UUID()))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_like_volatile_pat to fail for volatile LIKE pattern")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_in_volatile_item (id INT PRIMARY KEY, b BOOLEAN DEFAULT (1 IN (NEXTVAL('ss'))))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_in_volatile_item to fail for volatile IN list item")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_in_expr_item (id INT PRIMARY KEY, b BOOLEAN DEFAULT (RANDOM() IN (1 + 2)))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_in_expr_item to fail for non-literal IN list item")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_in_uuid_invalid (id INT PRIMARY KEY, b BOOLEAN DEFAULT (GEN_RANDOM_UUID() IN ('not-a-uuid')))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_in_uuid_invalid to fail for invalid UUID IN list item")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_in_uuid_int (id INT PRIMARY KEY, b BOOLEAN DEFAULT (GEN_RANDOM_UUID() IN (123)))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_in_uuid_int to fail for non-string UUID IN list item")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_in_uuid_valid (id INT PRIMARY KEY, b BOOLEAN DEFAULT (GEN_RANDOM_UUID() IN ('00000000-0000-0000-0000-000000000000')))`); err != nil {
		t.Fatalf("CREATE TABLE ok_in_uuid_valid failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_in_uuid_valid (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_in_uuid_valid failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_like_func_pat (id INT PRIMARY KEY, b BOOLEAN DEFAULT (GEN_RANDOM_UUID() LIKE LOWER('%a%')))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_like_func_pat to fail for non-literal LIKE pattern")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE bad_like_int_pat (id INT PRIMARY KEY, b BOOLEAN DEFAULT (GEN_RANDOM_UUID() LIKE 1))`); err == nil {
		t.Fatal("expected CREATE TABLE bad_like_int_pat to fail for non-string LIKE pattern")
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE ok_like_volatile_lhs (id INT PRIMARY KEY, b BOOLEAN DEFAULT (GEN_RANDOM_UUID() LIKE '%-%'))`); err != nil {
		t.Fatalf("CREATE TABLE ok_like_volatile_lhs failed: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO ok_like_volatile_lhs (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into ok_like_volatile_lhs failed: %v", err)
	}
	var gotLike bool
	if err := sqlDB.QueryRowContext(ctx, `SELECT b FROM ok_like_volatile_lhs WHERE id = 1`).Scan(&gotLike); err != nil {
		t.Fatalf("SELECT from ok_like_volatile_lhs failed: %v", err)
	}
	if !gotLike {
		t.Fatal("ok_like_volatile_lhs.b: got false, want true")
	}
}
