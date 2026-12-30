package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func setupRandomCompatHitsTable(t *testing.T, db *stdsql.DB, engine string) {
	t.Helper()
	ctx := context.Background()
	pkSpec := " PRIMARY KEY"
	if engine == "column" {
		pkSpec = ""
	}
	ddl := fmt.Sprintf(`CREATE TABLE hits (
		id BIGINT%s,
		UserID BIGINT,
		CounterID BIGINT,
		ClientTimeZone BIGINT,
		EventDate DATE,
		EventTime TIMESTAMP,
		Referer TEXT
	) ENGINE = %s`, pkSpec, engine)
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		t.Fatalf("CREATE TABLE hits (%s): %v", engine, err)
	}
	inserts := []string{
		// Week of 2013-07-15 (Mon 2013-07-15 .. Sun 2013-07-21)
		`INSERT INTO hits (id, UserID, CounterID, ClientTimeZone, EventDate, EventTime, Referer) VALUES (1, 101, 62, 3, '2013-07-15', '2013-07-15 01:10:00', 'http://www.Example.com/a')`,
		`INSERT INTO hits (id, UserID, CounterID, ClientTimeZone, EventDate, EventTime, Referer) VALUES (2, 101, 62, 3, '2013-07-17', '2013-07-15 22:45:00', 'http://www.example.org/b')`,
		`INSERT INTO hits (id, UserID, CounterID, ClientTimeZone, EventDate, EventTime, Referer) VALUES (3, 202, 62, 4, '2013-07-18', '2013-07-18 12:00:00', 'http://Alpha.io/c')`,
		`INSERT INTO hits (id, UserID, CounterID, ClientTimeZone, EventDate, EventTime, Referer) VALUES (4, 202, 100, 4, '2013-07-19', '2013-07-19 08:30:00', 'http://beta.io/d')`,
		// Week of 2013-07-22 (Mon 2013-07-22 .. Sun 2013-07-28)
		`INSERT INTO hits (id, UserID, CounterID, ClientTimeZone, EventDate, EventTime, Referer) VALUES (5, 303, 100, 5, '2013-07-22', '2013-07-22 09:00:00', 'http://www.Beta.net/e')`,
		`INSERT INTO hits (id, UserID, CounterID, ClientTimeZone, EventDate, EventTime, Referer) VALUES (6, 303, 62, 5, '2013-07-24', '2013-07-24 10:00:00', 'https://secure.example.com/f')`,
		// NULL / empty edge rows
		`INSERT INTO hits (id, UserID, CounterID, ClientTimeZone, EventDate, EventTime, Referer) VALUES (7, NULL, 62, NULL, NULL, NULL, NULL)`,
		`INSERT INTO hits (id, UserID, CounterID, ClientTimeZone, EventDate, EventTime, Referer) VALUES (8, 404, 100, 6, '2013-07-25', '2013-07-25 14:00:00', 'http://www.Éclair.fr/g')`,
	}
	for _, q := range inserts {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("INSERT (%s) %q: %v", engine, q, err)
		}
	}
}

func TestRandomSQLCompat_RowAndColumnar(t *testing.T) {
	for _, engine := range []string{"row", "column"} {
		t.Run("engine_"+engine, func(t *testing.T) {
			mgr, cleanup := openTestManager(t)
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()
			setupRandomCompatHitsTable(t, db, engine)
			if col, err := mgr.OpenCollection("hits"); err == nil {
				if err := col.Flush(); err != nil {
					t.Fatalf("Flush hits (%s): %v", engine, err)
				}
			}
			ctx := context.Background()

			// R14 / R20 / R25 shape: INTERSECT inside derived table and nested scalar subquery.
			t.Run("R14_R20_derived_and_scalar_INTERSECT", func(t *testing.T) {
				var cnt int64
				q := `SELECT (SELECT COUNT(*) FROM (SELECT UserID FROM hits WHERE CounterID = 62 GROUP BY UserID INTERSECT SELECT UserID FROM hits WHERE CounterID = 100 GROUP BY UserID) t)`
				if err := db.QueryRowContext(ctx, q).Scan(&cnt); err != nil {
					t.Fatalf("query %q: %v", q, err)
				}
				// Users in CounterID=62: {101, 202, 303, NULL}; CounterID=100: {202, 303, 404}.
				// Intersection: {202, 303} -> count 2.
				if cnt != 2 {
					t.Fatalf("scalar INTERSECT count = %d, want 2", cnt)
				}

				// Self-INTERSECT includes NULL as a distinct value per PostgreSQL.
				qSelf := `SELECT (SELECT COUNT(*) FROM (SELECT UserID FROM hits GROUP BY UserID INTERSECT SELECT UserID FROM hits GROUP BY UserID) t)`
				if err := db.QueryRowContext(ctx, qSelf).Scan(&cnt); err != nil {
					t.Fatalf("query %q: %v", qSelf, err)
				}
				// Distinct UserIDs: {101, 202, 303, 404, NULL} -> count 5.
				if cnt != 5 {
					t.Fatalf("self INTERSECT count = %d, want 5", cnt)
				}
			})

			// R25 / R39 shape: EXCEPT inside IN (...) subquery.
			t.Run("R25_R39_IN_subquery_EXCEPT", func(t *testing.T) {
				q := `SELECT id, ClientTimeZone FROM hits
					WHERE ClientTimeZone IN (
						SELECT ClientTimeZone FROM hits WHERE CounterID = 62 GROUP BY ClientTimeZone
						EXCEPT
						SELECT ClientTimeZone FROM hits WHERE CounterID = 100 GROUP BY ClientTimeZone
					)
					ORDER BY id`
				rows, err := db.QueryContext(ctx, q)
				if err != nil {
					t.Fatalf("query %q: %v", q, err)
				}
				defer func() { _ = rows.Close() }()
				type row struct {
					id int64
					tz int64
				}
				var got []row
				for rows.Next() {
					var r row
					if err := rows.Scan(&r.id, &r.tz); err != nil {
						t.Fatalf("scan: %v", err)
					}
					got = append(got, r)
				}
				if err := rows.Err(); err != nil {
					t.Fatalf("rows.Err: %v", err)
				}
				// CounterID=62 timezones: {3, 4, 5, NULL}; CounterID=100: {4, 5, 6}.
				// EXCEPT -> {3, NULL}. In SQL, ClientTimeZone IN (3, NULL) matches only rows with ClientTimeZone = 3 (ids 1, 2).
				want := []row{{1, 3}, {2, 3}}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("IN EXCEPT = %v, want %v", got, want)
				}

				// Self-EXCEPT produces empty set -> 0 rows.
				qEmpty := `SELECT COUNT(*) FROM hits WHERE ClientTimeZone IN (SELECT ClientTimeZone FROM hits GROUP BY ClientTimeZone EXCEPT SELECT ClientTimeZone FROM hits GROUP BY ClientTimeZone)`
				var cnt int64
				if err := db.QueryRowContext(ctx, qEmpty).Scan(&cnt); err != nil {
					t.Fatalf("query %q: %v", qEmpty, err)
				}
				if cnt != 0 {
					t.Fatalf("self EXCEPT IN count = %d, want 0", cnt)
				}
			})

			// R55 exact shape: LOWER(CASE WHEN Referer LIKE 'http://www.%' THEN SUBSTRING(Referer, 12, 1) ELSE SUBSTRING(Referer, 8, 1) END)
			t.Run("R55_SUBSTRING_in_CASE_and_SUBSTR_alias", func(t *testing.T) {
				q := `SELECT LOWER(CASE WHEN Referer LIKE 'http://www.%' THEN SUBSTRING(Referer, 12, 1) ELSE SUBSTRING(Referer, 8, 1) END) AS first_char, CounterID, COUNT(*) AS cnt
					FROM hits
					WHERE Referer LIKE 'http://%'
					GROUP BY first_char, CounterID
					ORDER BY CounterID, first_char`
				rows, err := db.QueryContext(ctx, q)
				if err != nil {
					t.Fatalf("R55 query: %v", err)
				}
				defer func() { _ = rows.Close() }()
				type rec struct {
					ch  string
					cid int64
					cnt int64
				}
				var got []rec
				for rows.Next() {
					var r rec
					if err := rows.Scan(&r.ch, &r.cid, &r.cnt); err != nil {
						t.Fatalf("scan: %v", err)
					}
					got = append(got, r)
				}
				if err := rows.Err(); err != nil {
					t.Fatalf("rows.Err: %v", err)
				}
				// Matching http://% rows:
				// id 1 (cid=62): http://www.Example.com/a -> 'e'
				// id 2 (cid=62): http://www.example.org/b -> 'e'
				// id 3 (cid=62): http://Alpha.io/c -> 'a'
				// id 4 (cid=100): http://beta.io/d -> 'b'
				// id 5 (cid=100): http://www.Beta.net/e -> 'b'
				// id 8 (cid=100): http://www.Éclair.fr/g -> 'é'
				want := []rec{
					{"a", 62, 1},
					{"e", 62, 2},
					{"b", 100, 2},
					{"é", 100, 1},
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("R55 got = %v, want %v", got, want)
				}

				// Parity check: SUBSTR, 2-arg SUBSTRING, SQL-standard SUBSTRING(... FROM ... FOR ...), and NULL propagation.
				q2 := `SELECT id, SUBSTR(Referer, 1, 4), SUBSTRING(Referer FROM 1 FOR 4), SUBSTRING(Referer, 8)
					FROM hits WHERE id IN (3, 7) ORDER BY id`
				rows2, err := db.QueryContext(ctx, q2)
				if err != nil {
					t.Fatalf("SUBSTR parity query: %v", err)
				}
				defer func() { _ = rows2.Close() }()
				type pRow struct {
					id   int64
					s1   stdsql.NullString
					s2   stdsql.NullString
					tail stdsql.NullString
				}
				var got2 []pRow
				for rows2.Next() {
					var r pRow
					if err := rows2.Scan(&r.id, &r.s1, &r.s2, &r.tail); err != nil {
						t.Fatalf("scan: %v", err)
					}
					got2 = append(got2, r)
				}
				if err := rows2.Err(); err != nil {
					t.Fatalf("rows2.Err: %v", err)
				}
				want2 := []pRow{
					{3, stdsql.NullString{String: "http", Valid: true}, stdsql.NullString{String: "http", Valid: true}, stdsql.NullString{String: "Alpha.io/c", Valid: true}},
					{7, stdsql.NullString{}, stdsql.NullString{}, stdsql.NullString{}},
				}
				if !reflect.DeepEqual(got2, want2) {
					t.Fatalf("SUBSTR/SUBSTRING parity = %+v, want %+v", got2, want2)
				}
			})

			// R53 exact shape: CAST(DATE_TRUNC('week', EventDate) AS DATE) in SELECT and GROUP BY.
			t.Run("R53_CAST_DATE_TRUNC_AS_DATE", func(t *testing.T) {
				q := `SELECT CAST(DATE_TRUNC('week', EventDate) AS DATE) AS week_start, CounterID, COUNT(*) AS cnt
					FROM hits
					WHERE EventDate IS NOT NULL
					GROUP BY CAST(DATE_TRUNC('week', EventDate) AS DATE), CounterID
					ORDER BY week_start, CounterID`
				rows, err := db.QueryContext(ctx, q)
				if err != nil {
					t.Fatalf("R53 query: %v", err)
				}
				defer func() { _ = rows.Close() }()
				type rec struct {
					week string
					cid  int64
					cnt  int64
				}
				var got []rec
				for rows.Next() {
					var r rec
					if err := rows.Scan(&r.week, &r.cid, &r.cnt); err != nil {
						t.Fatalf("scan: %v", err)
					}
					got = append(got, r)
				}
				if err := rows.Err(); err != nil {
					t.Fatalf("rows.Err: %v", err)
				}
				want := []rec{
					{"2013-07-15", 62, 3},
					{"2013-07-15", 100, 1},
					{"2013-07-22", 62, 1},
					{"2013-07-22", 100, 2},
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("R53 got = %v, want %v", got, want)
				}

				// GROUP BY CAST(EventTime AS DATE) must collapse distinct times on the same day into one group.
				qDay := `SELECT CAST(EventTime AS DATE) AS d, COUNT(*) AS cnt
					FROM hits
					WHERE id IN (1, 2, 7)
					GROUP BY CAST(EventTime AS DATE)
					ORDER BY d NULLS LAST`
				rowsDay, err := db.QueryContext(ctx, qDay)
				if err != nil {
					t.Fatalf("GROUP BY CAST(EventTime AS DATE): %v", err)
				}
				defer func() { _ = rowsDay.Close() }()
				type dRec struct {
					d   stdsql.NullString
					cnt int64
				}
				var gotDay []dRec
				for rowsDay.Next() {
					var r dRec
					if err := rowsDay.Scan(&r.d, &r.cnt); err != nil {
						t.Fatalf("scan day: %v", err)
					}
					gotDay = append(gotDay, r)
				}
				if err := rowsDay.Err(); err != nil {
					t.Fatalf("rowsDay.Err: %v", err)
				}
				wantDay := []dRec{
					{stdsql.NullString{String: "2013-07-15", Valid: true}, 2},
					{stdsql.NullString{Valid: false}, 1},
				}
				if !reflect.DeepEqual(gotDay, wantDay) {
					t.Fatalf("GROUP BY CAST(EventTime AS DATE) = %+v, want %+v", gotDay, wantDay)
				}
			})
		})
	}
}

func TestRandomSQLCompat_SetOpSemanticsAndPrecedence(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	ctx := context.Background()

	queryNullInts := func(q string) []stdsql.NullInt64 {
		t.Helper()
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("query %q: %v", q, err)
		}
		defer func() { _ = rows.Close() }()
		var out []stdsql.NullInt64
		for rows.Next() {
			var v stdsql.NullInt64
			if err := rows.Scan(&v); err != nil {
				t.Fatalf("scan %q: %v", q, err)
			}
			out = append(out, v)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err %q: %v", q, err)
		}
		return out
	}

	ni := func(v int64) stdsql.NullInt64 { return stdsql.NullInt64{Int64: v, Valid: true} }
	nullI := stdsql.NullInt64{Valid: false}

	// 1. INTERSECT / INTERSECT DISTINCT / INTERSECT ALL with duplicates and NULLs.
	got := queryNullInts(`VALUES (1), (1), (2), (NULL), (NULL) INTERSECT VALUES (1), (1), (1), (3), (NULL) ORDER BY 1 NULLS LAST`)
	if want := []stdsql.NullInt64{ni(1), nullI}; !reflect.DeepEqual(got, want) {
		t.Fatalf("INTERSECT = %v, want %v", got, want)
	}
	got = queryNullInts(`VALUES (1), (1), (2), (NULL), (NULL) INTERSECT DISTINCT VALUES (1), (1), (3), (NULL) ORDER BY 1 NULLS LAST`)
	if want := []stdsql.NullInt64{ni(1), nullI}; !reflect.DeepEqual(got, want) {
		t.Fatalf("INTERSECT DISTINCT = %v, want %v", got, want)
	}
	got = queryNullInts(`VALUES (1), (1), (1), (2), (NULL), (NULL) INTERSECT ALL VALUES (1), (1), (3), (NULL), (NULL), (NULL) ORDER BY 1 NULLS LAST`)
	if want := []stdsql.NullInt64{ni(1), ni(1), nullI, nullI}; !reflect.DeepEqual(got, want) {
		t.Fatalf("INTERSECT ALL = %v, want %v", got, want)
	}

	// 2. EXCEPT / EXCEPT DISTINCT / EXCEPT ALL with duplicates and NULLs.
	got = queryNullInts(`VALUES (1), (1), (2), (3), (NULL), (NULL) EXCEPT VALUES (2), (NULL) ORDER BY 1 NULLS LAST`)
	if want := []stdsql.NullInt64{ni(1), ni(3)}; !reflect.DeepEqual(got, want) {
		t.Fatalf("EXCEPT = %v, want %v", got, want)
	}
	got = queryNullInts(`VALUES (1), (1), (NULL), (NULL) EXCEPT DISTINCT VALUES (2) ORDER BY 1 NULLS LAST`)
	if want := []stdsql.NullInt64{ni(1), nullI}; !reflect.DeepEqual(got, want) {
		t.Fatalf("EXCEPT DISTINCT = %v, want %v", got, want)
	}
	got = queryNullInts(`VALUES (1), (1), (1), (2), (2), (NULL), (NULL), (NULL) EXCEPT ALL VALUES (1), (2), (2), (2), (NULL) ORDER BY 1 NULLS LAST`)
	if want := []stdsql.NullInt64{ni(1), ni(1), nullI, nullI}; !reflect.DeepEqual(got, want) {
		t.Fatalf("EXCEPT ALL = %v, want %v", got, want)
	}

	// 3. PostgreSQL precedence: INTERSECT binds tighter than UNION and EXCEPT.
	// SELECT 1 UNION SELECT 2 INTERSECT SELECT 3 == SELECT 1 UNION (SELECT 2 INTERSECT SELECT 3) == {1}
	got = queryNullInts(`SELECT 1 UNION SELECT 2 INTERSECT SELECT 3 ORDER BY 1`)
	if want := []stdsql.NullInt64{ni(1)}; !reflect.DeepEqual(got, want) {
		t.Fatalf("UNION + INTERSECT precedence = %v, want %v", got, want)
	}
	// Parentheses override precedence: (SELECT 1 UNION SELECT 2) INTERSECT SELECT 2 == {2}
	got = queryNullInts(`(SELECT 1 UNION SELECT 2) INTERSECT SELECT 2 ORDER BY 1`)
	if want := []stdsql.NullInt64{ni(2)}; !reflect.DeepEqual(got, want) {
		t.Fatalf("parenthesized (UNION) INTERSECT = %v, want %v", got, want)
	}
	// SELECT 1 EXCEPT SELECT 1 INTERSECT SELECT 2 == SELECT 1 EXCEPT (SELECT 1 INTERSECT SELECT 2) == {1}
	got = queryNullInts(`SELECT 1 EXCEPT SELECT 1 INTERSECT SELECT 2 ORDER BY 1`)
	if want := []stdsql.NullInt64{ni(1)}; !reflect.DeepEqual(got, want) {
		t.Fatalf("EXCEPT + INTERSECT precedence = %v, want %v", got, want)
	}
	// Trailing ORDER BY + LIMIT applies to the outer UNION, NOT only to the inner INTERSECT.
	got = queryNullInts(`SELECT 3 UNION SELECT 1 INTERSECT SELECT 1 ORDER BY 1 DESC LIMIT 1`)
	if want := []stdsql.NullInt64{ni(3)}; !reflect.DeepEqual(got, want) {
		t.Fatalf("trailing ORDER BY/LIMIT scope on UNION+INTERSECT = %v, want %v", got, want)
	}
	// Left-associativity of UNION and EXCEPT:
	// VALUES (1),(2) EXCEPT VALUES (2) UNION VALUES (2) == {1, 2}
	got = queryNullInts(`VALUES (1), (2) EXCEPT VALUES (2) UNION VALUES (2) ORDER BY 1`)
	if want := []stdsql.NullInt64{ni(1), ni(2)}; !reflect.DeepEqual(got, want) {
		t.Fatalf("EXCEPT + UNION left-assoc = %v, want %v", got, want)
	}

	// 4. Parenthesized set-op subqueries in EXISTS, IN, scalar subquery, plus expression-list regressions.
	var ok bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS ((SELECT 1) INTERSECT (SELECT 1))`).Scan(&ok); err != nil || !ok {
		t.Fatalf("EXISTS parenthesized INTERSECT = (%v, %v), want (true, nil)", ok, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT 1 IN ((SELECT 1) EXCEPT (SELECT 2))`).Scan(&ok); err != nil || !ok {
		t.Fatalf("IN parenthesized EXCEPT = (%v, %v), want (true, nil)", ok, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT 2 IN ((SELECT 1), (SELECT 2))`).Scan(&ok); err != nil || !ok {
		t.Fatalf("IN list of scalar subqueries = (%v, %v), want (true, nil)", ok, err)
	}
	var sum int64
	if err := db.QueryRowContext(ctx, `SELECT ((SELECT 1) + 2)`).Scan(&sum); err != nil || sum != 3 {
		t.Fatalf("((SELECT 1) + 2) = (%d, %v), want (3, nil)", sum, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT ((SELECT 7) INTERSECT (SELECT 7))`).Scan(&sum); err != nil || sum != 7 {
		t.Fatalf("scalar parenthesized INTERSECT = (%d, %v), want (7, nil)", sum, err)
	}

	// 5. Error cases: column mismatch and WITH RECURSIVE fail-closed.
	if _, err := db.QueryContext(ctx, `SELECT 1, 2 INTERSECT SELECT 1`); err == nil || !strings.Contains(err.Error(), "same number of columns") {
		t.Fatalf("INTERSECT column mismatch err = %v, want 'same number of columns'", err)
	}
	if _, err := db.QueryContext(ctx, `SELECT 1, 2 EXCEPT SELECT 1`); err == nil || !strings.Contains(err.Error(), "same number of columns") {
		t.Fatalf("EXCEPT column mismatch err = %v, want 'same number of columns'", err)
	}
	if _, err := db.QueryContext(ctx, `WITH RECURSIVE t(n) AS (SELECT 1 INTERSECT SELECT n FROM t) SELECT * FROM t`); err == nil || !strings.Contains(err.Error(), "INTERSECT/EXCEPT") {
		t.Fatalf("WITH RECURSIVE INTERSECT err = %v, want INTERSECT/EXCEPT rejection", err)
	}
}

func TestRandomSQLCompat_DateCastValidationAndErrors(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	ctx := context.Background()

	// Valid timestamp-to-DATE casts.
	for _, tc := range []struct {
		q    string
		want string
	}{
		{`SELECT CAST('2013-07-15 00:00:00' AS DATE)`, "2013-07-15"},
		{`SELECT CAST('2013-07-15T23:59:59.999999Z' AS DATE)`, "2013-07-15"},
		{`SELECT CAST('2013-07-15 12:34:56+02:00' AS DATE)`, "2013-07-15"},
		{`SELECT '2013-07-15 00:00:00'::date`, "2013-07-15"},
		{`SELECT CAST(DATE_TRUNC('week', '2013-07-17') AS DATE)`, "2013-07-15"},
		{`SELECT CAST(DATE_TRUNC('month', '2013-07-17 15:20:30') AS DATE)`, "2013-07-01"},
	} {
		var got string
		if err := db.QueryRowContext(ctx, tc.q).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected err: %v", tc.q, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %q, want %q", tc.q, got, tc.want)
		}
	}

	// NULL propagation.
	var ns stdsql.NullString
	if err := db.QueryRowContext(ctx, `SELECT CAST(NULL AS DATE)`).Scan(&ns); err != nil || ns.Valid {
		t.Fatalf("CAST(NULL AS DATE) = (%+v, %v), want NULL", ns, err)
	}

	// Invalid date inputs must return SQLSTATE 22007 "invalid input syntax for type date".
	for _, bad := range []string{"nope", "not-a-date", "2013-02-30", "2013-07-15 bad", "0000-02-03"} {
		q := fmt.Sprintf(`SELECT CAST('%s' AS DATE)`, bad)
		var dummy string
		err := db.QueryRowContext(ctx, q).Scan(&dummy)
		if err == nil {
			t.Fatalf("%s succeeded with %q, want SQLSTATE 22007", q, dummy)
		}
		var stater interface{ SQLState() string }
		if !errors.As(err, &stater) || stater.SQLState() != "22007" {
			t.Fatalf("%s err = %v, want SQLSTATE 22007", q, err)
		}
		if !strings.Contains(err.Error(), "invalid input syntax for type date") {
			t.Fatalf("%s err = %q, want 'invalid input syntax for type date'", q, err.Error())
		}
	}
}

func TestRandomSQLCompat_SetOpColumnarNativeFastPath(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()
	ctx := context.Background()

	// Create a columnar table whose raw row payload (~1.5 MiB across 1500 rows)
	// far exceeds tightDB's 512 KiB MaxMemoryBytes budget. If any set-op branch
	// falls back to full-table memTable materialization instead of taking
	// evalNativeSelect over columnar parts, tightDB fails with ErrMemoryLimitExceeded.
	if _, err := db.ExecContext(ctx, `CREATE TABLE hits_col (
		id BIGINT NOT NULL,
		UserID BIGINT NOT NULL,
		WithHash BIGINT NOT NULL,
		IsDownload BIGINT NOT NULL,
		IsRefresh BIGINT NOT NULL,
		DontCountHits BIGINT NOT NULL,
		EventDate DATE NOT NULL,
		OpenstatServiceName TEXT,
		UTMSource TEXT,
		Payload TEXT NOT NULL
	) ENGINE = column`); err != nil {
		t.Fatalf("CREATE TABLE hits_col: %v", err)
	}
	payload := strings.Repeat("x", 1024)
	var (
		wantWithHash       int64
		wantDownload       int64
		wantLanded         int64
		landedUsers        = make(map[int64]struct{})
		hashUsers          = make(map[int64]struct{})
		earlyUsers         = make(map[int64]struct{})
		lateUsers          = make(map[int64]struct{})
		downloadUsers      = make(map[int64]struct{})
		batchInsertBuilder strings.Builder
	)
	const totalRows = 1500
	batchInsertBuilder.WriteString(`INSERT INTO hits_col (id, UserID, WithHash, IsDownload, IsRefresh, DontCountHits, EventDate, OpenstatServiceName, UTMSource, Payload) VALUES `)
	for i := 1; i <= totalRows; i++ {
		uid := int64(1 + (i % 12)) // 1..12
		withHash := int64(0)
		if i%3 == 0 {
			withHash = 1
			wantWithHash++
			hashUsers[uid] = struct{}{}
		}
		isDownload := int64(0)
		if i%5 == 0 {
			isDownload = 1
			wantDownload++
			downloadUsers[uid] = struct{}{}
		}
		isRefresh := int64(0)
		dontCount := int64(0)
		if i%4 == 0 {
			isRefresh = 1
		}
		if i%7 == 0 {
			dontCount = 1
		}
		if isRefresh == 0 && dontCount == 0 {
			wantLanded++
			landedUsers[uid] = struct{}{}
		}
		evDate := "2013-07-15"
		if i%2 == 0 {
			evDate = "2013-07-17"
			lateUsers[uid] = struct{}{}
		} else {
			earlyUsers[uid] = struct{}{}
		}
		openstatSQL := "NULL"
		switch i % 6 {
		case 0:
			openstatSQL = `'  Yandex.Direct  '`
		case 1:
			openstatSQL = `'yandex.direct'`
		case 2:
			openstatSQL = `'   Éclair  '`
		case 3:
			openstatSQL = `'   '`
		case 4:
			openstatSQL = `''`
		}
		utmSQL := "NULL"
		switch i % 4 {
		case 0:
			utmSQL = `'  Google  '`
		case 1:
			utmSQL = `'google'`
		case 2:
			utmSQL = `'  '`
		}
		if i > 1 {
			batchInsertBuilder.WriteString(", ")
		}
		fmt.Fprintf(&batchInsertBuilder, "(%d, %d, %d, %d, %d, %d, '%s', %s, %s, '%s')",
			i, uid, withHash, isDownload, isRefresh, dontCount, evDate, openstatSQL, utmSQL, payload)
	}
	if _, err := db.ExecContext(ctx, batchInsertBuilder.String()); err != nil {
		t.Fatalf("INSERT hits_col: %v", err)
	}
	if col, err := mgr.OpenCollection("hits_col"); err != nil {
		t.Fatalf("OpenCollection hits_col: %v", err)
	} else if err := col.Flush(); err != nil {
		t.Fatalf("Flush hits_col: %v", err)
	}

	// Small companion tables for extended-feature / JOIN / correlated tests.
	if _, err := db.ExecContext(ctx, `CREATE TABLE small_a (id BIGINT PRIMARY KEY, val BIGINT, tag TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE small_a: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE small_b (id BIGINT PRIMARY KEY, extra BIGINT)`); err != nil {
		t.Fatalf("CREATE TABLE small_b: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO small_a (id, val, tag) VALUES (1, 10, 'one'), (2, 20, 'two'), (3, 30, 'three')`); err != nil {
		t.Fatalf("INSERT small_a: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO small_b (id, extra) VALUES (1, 100), (2, -5), (3, 300)`); err != nil {
		t.Fatalf("INSERT small_b: %v", err)
	}

	// 512 KiB budget (with 2 workers for host-independent scratch sizing): well
	// below the ~1.5 MiB raw table size of hits_col, proving native columnar
	// execution skips full-table memTable materialization.
	tightDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(512*1024), tdbsql.WithWorkers(2))
	defer func() { _ = tightDB.Close() }()

	// Sanity check: forcing the extended executor (window function) on hits_col
	// DOES exceed the 512 KiB budget, confirming our budget threshold discriminates
	// native columnar execution from memTable full-table materialization.
	if _, err := tightDB.QueryContext(ctx, `SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM hits_col`); err == nil {
		t.Fatalf("expected full-table extended window query on hits_col to exceed 512 KiB budget, but it succeeded")
	}

	// 1. R62 shape: constant literal + COUNT(*) in UNION ALL (both branches native columnar).
	t.Run("R62_literal_plus_count_union_all", func(t *testing.T) {
		q := `SELECT 'with_hash' AS flag, COUNT(*) AS cnt FROM hits_col WHERE WithHash = 1
			UNION ALL
			SELECT 'download', COUNT(*) FROM hits_col WHERE IsDownload = 1`
		rows, err := tightDB.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("R62 tightDB query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		cols, err := rows.Columns()
		if err != nil {
			t.Fatalf("Columns: %v", err)
		}
		if !reflect.DeepEqual(cols, []string{"flag", "cnt"}) {
			t.Fatalf("cols = %v, want [flag cnt]", cols)
		}
		type rec struct {
			flag string
			cnt  int64
		}
		var got []rec
		for rows.Next() {
			var r rec
			if err := rows.Scan(&r.flag, &r.cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		want := []rec{{"with_hash", wantWithHash}, {"download", wantDownload}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("R62 got = %+v, want %+v", got, want)
		}
	})

	// 2. R62 zero-matching-rows global aggregate branch returns ('none', 0).
	t.Run("R62_zero_match_global_agg_union_all", func(t *testing.T) {
		q := `SELECT 'none' AS flag, COUNT(*) AS cnt FROM hits_col WHERE WithHash = 999
			UNION ALL
			SELECT 'with_hash', COUNT(*) FROM hits_col WHERE WithHash = 1`
		rows, err := tightDB.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("zero-match tightDB query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		type rec struct {
			flag string
			cnt  int64
		}
		var got []rec
		for rows.Next() {
			var r rec
			if err := rows.Scan(&r.flag, &r.cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		want := []rec{{"none", 0}, {"with_hash", wantWithHash}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("zero-match got = %+v, want %+v", got, want)
		}
	})

	// 3. R71 shape: multi-literal + COUNT(*) + COUNT(DISTINCT UserID) in UNION ALL.
	t.Run("R71_multi_literal_count_and_count_distinct_union_all", func(t *testing.T) {
		q := `SELECT 1 AS stage_no, 'landed' AS stage, COUNT(*) AS hits_cnt, COUNT(DISTINCT UserID) AS users
			FROM hits_col WHERE IsRefresh = 0 AND DontCountHits = 0
			UNION ALL
			SELECT 2, 'with_hash', COUNT(*), COUNT(DISTINCT UserID)
			FROM hits_col WHERE WithHash = 1
			ORDER BY stage_no`
		rows, err := tightDB.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("R71 tightDB query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		type rec struct {
			no    int64
			stage string
			cnt   int64
			users int64
		}
		var got []rec
		for rows.Next() {
			var r rec
			if err := rows.Scan(&r.no, &r.stage, &r.cnt, &r.users); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		want := []rec{
			{1, "landed", wantLanded, int64(len(landedUsers))},
			{2, "with_hash", wantWithHash, int64(len(hashUsers))},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("R71 got = %+v, want %+v", got, want)
		}
	})

	// 4. R14 shape: GROUP BY UserID (no aggregates) in INTERSECT / UNION / EXCEPT.
	t.Run("R14_groupby_no_agg_intersect_union_except", func(t *testing.T) {
		queryInt64s := func(q string) []int64 {
			t.Helper()
			rows, err := tightDB.QueryContext(ctx, q)
			if err != nil {
				t.Fatalf("query %q: %v", q, err)
			}
			defer func() { _ = rows.Close() }()
			var out []int64
			for rows.Next() {
				var v int64
				if err := rows.Scan(&v); err != nil {
					t.Fatalf("scan: %v", err)
				}
				out = append(out, v)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows.Err: %v", err)
			}
			return out
		}

		// INTERSECT: earlyUsers ∩ lateUsers.
		gotIntersect := queryInt64s(`
			SELECT UserID FROM hits_col WHERE EventDate < '2013-07-16' GROUP BY UserID
			INTERSECT
			SELECT UserID FROM hits_col WHERE EventDate >= '2013-07-16' GROUP BY UserID
			ORDER BY UserID`)
		var wantIntersect []int64
		for u := int64(1); u <= 12; u++ {
			if _, ok1 := earlyUsers[u]; ok1 {
				if _, ok2 := lateUsers[u]; ok2 {
					wantIntersect = append(wantIntersect, u)
				}
			}
		}
		if !reflect.DeepEqual(gotIntersect, wantIntersect) {
			t.Fatalf("INTERSECT got = %v, want %v", gotIntersect, wantIntersect)
		}

		// UNION (dedup): hashUsers ∪ downloadUsers.
		gotUnion := queryInt64s(`
			SELECT UserID FROM hits_col WHERE WithHash = 1 GROUP BY UserID
			UNION
			SELECT UserID FROM hits_col WHERE IsDownload = 1 GROUP BY UserID
			ORDER BY UserID`)
		var wantUnion []int64
		for u := int64(1); u <= 12; u++ {
			_, ok1 := hashUsers[u]
			_, ok2 := downloadUsers[u]
			if ok1 || ok2 {
				wantUnion = append(wantUnion, u)
			}
		}
		if !reflect.DeepEqual(gotUnion, wantUnion) {
			t.Fatalf("UNION got = %v, want %v", gotUnion, wantUnion)
		}

		// EXCEPT: hashUsers \ downloadUsers.
		gotExcept := queryInt64s(`
			SELECT UserID FROM hits_col WHERE WithHash = 1 GROUP BY UserID
			EXCEPT
			SELECT UserID FROM hits_col WHERE IsDownload = 1 GROUP BY UserID
			ORDER BY UserID`)
		var wantExcept []int64
		for u := int64(1); u <= 12; u++ {
			_, ok1 := hashUsers[u]
			_, ok2 := downloadUsers[u]
			if ok1 && !ok2 {
				wantExcept = append(wantExcept, u)
			}
		}
		if !reflect.DeepEqual(gotExcept, wantExcept) {
			t.Fatalf("EXCEPT got = %v, want %v", gotExcept, wantExcept)
		}

		// Trailing extended ORDER BY on RHS hoisted by extractTrailingModifiers must
		// NOT leave stale HasExtended=true on br.rhs.
		gotHoisted := queryInt64s(`
			SELECT UserID FROM hits_col WHERE WithHash = 1 GROUP BY UserID
			UNION
			SELECT UserID FROM hits_col WHERE IsDownload = 1 GROUP BY UserID
			ORDER BY UserID + (SELECT 0)`)
		if !reflect.DeepEqual(gotHoisted, wantUnion) {
			t.Fatalf("hoisted extended ORDER BY got = %v, want %v", gotHoisted, wantUnion)
		}
	})

	// 5. CTE-backed UNION ALL and CTE shadowing a real disk table.
	t.Run("CTE_backed_and_shadowing_union_all", func(t *testing.T) {
		// LHS queries columnar table natively; RHS reads CTE from memTable.
		qMixed := `WITH extra(flag, cnt) AS (SELECT 'from_cte', 42)
			SELECT 'with_hash' AS flag, COUNT(*) AS cnt FROM hits_col WHERE WithHash = 1
			UNION ALL
			SELECT flag, cnt FROM extra`
		rows, err := tightDB.QueryContext(ctx, qMixed)
		if err != nil {
			t.Fatalf("CTE mixed UNION ALL: %v", err)
		}
		defer func() { _ = rows.Close() }()
		type rec struct {
			flag string
			cnt  int64
		}
		var got []rec
		for rows.Next() {
			var r rec
			if err := rows.Scan(&r.flag, &r.cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		want := []rec{{"with_hash", wantWithHash}, {"from_cte", 42}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("CTE mixed got = %+v, want %+v", got, want)
		}

		// CTE with the same name as disk table hits_col must NOT misroute to disk!
		qShadow := `WITH hits_col AS (SELECT 999 AS UserID)
			SELECT UserID FROM hits_col
			UNION ALL
			SELECT UserID FROM hits_col`
		rows2, err := tightDB.QueryContext(ctx, qShadow)
		if err != nil {
			t.Fatalf("CTE shadow UNION ALL: %v", err)
		}
		defer func() { _ = rows2.Close() }()
		var got2 []int64
		for rows2.Next() {
			var v int64
			if err := rows2.Scan(&v); err != nil {
				t.Fatalf("scan shadow: %v", err)
			}
			got2 = append(got2, v)
		}
		if err := rows2.Err(); err != nil {
			t.Fatalf("rows2.Err: %v", err)
		}
		if !reflect.DeepEqual(got2, []int64{999, 999}) {
			t.Fatalf("CTE shadow got = %v, want [999 999]", got2)
		}
	})

	// 6. Left branch with genuine extended features keeps HasExtended=true and
	// produces exact results (window, scalar subquery, VALUES, LATERAL, EXISTS,
	// parenthesized JOIN + foreign WHERE fallback, correlated EXISTS over UNION).
	t.Run("extended_left_branches_and_correlated_setop", func(t *testing.T) {
		queryPairs := func(q string) [][2]int64 {
			t.Helper()
			rows, err := db.QueryContext(ctx, q)
			if err != nil {
				t.Fatalf("query %q: %v", q, err)
			}
			defer func() { _ = rows.Close() }()
			var out [][2]int64
			for rows.Next() {
				var a, b int64
				if err := rows.Scan(&a, &b); err != nil {
					t.Fatalf("scan %q: %v", q, err)
				}
				out = append(out, [2]int64{a, b})
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows.Err %q: %v", q, err)
			}
			return out
		}

		// Window function on LHS.
		gotWin := queryPairs(`
			SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM small_a
			UNION ALL
			SELECT 99, 99
			ORDER BY 1`)
		wantWin := [][2]int64{{1, 1}, {2, 2}, {3, 3}, {99, 99}}
		if !reflect.DeepEqual(gotWin, wantWin) {
			t.Fatalf("window LHS got = %v, want %v", gotWin, wantWin)
		}

		// Scalar subquery on LHS.
		gotSub := queryPairs(`
			SELECT id, (SELECT MAX(val) FROM small_a) FROM small_a WHERE id = 1
			UNION ALL
			SELECT id, val FROM small_a WHERE id = 2
			ORDER BY 1`)
		wantSub := [][2]int64{{1, 30}, {2, 20}}
		if !reflect.DeepEqual(gotSub, wantSub) {
			t.Fatalf("scalar subquery LHS got = %v, want %v", gotSub, wantSub)
		}

		// VALUES on LHS + columnar native COUNT(*) on RHS under tightDB.
		rowsVals, err := tightDB.QueryContext(ctx, `
			VALUES ('seed', 7)
			UNION ALL
			SELECT 'with_hash', COUNT(*) FROM hits_col WHERE WithHash = 1`)
		if err != nil {
			t.Fatalf("VALUES LHS tightDB: %v", err)
		}
		defer func() { _ = rowsVals.Close() }()
		type sv struct {
			s string
			v int64
		}
		var gotVals []sv
		for rowsVals.Next() {
			var r sv
			if err := rowsVals.Scan(&r.s, &r.v); err != nil {
				t.Fatalf("scan VALUES: %v", err)
			}
			gotVals = append(gotVals, r)
		}
		if err := rowsVals.Err(); err != nil {
			t.Fatalf("rowsVals.Err: %v", err)
		}
		if wantVals := []sv{{"seed", 7}, {"with_hash", wantWithHash}}; !reflect.DeepEqual(gotVals, wantVals) {
			t.Fatalf("VALUES LHS got = %+v, want %+v", gotVals, wantVals)
		}

		// LATERAL on LHS.
		gotLat := queryPairs(`
			SELECT s.id, l.v FROM small_a s, LATERAL (SELECT s.val * 2 AS v) l WHERE s.id <= 2
			UNION ALL
			SELECT 3, 60
			ORDER BY 1`)
		wantLat := [][2]int64{{1, 20}, {2, 40}, {3, 60}}
		if !reflect.DeepEqual(gotLat, wantLat) {
			t.Fatalf("LATERAL LHS got = %v, want %v", gotLat, wantLat)
		}

		// WHERE EXISTS on LHS (keeps HasExtended=true so tryExecNativeDecorrelatedWhere
		// runs on hits_col under tightDB!).
		var gotExists []int64
		rowsEx, err := tightDB.QueryContext(ctx, `
			SELECT COUNT(*) FROM hits_col WHERE EXISTS (SELECT 1 FROM small_a WHERE small_a.id = hits_col.WithHash)
			UNION ALL
			SELECT COUNT(*) FROM hits_col WHERE IsDownload = 1`)
		if err != nil {
			t.Fatalf("EXISTS LHS tightDB: %v", err)
		}
		defer func() { _ = rowsEx.Close() }()
		for rowsEx.Next() {
			var c int64
			if err := rowsEx.Scan(&c); err != nil {
				t.Fatalf("scan EXISTS: %v", err)
			}
			gotExists = append(gotExists, c)
		}
		if err := rowsEx.Err(); err != nil {
			t.Fatalf("rowsEx.Err: %v", err)
		}
		if wantExists := []int64{wantWithHash, wantDownload}; !reflect.DeepEqual(gotExists, wantExists) {
			t.Fatalf("EXISTS LHS got = %v, want %v", gotExists, wantExists)
		}

		// Parenthesized JOIN with WHERE referencing joined table on LHS: native
		// compiler returns ErrUnsupportedSQL, evalSetOpBranch falls back cleanly.
		gotJoin := queryPairs(`
			SELECT a.id, b.extra FROM (small_a a JOIN small_b b ON a.id = b.id) WHERE b.extra > 0
			UNION ALL
			SELECT 9, 900
			ORDER BY 1`)
		wantJoin := [][2]int64{{1, 100}, {3, 300}, {9, 900}}
		if !reflect.DeepEqual(gotJoin, wantJoin) {
			t.Fatalf("JOIN foreign WHERE LHS got = %v, want %v", gotJoin, wantJoin)
		}

		// LATERAL join containing a UNION ALL set-op referencing outer columns.
		gotCorr := queryPairs(`
			SELECT a.id, l.v FROM small_a a,
			LATERAL (
				SELECT b.extra AS v FROM small_b b WHERE b.id = a.id AND b.extra > 0
				UNION ALL
				SELECT a.val AS v
			) l
			ORDER BY a.id, l.v`)
		wantCorr := [][2]int64{{1, 10}, {1, 100}, {2, 20}, {3, 30}, {3, 300}}
		if !reflect.DeepEqual(gotCorr, wantCorr) {
			t.Fatalf("LATERAL UNION ALL got = %v, want %v", gotCorr, wantCorr)
		}
	})

	// 7. R02 exact ClickBench shape: GROUP BY LOWER(TRIM(col)) + UNION ALL on
	// columnar hits_col under tightDB (512 KiB budget proving native columnar
	// fast path), plus TRIM/BTRIM/LTRIM/RTRIM semantics (1-arg, 2-arg, UTF-8, NULLs).
	t.Run("R02_lower_trim_groupby_union_all_and_trim_variants", func(t *testing.T) {
		q := `SELECT 'openstat' AS channel, LOWER(TRIM(OpenstatServiceName)) AS tag, COUNT(*) AS cnt, COUNT(DISTINCT UserID) AS users
			FROM hits_col
			WHERE OpenstatServiceName IS NOT NULL AND TRIM(OpenstatServiceName) <> ''
			GROUP BY LOWER(TRIM(OpenstatServiceName))
			UNION ALL
			SELECT 'utm', LOWER(TRIM(UTMSource)), COUNT(*), COUNT(DISTINCT UserID)
			FROM hits_col
			WHERE UTMSource IS NOT NULL AND TRIM(UTMSource) <> ''
			GROUP BY LOWER(TRIM(UTMSource))
			ORDER BY channel, tag`
		rows, err := tightDB.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("R02 tightDB query: %v", err)
		}
		defer func() { _ = rows.Close() }()
		type rec struct {
			channel string
			tag     string
			cnt     int64
			users   int64
		}
		var got []rec
		for rows.Next() {
			var r rec
			if err := rows.Scan(&r.channel, &r.tag, &r.cnt, &r.users); err != nil {
				t.Fatalf("scan R02: %v", err)
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err R02: %v", err)
		}
		// Out of 1500 rows (1..1500):
		// OpenstatServiceName:
		//   i%6 == 0 (250 rows, uid in {1,7}) -> '  Yandex.Direct  '
		//   i%6 == 1 (250 rows, uid in {2,8}) -> 'yandex.direct'
		//   combined 'yandex.direct': 500 rows, 4 distinct users ({1,2,7,8})
		//   i%6 == 2 (250 rows, uid in {3,9}) -> '   Éclair  ' -> 'éclair': 250 rows, 2 distinct users ({3,9})
		//   i%6 == 3 ('   '), i%6 == 4 (''), i%6 == 5 (NULL) -> excluded by WHERE
		// UTMSource:
		//   i%4 == 0 (375 rows, uid in {1,5,9}) -> '  Google  '
		//   i%4 == 1 (375 rows, uid in {2,6,10}) -> 'google'
		//   combined 'google': 750 rows, 6 distinct users ({1,2,5,6,9,10})
		//   i%4 == 2 ('  '), i%4 == 3 (NULL) -> excluded by WHERE
		want := []rec{
			{"openstat", "yandex.direct", 500, 4},
			{"openstat", "éclair", 250, 2},
			{"utm", "google", 750, 6},
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("R02 got = %+v, want %+v", got, want)
		}

		// Direct SQL parity for TRIM / BTRIM / LTRIM / RTRIM (1-arg, 2-arg, UTF-8, NULLs, empty).
		for _, tc := range []struct {
			q    string
			want stdsql.NullString
		}{
			{`SELECT TRIM('  hello  ')`, stdsql.NullString{String: "hello", Valid: true}},
			{`SELECT TRIM('xyxtrimyyx', 'xyz')`, stdsql.NullString{String: "trim", Valid: true}},
			{`SELECT BTRIM('  hello  ')`, stdsql.NullString{String: "hello", Valid: true}},
			{`SELECT BTRIM('«Éclair»', '«»')`, stdsql.NullString{String: "Éclair", Valid: true}},
			{`SELECT LTRIM('  hello  ')`, stdsql.NullString{String: "hello  ", Valid: true}},
			{`SELECT LTRIM('zzzytest', 'xyz')`, stdsql.NullString{String: "test", Valid: true}},
			{`SELECT RTRIM('  hello  ')`, stdsql.NullString{String: "  hello", Valid: true}},
			{`SELECT RTRIM('testxxzx', 'xyz')`, stdsql.NullString{String: "test", Valid: true}},
			{`SELECT TRIM('')`, stdsql.NullString{String: "", Valid: true}},
			{`SELECT TRIM('   ')`, stdsql.NullString{String: "", Valid: true}},
			{`SELECT TRIM(NULL)`, stdsql.NullString{Valid: false}},
			{`SELECT TRIM('abc', NULL)`, stdsql.NullString{Valid: false}},
			{`SELECT LTRIM(NULL, 'a')`, stdsql.NullString{Valid: false}},
			{`SELECT RTRIM('abc', NULL)`, stdsql.NullString{Valid: false}},
		} {
			var ns stdsql.NullString
			if err := db.QueryRowContext(ctx, tc.q).Scan(&ns); err != nil {
				t.Fatalf("%s: unexpected err: %v", tc.q, err)
			}
			if ns != tc.want {
				t.Fatalf("%s = %+v, want %+v", tc.q, ns, tc.want)
			}
		}
	})

	// 8. evalSetOpBranch fallback on query.ErrUnsupportedPlan (e.g. HAVING without
	// GROUP BY or aggregates on either LHS or RHS), while truly unsupported plans
	// remain fail-closed.
	t.Run("setop_err_unsupported_plan_fallback", func(t *testing.T) {
		queryInts := func(q string) []int64 {
			t.Helper()
			rows, err := db.QueryContext(ctx, q)
			if err != nil {
				t.Fatalf("query %q: %v", q, err)
			}
			defer func() { _ = rows.Close() }()
			var out []int64
			for rows.Next() {
				var v int64
				if err := rows.Scan(&v); err != nil {
					t.Fatalf("scan %q: %v", q, err)
				}
				out = append(out, v)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows.Err %q: %v", q, err)
			}
			return out
		}

		// LHS: SELECT 1 FROM small_a HAVING TRUE UNION ALL SELECT 2 -> [1, 2].
		gotLHS := queryInts(`SELECT 1 FROM small_a HAVING TRUE UNION ALL SELECT 2`)
		if want := []int64{1, 2}; !reflect.DeepEqual(gotLHS, want) {
			t.Fatalf("LHS HAVING TRUE UNION ALL got = %v, want %v", gotLHS, want)
		}

		// RHS: SELECT 2 UNION ALL SELECT 1 FROM small_a HAVING TRUE -> [2, 1].
		gotRHS := queryInts(`SELECT 2 UNION ALL SELECT 1 FROM small_a HAVING TRUE`)
		if want := []int64{2, 1}; !reflect.DeepEqual(gotRHS, want) {
			t.Fatalf("RHS HAVING TRUE UNION ALL got = %v, want %v", gotRHS, want)
		}

		// HAVING FALSE suppresses the single group row -> [2].
		gotFalse := queryInts(`SELECT 1 FROM small_a HAVING FALSE UNION ALL SELECT 2`)
		if want := []int64{2}; !reflect.DeepEqual(gotFalse, want) {
			t.Fatalf("LHS HAVING FALSE UNION ALL got = %v, want %v", gotFalse, want)
		}

		// Truly unsupported function in set-op branch must remain fail-closed.
		if _, err := db.QueryContext(ctx, `SELECT NO_SUCH_SCALAR_FUNC(val) FROM small_a UNION ALL SELECT 2`); !errors.Is(err, query.ErrUnsupportedPlan) {
			t.Fatalf("expected query.ErrUnsupportedPlan for unsupported scalar function in set-op branch, got %v", err)
		}
	})
}
