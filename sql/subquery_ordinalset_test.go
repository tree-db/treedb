package sql

import (
	"fmt"
	"testing"
)

func TestInSubquery_Int64DomainSet_ThreeValuedNullSemantics(t *testing.T) {
	db, _, cleanup := openTestSQLDB(t)
	defer cleanup()

	if _, err := db.Exec(`CREATE TABLE outer_vals (id INT, v INT)`); err != nil {
		t.Fatalf("create outer_vals: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE sub_vals (k INT)`); err != nil {
		t.Fatalf("create sub_vals: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE sub_empty (k INT)`); err != nil {
		t.Fatalf("create sub_empty: %v", err)
	}
	// Populate 100 distinct int64 keys in [-50, 148] (even numbers) + NULL row.
	for i := -25; i < 75; i++ {
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO sub_vals VALUES (%d)`, i*2)); err != nil {
			t.Fatalf("insert sub_vals: %v", err)
		}
	}
	if _, err := db.Exec(`INSERT INTO sub_vals VALUES (NULL)`); err != nil {
		t.Fatalf("insert sub_vals NULL: %v", err)
	}
	// Outer rows: hit (-50, 0, 148), miss (-51, 1, 149), and NULL.
	for i, val := range []string{"-50", "0", "148", "-51", "1", "149", "NULL"} {
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO outer_vals VALUES (%d, %s)`, i, val)); err != nil {
			t.Fatalf("insert outer_vals: %v", err)
		}
	}

	// 1. v IN (SELECT k FROM sub_vals WHERE k IS NOT NULL) -> hits only [-50, 0, 148].
	rows, err := db.Query(`SELECT v FROM outer_vals WHERE v IN (SELECT k FROM sub_vals WHERE k IS NOT NULL) ORDER BY v`)
	if err != nil {
		t.Fatalf("IN non-null: %v", err)
	}
	var got []int64
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		got = append(got, v)
	}
	_ = rows.Close()
	if len(got) != 3 || got[0] != -50 || got[1] != 0 || got[2] != 148 {
		t.Fatalf("IN non-null got %v want [-50 0 148]", got)
	}

	// 2. v NOT IN (SELECT k FROM sub_vals) -> 0 rows because sub_vals contains NULL!
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM outer_vals WHERE v NOT IN (SELECT k FROM sub_vals)`).Scan(&cnt); err != nil {
		t.Fatalf("NOT IN with NULL: %v", err)
	}
	if cnt != 0 {
		t.Fatalf("NOT IN with NULL got %d rows want 0", cnt)
	}

	// 3. v NOT IN (SELECT k FROM sub_vals WHERE k IS NOT NULL) -> misses only [-51, 1, 149]; NULL outer row excluded!
	rows, err = db.Query(`SELECT v FROM outer_vals WHERE v NOT IN (SELECT k FROM sub_vals WHERE k IS NOT NULL) ORDER BY v`)
	if err != nil {
		t.Fatalf("NOT IN non-null: %v", err)
	}
	got = got[:0]
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		got = append(got, v)
	}
	_ = rows.Close()
	if len(got) != 3 || got[0] != -51 || got[1] != 1 || got[2] != 149 {
		t.Fatalf("NOT IN non-null got %v want [-51 1 149]", got)
	}

	// 4. Empty subquery: IN returns 0 rows, NOT IN returns ALL rows including NULL!
	if err := db.QueryRow(`SELECT COUNT(*) FROM outer_vals WHERE v IN (SELECT k FROM sub_empty)`).Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("IN empty got (%d,%v) want (0,nil)", cnt, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM outer_vals WHERE v NOT IN (SELECT k FROM sub_empty)`).Scan(&cnt); err != nil || cnt != 7 {
		t.Fatalf("NOT IN empty got (%d,%v) want (7,nil)", cnt, err)
	}

	// 5. Float outer probe: 4.5 IN (evens) is false; 4.0 IN (evens) is true!
	var bHalf, bExact bool
	if err := db.QueryRow(`SELECT 4.5 IN (SELECT k FROM sub_vals WHERE k IS NOT NULL)`).Scan(&bHalf); err != nil || bHalf {
		t.Fatalf("4.5 IN evens got (%v,%v) want (false,nil)", bHalf, err)
	}
	if err := db.QueryRow(`SELECT 4.0 IN (SELECT k FROM sub_vals WHERE k IS NOT NULL)`).Scan(&bExact); err != nil || !bExact {
		t.Fatalf("4.0 IN evens got (%v,%v) want (true,nil)", bExact, err)
	}
}
