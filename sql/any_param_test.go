package sql_test

import (
	stdsql "database/sql"
	"slices"
	"testing"

	_ "treedb.dev/sql"
)

func TestSQLUntypedAnyParamArray(t *testing.T) {
	db, err := stdsql.Open("treedb", t.TempDir())
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	for _, q := range []string{
		`CREATE TABLE notes (id BIGINT PRIMARY KEY, notebook_id BIGINT NOT NULL, title TEXT NOT NULL, done BOOLEAN NOT NULL, pinned BOOLEAN NOT NULL)`,
		`INSERT INTO notes (id, notebook_id, title, done, pinned) VALUES (1, 1, 'alpha', false, true)`,
		`INSERT INTO notes (id, notebook_id, title, done, pinned) VALUES (2, 2, 'beta', true, false)`,
		`INSERT INTO notes (id, notebook_id, title, done, pinned) VALUES (3, 3, 'gamma', false, false)`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	queryIDs := func(q string, arg any) []int64 {
		t.Helper()
		rows, err := db.Query(q, arg)
		if err != nil {
			t.Fatalf("%s (%v): %v", q, arg, err)
		}
		defer rows.Close()
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		return ids
	}

	const qInt = `SELECT id FROM notes WHERE notebook_id = ANY($1) ORDER BY id`
	if got := queryIDs(qInt, "{1}"); !slices.Equal(got, []int64{1}) {
		t.Fatalf("BIGINT {1} = %v, want [1]", got)
	}
	if got := queryIDs(qInt, "{1,2}"); !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("BIGINT {1,2} = %v, want [1 2]", got)
	}
	if got := queryIDs(qInt, "{}"); len(got) != 0 {
		t.Fatalf("BIGINT {} = %v, want []", got)
	}
	if got := queryIDs(qInt, nil); len(got) != 0 {
		t.Fatalf("BIGINT NULL = %v, want []", got)
	}

	const qText = `SELECT id FROM notes WHERE title = ANY($1) ORDER BY id`
	if got := queryIDs(qText, "{alpha,gamma}"); !slices.Equal(got, []int64{1, 3}) {
		t.Fatalf("TEXT {alpha,gamma} = %v, want [1 3]", got)
	}
	if got := queryIDs(qText, "{}"); len(got) != 0 {
		t.Fatalf("TEXT {} = %v, want []", got)
	}

	const qAll = `SELECT id FROM notes WHERE notebook_id != ALL($1) ORDER BY id`
	if got := queryIDs(qAll, "{2}"); !slices.Equal(got, []int64{1, 3}) {
		t.Fatalf("BIGINT != ALL {2} = %v, want [1 3]", got)
	}
	if got := queryIDs(qAll, "{}"); !slices.Equal(got, []int64{1, 2, 3}) {
		t.Fatalf("BIGINT != ALL {} = %v, want [1 2 3]", got)
	}
}
