package sql_test

import (
	"fmt"
	"os"

	treedb "treedb.dev"
	"treedb.dev/collections"
	tdbsql "treedb.dev/sql"
)

func ExampleOpenDB() {
	dir, err := os.MkdirTemp("", "treedb-sql-example-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		panic(err)
	}
	defer cleanup()

	mgr := collections.NewCollectionManager(backend)
	defer mgr.Close()

	db := tdbsql.OpenDB(mgr, tdbsql.WithDefaultFormat(collections.DocumentFormatTemplateV1))
	defer db.Close()

	_, err = db.Exec(`INSERT INTO orders (_id, dept, amount, user.country) VALUES
		('o1', 'eng', 120, 'US'),
		('o2', 'eng', 240, 'CA'),
		('o3', 'sales', 80, 'US')`)
	if err != nil {
		panic(err)
	}

	var dept string
	var cnt, total int64
	err = db.QueryRow(`
		SELECT dept, COUNT(*) AS cnt, SUM(amount) AS total
		FROM orders
		WHERE user.country = ?
		GROUP BY dept
		ORDER BY total DESC
		LIMIT 1`, "US").Scan(&dept, &cnt, &total)
	if err != nil {
		panic(err)
	}
	fmt.Printf("top dept=%s cnt=%d total=%d\n", dept, cnt, total)

	// Output:
	// top dept=eng cnt=1 total=120
}
