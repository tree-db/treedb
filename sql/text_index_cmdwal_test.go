package sql_test

import (
	"database/sql"
	"sort"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	tdbsql "treedb.dev/sql"
)

func TestSQLTextIndexCommandWAL_AutocommitTxnAndCrashReplay(t *testing.T) {
	for _, profile := range []treedb.Profile{treedb.ProfileCommandWALDurable, treedb.ProfileCommandWALRelaxed} {
		t.Run(string(profile), func(t *testing.T) {
			dir := t.TempDir()
			openSQL := func() (*treedb.DB, *collections.CollectionManager, *sql.DB) {
				t.Helper()
				opts := treedb.OptionsForSemantic(profile, dir)
				opts.BackgroundCheckpointInterval = -1
				opts.BackgroundCheckpointIdleDuration = -1
				owner, err := treedb.Open(opts)
				if err != nil {
					t.Fatalf("open %s: %v", profile, err)
				}
				backend, err := owner.NativeSemanticBackend()
				if err != nil {
					_ = owner.Close()
					t.Fatalf("native backend: %v", err)
				}
				mgr := collections.NewCollectionManager(backend)
				db := tdbsql.OpenDB(mgr)
				return owner, mgr, db
			}

			owner, mgr, db := openSQL()
			if _, err := db.Exec(`CREATE TABLE articles (id TEXT PRIMARY KEY, title TEXT, body TEXT)`); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}
			if _, err := db.Exec(`INSERT INTO articles (id, title, body) VALUES ('a1', 'hello world', 'treedb engine')`); err != nil {
				t.Fatalf("INSERT a1: %v", err)
			}
			if _, err := db.Exec(`CREATE TEXT INDEX articles_fts ON articles (title, body)`); err != nil {
				t.Fatalf("autocommit CREATE TEXT INDEX: %v", err)
			}

			// Explicit transaction ROLLBACK must not create the index.
			txRB, err := db.Begin()
			if err != nil {
				t.Fatalf("Begin rollback: %v", err)
			}
			if _, err := txRB.Exec(`CREATE TEXT INDEX rolled_back_fts ON articles (title)`); err != nil {
				t.Fatalf("txRB CREATE TEXT INDEX: %v", err)
			}
			if err := txRB.Rollback(); err != nil {
				t.Fatalf("txRB Rollback: %v", err)
			}

			// Explicit transaction COMMIT must publish both inserted row and text index.
			txCommit, err := db.Begin()
			if err != nil {
				t.Fatalf("Begin commit: %v", err)
			}
			if _, err := txCommit.Exec(`INSERT INTO articles (id, title, body) VALUES ('a2', 'second doc', 'hello treedb')`); err != nil {
				t.Fatalf("txCommit INSERT: %v", err)
			}
			if _, err := txCommit.Exec(`CREATE TEXT INDEX title_fts ON articles (title)`); err != nil {
				t.Fatalf("txCommit CREATE TEXT INDEX: %v", err)
			}
			if err := txCommit.Commit(); err != nil {
				t.Fatalf("txCommit Commit: %v", err)
			}

			if _, err := db.Exec(`DROP INDEX title_fts ON articles`); err != nil {
				t.Fatalf("DROP INDEX title_fts: %v", err)
			}

			// Close without Checkpoint() so reopen replays command_wal_v2.
			if err := db.Close(); err != nil {
				t.Fatalf("db.Close: %v", err)
			}
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := owner.Close(); err != nil {
				t.Fatalf("owner.Close: %v", err)
			}

			owner, mgr, db = openSQL()
			defer func() {
				if err := db.Close(); err != nil {
					t.Errorf("reopen db.Close: %v", err)
				}
				if err := mgr.Close(); err != nil {
					t.Errorf("reopen mgr.Close: %v", err)
				}
				if err := owner.Close(); err != nil {
					t.Errorf("reopen owner.Close: %v", err)
				}
			}()

			rows, err := db.Query(`SELECT id FROM articles WHERE MATCH(articles_fts, 'hello')`)
			if err != nil {
				t.Fatalf("reopen MATCH query: %v", err)
			}
			defer rows.Close()
			var ids []string
			for rows.Next() {
				var id string
				if err := rows.Scan(&id); err != nil {
					t.Fatalf("Scan: %v", err)
				}
				ids = append(ids, id)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows.Err: %v", err)
			}
			sort.Strings(ids)
			if len(ids) != 2 || ids[0] != "a1" || ids[1] != "a2" {
				t.Fatalf("reopen MATCH(hello) got=%v want=[a1 a2]", ids)
			}
			col, err := mgr.OpenCollection("articles")
			if err != nil {
				t.Fatalf("reopen OpenCollection: %v", err)
			}
			meta := col.Meta()
			if len(meta.TextIndexes) != 1 || meta.TextIndexes[0].Name != "articles_fts" {
				t.Fatalf("reopen TextIndexes=%+v want=[articles_fts]", meta.TextIndexes)
			}
		})
	}
}
