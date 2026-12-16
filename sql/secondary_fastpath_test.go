package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"fmt"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestSecondaryFastPathExcludedFromPK(t *testing.T) {
	db, connector, cleanup := openStreamTestDB(t)
	defer cleanup()

	ctx := context.Background()
	for _, statement := range []string{
		"CREATE TABLE items (id BIGINT NOT NULL PRIMARY KEY, bucket BIGINT NOT NULL, payload BYTEA NOT NULL) ENGINE=row",
		"CREATE INDEX items_bucket_id ON items (bucket, id)",
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	for _, id := range []int64{1, 2, 129, 257} {
		if _, err := db.ExecContext(ctx, "INSERT INTO items VALUES ($1, $2, $3)", id, id%128, []byte{0xff, byte(id)}); err != nil {
			t.Fatal(err)
		}
	}
	col, err := connector.mgr.OpenCollection("items")
	if err != nil {
		t.Fatal(err)
	}
	params := []ParamValue{
		{Val: query.Int64Value(1)},
		{Val: query.Int64Value(1)},
		{Val: query.Int64Value(257)},
	}
	for _, projection := range []string{"id, bucket", "id, bucket, payload"} {
		t.Run(projection, func(t *testing.T) {
			stmt, err := Parse("SELECT " + projection + " FROM items WHERE bucket = $1 AND id >= $2 AND id < $3 ORDER BY id")
			if err != nil {
				t.Fatal(err)
			}
			sel := stmt.(*SelectStmt)
			if sel.getPKFastShape().eligible {
				t.Fatal("bucket equality plus id bounds became a primary-key-only shape")
			}
			var pk preparedPKFastExec
			if preparePKFastExec(col, sel, params, nil, &pk) {
				t.Fatal("bucket equality plus id bounds selected the primary-key shortcut")
			}

			compiled, err := CompileSelect(col, connector.mgr, sel, params, query.QueryOptions{
				OmitRowID: true, SkipOrderByDocIDTieBreak: true,
			})
			if err != nil {
				t.Fatal(err)
			}
			var ids []int64
			stats, err := compiled.Plan.Stream(ctx, func(row []query.Value) error {
				ids = append(ids, row[0].I64)
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("plan=%+v stats=%+v", compiled.Plan.Explain(), stats)
			if len(ids) != 2 || ids[0] != 1 || ids[1] != 129 {
				t.Fatalf("ids=%v, want [1 129]", ids)
			}
		})
	}
}

func TestSecondaryFastPathEligibility(t *testing.T) {
	db, connector, cleanup := openStreamTestDB(t)
	defer cleanup()
	ctx := context.Background()
	for _, statement := range []string{
		"CREATE TABLE items (id BIGINT NOT NULL PRIMARY KEY, bucket BIGINT NOT NULL, payload BYTEA) ENGINE=row",
		"CREATE INDEX descending_id ON items (bucket, id DESC)",
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	col, err := connector.mgr.OpenCollection("items")
	if err != nil {
		t.Fatal(err)
	}
	params := []ParamValue{{Val: query.Int64Value(1)}, {Val: query.Int64Value(0)}, {Val: query.Int64Value(100)}}
	const base = "SELECT bucket, id, payload FROM items WHERE bucket = $1 AND id > $2 AND id <= $3 ORDER BY id"
	assert := func(text string, bound []ParamValue, opts query.QueryOptions, want bool) {
		t.Helper()
		stmt, err := Parse(text)
		if err != nil {
			t.Fatal(err)
		}
		read, _, err := prepareSecondaryRead(col, stmt.(*SelectStmt), bound, opts)
		if read != nil {
			t.Cleanup(func() { _ = read.Close() })
		}
		if err != nil || (read != nil) != want {
			t.Fatalf("%s: fast path=%t, want %t, err=%v", text, read != nil, want, err)
		}
	}
	assert(base, params, query.QueryOptions{}, false)
	if _, err := db.ExecContext(ctx, "CREATE INDEX bucket_id ON items (bucket, id)"); err != nil {
		t.Fatal(err)
	}
	assert(base, params, query.QueryOptions{}, true)
	for _, text := range []string{
		base + " DESC",
		base + " LIMIT 2",
		"SELECT bucket, id FROM items WHERE bucket+0 = $1 AND id > $2 AND id <= $3 ORDER BY id",
		"SELECT bucket, id FROM items WHERE bucket = $1 AND id > $2 AND id <= $3 AND payload IS NOT NULL ORDER BY id",
		"SELECT id + 1 FROM items WHERE bucket = $1 AND id > $2 AND id <= $3 ORDER BY id",
	} {
		assert(text, params, query.QueryOptions{}, false)
	}
	assert(base, params, query.QueryOptions{MaxScanDocs: 1}, false)
	assert(base, params, query.QueryOptions{MaxResultBytes: 1}, false)
	assert(base, params, query.QueryOptions{NullSemantics: query.NullSemanticsMongo}, false)
	params[0] = ParamValue{Val: query.NullValue()}
	assert(base, params, query.QueryOptions{}, false)
}

func TestSecondaryFastPathEmbeddedPreparedReopen(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	for _, reopened := range []bool{false, true} {
		t.Run(fmt.Sprintf("reopened_%t", reopened), func(t *testing.T) {
			opts := treedb.OptionsFor(treedb.ProfileFast, dir)
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			backend, closeBackend, err := treedb.OpenBackendWithCachedLeafLog(opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := closeBackend(); err != nil {
					t.Error(err)
				}
			})
			mgr := collections.NewCollectionManager(backend)
			t.Cleanup(func() { _ = mgr.Close() })
			db := OpenDB(mgr)
			t.Cleanup(func() { _ = db.Close() })
			exec := func(sql string, args ...any) {
				t.Helper()
				if _, err := db.ExecContext(ctx, sql, args...); err != nil {
					t.Fatalf("%s: %v", sql, err)
				}
			}
			if !reopened {
				exec("CREATE TABLE items (id BIGINT NOT NULL PRIMARY KEY, bucket BIGINT NOT NULL, payload BYTEA NOT NULL) ENGINE=row")
				for _, id := range []int64{-127, 1, 2, 129, 257} {
					exec("INSERT INTO items VALUES ($1, $2, $3)", id, (id+128)%128, []byte{0xfa, byte(id / 128), 0})
				}
				exec("CREATE INDEX items_bucket_id ON items (bucket, id)")
			}
			stmts := make(map[string]*stdsql.Stmt)
			for _, projection := range []string{"id, bucket", "id, bucket, payload"} {
				for _, filter := range []string{"bucket = $1", "bucket + 0 = $1"} {
					text := "SELECT " + projection + " FROM items WHERE " + filter + " AND id >= $2 AND id < $3 ORDER BY id"
					stmt, err := db.PrepareContext(ctx, text)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = stmt.Close() })
					stmts[projection+filter] = stmt
				}
			}
			assertRows := func() {
				t.Helper()
				wantIDs := []int64{-127, 1, 129}
				for _, projection := range []string{"id, bucket", "id, bucket, payload"} {
					for _, filter := range []string{"bucket = $1", "bucket + 0 = $1"} {
						rows, err := stmts[projection+filter].QueryContext(ctx, int64(1), int64(-127), int64(257))
						if err != nil {
							t.Fatal(err)
						}
						for _, want := range wantIDs {
							if !rows.Next() {
								_ = rows.Close()
								t.Fatalf("%s %s missing id %d: %v", projection, filter, want, rows.Err())
							}
							var id, bucket int64
							var payload []byte
							if projection == "id, bucket, payload" {
								err = rows.Scan(&id, &bucket, &payload)
							} else {
								err = rows.Scan(&id, &bucket)
							}
							if err != nil || id != want || bucket != 1 {
								_ = rows.Close()
								t.Fatalf("%s %s row id=%d bucket=%d want id=%d, err=%v", projection, filter, id, bucket, want, err)
							}
							if projection == "id, bucket, payload" && !bytes.Equal(payload, []byte{0xfa, byte(want / 128), 0}) {
								_ = rows.Close()
								t.Fatalf("id %d got %x", id, payload)
							}
						}
						extra := rows.Next()
						_ = rows.Close()
						if extra || rows.Err() != nil {
							t.Fatalf("%s %s extra row or error: %v", projection, filter, rows.Err())
						}
					}
				}
			}
			assertRows()
			if !reopened {
				exec("DROP INDEX items_bucket_id")
				assertRows()
				exec("CREATE INDEX items_bucket_id ON items (bucket, id)")
				assertRows()
			}
		})
	}
}
