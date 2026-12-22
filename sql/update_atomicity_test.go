package sql_test

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func TestUpdateReturningMultiRowAtomicJSONAndBSON(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		format collections.DocumentFormat
	}{
		{name: "JSON", format: collections.DocumentFormatJSON},
		{name: "BSON", format: collections.DocumentFormatBSON},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, cleanup := openNativeSQLTestManager(t)
			defer cleanup()

			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name: "items",
				Options: collections.CollectionOptions{
					DocumentFormat: tc.format,
				},
			}); err != nil {
				t.Fatalf("CreateCollection items: %v", err)
			}
			col, err := mgr.OpenCollection("items")
			if err != nil {
				t.Fatalf("OpenCollection items: %v", err)
			}
			if _, err := col.CreateIndex(collections.IndexDefinition{
				Name:      "items_code_uniq",
				Field:     "code",
				ValueType: collections.IndexValueString,
				Unique:    true,
			}); err != nil {
				t.Fatalf("CreateIndex items_code_uniq: %v", err)
			}

			encodeDoc := func(code string, v int64) []byte {
				m := map[string]any{"code": code, "v": v}
				if tc.format == collections.DocumentFormatBSON {
					b, mErr := bson.Marshal(m)
					if mErr != nil {
						t.Fatalf("bson.Marshal: %v", mErr)
					}
					return b
				}
				b, mErr := json.Marshal(m)
				if mErr != nil {
					t.Fatalf("json.Marshal: %v", mErr)
				}
				return b
			}
			decodeDoc := func(raw []byte) (string, int64) {
				var m map[string]any
				if tc.format == collections.DocumentFormatBSON {
					if uErr := bson.Unmarshal(raw, &m); uErr != nil {
						t.Fatalf("bson.Unmarshal: %v", uErr)
					}
				} else {
					if uErr := json.Unmarshal(raw, &m); uErr != nil {
						t.Fatalf("json.Unmarshal: %v", uErr)
					}
				}
				code, _ := m["code"].(string)
				switch x := m["v"].(type) {
				case float64:
					return code, int64(x)
				case int64:
					return code, x
				case int32:
					return code, int64(x)
				default:
					t.Fatalf("unexpected v type %T (%v)", m["v"], m["v"])
					return "", 0
				}
			}

			if _, err := col.InsertBatch(
				[][]byte{[]byte("1"), []byte("2")},
				[][]byte{encodeDoc("a", 1), encodeDoc("b", 2)},
			); err != nil {
				t.Fatalf("InsertBatch items: %v", err)
			}

			// Source table maps row 1 -> unique code "x" and row 2 -> conflicting code "x"
			// so row 1 succeeds individually and row 2 fails the unique index on commit.
			db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
			defer db.Close()

			if _, err := db.ExecContext(ctx, `CREATE TABLE src (tid TEXT PRIMARY KEY, new_code TEXT NOT NULL)`); err != nil {
				t.Fatalf("CREATE TABLE src: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO src (tid, new_code) VALUES ('1', 'x'), ('2', 'x')`); err != nil {
				t.Fatalf("INSERT src: %v", err)
			}

			rows, err := db.QueryContext(ctx, `UPDATE items SET code = src.new_code, v = 99 FROM src WHERE items._id = src.tid RETURNING items._id`)
			if err == nil {
				_ = rows.Close()
				t.Fatal("expected unique index conflict on multi-row UPDATE ... FROM ... RETURNING")
			}
			if !strings.Contains(strings.ToLower(err.Error()), "unique") {
				t.Fatalf("expected unique conflict error, got: %v", err)
			}

			raw1, found, err := col.GetInto([]byte("1"), nil)
			if err != nil || !found {
				t.Fatalf("GetInto 1: found=%v err=%v", found, err)
			}
			code1, v1 := decodeDoc(raw1)
			if code1 != "a" || v1 != 1 {
				t.Fatalf("partial write leaked to row 1: got (code=%q, v=%d), want (\"a\", 1)", code1, v1)
			}
			raw2, found, err := col.GetInto([]byte("2"), nil)
			if err != nil || !found {
				t.Fatalf("GetInto 2: found=%v err=%v", found, err)
			}
			code2, v2 := decodeDoc(raw2)
			if code2 != "b" || v2 != 2 {
				t.Fatalf("row 2 mutated unexpectedly: got (code=%q, v=%d), want (\"b\", 2)", code2, v2)
			}
		})
	}
}

func TestPartitionedNonDefaultUpdateCrossPartitionAtomicity(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()

	db := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db.Close()

	if _, err := db.ExecContext(ctx, `CREATE TABLE p_nd (id INT NOT NULL, v INT NOT NULL) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE parent: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE p_nd_c1 PARTITION OF p_nd FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("CREATE TABLE c1: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE p_nd_c2 PARTITION OF p_nd FOR VALUES FROM (10) TO (20)`); err != nil {
		t.Fatalf("CREATE TABLE c2: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX p_nd_c2_v_idx ON p_nd_c2 (v)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO p_nd (id, v) VALUES (1, 10), (11, 20), (12, 30)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	assertUnchanged := func(label string) {
		t.Helper()
		var v1, v11, v12 int64
		if err := db.QueryRowContext(ctx, `SELECT v FROM p_nd WHERE id = 1`).Scan(&v1); err != nil {
			t.Fatalf("%s SELECT 1: %v", label, err)
		}
		if err := db.QueryRowContext(ctx, `SELECT v FROM p_nd WHERE id = 11`).Scan(&v11); err != nil {
			t.Fatalf("%s SELECT 11: %v", label, err)
		}
		if err := db.QueryRowContext(ctx, `SELECT v FROM p_nd WHERE id = 12`).Scan(&v12); err != nil {
			t.Fatalf("%s SELECT 12: %v", label, err)
		}
		if v1 != 10 || v11 != 20 || v12 != 30 {
			t.Fatalf("%s leaked partial writes: got (%d, %d, %d), want (10, 20, 30)", label, v1, v11, v12)
		}
	}

	parsedUpd, err := tdbsql.Parse(`UPDATE p_nd SET v = 1`)
	if err != nil {
		t.Fatalf("Parse UPDATE: %v", err)
	}
	if _, _, err := tdbsql.ExecUpdate(ctx, mgr, parsedUpd.(*tdbsql.UpdateStmt), nil, query.QueryOptions{}, 100); err == nil {
		t.Fatal("expected direct ExecUpdate on non-default partitioned table with unique conflict to fail")
	} else if !strings.Contains(strings.ToLower(err.Error()), "unique") {
		t.Fatalf("expected unique error from direct ExecUpdate, got: %v", err)
	}
	assertUnchanged("DirectExecUpdate")

	if _, err := db.ExecContext(ctx, `UPDATE p_nd SET v = 1`); err == nil {
		t.Fatal("expected non-default partitioned UPDATE with unique conflict to fail")
	} else if !strings.Contains(strings.ToLower(err.Error()), "unique") {
		t.Fatalf("expected unique error, got: %v", err)
	}
	assertUnchanged("ExecUpdate")

	rows, err := db.QueryContext(ctx, `UPDATE p_nd SET v = 1 RETURNING id, v`)
	if err == nil {
		_ = rows.Close()
		t.Fatal("expected non-default partitioned UPDATE RETURNING with unique conflict to fail")
	} else if !strings.Contains(strings.ToLower(err.Error()), "unique") {
		t.Fatalf("expected unique error, got: %v", err)
	}
	assertUnchanged("ExecUpdateReturning")
}
